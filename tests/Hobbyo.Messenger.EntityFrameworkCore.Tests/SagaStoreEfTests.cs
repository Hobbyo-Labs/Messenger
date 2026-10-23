using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

public class SagaStoreEfTests
{
    private static Task<List<SagaStateRow>> StateRowsAsync(EfTestHost host, string table = SagaStoreDescriptor.DefaultJsonTable) =>
        host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Set<SagaStateRow>($"Hobbyo.Messenger.SagaState:{table}").AsNoTracking().ToListAsync());

    private static Task<List<TransferSaga>> EntitySagasAsync(EfTestHost host) =>
        host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Transfers.AsNoTracking().ToListAsync());

    private static Task<long> EntityVersionAsync(EfTestHost host, Guid id) =>
        host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Transfers.AsNoTracking()
            .Where(t => t.Id == id).Select(t => EF.Property<long>(t, SagaStoreModelBuilderExtensions.SagaVersionProperty)).SingleAsync());

    /// <summary>Stores a saga directly in a store, in a storage transaction (like a previous version of the application did).</summary>
    private static Task SeedAsync(EfTestHost host, SagaStoreDescriptor store, TransferSaga saga, long version = 1) =>
        host.InScopeAsync<object?>(async sp =>
        {
            var target = sp.GetRequiredService<SagaStoreProvider>().Create(sp, store);
            await sp.GetRequiredService<ISagaStorageTransaction>().ExecuteAsync(sp,
                ct => target.InsertAsync(saga, saga.Id.ToString(), version, ct).AsTask(), default);
            return null;
        });

    [Fact]
    public async Task Json_store_saves_state_with_versions_in_the_same_unit_of_work()
    {
        await using var host = await EfTestHost.StartAsync(o => o.SagaStorage.UseJsonStore());
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.PublishAsync(new TransferRequested(id, "BANK-1")).AsTask());
        var row = Assert.Single(await StateRowsAsync(host));
        Assert.Equal((typeof(TransferSaga).FullName, id.ToString(), 1L), (row.SagaType, row.Id, row.Version));
        Assert.Empty(await EntitySagasAsync(host)); // not stored as an entity

        await host.TrackAsync(bus => bus.PublishAsync(new TransferAudited(id)).AsTask());
        row = Assert.Single(await StateRowsAsync(host));
        Assert.Equal(2, row.Version);
        Assert.Contains("\"Audited\":true", row.State);

        await host.TrackAsync(bus => bus.PublishAsync(new BankConfirmed("BANK-1")).AsTask()); // found by association → completed
        Assert.Empty(await StateRowsAsync(host));
    }

    [Fact]
    public async Task Custom_json_table()
    {
        await using var host = await EfTestHost.StartAsync(o => o.SagaStorage.UseJsonStore().For<TransferSaga>().UseJsonStore("order_saga_state"));

        await host.TrackAsync(bus => bus.PublishAsync(new TransferRequested(Guid.NewGuid(), "BANK-2")).AsTask());

        Assert.Single(await StateRowsAsync(host, "order_saga_state"));
        Assert.Empty(await StateRowsAsync(host));
    }

    [Fact]
    public async Task Json_store_detects_a_concurrent_update_at_save_changes()
    {
        await using var host = await EfTestHost.StartAsync(o => o.SagaStorage.UseJsonStore());
        var id = Guid.NewGuid();
        await SeedAsync(host, SagaStoreDescriptor.Json(), new TransferSaga { Id = id });

        await ConflictAsync(host, id);
    }

    [Fact]
    public async Task Entity_store_with_saga_version_detects_a_concurrent_update()
    {
        await using var host = await EfTestHost.StartAsync(); // entity store (DbSet<TransferSaga>, HasSagaVersion)
        var id = Guid.NewGuid();
        await host.TrackAsync(bus => bus.PublishAsync(new TransferRequested(id, "BANK-3")).AsTask());
        Assert.Equal(1, await EntityVersionAsync(host, id));

        await ConflictAsync(host, id);
        Assert.Equal(2, await EntityVersionAsync(host, id));
    }

    /// <summary>Two processings load the same version; the second <c>SaveChanges</c> must fail.</summary>
    private static async Task ConflictAsync(EfTestHost host, Guid id)
    {
        var persistence = host.Services.GetRequiredService<SagaPersistence>();
        await using var first = host.Services.CreateAsyncScope();
        await using var second = host.Services.CreateAsyncScope();

        var a = (TransferSaga)(await persistence.LoadAsync(first.ServiceProvider, typeof(TransferSaga), typeof(Guid), id, default))!;
        var b = (TransferSaga)(await persistence.LoadAsync(second.ServiceProvider, typeof(TransferSaga), typeof(Guid), id, default))!;
        a.Audited = true;
        b.Audited = true;

        await persistence.UpdateAsync(first.ServiceProvider, a, default);
        await first.ServiceProvider.GetRequiredService<TestDb>().SaveChangesAsync();

        await persistence.UpdateAsync(second.ServiceProvider, b, default);
        await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => second.ServiceProvider.GetRequiredService<TestDb>().SaveChangesAsync());
    }

    [Fact]
    public async Task Lazy_migration_from_json_to_entity_moves_the_saga_atomically_on_its_next_message()
    {
        await using var host = await EfTestHost.StartAsync(o => o.SagaStorage.For<TransferSaga>().UseEntityStore().MigrateFrom(s => s.JsonStore()));
        var id = Guid.NewGuid();
        await SeedAsync(host, SagaStoreDescriptor.Json(), new TransferSaga { Id = id }, version: 5);
        Assert.Single(await StateRowsAsync(host));

        await host.TrackAsync(bus => bus.PublishAsync(new TransferAudited(id)).AsTask());

        Assert.Empty(await StateRowsAsync(host));                    // deleted from the old store …
        Assert.True(Assert.Single(await EntitySagasAsync(host)).Audited); // … and written to the new one, in the same SaveChanges
        Assert.Equal(6, await EntityVersionAsync(host, id));         // version carried over
    }

    [Fact]
    public async Task Bulk_migration_from_json_to_entity()
    {
        await using var host = await EfTestHost.StartAsync(o => o.SagaStorage.For<TransferSaga>().UseEntityStore());
        for (var i = 0; i < 3; i++)
            await SeedAsync(host, SagaStoreDescriptor.Json(), new TransferSaga { Id = Guid.NewGuid(), Audited = true });

        var migrator = host.Services.GetRequiredService<ISagaMigrator>();
        var moved = await migrator.MigrateAsync<TransferSaga>(SagaStoreDescriptor.Json(), SagaStoreDescriptor.Entity(), batchSize: 2);

        Assert.Equal(3, moved);
        Assert.Empty(await StateRowsAsync(host));
        Assert.All(await EntitySagasAsync(host), s => Assert.True(s.Audited));
        Assert.Equal(0, await migrator.CountAsync(typeof(TransferSaga), SagaStoreDescriptor.Json()));
        Assert.Equal(3, await migrator.CountAsync(typeof(TransferSaga), SagaStoreDescriptor.Entity()));
    }

    // M3's T4-16 request: the entity store answers a keyset page from the key column (no full listing per page)
    [Fact]
    public async Task Entity_store_pages_ids_by_key()
    {
        await using var host = await EfTestHost.StartAsync();
        for (var i = 0; i < 5; i++)
            await SeedAsync(host, SagaStoreDescriptor.Entity(), new TransferSaga { Id = Guid.NewGuid() });
        var all = (await EntitySagasAsync(host)).Select(s => s.Id.ToString()).ToHashSet();

        var pages = new List<IReadOnlyList<string>>();
        string? after = null;
        while (true)
        {
            var page = await host.InScopeAsync(sp =>
                sp.GetRequiredService<SagaStoreProvider>().Create(sp, SagaStoreDescriptor.Entity()).ListIdsAsync(typeof(TransferSaga), after, 2, default).AsTask());
            if (page.Count == 0) break;
            pages.Add(page);
            after = page[^1];
        }

        Assert.Equal([2, 2, 1], pages.Select(p => p.Count));
        Assert.Equal(all, pages.SelectMany(p => p).ToHashSet());
        Assert.Equal(5, pages.SelectMany(p => p).Distinct().Count());
    }
}
