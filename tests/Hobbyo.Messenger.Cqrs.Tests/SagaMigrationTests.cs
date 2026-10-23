using System.Runtime.CompilerServices;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Identities;
using Hobbyo.Messenger.Cqrs.Sagas;
using Hobbyo.Messenger.Cqrs.Tests.Renames;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Hobbyo.Messenger.Cqrs.Tests;

/// <summary>Counts how the in-memory JSON stores are listed: full listings, keyset page queries and the ids they return.</summary>
public sealed class ListingCounter
{
    public int FullListings;
    public int PageQueries;
    public int IdsRead;

    public void Reset()
    {
        FullListings = 0;
        PageQueries = 0;
        IdsRead = 0;
    }
}

/// <summary>Wins over <see cref="InMemorySagaStoreFactory"/> (higher priority) and wraps its stores with counting.</summary>
public sealed class CountingSagaStoreFactory(InMemorySagaStoreFactory inner, ListingCounter counter) : ISagaStoreFactory
{
    public string Kind => SagaStoreDescriptor.JsonKind;

    public int Priority => 10;

    public ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor) => new Store(inner.Create(scope, descriptor), counter);

    public string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService) => null;

    private sealed class Store(ISagaStore inner, ListingCounter counter) : ISagaStore
    {
        public ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken) => inner.LoadAsync(sagaType, id, cancellationToken);

        public ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken) =>
            inner.InsertAsync(saga, id, version, cancellationToken);

        public ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken) =>
            inner.UpdateAsync(saga, id, expectedVersion, cancellationToken);

        public ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken) =>
            inner.DeleteAsync(sagaType, id, expectedVersion, cancellationToken);

        public async IAsyncEnumerable<string> ListIdsAsync(Type sagaType, [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref counter.FullListings);
            await foreach (var id in inner.ListIdsAsync(sagaType, cancellationToken))
            {
                Interlocked.Increment(ref counter.IdsRead);
                yield return id;
            }
        }

        public async ValueTask<IReadOnlyList<string>> ListIdsAsync(Type sagaType, string? after, int limit, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref counter.PageQueries);
            var page = await inner.ListIdsAsync(sagaType, after, limit, cancellationToken);
            Interlocked.Add(ref counter.IdsRead, page.Count);
            return page;
        }
    }
}

/// <summary>A store that implements only the full listing — gets the default keyset page of <see cref="ISagaStore"/>.</summary>
public sealed class ListOnlySagaStore(params string[] ids) : ISagaStore
{
    public ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken) => throw new NotSupportedException();

    public ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken) => throw new NotSupportedException();

    public ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken) => throw new NotSupportedException();

    public ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken) => throw new NotSupportedException();

    public async IAsyncEnumerable<string> ListIdsAsync(Type sagaType, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        foreach (var id in ids)
        {
            await Task.Yield();
            yield return id;
        }
    }
}

/// <summary>Wins over <see cref="InMemorySagaStoreFactory"/>: the sagas with the given ids cannot be read (state that no longer deserializes).</summary>
public sealed class UnreadableSagaStoreFactory(InMemorySagaStoreFactory inner, UnreadableSagaStoreFactory.Ids unreadable) : ISagaStoreFactory
{
    public sealed class Ids : HashSet<string>;

    public string Kind => SagaStoreDescriptor.JsonKind;

    public int Priority => 10;

    public ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor) => new Store(inner.Create(scope, descriptor), unreadable);

    public string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService) => null;

    private sealed class Store(ISagaStore inner, Ids unreadable) : ISagaStore
    {
        public ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken) =>
            unreadable.Contains(id) ? throw new System.Text.Json.JsonException("corrupt saga state") : inner.LoadAsync(sagaType, id, cancellationToken);

        public ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken) =>
            inner.InsertAsync(saga, id, version, cancellationToken);

        public ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken) =>
            inner.UpdateAsync(saga, id, expectedVersion, cancellationToken);

        public ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken) =>
            inner.DeleteAsync(sagaType, id, expectedVersion, cancellationToken);

        public IAsyncEnumerable<string> ListIdsAsync(Type sagaType, CancellationToken cancellationToken) => inner.ListIdsAsync(sagaType, cancellationToken);

        public ValueTask<IReadOnlyList<string>> ListIdsAsync(Type sagaType, string? after, int limit, CancellationToken cancellationToken) =>
            inner.ListIdsAsync(sagaType, after, limit, cancellationToken);
    }
}

public class SagaMigrationTests
{
    private const string Old = "tabs.old-tab";

    private static Task<CqrsTestHost> StartAsync(Action<SagaStoreOptions> storage, FakeTimeProvider time, ListingCounter counter,
        Action<IServiceCollection>? services = null, bool renamedTab = false) =>
        CqrsTestHost.StartAsync(
            o =>
            {
                o.Identities.Namespace("Hobbyo.Messenger.Cqrs.Tests.Renames", "tabs");
                if (renamedTab) o.Identities.Renamed(Old, "tabs.tab-saga");
            },
            cqrs: o => storage(o.SagaStorage.UseJsonStore()),
            services: s =>
            {
                s.AddSingleton<TimeProvider>(time);
                s.AddSingleton(counter);
                s.AddSingleton<InMemorySagaStoreFactory>();
                s.AddSingleton<ISagaStoreFactory, CountingSagaStoreFactory>();
                services?.Invoke(s);
            });

    private static InMemorySagaStateTable Table(CqrsTestHost host) => host.Get<InMemorySagaStateTable>();

    private static Task SeedAsync(CqrsTestHost host, SagaStoreDescriptor store, Saga saga, Guid id) =>
        host.InScopeAsync(sp => sp.GetRequiredService<SagaStoreProvider>().Create(sp, store).InsertAsync(saga, id.ToString(), 1, default).AsTask());

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition() && DateTime.UtcNow < deadline)
            await Task.Delay(10);
        Assert.True(condition());
    }

    [Fact]
    public async Task Default_keyset_page_continues_after_the_cursor_in_ordinal_order()
    {
        ISagaStore store = new ListOnlySagaStore("d", "b", "a", "e", "c", "B");

        Assert.Equal(["B", "a"], await store.ListIdsAsync(typeof(ReminderSaga), null, 2, default));
        Assert.Equal(["b", "c"], await store.ListIdsAsync(typeof(ReminderSaga), "a", 2, default));
        Assert.Equal(["e"], await store.ListIdsAsync(typeof(ReminderSaga), "d", 2, default));
        Assert.Empty(await store.ListIdsAsync(typeof(ReminderSaga), "e", 2, default));
    }

    [Fact]
    public async Task Bulk_migration_reads_every_id_once_with_keyset_pages()
    {
        var counter = new ListingCounter();
        await using var host = await StartAsync(s => s.For<ReminderSaga>().UseJsonStore("reminders"), new FakeTimeProvider(DateTimeOffset.UtcNow), counter);
        for (var i = 0; i < 10; i++)
        {
            var id = Guid.NewGuid();
            await SeedAsync(host, SagaStoreDescriptor.Json(), new ReminderSaga { Id = id }, id);
        }

        counter.Reset();
        var moved = await host.Get<ISagaMigrator>().MigrateAsync<ReminderSaga>(SagaStoreDescriptor.Json(), SagaStoreDescriptor.Json("reminders"), batchSize: 3);

        Assert.Equal(10, moved);
        Assert.Equal(10, Table(host).Count(typeof(ReminderSaga), "reminders"));
        Assert.Equal(0, counter.FullListings);
        Assert.Equal(10, counter.IdsRead);   // re-reading the remaining ids per batch would read 10 + 7 + 4 + 1
        Assert.Equal(4, counter.PageQueries); // 3 + 3 + 3 + 1 — a short page ends the run
    }

    [Fact]
    public async Task Bulk_migration_skips_a_saga_present_in_both_stores_without_rereading_it()
    {
        var counter = new ListingCounter();
        await using var host = await StartAsync(s => s.For<ReminderSaga>().UseJsonStore("reminders"), new FakeTimeProvider(DateTimeOffset.UtcNow), counter);
        var ids = Enumerable.Range(0, 4).Select(_ => Guid.NewGuid()).ToArray();
        foreach (var id in ids)
            await SeedAsync(host, SagaStoreDescriptor.Json(), new ReminderSaga { Id = id }, id);
        await SeedAsync(host, SagaStoreDescriptor.Json("reminders"), new ReminderSaga { Id = ids[0] }, ids[0]); // leftover of a lazy move

        counter.Reset();
        var moved = await host.Get<ISagaMigrator>().MigrateAsync<ReminderSaga>(SagaStoreDescriptor.Json(), SagaStoreDescriptor.Json("reminders"), batchSize: 2);

        Assert.Equal(3, moved);
        Assert.Equal(1, Table(host).Count(typeof(ReminderSaga))); // the duplicate stays for an operator
        Assert.Equal(4, counter.IdsRead);
        Assert.Equal(1, await host.Get<ISagaMigrator>().CountAsync(typeof(ReminderSaga), SagaStoreDescriptor.Json()));
    }

    [Fact]
    public async Task One_unreadable_saga_does_not_keep_the_rest_of_its_batch_from_moving()
    {
        var unreadable = new UnreadableSagaStoreFactory.Ids();
        await using var host = await CqrsTestHost.StartAsync(
            o => o.Identities.Namespace("Hobbyo.Messenger.Cqrs.Tests.Renames", "tabs"),
            cqrs: o => o.SagaStorage.UseJsonStore().For<ReminderSaga>().UseJsonStore("reminders"),
            services: s =>
            {
                s.AddSingleton(unreadable);
                s.AddSingleton<InMemorySagaStoreFactory>();
                s.AddSingleton<ISagaStoreFactory, UnreadableSagaStoreFactory>();
            });
        var ids = Enumerable.Range(0, 5).Select(_ => Guid.NewGuid()).Order().ToArray();
        foreach (var id in ids)
            await SeedAsync(host, SagaStoreDescriptor.Json(), new ReminderSaga { Id = id }, id);
        unreadable.Add(ids[1].ToString());

        var moved = await host.Get<ISagaMigrator>().MigrateAsync<ReminderSaga>(SagaStoreDescriptor.Json(), SagaStoreDescriptor.Json("reminders"), batchSize: 3);

        Assert.Equal(4, moved);
        Assert.Equal(4, Table(host).Count(typeof(ReminderSaga), "reminders"));
        Assert.Equal(1, Table(host).Count(typeof(ReminderSaga))); // the unreadable one stays for an operator
    }

    [Fact]
    public async Task Sweep_idles_on_single_id_probes_once_the_migration_is_complete()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var counter = new ListingCounter();
        var logs = new CapturingLoggerProvider();
        var messengerOptions = new MessengerOptions();
        var identities = new SagaIdentities(messengerOptions, new MessengerIdentities(messengerOptions));
        var table = new InMemorySagaStateTable(identities);
        var old = new InMemorySagaStore(table, new SagaStateCodec(new SystemTextJsonSagaSerializer()), SagaStoreDescriptor.DefaultJsonTable, identities);
        for (var i = 0; i < 5; i++)
        {
            var id = Guid.NewGuid();
            await old.InsertAsync(new ReminderSaga { Id = id }, id.ToString(), 1, default);
        }

        await using var host = await StartAsync(s => s.For<ReminderSaga>().UseJsonStore("reminders").MigrateFrom(from => from.JsonStore()), time, counter,
            s =>
            {
                s.AddSingleton(table);
                s.AddSingleton<ILoggerProvider>(logs);
                s.AddSagaMigrationSweep<ReminderSaga>(batchSize: 2, interval: TimeSpan.FromMinutes(1));
            });

        await WaitUntilAsync(() => Table(host).Count(typeof(ReminderSaga), "reminders") == 5 && Completions(logs) == 1);

        counter.Reset();
        for (var pass = 1; pass <= 3; pass++)
        {
            time.Advance(TimeSpan.FromMinutes(1));
            await WaitUntilAsync(() => counter.PageQueries >= 2 * pass); // a migration page + a pending probe per pass
        }

        Assert.Equal(0, counter.FullListings); // no full count of the old store per pass
        Assert.Equal(0, counter.IdsRead);
        Assert.Equal(1, Completions(logs));    // logged once, not every interval

        static int Completions(CapturingLoggerProvider logs) =>
            logs.Entries.Count(e => e.Category == typeof(SagaMigrationSweep).FullName && e.Message.Contains("complete", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Sweep_migrates_a_renamed_saga_without_MigrateFrom()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var counter = new ListingCounter();
        await using var host = await StartAsync(s => s.For<TabSaga>().UseJsonStore(), time, counter,
            s => s.AddSagaMigrationSweep<TabSaga>(batchSize: 2), renamedTab: true);
        var oldStore = SagaStoreDescriptor.Json() with { SagaName = Old };
        foreach (var id in Enumerable.Range(0, 5).Select(_ => Guid.NewGuid()))
            await SeedAsync(host, oldStore, new TabSaga { Id = id }, id);

        // seeded after start: the first pass may be over already — a later one picks them up
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (Table(host).Count(typeof(TabSaga), sagaName: "tabs.tab-saga") < 5 && DateTime.UtcNow < deadline)
        {
            time.Advance(TimeSpan.FromMinutes(1));
            await Task.Delay(10);
        }

        Assert.Equal(5, Table(host).Count(typeof(TabSaga), sagaName: "tabs.tab-saga"));
        Assert.Equal(0, Table(host).Count(typeof(TabSaga), sagaName: Old));
    }
}
