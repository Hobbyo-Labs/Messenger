using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Identities;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Hobbyo.Messenger.Cqrs.Tests;

/// <summary>A saga written like an aggregate: private setters, private constructor, a get-only collection.</summary>
public sealed class ShapeSaga : Saga
{
    private ShapeSaga() { }

    public ShapeSaga(Guid id, string name)
    {
        Id = id;
        Name = name;
    }

    public Guid Id { get; private set; }

    public string Name { get; private set; } = "";

    public HashSet<int> Seen { get; } = [];

    public int Computed => Seen.Count; // get-only, not a collection → not stored

    public void See(int value) => Seen.Add(value);

    public void Finish()
    {
        Send(new ReserveItems(Id, 1));
        MarkCompleted();
    }
}

public class SagaStoreTests
{
    private static Task<CqrsTestHost> StartAsync(Action<SagaStoreOptions> storage, FakeTimeProvider? time = null, int sagaParallelism = 1,
        Action<IServiceCollection>? services = null) =>
        CqrsTestHost.StartAsync(
            o =>
            {
                o.Discovery.AddHandler(typeof(BatchWorker)).AddHandler(typeof(SagaRecordingSubscribers));
                o.Local.AssignQueue(h => h.HandlerType == typeof(BatchSaga) ? "sagas" : null);
                o.Local.Queue("sagas", q => q.MaxParallelism = sagaParallelism);
            },
            cqrs: o => storage(o.SagaStorage.UseJsonStore()), // CqrsTestHost defaults to the entity store; these tests use the library default
            services: s =>
            {
                s.AddSingleton<TimeProvider>(time ?? new FakeTimeProvider(DateTimeOffset.UtcNow));
                services?.Invoke(s);
            });

    private static InMemorySagaStateTable Table(CqrsTestHost host) => host.Get<InMemorySagaStateTable>();

    private static Task<SagaEnvelope?> LoadAsync<TSaga>(CqrsTestHost host, SagaStoreDescriptor store, Guid id) where TSaga : Saga =>
        host.InScopeAsync(sp => sp.GetRequiredService<SagaStoreProvider>().Create(sp, store).LoadAsync(typeof(TSaga), id.ToString(), default).AsTask());

    private static Task SeedAsync<TSaga>(CqrsTestHost host, SagaStoreDescriptor store, TSaga saga, Guid id, long version = 1) where TSaga : Saga =>
        host.InScopeAsync(sp => sp.GetRequiredService<SagaStoreProvider>().Create(sp, store).InsertAsync(saga, id.ToString(), version, default).AsTask());

    [Fact]
    public void Serializer_round_trips_aggregate_style_sagas_without_runtime_state()
    {
        var serializer = new SystemTextJsonSagaSerializer();
        var saga = new ShapeSaga(Guid.NewGuid(), "shape");
        saga.See(1);
        saga.See(2);
        saga.Finish(); // records a message and completes — neither may be stored

        var json = serializer.Serialize(saga);
        var restored = (ShapeSaga)serializer.Deserialize(typeof(ShapeSaga), json);

        Assert.Equal(saga.Id, restored.Id);
        Assert.Equal("shape", restored.Name);
        Assert.Equal([1, 2], restored.Seen.Order());
        Assert.False(restored.IsCompleted);
        Assert.Empty(restored.PendingOutgoing);
        Assert.DoesNotContain("Computed", json);
        Assert.DoesNotContain("Pending", json);
    }

    [Fact]
    public async Task Json_store_is_the_default_and_keeps_versions()
    {
        Assert.Equal(SagaStoreDescriptor.Json(), new SagaStoreOptions().Default);

        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(_ => { }, time);
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.PublishAsync(new ReminderStarted(id)).AsTask());
        Assert.Equal(1, Table(host).Count(typeof(ReminderSaga)));

        host.Tracker.Reset();
        time.Advance(TimeSpan.FromMinutes(2)); // the scheduled Remind arrives
        await host.Tracker.WaitForIdleAsync();

        var stored = await LoadAsync<ReminderSaga>(host, SagaStoreDescriptor.Json(), id);
        Assert.Equal(1, ((ReminderSaga)stored!.Saga).Reminded);
        Assert.Equal(2, stored.Version);

        await host.TrackAsync(bus => bus.PublishAsync(new FinishReminder(id)).AsTask());
        Assert.Equal(0, Table(host).Count(typeof(ReminderSaga)));
    }

    [Fact]
    public async Task Custom_json_table_per_saga_type()
    {
        await using var host = await StartAsync(s => s.For<ReminderSaga>().UseJsonStore("reminders"));

        await host.TrackAsync(bus => bus.PublishAsync(new ReminderStarted(Guid.NewGuid())).AsTask());

        Assert.Equal(1, Table(host).Count(typeof(ReminderSaga), "reminders"));
        Assert.Equal(0, Table(host).Count(typeof(ReminderSaga)));
    }

    [Fact]
    public async Task Concurrent_update_of_the_same_version_fails()
    {
        await using var host = await StartAsync(_ => { });
        var id = Guid.NewGuid();
        await SeedAsync(host, SagaStoreDescriptor.Json(), new ShapeSaga(id, "x"), id);

        await using var first = host.Services.CreateAsyncScope();
        await using var second = host.Services.CreateAsyncScope();
        var persistence = host.Get<SagaPersistence>();
        var a = (ShapeSaga)(await persistence.LoadAsync(first.ServiceProvider, typeof(ShapeSaga), typeof(Guid), id, default))!;
        var b = (ShapeSaga)(await persistence.LoadAsync(second.ServiceProvider, typeof(ShapeSaga), typeof(Guid), id, default))!;
        a.See(1);
        b.See(2);

        await persistence.UpdateAsync(first.ServiceProvider, a, default);
        var ex = await Assert.ThrowsAsync<SagaConcurrencyException>(() => persistence.UpdateAsync(second.ServiceProvider, b, default).AsTask());

        Assert.Equal(id.ToString(), ex.SagaId);
        var stored = (ShapeSaga)(await LoadAsync<ShapeSaga>(host, SagaStoreDescriptor.Json(), id))!.Saga;
        Assert.Equal([1], stored.Seen);
    }

    [Fact]
    public async Task Fan_in_with_parallel_replies_loses_no_update()
    {
        // every reply reloads the saga in its own scope; a conflicting write fails and is retried by the default error rule.
        // Real time: after the immediate retries the rule backs off (20/100/500 ms), which a FakeTimeProvider would never fire.
        await using var host = await StartAsync(_ => { }, sagaParallelism: 8, services: s => s.AddSingleton(TimeProvider.System));
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new BatchStarted(id, 20)).AsTask());

        Assert.Equal([new BatchCompleted(id)], tracker.DispatchedMessages<BatchCompleted>());
        Assert.Equal(0, Table(host).Count(typeof(BatchSaga)));
        Assert.Empty(tracker.DeadLettered);
    }

    [Fact]
    public async Task Lazy_migration_moves_a_saga_on_its_next_message()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(s => s.For<ReminderSaga>().UseJsonStore("reminders").MigrateFrom(from => from.JsonStore()), time);
        var id = Guid.NewGuid();
        await SeedAsync(host, SagaStoreDescriptor.Json(), new ReminderSaga { Id = id, Reminded = 3 }, id, version: 7);

        await host.TrackAsync(bus => bus.PublishAsync(new Remind(id)).AsTask());

        Assert.Equal(0, Table(host).Count(typeof(ReminderSaga)));
        var moved = await LoadAsync<ReminderSaga>(host, SagaStoreDescriptor.Json("reminders"), id);
        Assert.Equal(4, ((ReminderSaga)moved!.Saga).Reminded);
        Assert.Equal(8, moved.Version); // version carried over and incremented by the update
    }

    [Fact]
    public async Task Bulk_migration_moves_all_sagas_in_batches()
    {
        await using var host = await StartAsync(s => s.For<ReminderSaga>().UseJsonStore("reminders"));
        var ids = Enumerable.Range(0, 5).Select(_ => Guid.NewGuid()).ToArray();
        foreach (var id in ids)
            await SeedAsync(host, SagaStoreDescriptor.Json(), new ReminderSaga { Id = id, Reminded = 1 }, id, version: 3);

        var moved = await host.Get<ISagaMigrator>().MigrateAsync<ReminderSaga>(SagaStoreDescriptor.Json(), SagaStoreDescriptor.Json("reminders"), batchSize: 2);

        Assert.Equal(5, moved);
        Assert.Equal(0, Table(host).Count(typeof(ReminderSaga)));
        Assert.Equal(5, Table(host).Count(typeof(ReminderSaga), "reminders"));
        Assert.Equal(3, (await LoadAsync<ReminderSaga>(host, SagaStoreDescriptor.Json("reminders"), ids[0]))!.Version);
    }

    [Fact]
    public async Task Migration_sweep_moves_idle_sagas_in_the_background()
    {
        // idle sagas already in the old store when the application starts — no message will ever touch them
        var messengerOptions = new MessengerOptions();
        var identities = new SagaIdentities(messengerOptions, new MessengerIdentities(messengerOptions));
        var table = new InMemorySagaStateTable(identities);
        var old = new InMemorySagaStore(table, new SagaStateCodec(new SystemTextJsonSagaSerializer()), SagaStoreDescriptor.DefaultJsonTable, identities);
        for (var i = 0; i < 5; i++)
        {
            var id = Guid.NewGuid();
            await old.InsertAsync(new ReminderSaga { Id = id }, id.ToString(), 1, default);
        }

        await using var host = await StartAsync(
            s => s.For<ReminderSaga>().UseJsonStore("reminders").MigrateFrom(from => from.JsonStore()),
            services: s =>
            {
                s.AddSingleton(table);
                s.AddSagaMigrationSweep<ReminderSaga>(batchSize: 2);
            });

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (table.Count(typeof(ReminderSaga)) > 0 && DateTime.UtcNow < deadline)
            await Task.Delay(20);

        Assert.Equal(0, table.Count(typeof(ReminderSaga)));
        Assert.Equal(5, table.Count(typeof(ReminderSaga), "reminders"));
    }
}
