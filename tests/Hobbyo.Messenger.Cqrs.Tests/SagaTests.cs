using System.Collections.Concurrent;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Hobbyo.Messenger.Cqrs.Tests;

public record OrderStarted(Guid OrderId, int Quantity) : IEvent;
public record ReserveItems(Guid OrderId, int Quantity) : ICommand;
public record ItemsReserved(Guid OrderId) : IEvent;
public record PaymentReceived([property: SagaId] Guid Reference) : IEvent;
public record OrderTimedOut(Guid OrderId) : IEvent;
public record PaymentReminder(Guid OrderId) : IEvent;

public sealed class OrderSaga : Saga
{
    public const string TimeoutKey = "timeout";

    public Guid Id { get; set; }

    public int Quantity { get; set; }

    public bool Reserved { get; set; }

    public bool TimedOut { get; set; }

    public static OrderSaga Start(OrderStarted e)
    {
        var saga = new OrderSaga { Id = e.OrderId, Quantity = e.Quantity };
        saga.Send(new ReserveItems(e.OrderId, e.Quantity));
        return saga;
    }

    public void Handle(ItemsReserved e)
    {
        Reserved = true;
        Schedule(new OrderTimedOut(Id), TimeSpan.FromMinutes(1), TimeoutKey);
    }

    public void Handle(PaymentReceived e)
    {
        CancelSchedule(TimeoutKey);
        MarkCompleted();
    }

    public void Handle(OrderTimedOut e)
    {
        TimedOut = true;
        MarkCompleted();
    }

    public void Handle(PaymentReminder e) { }

    public static void NotFound(OrderTimedOut e, SagaJournal journal) => journal.NotFound.Enqueue(e);
}

[Handler]
public static class ReserveItemsHandler
{
    public static ItemsReserved Handle(ReserveItems command, SagaJournal journal)
    {
        journal.Reservations.Enqueue(command);
        return new ItemsReserved(command.OrderId);
    }
}

public sealed class SagaJournal
{
    public ConcurrentQueue<ReserveItems> Reservations { get; } = new();

    public ConcurrentQueue<object> NotFound { get; } = new();
}

public sealed class OrderSagaRepository : IEntityLoader<OrderSaga, Guid>, IEntityStore<OrderSaga>
{
    public ConcurrentDictionary<Guid, OrderSaga> Items { get; } = new();

    public ConcurrentQueue<OrderSaga> Removed { get; } = new();

    public int Updates;

    public ValueTask<OrderSaga?> FindAsync(Guid id, CancellationToken cancellationToken) => ValueTask.FromResult(Items.GetValueOrDefault(id));

    public ValueTask AddAsync(OrderSaga entity, CancellationToken cancellationToken)
    {
        Items[entity.Id] = entity;
        return ValueTask.CompletedTask;
    }

    public ValueTask UpdateAsync(OrderSaga entity, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref Updates);
        return ValueTask.CompletedTask;
    }

    public ValueTask RemoveAsync(OrderSaga entity, CancellationToken cancellationToken)
    {
        Items.TryRemove(entity.Id, out _);
        Removed.Enqueue(entity);
        return ValueTask.CompletedTask;
    }
}

public static class SagaTestDomain
{
    /// <summary>Test sagas are discovered in every <see cref="CqrsTestHost"/> — their store must always be registered.</summary>
    public static void Register(IServiceCollection services)
    {
        services.AddSingleton<SagaJournal>();
        services.AddSingleton<OrderSagaRepository>();
        services.AddSingleton<IEntityLoader<OrderSaga, Guid>>(sp => sp.GetRequiredService<OrderSagaRepository>());
        services.AddSingleton<IEntityStore<OrderSaga>>(sp => sp.GetRequiredService<OrderSagaRepository>());
    }
}

public class SagaTests
{
    private static Task<CqrsTestHost> StartAsync(FakeTimeProvider? time = null) =>
        CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(ReserveItemsHandler)), services: s => s.AddSingleton<TimeProvider>(time ?? new FakeTimeProvider(DateTimeOffset.UtcNow)));

    private static async Task<OrderSaga> StartOrderAsync(CqrsTestHost host, Guid id)
    {
        await host.TrackAsync(bus => bus.PublishAsync(new OrderStarted(id, 3)).AsTask());
        return host.Get<OrderSagaRepository>().Items[id];
    }

    [Fact]
    public async Task Start_stores_saga_and_sends_the_recorded_command()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        var saga = await StartOrderAsync(host, id);

        Assert.Equal(3, saga.Quantity);
        Assert.Equal([new ReserveItems(id, 3)], host.Get<SagaJournal>().Reservations);
        Assert.True(saga.Reserved); // ItemsReserved found the saga by OrderId ({NameWithoutSaga}Id)
        Assert.Equal(1, host.Get<OrderSagaRepository>().Updates);
        // the saga-local key is scoped to the saga instance
        Assert.Contains(host.Tracker.Scheduled, e => e.ScheduleKey == host.Get<SagaIdentities>().ScheduleKey<OrderSaga>(id, OrderSaga.TimeoutKey));
    }

    [Fact]
    public async Task Completed_saga_is_removed_and_its_timeout_cancelled()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(time);
        var id = Guid.NewGuid();
        await StartOrderAsync(host, id);

        await host.TrackAsync(bus => bus.PublishAsync(new PaymentReceived(id)).AsTask()); // correlation via [SagaId]
        time.Advance(TimeSpan.FromMinutes(2));
        await host.Tracker.WaitForIdleAsync();

        var repository = host.Get<OrderSagaRepository>();
        Assert.Empty(repository.Items);
        Assert.False(Assert.Single(repository.Removed).TimedOut);
        Assert.Empty(host.Tracker.ProcessedMessages<OrderTimedOut>());
        Assert.Empty(host.Get<SagaJournal>().NotFound);
    }

    [Fact]
    public async Task Scheduled_timeout_reaches_the_saga()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(time);
        var id = Guid.NewGuid();
        var saga = await StartOrderAsync(host, id);

        host.Tracker.Reset();
        time.Advance(TimeSpan.FromMinutes(2));
        await host.Tracker.WaitForIdleAsync();

        Assert.True(saga.TimedOut);
        Assert.Empty(host.Get<OrderSagaRepository>().Items);
        Assert.Single(host.Tracker.ProcessedMessages<OrderTimedOut>());
    }

    [Fact]
    public async Task Message_for_missing_saga_calls_NotFound_or_is_ignored()
    {
        await using var host = await StartAsync();
        var missing = new OrderTimedOut(Guid.NewGuid());

        var tracker = await host.TrackAsync(async bus =>
        {
            await bus.PublishAsync(missing);
            await bus.PublishAsync(new PaymentReminder(Guid.NewGuid()));
        });

        Assert.Equal([missing], host.Get<SagaJournal>().NotFound);
        Assert.Empty(tracker.DeadLettered);
        Assert.Single(tracker.ProcessedMessages<PaymentReminder>());
    }

    public record Orphaned(string Name) : IEvent;

    /// <summary>Not a subclass of <see cref="Saga"/> — it gets into the model only via <c>CqrsOptions.Sagas</c> in the test.</summary>
    public sealed class BrokenSaga
    {
        public Guid Id { get; set; }

        public BrokenSaga Start(OrderStarted e) => this;

        public void Handle(Orphaned e) { }
    }

    [Fact]
    public async Task Invalid_saga_fails_at_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            // without the saga stack fallback a handler with no correlation member is an error
            CqrsTestHost.StartAsync(cqrs: o =>
            {
                o.Sagas(t => t == typeof(BrokenSaga));
                o.SagaStackCorrelation = false;
            }));

        // other test sagas rely on the (now disabled) saga stack too — look only at BrokenSaga's errors
        var errors = ex.Errors.Where(e => e.Contains(nameof(BrokenSaga), StringComparison.Ordinal)).ToArray();
        Assert.Equal(2, errors.Length);
        Assert.Contains(errors, e => e.StartsWith(SagaDiagnosticCodes.SagaMethod, StringComparison.Ordinal) && e.Contains("must be static"));
        Assert.Contains(errors, e => e.StartsWith(SagaDiagnosticCodes.MissingCorrelation, StringComparison.Ordinal) && e.Contains("Orphaned"));
    }
}
