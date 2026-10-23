using System.Collections.Concurrent;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Hobbyo.Messenger.Cqrs.Tests;

// --- recorded order ---

public record SequenceStarted(Guid SequenceId) : IEvent;
public record SequenceFirst(Guid SequenceId) : IEvent;
public record SequenceSecond(Guid SequenceId) : ICommand;
public record SequenceThird(Guid SequenceId) : IEvent;

public sealed class SequenceSaga : Saga
{
    public Guid Id { get; set; }

    public static SequenceSaga Start(SequenceStarted e)
    {
        var saga = new SequenceSaga { Id = e.SequenceId };
        saga.Publish(new SequenceFirst(e.SequenceId));
        saga.Send(new SequenceSecond(e.SequenceId));
        saga.Publish(new SequenceThird(e.SequenceId));
        saga.MarkCompleted(); // completed right away — the recorded messages are still sent
        return saga;
    }
}

[Handler]
public static class SequenceHandler
{
    public static void Handle(SequenceSecond command) { }
}

// --- saga-scoped schedule keys ---

public record ReminderStarted(Guid ReminderId) : IEvent;
public record Remind(Guid ReminderId) : IEvent;
public record StopReminding(Guid ReminderId) : IEvent;
public record FinishReminder(Guid ReminderId) : IEvent;
public record ReminderFinished(Guid ReminderId) : IEvent;

public sealed class ReminderSaga : Saga
{
    public const string Key = "remind"; // the same key in every instance — scoped by the runtime

    public Guid Id { get; set; }

    public int Reminded { get; set; }

    public static ReminderSaga Start(ReminderStarted e)
    {
        var saga = new ReminderSaga { Id = e.ReminderId };
        saga.Schedule(new Remind(e.ReminderId), TimeSpan.FromMinutes(1), Key);
        return saga;
    }

    public void Handle(Remind e) => Reminded++;

    public void Handle(StopReminding e) => CancelSchedule(Key);

    public void Handle(FinishReminder e)
    {
        Publish(new ReminderFinished(Id));
        MarkCompleted();
    }
}

// --- fan-out / fan-in: wait for N replies ---

public record BatchStarted(Guid BatchId, int Items) : IEvent;
public record ProcessItem(Guid BatchId, Guid ItemId) : ICommand;
public record ItemProcessed(Guid BatchId, Guid ItemId) : IEvent;
public record BatchCompleted(Guid BatchId) : IEvent;

public sealed class BatchSaga : Saga
{
    public Guid Id { get; set; }

    public HashSet<Guid> Pending { get; set; } = [];

    public static BatchSaga Start(BatchStarted e)
    {
        var saga = new BatchSaga { Id = e.BatchId };
        for (var i = 0; i < e.Items; i++)
        {
            var item = Guid.NewGuid();
            saga.Pending.Add(item);
            saga.Send(new ProcessItem(e.BatchId, item));
        }

        return saga;
    }

    public void Handle(ItemProcessed e)
    {
        Pending.Remove(e.ItemId);
        if (Pending.Count > 0) return;

        Publish(new BatchCompleted(Id));
        MarkCompleted();
    }
}

[Handler]
public static class BatchWorker
{
    public static ItemProcessed Handle(ProcessItem command) => new(command.BatchId, command.ItemId);
}

/// <summary>Subscribers for the events the test sagas publish (an event without subscribers is never dispatched).</summary>
[Handler]
public static class SagaRecordingSubscribers
{
    public static void Handle(SequenceFirst e) { }

    public static void Handle(SequenceThird e) { }

    public static void Handle(ReminderFinished e) { }

    public static void Handle(BatchCompleted e) { }
}

public static class SagaRecordingTestDomain
{
    /// <summary>These sagas are discovered in every <see cref="CqrsTestHost"/> — their stores must always be registered.</summary>
    public static void Register(IServiceCollection services)
    {
        Add<SequenceSaga>(services);
        Add<ReminderSaga>(services);
        Add<BatchSaga>(services);
    }

    private static void Add<TSaga>(IServiceCollection services) where TSaga : Saga
    {
        services.AddSingleton<InMemorySagas<TSaga>>();
        services.AddSingleton<IEntityLoader<TSaga, Guid>>(sp => sp.GetRequiredService<InMemorySagas<TSaga>>());
        services.AddSingleton<IEntityStore<TSaga>>(sp => sp.GetRequiredService<InMemorySagas<TSaga>>());
    }
}

public class SagaRecordingTests
{
    private static Task<CqrsTestHost> StartAsync(FakeTimeProvider? time = null) =>
        CqrsTestHost.StartAsync(
            o =>
            {
                o.Discovery.AddHandler(typeof(SequenceHandler)).AddHandler(typeof(BatchWorker)).AddHandler(typeof(SagaRecordingSubscribers));
                // the in-memory store hands out shared instances — process saga messages one at a time
                o.Local.AssignQueue(h => h.HandlerType == typeof(BatchSaga) ? "sagas" : null);
                o.Local.Queue("sagas", q => q.MaxParallelism = 1);
            },
            services: s => s.AddSingleton<TimeProvider>(time ?? new FakeTimeProvider(DateTimeOffset.UtcNow)));

    private static ConcurrentDictionary<Guid, TSaga> Sagas<TSaga>(CqrsTestHost host) where TSaga : Saga =>
        host.Get<InMemorySagas<TSaga>>().Items;

    [Fact]
    public void Saga_is_a_plain_state_machine_that_records_its_messages()
    {
        var id = Guid.NewGuid();

        var saga = OrderSaga.Start(new OrderStarted(id, 2));

        var send = Assert.IsType<SagaOutgoingMessage.SendMessage>(Assert.Single(saga.PendingOutgoing));
        Assert.Equal(new ReserveItems(id, 2), send.Message);
        Assert.Single(saga.DequeueOutgoing());
        Assert.Empty(saga.PendingOutgoing);
    }

    [Fact]
    public async Task Recorded_messages_are_sent_in_recorded_order_even_when_the_saga_completes()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new SequenceStarted(id)).AsTask());

        var order = tracker.Dispatched.Select(e => e.Message).Where(m => m is SequenceFirst or SequenceSecond or SequenceThird).ToArray();
        Assert.Equal([new SequenceFirst(id), new SequenceSecond(id), new SequenceThird(id)], order);
        Assert.Empty(Sagas<SequenceSaga>(host)); // completed in Start → not stored
    }

    [Fact]
    public async Task Schedule_keys_are_scoped_to_the_saga_instance()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(time);
        Guid stopped = Guid.NewGuid(), running = Guid.NewGuid();
        await host.TrackAsync(async bus =>
        {
            await bus.PublishAsync(new ReminderStarted(stopped));
            await bus.PublishAsync(new ReminderStarted(running));
        });

        await host.TrackAsync(bus => bus.PublishAsync(new StopReminding(stopped)).AsTask()); // same key "remind", other instance
        host.Tracker.Reset();
        time.Advance(TimeSpan.FromMinutes(2));
        await host.Tracker.WaitForIdleAsync();

        Assert.Equal(0, Sagas<ReminderSaga>(host)[stopped].Reminded);
        Assert.Equal(1, Sagas<ReminderSaga>(host)[running].Reminded);
    }

    [Fact]
    public async Task Completed_saga_still_sends_the_messages_of_its_last_step()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();
        await host.TrackAsync(bus => bus.PublishAsync(new ReminderStarted(id)).AsTask());

        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new FinishReminder(id)).AsTask());

        Assert.Empty(Sagas<ReminderSaga>(host));
        Assert.Contains(new ReminderFinished(id), tracker.DispatchedMessages<ReminderFinished>());
    }

    [Fact]
    public async Task Saga_sends_five_commands_and_continues_after_all_five_replies()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new BatchStarted(id, 5)).AsTask());

        Assert.Equal(5, tracker.ProcessedMessages<ProcessItem>().Count());
        Assert.Equal(5, tracker.ProcessedMessages<ItemProcessed>().Count());
        Assert.Equal([new BatchCompleted(id)], tracker.DispatchedMessages<BatchCompleted>());
        Assert.Empty(Sagas<BatchSaga>(host));
    }

    public record WrongStarted(Guid WrongId) : IEvent;
    public record WrongStep(Guid WrongId) : IEvent;

    /// <summary>Not a subclass of <see cref="Saga"/> — it gets into the model only via <c>CqrsOptions.Sagas</c> in the test.</summary>
    public sealed class WrongSaga
    {
        public Guid Id { get; set; }

        public static (WrongSaga, ReserveItems) Start(WrongStarted e) => (new WrongSaga(), new ReserveItems(e.WrongId, 1));

        public ReserveItems Handle(WrongStep e) => new(e.WrongId, 1);
    }

    [Fact]
    public async Task Saga_methods_returning_messages_fail_at_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            CqrsTestHost.StartAsync(cqrs: o => o.Sagas(t => t == typeof(WrongSaga))));

        var errors = ex.Errors.Where(e => e.Contains(nameof(WrongSaga), StringComparison.Ordinal)).ToArray();
        Assert.Equal(2, errors.Length);
        Assert.All(errors, e => Assert.StartsWith(SagaDiagnosticCodes.ReturnType, e));
        Assert.Contains(errors, e => e.Contains("must return the new saga"));
        Assert.Contains(errors, e => e.Contains("must return void, Task or ValueTask"));
    }
}
