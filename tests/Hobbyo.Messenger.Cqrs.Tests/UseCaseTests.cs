using Hobbyo.Messenger.Cqrs.Entities;

namespace Hobbyo.Messenger.Cqrs.Tests;

public record OrganizeEvent(Guid EventId, Guid OrganizerId, string Title, bool JoinTwice = false);

/// <summary>Use case: creates an event, joins the organizer on <c>EventCreated</c>, records the participant on <c>ParticipantJoined</c>.</summary>
public sealed class OrganizeEventUseCase(Journal journal) : UseCase<OrganizeEvent, int>
{
    private readonly List<Guid> _joined = [];
    private OrganizeEvent _input = null!;

    public override async Task<int> ExecuteAsync(OrganizeEvent input, IMessageContext context, CancellationToken cancellationToken)
    {
        _input = input;
        await context.InvokeAsync(new CreateEvent(input.EventId, input.Title), cancellationToken);

        // On(EventCreated) and On(ParticipantJoined) already ran inline — the instance state is visible right after the step.
        journal.Received.Enqueue($"after-create:{_joined.Count}");

        if (input.JoinTwice)
            await context.InvokeAsync(new JoinEvent(input.EventId, input.OrganizerId), cancellationToken);

        return _joined.Count;
    }

    public async Task On(EventCreated e, IMessageContext context, CancellationToken cancellationToken)
    {
        journal.Received.Enqueue($"listener:created@{context.Execution.Id}");
        await context.InvokeAsync(new JoinEvent(e.EventId, _input.OrganizerId), cancellationToken);
    }

    public void On(ParticipantJoined e) => _joined.Add(e.UserId);
}

[Handler]
public static class EventProjection
{
    [InTransaction]
    public static void Handle(EventCreated e, Journal journal, IMessageContext context) =>
        journal.Received.Enqueue($"in-transaction:created@{context.Execution.Id}");
}

public record Escalate(Guid Id) : ICommand;
public record EscalationFollowUp(Guid Id) : ICommand;

[Handler]
public static class EscalationHandlers
{
    public static EscalationFollowUp Handle(Escalate command) => new(command.Id);

    public static void Handle(EscalationFollowUp command, Journal journal) => journal.Received.Enqueue(command);
}

public record BadInput;

[NotHandler] // only for the validation test (added explicitly)
public sealed class BadUseCase : UseCase<BadInput>
{
    public override Task ExecuteAsync(BadInput input, IMessageContext context, CancellationToken cancellationToken) => Task.CompletedTask;

    public void OnCreated(EventCreated e) { }
}

public record Recalculate(Guid Id) : ICommand;

[NotHandler]
public static class InTransactionCommandHandler
{
    [InTransaction]
    public static void Handle(Recalculate command) { }
}

public class UseCaseTests
{
    [Fact]
    public async Task Listener_reacts_inline_to_events_from_steps_and_shares_instance_state()
    {
        await using var host = await CqrsTestHost.StartAsync();
        var id = Guid.NewGuid();
        var organizer = Guid.NewGuid();
        var joined = 0;

        await host.TrackAsync(async bus => joined = await bus.InvokeAsync<int>(new OrganizeEvent(id, organizer, "Board games")));

        Assert.Equal(1, joined);
        Assert.Equal([organizer], host.Get<EventRepository>().Items[Id<Event>.From(id)].Participants);

        var journal = host.Get<Journal>().Received.ToArray();
        Assert.StartsWith("listener:created@", (string)journal[0]);
        Assert.Equal("after-create:1", journal[1]);
        // async subscribers received the events only after the use case completed
        Assert.Equal([new EventCreated(id, "Board games"), new ParticipantJoined(id, organizer)], journal.Skip(2).OrderBy(e => e is ParticipantJoined));
    }

    [Fact]
    public async Task Failure_in_any_step_discards_everything_published()
    {
        await using var host = await CqrsTestHost.StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.TrackAsync(bus => bus.InvokeAsync<int>(new OrganizeEvent(Guid.NewGuid(), Guid.NewGuid(), "x", JoinTwice: true))));
        await host.Tracker.WaitForIdleAsync();

        Assert.Empty(host.Tracker.Dispatched);
        Assert.DoesNotContain(host.Get<Journal>().Received, e => e is EventCreated or ParticipantJoined);
    }

    [Fact]
    public async Task InTransaction_handler_runs_inline_in_the_same_execution_before_async_subscribers()
    {
        await using var host = await CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(EventProjection)));
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync<int>(new OrganizeEvent(id, Guid.NewGuid(), "Board games")));

        var journal = host.Get<Journal>().Received.ToArray();
        // [InTransaction] (read model) runs before the use case listener (orchestration)
        var inTransaction = (string)journal[0];
        var listener = (string)journal[1];
        Assert.StartsWith("listener:created@", listener);
        Assert.StartsWith("in-transaction:created@", inTransaction);
        Assert.Equal(listener.Split('@')[1], inTransaction.Split('@')[1]);
        Assert.Single(host.Tracker.ProcessedMessages<EventCreated>()); // only the async subscriber, not the [InTransaction] handler
    }

    [Fact]
    public async Task InTransaction_handler_is_not_invoked_for_events_outside_use_case_too()
    {
        await using var host = await CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(EventProjection)));

        await host.TrackAsync(bus => bus.InvokeAsync(new CreateEvent(Guid.NewGuid(), "Without use case")));

        Assert.Contains(host.Get<Journal>().Received, e => e is string s && s.StartsWith("in-transaction:created@"));
        Assert.DoesNotContain(host.Get<Journal>().Received, e => e is string s && s.StartsWith("listener:"));
    }

    [Fact]
    public async Task Command_returned_from_handler_is_sent()
    {
        await using var host = await CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(EscalationHandlers)));
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new Escalate(id)));

        var envelope = Assert.Single(tracker.Dispatched);
        Assert.Equal(DeliveryMode.Send, envelope.Mode);
        Assert.Equal([new EscalationFollowUp(id)], tracker.ProcessedMessages<EscalationFollowUp>());
    }

    [Fact]
    public async Task Misnamed_use_case_listener_fails()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(BadUseCase))));

        Assert.Contains(ex.Errors, e => e.StartsWith(CqrsDiagnosticCodes.SuspiciousUseCaseMethod) && e.Contains("OnCreated"));
    }

    [Fact]
    public async Task InTransaction_on_command_handler_fails()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            CqrsTestHost.StartAsync(o => o.Discovery.AddHandler(typeof(InTransactionCommandHandler))));

        Assert.StartsWith(CqrsDiagnosticCodes.InvalidInTransaction, Assert.Single(ex.Errors));
    }
}
