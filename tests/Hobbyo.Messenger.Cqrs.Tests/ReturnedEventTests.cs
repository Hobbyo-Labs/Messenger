using Hobbyo.Messenger.Cqrs.Entities;

namespace Hobbyo.Messenger.Cqrs.Tests;

public record Ping(Guid Id) : ICommand;
public record PingTwice(Guid First, Guid Second) : ICommand;
public record Announce(Guid Id) : ICommand;
public record LightBeacon(Guid Id) : ICommand;
public record Pinged(Guid Id) : IEvent;
public record BeaconLit(Guid Id) : IEvent;
public record PingInput(Guid Id, bool Fail = false);

/// <summary>Use case whose step returns an event (instead of recording it on an entity).</summary>
public sealed class PingUseCase(Journal journal) : UseCase<PingInput>
{
    public override async Task ExecuteAsync(PingInput input, IMessageContext context, CancellationToken cancellationToken)
    {
        await context.InvokeAsync(new Ping(input.Id), cancellationToken);
        journal.Received.Enqueue("after-step");

        if (input.Fail)
            throw new InvalidOperationException("Use case failed after the step.");
    }

    public void On(Pinged e) => journal.Received.Enqueue($"listener:{e.Id}");
}

public sealed class Beacon : Aggregate<Beacon>
{
    public static Beacon Create(Guid id) => new() { Id = Id<Beacon>.From(id) };

    /// <summary>Records the event AND returns the same instance — it must be dispatched only once.</summary>
    public BeaconLit Light()
    {
        var lit = new BeaconLit(Id.Value);
        Record(lit);
        return lit;
    }
}

[NotHandler] // added explicitly by the tests
public static class ReturnedEventHandlers
{
    public static Pinged Handle(Ping command) => new(command.Id);

    public static (Pinged, Pinged) Handle(PingTwice command) => (new Pinged(command.First), new Pinged(command.Second));

    public static OutgoingMessages Handle(Announce command) => new OutgoingMessages().Publish(new Pinged(command.Id));

    public static BeaconLit Handle(LightBeacon command, EntityTracker tracker)
    {
        var beacon = Beacon.Create(command.Id);
        tracker.Track(beacon);
        return beacon.Light();
    }
}

[NotHandler]
public static class ReturnedEventProjection
{
    [InTransaction]
    public static void Handle(Pinged e, Journal journal, IMessageContext context) =>
        journal.Received.Enqueue($"in-transaction:{e.Id}@{context.Execution.Id}");

    [InTransaction]
    public static void Handle(BeaconLit e, Journal journal) => journal.Received.Enqueue($"in-transaction:beacon:{e.Id}");
}

[NotHandler]
public static class ReturnedEventSubscriber
{
    public static void Handle(Pinged e, Journal journal) => journal.Received.Enqueue($"async:{e.Id}");
}

public class ReturnedEventTests
{
    private static Task<CqrsTestHost> StartAsync() => CqrsTestHost.StartAsync(o => o.Discovery
        .AddHandler(typeof(ReturnedEventHandlers))
        .AddHandler(typeof(ReturnedEventProjection))
        .AddHandler(typeof(ReturnedEventSubscriber)));

    private static string[] Journal(CqrsTestHost host) => host.Get<Journal>().Received.OfType<string>().ToArray();

    [Fact]
    public async Task Returned_event_reaches_InTransaction_handler_and_use_case_listener_inline_then_async_subscriber()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync(new PingInput(id)));

        var journal = Journal(host);
        Assert.StartsWith($"in-transaction:{id}@", journal[0]);
        Assert.Equal($"listener:{id}", journal[1]);
        Assert.Equal("after-step", journal[2]);
        Assert.Equal($"async:{id}", journal[3]);
        Assert.Single(host.Tracker.ProcessedMessages<Pinged>());
    }

    [Fact]
    public async Task Events_returned_in_a_tuple_are_dispatched_each()
    {
        await using var host = await StartAsync();
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());

        await host.TrackAsync(bus => bus.InvokeAsync(new PingTwice(first, second)));

        var journal = Journal(host);
        Assert.Contains(journal, e => e.StartsWith($"in-transaction:{first}@"));
        Assert.Contains(journal, e => e.StartsWith($"in-transaction:{second}@"));
        Assert.Contains($"async:{first}", journal);
        Assert.Contains($"async:{second}", journal);
    }

    [Fact]
    public async Task Nothing_is_published_when_processing_fails_after_the_event_was_returned()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.TrackAsync(bus => bus.InvokeAsync(new PingInput(id, Fail: true))));
        await host.Tracker.WaitForIdleAsync();

        Assert.Empty(host.Tracker.Dispatched);
        Assert.DoesNotContain($"async:{id}", Journal(host));
    }

    [Fact]
    public async Task OutgoingMessages_publish_stays_async_only()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync(new Announce(id)));

        var journal = Journal(host);
        Assert.DoesNotContain(journal, e => e.StartsWith("in-transaction:"));
        Assert.Equal([$"async:{id}"], journal);
    }

    [Fact]
    public async Task Event_both_recorded_on_entity_and_returned_is_dispatched_once()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync(new LightBeacon(id)));

        Assert.Equal([$"in-transaction:beacon:{id}"], Journal(host));
    }

    [Fact]
    public async Task Typed_invoke_returns_the_event_and_still_dispatches_it_through_all_tiers()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();
        Pinged? result = null;

        await host.TrackAsync(async bus => result = await bus.InvokeAsync<Pinged>(new Ping(id)));

        Assert.Equal(new Pinged(id), result);
        var journal = Journal(host);
        Assert.StartsWith($"in-transaction:{id}@", journal[0]);
        Assert.Equal($"async:{id}", journal[1]);
        Assert.Single(host.Tracker.ProcessedMessages<Pinged>());
    }

    [Fact]
    public async Task Typed_invoke_takes_the_first_matching_event_of_a_tuple_and_dispatches_both()
    {
        await using var host = await StartAsync();
        var (first, second) = (Guid.NewGuid(), Guid.NewGuid());
        Pinged? result = null;

        await host.TrackAsync(async bus => result = await bus.InvokeAsync<Pinged>(new PingTwice(first, second)));

        Assert.Equal(new Pinged(first), result);
        var journal = Journal(host);
        Assert.Contains($"async:{first}", journal);
        Assert.Contains($"async:{second}", journal);
    }
}
