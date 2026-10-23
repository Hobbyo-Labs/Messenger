using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Tests;

public class AggregateHandlerTests
{
    [Fact]
    public async Task Static_aggregate_handler_creates_and_stores_aggregate_and_publishes_its_events()
    {
        await using var host = await CqrsTestHost.StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync(new CreateEvent(id, "Board games")));

        var stored = host.Get<EventRepository>().Items[Id<Event>.From(id)];
        Assert.Equal("Board games", stored.Title);
        Assert.Equal([new EventCreated(id, "Board games")], host.Get<Journal>().Received);
    }

    [Fact]
    public async Task Instance_aggregate_handler_loads_aggregate_by_id_from_message()
    {
        await using var host = await CqrsTestHost.StartAsync();
        var id = Guid.NewGuid();
        var user = Guid.NewGuid();
        await host.TrackAsync(bus => bus.InvokeAsync(new CreateEvent(id, "Board games")));

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new JoinEvent(id, user)));

        var repository = host.Get<EventRepository>();
        Assert.Equal([user], repository.Items[Id<Event>.From(id)].Participants);
        Assert.Equal(1, repository.Updates);
        Assert.Equal([new ParticipantJoined(id, user)], tracker.ProcessedMessages<ParticipantJoined>());
    }

    [Fact]
    public async Task Aggregate_id_attribute_selects_the_id_member()
    {
        await using var host = await CqrsTestHost.StartAsync();
        var id = Guid.NewGuid();
        await host.TrackAsync(bus => bus.InvokeAsync(new CreateEvent(id, "Old")));

        await host.TrackAsync(bus => bus.InvokeAsync(new RenameEvent(id, "New")));

        Assert.Equal("New", host.Get<EventRepository>().Items[Id<Event>.From(id)].Title);
    }

    [Fact]
    public async Task Missing_aggregate_throws_EntityNotFound()
    {
        await using var host = await CqrsTestHost.StartAsync();

        var ex = await Assert.ThrowsAsync<EntityNotFoundException>(() => host.TrackAsync(bus => bus.InvokeAsync(new JoinEvent(Guid.NewGuid(), Guid.NewGuid()))));

        Assert.Equal(typeof(Event), ex.EntityType);
    }

    [Fact]
    public async Task Failed_aggregate_handler_publishes_nothing()
    {
        await using var host = await CqrsTestHost.StartAsync();
        var id = Guid.NewGuid();
        var user = Guid.NewGuid();
        await host.TrackAsync(bus => bus.InvokeAsync(new CreateEvent(id, "x")));
        await host.TrackAsync(bus => bus.InvokeAsync(new JoinEvent(id, user)));

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.TrackAsync(bus => bus.InvokeAsync(new JoinEvent(id, user))));
        await host.Tracker.WaitForIdleAsync();

        Assert.Empty(host.Tracker.Dispatched);
    }

    [Fact]
    public async Task Entity_parameter_is_loaded_for_query()
    {
        await using var host = await CqrsTestHost.StartAsync();
        var id = Guid.NewGuid();
        await host.TrackAsync(bus => bus.InvokeAsync(new CreateEvent(id, "Board games")));

        var summary = await host.InScopeAsync(sp => sp.GetRequiredService<IQueryBus>().QueryAsync(new GetEvent(id)));
        var missing = await host.InScopeAsync(sp => sp.GetRequiredService<IQueryBus>().QueryAsync(new FindEvent(Guid.NewGuid())));

        Assert.Equal(new EventSummary("Board games", 0), summary);
        Assert.Null(missing);
    }
}
