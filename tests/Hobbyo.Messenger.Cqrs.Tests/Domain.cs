using System.Collections.Concurrent;

namespace Hobbyo.Messenger.Cqrs.Tests;

// Hobbyo-style domain: Aggregate<T>, strongly typed Id<T>, FlushEvents() instead of IHasDomainEvents.

public readonly record struct Id<T>(Guid Value)
{
    public static Id<T> From(Guid value) => new(value);
}

public interface IAggregate
{
    IReadOnlyList<object> FlushEvents();
}

public abstract class Aggregate<T> : IAggregate
{
    private readonly List<object> _events = [];

    public Id<T> Id { get; protected init; }

    protected void Record(object @event) => _events.Add(@event);

    public IReadOnlyList<object> FlushEvents()
    {
        var events = _events.ToArray();
        _events.Clear();
        return events;
    }
}

public record CreateEvent(Guid EventId, string Title) : ICommand;
public record JoinEvent(Guid EventId, Guid UserId) : ICommand;
public record RenameEvent([property: AggregateId] Guid Target, string Title) : ICommand;
public record EventCreated(Guid EventId, string Title) : IEvent;
public record ParticipantJoined(Guid EventId, Guid UserId) : IEvent;

public sealed class Event : Aggregate<Event>
{
    public string Title { get; private set; } = "";

    public List<Guid> Participants { get; } = [];

    public static Event Handle(CreateEvent command)
    {
        var @event = new Event { Id = Id<Event>.From(command.EventId), Title = command.Title };
        @event.Record(new EventCreated(command.EventId, command.Title));
        return @event;
    }

    public void Handle(JoinEvent command)
    {
        if (Participants.Contains(command.UserId))
            throw new InvalidOperationException("Already joined");

        Participants.Add(command.UserId);
        Record(new ParticipantJoined(Id.Value, command.UserId));
    }

    public void Handle(RenameEvent command) => Title = command.Title;

    /// <summary>Domain method the messenger does not call — must not trip the validation.</summary>
    public void OnboardEveryone() { }
}

public sealed class EventRepository : IEntityLoader<Event, Id<Event>>, IEntityStore<Event>
{
    public ConcurrentDictionary<Id<Event>, Event> Items { get; } = new();

    public int Updates;

    public ValueTask<Event?> FindAsync(Id<Event> id, CancellationToken cancellationToken) =>
        ValueTask.FromResult(Items.GetValueOrDefault(id));

    public ValueTask AddAsync(Event entity, CancellationToken cancellationToken)
    {
        Items[entity.Id] = entity;
        return ValueTask.CompletedTask;
    }

    public ValueTask UpdateAsync(Event entity, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref Updates);
        return ValueTask.CompletedTask;
    }
}

public record EventSummary(string Title, int Participants);
public record GetEvent(Guid EventId) : IQuery<EventSummary>;
public record FindEvent(Guid EventId) : IQuery<EventSummary?>;

[Handler]
public static class EventQueries
{
    public static EventSummary Handle(GetEvent query, [Entity] Event @event) => new(@event.Title, @event.Participants.Count);

    public static EventSummary? Handle(FindEvent query, [Entity(Required = false)] Event? @event) =>
        @event is null ? null : new EventSummary(@event.Title, @event.Participants.Count);
}

public class Journal
{
    public ConcurrentQueue<object> Received { get; } = new();
}

[Handler]
public static class EventSubscribers
{
    public static void Handle(EventCreated e, Journal journal) => journal.Received.Enqueue(e);

    public static void Handle(ParticipantJoined e, Journal journal) => journal.Received.Enqueue(e);
}
