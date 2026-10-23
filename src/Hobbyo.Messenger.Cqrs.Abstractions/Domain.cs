using System.ComponentModel.DataAnnotations.Schema;
using System.Diagnostics.CodeAnalysis;

namespace Hobbyo.Messenger.Cqrs;

/// <summary>
/// Base class for entities: identity by <see cref="Id"/>. Two entities are equal when they have the same runtime type and id;
/// transient entities (id still <c>default</c>) are equal only to themselves.
/// </summary>
public abstract class Entity<[DynamicallyAccessedMembers(CqrsMembers.Id)] TId> : IEquatable<Entity<TId>>
    where TId : notnull
{
    /// <summary>Identity. The setter is protected so that EF Core can map it and <c>Apply</c> can set it from a creation event.</summary>
    public TId Id { get; protected set; } = default!;

    private bool IsTransient => EqualityComparer<TId>.Default.Equals(Id, default!);

    public bool Equals(Entity<TId>? other)
    {
        if (other is null) return false;
        if (ReferenceEquals(this, other)) return true;
        if (GetType() != other.GetType() || IsTransient || other.IsTransient) return false;
        return EqualityComparer<TId>.Default.Equals(Id, other.Id);
    }

    public override bool Equals(object? obj) => obj is Entity<TId> other && Equals(other);

    // A transient entity hashes by reference; once persisted, hash by id. Do not put transient entities into hash sets and assign the id later.
    public override int GetHashCode() => IsTransient
        ? System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(this)
        : HashCode.Combine(GetType(), Id);

    public static bool operator ==(Entity<TId>? left, Entity<TId>? right) => left?.Equals(right) ?? right is null;

    public static bool operator !=(Entity<TId>? left, Entity<TId>? right) => !(left == right);
}

/// <summary>
/// Base class for aggregates whose state changes only through events.
///
/// The discipline:
/// <list type="number">
/// <item>A command method (e.g. <c>Handle(JoinMeetup)</c>, or a static factory <c>Handle(CreateMeetup)</c>) <b>validates</b> the command
/// against the current state and throws when it cannot be executed.</item>
/// <item>It then calls <see cref="Record"/> with the resulting event — it never mutates state directly.</item>
/// <item><see cref="Apply"/> sets the state from the event. It must not validate or throw for business reasons — the event is a fact.</item>
/// </list>
/// Recorded events are queued and collected by the messenger after the handler (<see cref="IHasDomainEvents"/>),
/// so they are dispatched to <c>[InTransaction]</c> handlers, use-case listeners and async subscribers.
/// Because state is derived only in <see cref="Apply"/>, the aggregate can later be rehydrated from its history (<see cref="Replay"/>).
/// </summary>
/// <typeparam name="TId">Id type.</typeparam>
/// <typeparam name="TEvent">Common base of this aggregate's events (e.g. <c>abstract record MeetupEvent</c>), so that
/// <see cref="Apply"/> can be an exhaustive <c>switch</c>. Use <see cref="Aggregate{TId}"/> for untyped events.</typeparam>
public abstract class Aggregate<[DynamicallyAccessedMembers(CqrsMembers.Id)] TId, TEvent> : Entity<TId>, IHasDomainEvents
    where TId : notnull
    where TEvent : class
{
    // The field name intentionally does not match EF Core's backing-field convention (_pendingEvents),
    // otherwise EF would discover PendingEvents as a collection navigation.
    private readonly List<TEvent> _recorded = [];

    /// <summary>Events recorded since the last flush. Not persisted (<see cref="NotMappedAttribute"/> is honored by EF Core).</summary>
    [NotMapped]
    public IReadOnlyList<TEvent> PendingEvents => _recorded;

    /// <summary>Applies the event to the state (<see cref="Apply"/>) and queues it for publishing. Validate before calling this.</summary>
    protected void Record(TEvent @event)
    {
        ArgumentNullException.ThrowIfNull(@event);
        Apply(@event);
        _recorded.Add(@event);
    }

    /// <summary>Sets the state from the event. No validation, no business exceptions — the event already happened.</summary>
    protected abstract void Apply(TEvent @event);

    /// <summary>Rebuilds the state from past events: applies them without queueing them for publishing.</summary>
    protected void Replay(IEnumerable<TEvent> history)
    {
        foreach (var @event in history)
            Apply(@event);
    }

    /// <summary>Returns the pending events and clears the queue.</summary>
    public IReadOnlyList<TEvent> FlushEvents()
    {
        var events = _recorded.ToArray();
        _recorded.Clear();
        return events;
    }

    IReadOnlyCollection<object> IHasDomainEvents.DequeueDomainEvents() => FlushEvents();
}

/// <summary><see cref="Aggregate{TId, TEvent}"/> with untyped events.</summary>
public abstract class Aggregate<[DynamicallyAccessedMembers(CqrsMembers.Id)] TId> : Aggregate<TId, object>
    where TId : notnull;
