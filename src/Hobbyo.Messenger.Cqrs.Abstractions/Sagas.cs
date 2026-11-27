using System.Diagnostics.CodeAnalysis;

namespace Hobbyo.Messenger.Cqrs;

/// <summary>
/// Long-running process driven by messages (asynchronous, spanning several transactions). Its state is persisted as an entity
/// (via <see cref="IEntityStore{TEntity}"/> / EF Core). The saga declares its own <c>Id</c> property (the correlation).
/// <list type="bullet">
/// <item>static <c>Start</c>/<c>StartAsync</c>(message, ...) creates and returns the new saga (like a static <c>Handle</c> on an aggregate),</item>
/// <item>instance <c>Handle</c>/<c>HandleAsync</c>(message, ...) returns nothing — the saga is loaded by the correlation in the message,</item>
/// <item>static <c>NotFound</c>(message) — called when no saga exists for the message (e.g. a late timeout).</item>
/// </list>
/// Like an aggregate records events, a saga <b>records</b> its outgoing messages (<see cref="Send"/>, <see cref="Publish"/>,
/// <see cref="Schedule(object, TimeSpan, string?, DeliveryOptions?)"/>, <see cref="CancelSchedule"/>). The runtime stages them in the
/// recorded order after the method returns — in the same unit of work as the saga state — so they leave only after the commit.
/// That keeps the saga a plain state machine: a test calls <c>Handle</c> and inspects <see cref="PendingOutgoing"/>, no bus needed.
/// After <see cref="MarkCompleted"/> the saga is removed once the message is processed successfully; messages recorded in that
/// last step are still sent.
/// <para>
/// Besides its id, a saga can be found by <b>associations</b> (Axon-style key/value pairs, see <see cref="AssociateWith"/>):
/// a handler marked <see cref="AssociatedByAttribute"/> looks the saga up by the value of a message member,
/// e.g. a payment webhook that carries only a payment reference, or a child saga's completion event.
/// </para>
/// </summary>
[DynamicallyAccessedMembers(CqrsMembers.Saga)]
public abstract class Saga
{
    // No properties over these fields — EF Core must not map them (associations and outgoing messages are not saga state).
    private bool _completed;
    private List<SagaAssociation>? _associationsAdded;
    private List<SagaAssociation>? _associationsRemoved;
    private List<SagaOutgoingMessage>? _outgoing;

    /// <summary>Get-only, so EF Core does not map it.</summary>
    public bool IsCompleted => _completed;

    /// <summary>Messages recorded since the last <see cref="DequeueOutgoing"/> (for tests and diagnostics). Not persisted.</summary>
    [System.ComponentModel.DataAnnotations.Schema.NotMapped] // EF Core would map a get-only collection as a navigation
    public IReadOnlyList<SagaOutgoingMessage> PendingOutgoing => _outgoing ?? (IReadOnlyList<SagaOutgoingMessage>)[];

    protected void MarkCompleted() => _completed = true;

    /// <summary>Records a command for exactly one receiver.</summary>
    protected void Send(object command, DeliveryOptions? options = null) =>
        Record(new SagaOutgoingMessage.SendMessage(command, options));

    /// <summary>Records an event for 0..n subscribers.</summary>
    protected void Publish(object @event, DeliveryOptions? options = null) =>
        Record(new SagaOutgoingMessage.PublishMessage(@event, options));

    /// <summary>
    /// Records a message to be delivered at <paramref name="dueAt"/> (typically the saga's own timeout).
    /// The <paramref name="key"/> is scoped to this saga instance by the runtime, so <c>"payment"</c> never clashes with another saga.
    /// </summary>
    protected void Schedule(object message, DateTimeOffset dueAt, string? key = null, DeliveryOptions? options = null) =>
        Record(new SagaOutgoingMessage.ScheduleMessage(message, dueAt, null, key, options));

    /// <summary>Like <see cref="Schedule(object, DateTimeOffset, string?, DeliveryOptions?)"/>; the due time is computed by the runtime from its <see cref="TimeProvider"/>.</summary>
    protected void Schedule(object message, TimeSpan delay, string? key = null, DeliveryOptions? options = null) =>
        Record(new SagaOutgoingMessage.ScheduleMessage(message, null, delay, key, options));

    /// <summary>Records the cancellation of a message scheduled by this saga under <paramref name="key"/>.</summary>
    protected void CancelSchedule(string key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        Record(new SagaOutgoingMessage.CancelSchedule(key));
    }

    /// <summary>Returns and clears the recorded outgoing messages. Used by the runtime to stage them.</summary>
    public SagaOutbox DequeueOutgoing()
    {
        var outbox = _outgoing is null ? SagaOutbox.Empty : new SagaOutbox(_outgoing.ToArray());
        _outgoing = null;
        return outbox;
    }

    private void Record(SagaOutgoingMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        (_outgoing ??= []).Add(message);
    }

    /// <summary>
    /// Associates the saga with a value: messages handled by a handler with <c>[AssociatedBy(key)]</c> whose member
    /// <paramref name="key"/> equals <paramref name="value"/> are delivered to this saga. Stored in the same unit of work as the saga.
    /// </summary>
    /// <param name="key">Name of the message member, typically <c>nameof(PaymentSettled.PaymentReference)</c>.</param>
    /// <param name="value">The value the message member has to equal.</param>
    protected void AssociateWith(string key, object value)
    {
        var association = SagaAssociation.Create(key, value);
        _associationsRemoved?.Remove(association);
        if (!(_associationsAdded ??= []).Contains(association))
            _associationsAdded.Add(association);
    }

    protected void RemoveAssociation(string key, object value)
    {
        var association = SagaAssociation.Create(key, value);
        _associationsAdded?.Remove(association);
        if (!(_associationsRemoved ??= []).Contains(association))
            _associationsRemoved.Add(association);
    }

    /// <summary>Returns and clears the association changes made since the last call. Used by the runtime to persist them.</summary>
    public SagaAssociationChanges DequeueAssociationChanges()
    {
        var changes = new SagaAssociationChanges(_associationsAdded?.ToArray() ?? [], _associationsRemoved?.ToArray() ?? []);
        _associationsAdded = null;
        _associationsRemoved = null;
        return changes;
    }
}

/// <summary>One association of a saga: message member name + value in its normalized string form.</summary>
public readonly record struct SagaAssociation(string Key, string Value)
{
    public static SagaAssociation Create(string key, object value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        return new SagaAssociation(key, FormatValue(value));
    }

    /// <summary>
    /// Normalized string form of an association value (and of a saga id): strings as they are, formattable values with the invariant
    /// culture, wrapper types (strongly typed ids with a single public <c>Value</c> property) by their inner value.
    /// So <c>Guid</c> and <c>Id&lt;Order&gt;(Guid)</c> produce the same value.
    /// </summary>
    public static string FormatValue(object value)
    {
        ArgumentNullException.ThrowIfNull(value);
        while (true)
        {
            switch (value)
            {
                case string text:
                    return text;
                case IFormattable formattable:
                    return formattable.ToString(null, System.Globalization.CultureInfo.InvariantCulture);
            }

            var type = value.GetType();
            var inner = type.IsPrimitive ? null : ValueProperty(type);
            if (inner is null || inner.GetIndexParameters().Length > 0 || inner.GetValue(value) is not { } unwrapped)
                return value.ToString() ?? "";

            value = unwrapped;
        }
    }

    [UnconditionalSuppressMessage("Trimming", "IL2070:UnrecognizedReflectionPattern",
        Justification = "Wrapper ids reach this as the TId of Entity<TId> (annotated with CqrsMembers.Id, kept for every instantiation) or as a " +
                        "type of an assembly built with the source generator (its manifest keeps the public properties of every type). Without " +
                        "reflection metadata GetProperty returns null and the value is formatted with ToString(), as for any non-wrapper value.")]
    private static System.Reflection.PropertyInfo? ValueProperty(Type type) =>
        type.GetProperty("Value", System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Instance);
}

/// <summary>A message recorded by a saga, staged by the runtime after the saga method returns.</summary>
public abstract record SagaOutgoingMessage
{
    private SagaOutgoingMessage() { }

    public sealed record SendMessage(object Message, DeliveryOptions? Options) : SagaOutgoingMessage;

    public sealed record PublishMessage(object Message, DeliveryOptions? Options) : SagaOutgoingMessage;

    /// <summary>Exactly one of <paramref name="DueAt"/> and <paramref name="Delay"/> is set. <paramref name="Key"/> is the saga-local key.</summary>
    public sealed record ScheduleMessage(object Message, DateTimeOffset? DueAt, TimeSpan? Delay, string? Key, DeliveryOptions? Options) : SagaOutgoingMessage;

    /// <summary><paramref name="Key"/> is the saga-local key.</summary>
    public sealed record CancelSchedule(string Key) : SagaOutgoingMessage;
}

/// <summary>Outgoing messages recorded by a saga in one step, in the recorded order.</summary>
public sealed class SagaOutbox(IReadOnlyList<SagaOutgoingMessage> messages) : IReadOnlyList<SagaOutgoingMessage>
{
    public static readonly SagaOutbox Empty = new([]);

    public int Count => messages.Count;

    public SagaOutgoingMessage this[int index] => messages[index];

    public IEnumerator<SagaOutgoingMessage> GetEnumerator() => messages.GetEnumerator();

    System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
}

public readonly record struct SagaAssociationChanges(IReadOnlyCollection<SagaAssociation> Added, IReadOnlyCollection<SagaAssociation> Removed)
{
    public bool IsEmpty => Added.Count == 0 && Removed.Count == 0;
}

/// <summary>
/// On an instance saga <c>Handle</c>: the saga is looked up by its associations (<see cref="Saga.AssociateWith"/>) using the value of
/// the given message member, instead of by its id. Every associated saga instance receives the message.
/// </summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class AssociatedByAttribute(string messageMember) : Attribute
{
    public string MessageMember { get; } = messageMember;
}

/// <summary>Marks the message member that carries the saga id (correlation).</summary>
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Field)]
public sealed class SagaIdAttribute : Attribute;

/// <summary>
/// Stable identity of a saga type, independent of the .NET type name — the key of its stored state, associations, saga-stack entries and
/// saga-scoped schedule keys, and the handler type identity of its handlers. Without it the identity comes from the conventions in
/// <c>o.Identities</c> (namespace prefix + kebab-case class name, e.g. <c>ordering.order-saga</c>), as a last resort the CLR name (a startup warning).
/// Renames: <c>o.Identities.Renamed(old, new)</c> or <c>[RenamedFrom(old)]</c> — stored sagas are moved lazily.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class SagaIdentityAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}

/// <summary>Built-in saga store kinds (see <see cref="SagaStorageAttribute"/>).</summary>
public static class SagaStorageKinds
{
    /// <summary>Saga state serialized as JSON into a generic table (default <c>saga_state</c>) or a table of its own.</summary>
    public const string Json = "json";

    /// <summary>The saga is a mapped entity with its own columns (EF Core <c>DbSet&lt;T&gt;</c>).</summary>
    public const string Entity = "entity";
}

/// <summary>
/// Chooses the store of one saga type right on the saga. Configuration via <c>o.SagaStorage.For&lt;TSaga&gt;()</c> wins over the attribute,
/// the attribute wins over <c>o.SagaStorage.When(...)</c> rules and the global default.
/// <code>
/// [EntitySagaStorage]                                   // own table with columns
/// [JsonSagaStorage("ordering.order_saga_state")]        // own JSON table
/// [EntitySagaStorage(MigrateFrom = SagaStorageKinds.Json)]   // lazy migration from the generic JSON table
/// </code>
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public class SagaStorageAttribute(string kind, string? table = null) : Attribute
{
    public string Kind { get; } = kind;

    /// <summary>Table for table-based kinds (JSON); null = the store's default.</summary>
    public string? Table { get; } = table;

    /// <summary>Kind of the store to migrate from lazily (read there as a fallback, write only to the new store).</summary>
    public string? MigrateFrom { get; init; }

    /// <summary>Table of the store to migrate from; null = that store's default.</summary>
    public string? MigrateFromTable { get; init; }
}

/// <summary>The saga is stored as JSON — in the generic table, or in <paramref name="table"/>.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class JsonSagaStorageAttribute(string? table = null) : SagaStorageAttribute(SagaStorageKinds.Json, table);

/// <summary>The saga is a mapped entity with its own columns.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class EntitySagaStorageAttribute() : SagaStorageAttribute(SagaStorageKinds.Entity);

/// <summary>
/// What happens to a message for a saga handler when no saga instance is found and the saga has no matching static <c>NotFound</c> method.
/// A missing saga is often expected (a late timeout of a completed saga), but it is also how a correlation or association mismatch,
/// a lost saga stack or an unmigrated rename shows up — so it is never silent by default.
/// </summary>
public enum SagaNotFoundBehavior
{
    /// <summary>Acknowledge the message; log at Debug level only.</summary>
    Ignore,

    /// <summary>Acknowledge the message and log a Warning (the default).</summary>
    Warn,

    /// <summary>
    /// Fail with <see cref="SagaNotFoundException"/>: the error policy retries the message (by default after 1 s, 5 s and 30 s — e.g. when it
    /// overtook the commit of the saga's <c>Start</c>) and then dead-letters it.
    /// </summary>
    Throw,
}

/// <summary>
/// Overrides <c>CqrsOptions.SagaNotFound</c> for a saga type (on the class) or for one message (on a <c>Handle</c> method; wins over the class).
/// A static <c>NotFound</c> method for the message wins over both.
/// <code>
/// [SagaNotFound(SagaNotFoundBehavior.Throw)]                 // every message of this saga must find it
/// public sealed class PaymentSaga : Saga
/// {
///     [SagaNotFound(SagaNotFoundBehavior.Ignore)]           // a late timeout after completion is expected
///     public void Handle(PaymentTimedOut e) { ... }
/// }
/// </code>
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method, Inherited = false)]
public sealed class SagaNotFoundAttribute(SagaNotFoundBehavior behavior) : Attribute
{
    public SagaNotFoundBehavior Behavior { get; } = behavior;
}

/// <summary>No saga instance was found for a message (<see cref="SagaNotFoundBehavior.Throw"/>).</summary>
public sealed class SagaNotFoundException(Type sagaType, Type messageType)
    : MessengerException($"No {sagaType.Name} found for {messageType.Name}. Add a static NotFound method or [SagaNotFound] to handle it.")
{
    public Type SagaType { get; } = sagaType;

    public Type MessageType { get; } = messageType;
}
