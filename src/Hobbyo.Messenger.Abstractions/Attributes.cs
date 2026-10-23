using System.Diagnostics.CodeAnalysis;

namespace Hobbyo.Messenger;

/// <summary>
/// Stable message identity independent of the .NET type name. Stored in the outbox and sent over transports.
/// Format: <c>{module}.{message-name}</c>. Without it the identity comes from the conventions in <c>o.Identities</c>
/// (namespace prefix + kebab-case class name without the <c>Command</c>/<c>Query</c>/<c>Event</c> suffix).
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class MessageIdentityAttribute(string name) : Attribute
{
    public string Name { get; } = name;

    public int Version { get; init; } = 1;
}

/// <summary>
/// Stable identity of a handler class (or, on a method, of that one handler), independent of the .NET type name. Everything durable keys on
/// handler identities: NATS consumer names, inbox entries, durable outbox rows. Without it the identity comes from the conventions in
/// <c>o.Identities</c> (namespace prefix + kebab-case class name without the <c>Handler</c> suffix), and as a last resort from the CLR name
/// (a startup warning). On a class: <c>{identity}</c>, the handler id is <c>{identity}:{message identity}</c>. On a method: the whole handler id.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method, Inherited = false)]
public sealed class HandlerIdentityAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}

/// <summary>
/// The identity of this message, handler class or saga was <see cref="PreviousName"/> before (same effect as
/// <c>o.Identities.Renamed(previous, current)</c>): old messages are read as this type, inbox entries / durable rows / NATS consumers / stored
/// sagas under the old identity are taken over. Keep it while data under the old identity may exist.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, AllowMultiple = true, Inherited = false)]
public sealed class RenamedFromAttribute(string previousName) : Attribute
{
    public string PreviousName { get; } = previousName;
}

/// <summary>Marks a class whose <c>Handle</c>/<c>HandleAsync</c> methods (by convention) are message handlers.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class HandlerAttribute : Attribute;

/// <summary>Excludes a class or method from discovery and from the "looks like a handler" validation.</summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method, Inherited = false)]
public sealed class NotHandlerAttribute : Attribute;

/// <summary>Applies middleware to a handler (a method or a whole class) or to a message type.</summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method | AttributeTargets.Struct, AllowMultiple = true)]
public sealed class UseMiddlewareAttribute(
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] Type middlewareType) : Attribute
{
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)]
    public Type MiddlewareType { get; } = middlewareType;
}

/// <summary>Binds a handler parameter from an envelope header (see <see cref="MetadataSerializer"/> for conversions).
/// A missing header fails the processing unless the parameter is nullable or has a default value.</summary>
[AttributeUsage(AttributeTargets.Parameter)]
public sealed class FromMetadataAttribute(string name) : Attribute
{
    public string Name { get; } = name;
}

/// <summary>
/// Ordering by key (opt-in): messages of this type with the same value of <see cref="Member"/> are processed in the order they were sent
/// (per handler); messages with different keys are processed in parallel. A message waiting for a retry blocks later messages with the same
/// key until it succeeds or is dead-lettered. Alternatively configure it with <c>o.Ordering.For&lt;T&gt;(m =&gt; m.Key)</c>.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class OrderedByAttribute(string member) : Attribute
{
    /// <summary>Name of the property or field holding the ordering key, typically <c>nameof(OrderPaid.OrderId)</c>.</summary>
    public string Member { get; } = member;
}
