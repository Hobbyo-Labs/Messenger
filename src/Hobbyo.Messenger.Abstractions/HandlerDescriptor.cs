using System.Reflection;

namespace Hobbyo.Messenger;

/// <summary>
/// Describes one handler (a method processing one message type).
/// Created during discovery (<see cref="IHandlerSource"/>) and used for middleware selection,
/// validation and building the invoker. Extensions store their own metadata in <see cref="Properties"/>.
/// </summary>
public sealed class HandlerDescriptor
{
    public HandlerDescriptor(Type messageType, Type handlerType, MethodInfo method)
    {
        MessageType = messageType;
        HandlerType = handlerType;
        Method = method;
        Id = ClrName;
    }

    /// <summary>
    /// Stable handler identity (fan-out, inbox, durable rows, NATS consumers, tracing): <c>{handler type identity}:{message identity}</c>,
    /// assigned by the handler registry from the identity conventions (<c>o.Identities</c>) after discovery. Until then the CLR form
    /// (<see cref="ClrName"/>).
    /// </summary>
    public string Id { get; set; }

    /// <summary>
    /// Identity of the handler type (the part before <c>:</c> in <see cref="Id"/>). A handler source may set it (sagas use the saga identity);
    /// otherwise the registry resolves it from <see cref="HandlerIdentityAttribute"/> or the conventions.
    /// </summary>
    public string? TypeIdentity { get; set; }

    /// <summary>Earlier identities of this handler (renames) — inbox entries, durable rows and NATS consumers under them are taken over.</summary>
    public IReadOnlyList<string> PreviousIds { get; set; } = [];

    /// <summary>The CLR form <c>{HandlerType}.{Method}({MessageType})</c> (full names) — for diagnostics, not stable.</summary>
    public string ClrName => $"{HandlerType.FullName}.{Method.Name}({MessageType.FullName})";

    public Type MessageType { get; }

    public Type HandlerType { get; }

    public MethodInfo Method { get; }

    public bool IsStatic => Method.IsStatic;

    /// <summary>Index of the method parameter that receives the message.</summary>
    public int MessageParameterIndex { get; init; }

    /// <summary>Handler kind (e.g. <c>handler</c>, <c>command</c>, <c>aggregate</c>, <c>use-case</c>). Set by the <see cref="IHandlerSource"/>.</summary>
    public string Kind { get; set; } = HandlerKinds.Handler;

    /// <summary>
    /// A handler that is only run inline by an extension (e.g. a use-case listener or an <c>[InTransaction]</c> event handler)
    /// through <c>IHandlerExecutor</c>. Neither the router nor <c>InvokeAsync</c> sees it.
    /// </summary>
    public bool IsInlineOnly { get; set; }

    /// <summary>Who discovered the handler — for error messages.</summary>
    public string Source { get; set; } = "";

    /// <summary>Arbitrary metadata from extensions.</summary>
    public Dictionary<string, object> Properties { get; } = new(StringComparer.Ordinal);

    public bool HasAttribute<TAttribute>() where TAttribute : Attribute =>
        Method.IsDefined(typeof(TAttribute), true) || HandlerType.IsDefined(typeof(TAttribute), true);

    public IEnumerable<TAttribute> GetAttributes<TAttribute>() where TAttribute : Attribute =>
        HandlerType.GetCustomAttributes<TAttribute>(true).Concat(Method.GetCustomAttributes<TAttribute>(true));

    public override string ToString() => $"{HandlerType.Name}.{Method.Name}({MessageType.Name})";
}

public static class HandlerKinds
{
    public const string Handler = "handler";
}
