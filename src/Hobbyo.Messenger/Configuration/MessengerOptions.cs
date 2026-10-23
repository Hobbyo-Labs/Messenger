using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Hobbyo.Messenger.ErrorHandling;

namespace Hobbyo.Messenger.Configuration;

public sealed class MessengerOptions
{
    public HandlerDiscoveryOptions Discovery { get; } = new();

    public MiddlewareOptions Middleware { get; } = new();

    public RoutingOptions Routing { get; } = new();

    public LocalTransportOptions Local { get; } = new();

    public ErrorHandlingOptions ErrorHandling { get; } = new();

    /// <summary>Generating values of members marked <see cref="GeneratedAttribute"/> (e.g. the id of a new resource).</summary>
    public GeneratedValueOptions GeneratedValues { get; } = new();

    /// <summary>Envelope metadata: header propagation, trace context, custom <see cref="IContextPropagator"/>s.</summary>
    public MetadataOptions Metadata { get; } = new();

    /// <summary>Upcasters converting stored/transported messages from older versions (<see cref="IUpcaster{TFrom,TTo}"/>, <see cref="IJsonUpcaster"/>).</summary>
    public Upcasting.UpcastingOptions Upcasting { get; } = new();

    /// <summary>How messages are serialized when stored or transported (e.g. explicit identities required).</summary>
    public Serialization.SerializationOptions Serialization { get; } = new();

    /// <summary>Identities of messages, handlers and sagas: namespace conventions, suffixes, renames (<see cref="Identities.IdentityOptions"/>).</summary>
    public Identities.IdentityOptions Identities { get; } = new();

    /// <summary>Ordering by key (<see cref="OrderedByAttribute"/>, <see cref="Ordering.OrderingOptions.For{TMessage}"/>).</summary>
    public Ordering.OrderingOptions Ordering { get; } = new();

    /// <summary>
    /// Decides whether a handler return value is a message to send (cascading).
    /// Null = the default rule (<see cref="MessageIdentityAttribute"/>, an existing handler or an explicit route).
    /// </summary>
    public Func<Type, bool>? IsMessageType { get; set; }

    /// <summary>Maximum depth of nested inline invocations (protection against cycles).</summary>
    public int MaxInvokeDepth { get; set; } = 32;
}

public enum DiagnosticSeverity
{
    Ignore,
    Warning,
    Error,
}

public sealed class HandlerDiscoveryOptions
{
    internal List<Assembly> Assemblies { get; } = [];
    internal List<Func<Type, bool>> TypeFilters { get; } = [t => t.IsDefined(typeof(HandlerAttribute), false)];
    internal List<Func<Type, bool>> TypeExclusions { get; } = [t => t.IsDefined(typeof(NotHandlerAttribute), false)];
    internal List<Type> ExplicitTypes { get; } = [];

    public HashSet<string> MethodNames { get; } = new(StringComparer.Ordinal) { "Handle", "HandleAsync", "Consume", "ConsumeAsync" };

    /// <summary>Method name prefixes that "look like a handler" (MSG001).</summary>
    public HashSet<string> SuspiciousMethodPrefixes { get; } = new(StringComparer.Ordinal) { "Handle", "Consume", "On" };

    /// <summary>What to do with a public method on a handler class that looks like a handler but does not match the convention.</summary>
    public DiagnosticSeverity SuspiciousMethodSeverity { get; set; } = DiagnosticSeverity.Error;

    public IReadOnlyList<Assembly> ScannedAssemblies => Assemblies;

    /// <summary>
    /// Scan the assembly that calls <c>AddMessenger</c> in addition to the included ones (default true) — including another assembly
    /// (a module, a contracts package) does not silently stop scanning the host's own handlers. Set to false when <c>AddMessenger</c> is
    /// called from a shared infrastructure assembly that must not be scanned.
    /// </summary>
    public bool ScanCallingAssembly { get; set; } = true;

    public HandlerDiscoveryOptions IncludeAssembly(Assembly assembly)
    {
        if (!Assemblies.Contains(assembly)) Assemblies.Add(assembly);
        return this;
    }

    public HandlerDiscoveryOptions IncludeAssemblyOf<T>() => IncludeAssembly(typeof(T).Assembly);

    /// <summary>Additional convention for handler classes (besides <see cref="HandlerAttribute"/>).</summary>
    public HandlerDiscoveryOptions IncludeTypes(Func<Type, bool> filter)
    {
        TypeFilters.Add(filter);
        return this;
    }

    public HandlerDiscoveryOptions IncludeTypesWithSuffix(string suffix) =>
        IncludeTypes(t => t.Name.EndsWith(suffix, StringComparison.Ordinal));

    /// <summary>Removes all conventions (including <see cref="HandlerAttribute"/>) — handlers then come only from <see cref="AddHandler{THandler}"/> or a custom <see cref="IncludeTypes"/>.</summary>
    public HandlerDiscoveryOptions ClearConventions()
    {
        TypeFilters.Clear();
        return this;
    }

    public HandlerDiscoveryOptions ExcludeTypes(Func<Type, bool> filter)
    {
        TypeExclusions.Add(filter);
        return this;
    }

    /// <summary>Adds a specific handler class regardless of conventions.</summary>
    public HandlerDiscoveryOptions AddHandler<THandler>() => AddHandler(typeof(THandler));

    public HandlerDiscoveryOptions AddHandler(Type handlerType)
    {
        ExplicitTypes.Add(handlerType);
        IncludeAssembly(handlerType.Assembly);
        return this;
    }

    /// <summary>
    /// The type is not excluded from discovery (<see cref="ExcludeTypes"/>, <see cref="NotHandlerAttribute"/>), or it was added explicitly.
    /// For extensions that find types by their own rules (use cases, sagas, aggregates).
    /// </summary>
    public bool IsIncluded(Type type) => ExplicitTypes.Contains(type) || !TypeExclusions.Any(f => f(type));

    public bool IsHandlerType(Type type) =>
        ExplicitTypes.Contains(type) ||
        (TypeFilters.Any(f => f(type)) && !TypeExclusions.Any(f => f(type)));
}

public sealed class MiddlewareOptions
{
    private readonly List<MiddlewareRegistration> _registrations = [];

    public IReadOnlyList<MiddlewareRegistration> Registrations => _registrations;

    public MiddlewareRegistration Use<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TMiddleware>()
        where TMiddleware : IMessageMiddleware => Use(typeof(TMiddleware));

    public MiddlewareRegistration Use([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] Type middlewareType)
    {
        if (!typeof(IMessageMiddleware).IsAssignableFrom(middlewareType))
            throw new ArgumentException($"'{middlewareType}' does not implement {nameof(IMessageMiddleware)}.", nameof(middlewareType));

        var registration = new MiddlewareRegistration(middlewareType, _registrations.Count);
        _registrations.Add(registration);
        return registration;
    }
}

/// <summary>Middleware + the rule selecting the handlers it applies to. Without rules it applies to all.</summary>
public sealed class MiddlewareRegistration(
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] Type middlewareType, int sequence)
{
    private readonly List<Func<HandlerDescriptor, bool>> _predicates = [];

    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)]
    public Type MiddlewareType { get; } = middlewareType;

    /// <summary>Lower = outer (closer to the caller). Ties are broken by registration order.</summary>
    public int Order { get; private set; }

    internal int Sequence { get; } = sequence;

    public bool AppliesTo(HandlerDescriptor handler) => _predicates.All(p => p(handler));

    /// <summary>Only for messages of the given type (including subclasses and interface implementations).</summary>
    public MiddlewareRegistration For<TMessage>() => When(h => typeof(TMessage).IsAssignableFrom(h.MessageType));

    public MiddlewareRegistration ForKinds(params string[] kinds) => When(h => kinds.Contains(h.Kind, StringComparer.Ordinal));

    public MiddlewareRegistration When(Func<HandlerDescriptor, bool> predicate)
    {
        _predicates.Add(predicate);
        return this;
    }

    public MiddlewareRegistration WithOrder(int order)
    {
        Order = order;
        return this;
    }
}

public sealed class RoutingOptions
{
    private readonly List<RoutingRule> _rules = [];

    public IReadOnlyList<RoutingRule> Rules => _rules;

    /// <summary>Sends messages matching the predicate to the given destination instead of local handlers.</summary>
    public RoutingOptions Route(Func<Type, bool> predicate, Uri destination)
    {
        _rules.Add(new RoutingRule(predicate, destination));
        return this;
    }

    public RoutingOptions Route<TMessage>(Uri destination) => Route(t => typeof(TMessage).IsAssignableFrom(t), destination);
}

public sealed record RoutingRule(Func<Type, bool> Matches, Uri Destination);

/// <summary>
/// Local queues. Queue names are case-insensitive: a queue travels as the host of its destination URI (<c>local://billing</c>), which is
/// lower-cased — <c>Queue("Billing")</c> and a handler assigned to <c>"billing"</c> are the same queue. A name must be a valid URI host
/// (letters, digits, <c>-</c>, <c>.</c>, <c>_</c>).
/// </summary>
public sealed class LocalTransportOptions
{
    public const string DefaultQueue = "default";

    private readonly ConcurrentDictionary<string, LocalQueueOptions> _queues = new(StringComparer.OrdinalIgnoreCase);
    private readonly List<Func<HandlerDescriptor, string?>> _assignments = [];

    /// <summary>The explicitly configured queues (other queues run with the defaults of <see cref="LocalQueueOptions"/>).</summary>
    public IReadOnlyCollection<LocalQueueOptions> Queues => _queues.Values.ToArray();

    /// <summary>Configures a queue (created on the first call).</summary>
    /// <exception cref="ArgumentException">The name is not a valid queue name (see the class remarks).</exception>
    public LocalQueueOptions Queue(string name, Action<LocalQueueOptions>? configure = null)
    {
        if (ValidateQueueName(name) is { } error) throw new ArgumentException(error, nameof(name));

        var queue = _queues.GetOrAdd(name, n => new LocalQueueOptions(n));
        configure?.Invoke(queue);
        return queue;
    }

    /// <summary>Assigns handlers to local queues. The first rule that returns a name wins.</summary>
    public LocalTransportOptions AssignQueue(Func<HandlerDescriptor, string?> assignment)
    {
        _assignments.Add(assignment);
        return this;
    }

    public string QueueFor(HandlerDescriptor handler) =>
        _assignments.Select(a => a(handler)).FirstOrDefault(q => q is not null) ?? DefaultQueue;

    /// <summary>Options of a queue (case-insensitive): the configured ones, else defaults. A lookup only — it never adds a queue.</summary>
    public LocalQueueOptions GetQueue(string name) => _queues.TryGetValue(name, out var queue) ? queue : new LocalQueueOptions(name);

    /// <summary>Null when <paramref name="name"/> is a valid queue name, else the reason.</summary>
    public static string? ValidateQueueName(string? name)
    {
        if (string.IsNullOrWhiteSpace(name)) return "a local queue name must not be empty";
        if (!name.All(c => char.IsAsciiLetterOrDigit(c) || c is '-' or '.' or '_'))
            return $"local queue name '{name}' may contain only ASCII letters, digits, '-', '.' and '_' (it is the host of a local:// URI)";
        return null;
    }
}

public sealed class LocalQueueOptions(string name)
{
    public string Name { get; } = name;

    /// <summary>How many messages from the queue are processed in parallel.</summary>
    public int MaxParallelism { get; set; } = Environment.ProcessorCount;
}
