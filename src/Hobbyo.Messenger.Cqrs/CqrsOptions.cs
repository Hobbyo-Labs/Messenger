using System.Diagnostics.CodeAnalysis;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Cqrs.Entities;

namespace Hobbyo.Messenger.Cqrs;

public sealed class CqrsOptions
{
    private readonly List<Func<Type, bool>> _commands = [t => typeof(ICommand).IsAssignableFrom(t)];
    private readonly List<Func<Type, bool>> _queries = [t => ImplementsOpenGeneric(t, typeof(IQuery<>))];
    private readonly List<Func<Type, bool>> _events = [t => typeof(IEvent).IsAssignableFrom(t)];
    // Concrete subclasses of the library Aggregate<TId, TEvent> are aggregates by default.
    private readonly List<Func<Type, bool>> _aggregates = [t => !t.ContainsGenericParameters && InheritsOpenGeneric(t, typeof(Aggregate<,>))];
    private readonly List<Func<Type, bool>> _sagas = [t => typeof(Saga).IsAssignableFrom(t)];
    private readonly List<DomainEventSource> _domainEventSources = [];
    private readonly Dictionary<Type, EntityAccessor> _entityAccessors = [];

    /// <summary>Prefixes of aggregate methods that "look like a handler" (CQRS001). Narrower than for handlers — aggregates have plenty of public methods.</summary>
    public HashSet<string> SuspiciousAggregateMethodPrefixes { get; } = new(StringComparer.Ordinal) { "Handle" };

    public DiagnosticSeverity SuspiciousAggregateMethodSeverity { get; set; } = DiagnosticSeverity.Error;

    /// <summary>Commands and queries must have exactly one handler.</summary>
    public DiagnosticSeverity SingleHandlerRuleSeverity { get; set; } = DiagnosticSeverity.Error;

    /// <summary>Id type of an entity (for <see cref="IEntityLoader{TEntity,TId}"/>). Default: the type of the <c>Id</c> property.</summary>
    public Func<Type, Type?> EntityIdType { get; set; } = t => MessengerTrimming.Preserved(t).GetProperty("Id")?.PropertyType;

    public IReadOnlyList<DomainEventSource> DomainEventSources => _domainEventSources;

    internal IReadOnlyDictionary<Type, EntityAccessor> EntityAccessors => _entityAccessors;

    /// <summary>
    /// Declares an entity (aggregate, saga in the entity store) loaded through <see cref="IEntityLoader{TEntity,TId}"/> and stored through
    /// <see cref="IEntityStore{TEntity}"/> from DI, so it is accessed through typed code. Required under Native AOT — generic code for
    /// undeclared entities cannot be made at runtime there (startup error CQRS006 names the missing line); optional with the JIT.
    /// </summary>
    public CqrsOptions Entity<TEntity, [DynamicallyAccessedMembers(
        DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.PublicProperties)] TId>()
        where TEntity : class
    {
        _entityAccessors[typeof(TEntity)] = new EntityAccessor<TEntity, TId>();
        return this;
    }

    /// <summary>Additional convention for commands (besides <see cref="ICommand"/>).</summary>
    public CqrsOptions Commands(Func<Type, bool> predicate)
    {
        _commands.Add(predicate);
        return this;
    }

    public CqrsOptions Queries(Func<Type, bool> predicate)
    {
        _queries.Add(predicate);
        return this;
    }

    public CqrsOptions Events(Func<Type, bool> predicate)
    {
        _events.Add(predicate);
        return this;
    }

    /// <summary>Which types are aggregates — their <c>Handle</c> methods become handlers.</summary>
    public CqrsOptions Aggregates(Func<Type, bool> predicate)
    {
        _aggregates.Add(predicate);
        return this;
    }

    /// <summary>Aggregates = subclasses of the given type (also an open generic, e.g. <c>typeof(Aggregate&lt;&gt;)</c>).</summary>
    public CqrsOptions AggregatesDerivedFrom(Type baseType) => Aggregates(t => t != baseType && (baseType.IsGenericTypeDefinition
        ? InheritsOpenGeneric(t, baseType)
        : baseType.IsAssignableFrom(t)));

    /// <summary>Custom extraction of domain events from entities (for entities that don't implement <see cref="IHasDomainEvents"/>).</summary>
    public CqrsOptions DomainEventsFrom<TEntity>(Func<TEntity, IEnumerable<object>> dequeue)
    {
        _domainEventSources.Add(new DomainEventSource(typeof(TEntity), e => dequeue((TEntity)e)));
        return this;
    }

    public bool IsAggregate(Type type) => type is { IsClass: true, IsAbstract: false } && _aggregates.Any(p => p(type));

    /// <summary>Which types are sagas. Default: subclasses of <see cref="Saga"/>.</summary>
    public CqrsOptions Sagas(Func<Type, bool> predicate)
    {
        _sagas.Add(predicate);
        return this;
    }

    public bool IsSaga(Type type) => type is { IsClass: true, IsAbstract: false } && _sagas.Any(p => p(type));

    /// <summary>
    /// Maintain the causal saga stack (<see cref="Sagas.SagaStack"/>) and use it as the fallback correlation: a saga handler whose
    /// message has no correlation member (or its value is null) gets the innermost saga of its type the message was caused by.
    /// With it on, a saga handler without a correlation member is valid (CQRS012 is reported only when it is off). Default: true.
    /// </summary>
    public bool SagaStackCorrelation { get; set; } = true;

    /// <summary>
    /// What happens to a message for a saga handler when no saga is found and the saga has no matching static <c>NotFound</c> method.
    /// Default: <see cref="SagaNotFoundBehavior.Warn"/> (acknowledged, logged as a Warning). Override per saga or per <c>Handle</c> method
    /// with <see cref="SagaNotFoundAttribute"/>.
    /// </summary>
    public SagaNotFoundBehavior SagaNotFound { get; set; } = SagaNotFoundBehavior.Warn;

    /// <summary>Where saga state is stored (default: the JSON store) and migrations between stores.</summary>
    public Sagas.SagaStoreOptions SagaStorage { get; } = new();

    public MessageRole GetRole(Type messageType) =>
        _commands.Any(p => p(messageType)) ? MessageRole.Command
        : _queries.Any(p => p(messageType)) ? MessageRole.Query
        : _events.Any(p => p(messageType)) ? MessageRole.Event
        : MessageRole.Unknown;

    internal static bool ImplementsOpenGeneric(Type type, Type openGeneric) =>
        MessengerTrimming.Preserved(type).GetInterfaces().Any(i => i.IsGenericType && i.GetGenericTypeDefinition() == openGeneric);

    internal static Type? GetQueryResultType(Type type) =>
        MessengerTrimming.Preserved(type).GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IQuery<>))?.GetGenericArguments()[0];

    private static bool InheritsOpenGeneric(Type type, Type openGeneric)
    {
        for (var current = type.BaseType; current is not null; current = current.BaseType)
        {
            if (current.IsGenericType && current.GetGenericTypeDefinition() == openGeneric)
                return true;
        }

        return false;
    }
}

public sealed record DomainEventSource(Type EntityType, Func<object, IEnumerable<object>> Dequeue);

public static class CqrsHandlerKinds
{
    /// <summary>Instance <c>Handle</c> on an aggregate — the aggregate is loaded by the id in the message.</summary>
    public const string Aggregate = "aggregate";

    /// <summary>Static <c>Handle</c> on an aggregate that creates the aggregate.</summary>
    public const string AggregateFactory = "aggregate-factory";

    /// <summary><c>ExecuteAsync</c> use case (<c>UseCase&lt;TInput&gt;</c>).</summary>
    public const string UseCase = "use-case";

    /// <summary><c>On(TEvent)</c> method on a use case — inline-only, invoked by the domain event dispatcher.</summary>
    public const string UseCaseListener = "use-case-listener";

    /// <summary>Instance <c>Handle</c> on a saga — the saga is loaded by the correlation in the message.</summary>
    public const string Saga = "saga";

    /// <summary>Static <c>Start</c> on a saga that creates the saga.</summary>
    public const string SagaStart = "saga-start";
}

public static class CqrsHandlerProperties
{
    public const string Role = "cqrs.role";
    public const string AggregateType = "cqrs.aggregate";

    public static MessageRole GetRole(this HandlerDescriptor handler) =>
        handler.Properties.TryGetValue(Role, out var role) ? (MessageRole)role : MessageRole.Unknown;

    public static bool IsCommand(this HandlerDescriptor handler) => handler.GetRole() == MessageRole.Command;

    public static bool IsQuery(this HandlerDescriptor handler) => handler.GetRole() == MessageRole.Query;

    public static bool IsEvent(this HandlerDescriptor handler) => handler.GetRole() == MessageRole.Event;

    public static Type? GetAggregateType(this HandlerDescriptor handler) =>
        handler.Properties.TryGetValue(AggregateType, out var type) ? (Type)type : null;
}
