using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>
/// Handlers on sagas (see <see cref="CqrsOptions.Sagas"/>):
/// <list type="bullet">
/// <item>static <c>Start</c>/<c>StartAsync</c> → <see cref="CqrsHandlerKinds.SagaStart"/>: returns the new saga (<c>TSaga</c>, <c>Task&lt;TSaga&gt;</c>,
/// <c>ValueTask&lt;TSaga&gt;</c>), which is stored via <see cref="IEntityStore{TEntity}.AddAsync"/>,</item>
/// <item>instance <c>Handle</c>/<c>HandleAsync</c> → <see cref="CqrsHandlerKinds.Saga"/>: returns nothing (<c>void</c>, <c>Task</c>, <c>ValueTask</c>);
/// the saga is loaded by correlation, then updated on success or removed (after <see cref="Saga.MarkCompleted"/>).</item>
/// </list>
/// Outgoing messages are recorded on the saga (<c>Send</c>, <c>Publish</c>, <c>Schedule</c>, <c>CancelSchedule</c>), not returned —
/// any other return type is a startup error (<see cref="SagaDiagnosticCodes.ReturnType"/>).
/// Static <c>NotFound</c> methods are not handlers — <see cref="SagaMiddleware"/> calls them when the saga does not exist.
/// </summary>
public sealed class SagaHandlerSource(CqrsOptions options, SagaIdentities identities) : IHandlerSource
{
    public const string StartMethodName = "Start";
    public const string StartAsyncMethodName = "StartAsync";
    public const string NotFoundMethodName = "NotFound";

    private const BindingFlags MethodFlags = BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    private static readonly string[] SuspiciousPrefixes = ["Handle", "Start", "NotFound"];

    public IEnumerable<HandlerDescriptor> Discover(HandlerDiscoveryContext context)
    {
        var handleNames = context.Options.Discovery.MethodNames;

        foreach (var sagaType in context.Types.Where(options.IsSaga))
        {
            var type = MessengerTrimming.Preserved(sagaType);
            foreach (var method in type.GetMethods(MethodFlags))
            {
                if (method.IsSpecialName || method.IsDefined(typeof(NotHandlerAttribute), false))
                    continue;

                var isStart = method.Name is StartMethodName or StartAsyncMethodName;
                var isHandle = handleNames.Contains(method.Name);

                if (method.Name == NotFoundMethodName)
                {
                    if (!method.IsStatic || method.GetParameters().Length == 0)
                        context.Diagnostics.Error(SagaDiagnosticCodes.SagaMethod,
                            $"'{type.FullName}.{method.Name}' must be a static method whose first parameter is the message.");
                    continue;
                }

                if (!isStart && !isHandle)
                {
                    if (SuspiciousPrefixes.Any(p => method.Name.StartsWith(p, StringComparison.Ordinal)))
                        context.Diagnostics.Report(options.SuspiciousAggregateMethodSeverity, SagaDiagnosticCodes.SuspiciousSagaMethod,
                            $"Public method '{type.FullName}.{method.Name}' on saga looks like a message handler but its name is not one of " +
                            $"[{StartMethodName}, {StartAsyncMethodName}, {string.Join(", ", handleNames)}, {NotFoundMethodName}], so it will never be called. " +
                            "Rename it or mark it [NotHandler].");
                    continue;
                }

                if (isStart != method.IsStatic)
                {
                    context.Diagnostics.Error(SagaDiagnosticCodes.SagaMethod, isStart
                        ? $"Saga start method '{type.FullName}.{method.Name}' must be static (it creates the saga)."
                        : $"Saga handler method '{type.FullName}.{method.Name}' must be an instance method (the saga is loaded by its id).");
                    continue;
                }

                var parameters = method.GetParameters();
                if (parameters.Length == 0)
                {
                    context.Diagnostics.Error(DiagnosticCodes.MissingMessageParameter,
                        $"Saga method '{type.FullName}.{method.Name}' has no message parameter.");
                    continue;
                }

                if (!HasValidReturnType(method, type, isStart))
                {
                    context.Diagnostics.Error(SagaDiagnosticCodes.ReturnType, isStart
                        ? $"Saga start method '{type.FullName}.{method.Name}' must return the new saga ({type.Name}, Task<{type.Name}> or ValueTask<{type.Name}>), " +
                          $"not '{method.ReturnType.Name}'. Record outgoing messages on the saga (Send/Publish/Schedule) instead of returning them."
                        : $"Saga handler method '{type.FullName}.{method.Name}' must return void, Task or ValueTask, not '{method.ReturnType.Name}'. " +
                          "Record outgoing messages on the saga (Send/Publish/Schedule) instead of returning them.");
                    continue;
                }

                var descriptor = new HandlerDescriptor(parameters[0].ParameterType, type, method)
                {
                    Kind = isStart ? CqrsHandlerKinds.SagaStart : CqrsHandlerKinds.Saga,
                    Source = nameof(SagaHandlerSource),
                    // handler ids of a saga are {saga identity}:{message identity}
                    TypeIdentity = identities.Of(type),
                };

                if (!isStart && FindNotFound(type, descriptor.MessageType) is { } notFound)
                    descriptor.Properties[SagaHandlerProperties.NotFound] = notFound;
                if (!isStart && (method.GetCustomAttribute<SagaNotFoundAttribute>() ?? type.GetCustomAttribute<SagaNotFoundAttribute>()) is { } behavior)
                    descriptor.Properties[SagaHandlerProperties.NotFoundBehavior] = behavior.Behavior;

                yield return descriptor;
            }
        }
    }

    private static bool HasValidReturnType(MethodInfo method, Type sagaType, bool isStart)
    {
        var type = method.ReturnType;
        if (!isStart)
            return type == typeof(void) || type == typeof(Task) || type == typeof(ValueTask);

        if (type.IsGenericType && (type.GetGenericTypeDefinition() == typeof(Task<>) || type.GetGenericTypeDefinition() == typeof(ValueTask<>)))
            type = type.GetGenericArguments()[0];

        return sagaType.IsAssignableFrom(type);
    }

    private static MethodInfo? FindNotFound([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] Type sagaType, Type messageType) =>
        sagaType.GetMethods(BindingFlags.Public | BindingFlags.Static)
            .Where(m => m.Name == NotFoundMethodName && m.GetParameters() is [var first, ..] && first.ParameterType.IsAssignableFrom(messageType))
            // the most specific message type wins
            .OrderBy(m => m.GetParameters()[0].ParameterType == messageType ? 0 : 1)
            .FirstOrDefault();
}

public static class SagaHandlerProperties
{
    /// <summary><see cref="MethodInfo"/> of the static <c>NotFound</c> method for the handler's message.</summary>
    public const string NotFound = "cqrs.saga.not-found";

    /// <summary><see cref="SagaNotFoundBehavior"/> from <see cref="SagaNotFoundAttribute"/> (method, else class); absent = <see cref="CqrsOptions.SagaNotFound"/>.</summary>
    public const string NotFoundBehavior = "cqrs.saga.not-found-behavior";

    /// <summary><see cref="SagaLoader"/> that loads the saga(s) for a message (set by <see cref="SagaTargetBinder"/>).</summary>
    public const string Loader = "cqrs.saga.loader";

    /// <summary>Association key (message member) of a handler marked <see cref="AssociatedByAttribute"/>.</summary>
    public const string AssociationKey = "cqrs.saga.association-key";
}

/// <summary>Finds the message member carrying the saga correlation.</summary>
public interface ISagaCorrelationResolver
{
    /// <returns>The member name, or null.</returns>
    string? Resolve(Type messageType, Type sagaType);
}

/// <summary>Order: <see cref="SagaIdAttribute"/> → <c>{NameWithoutSagaSuffix}Id</c> → <c>{SagaName}Id</c> → <c>SagaId</c> → <c>Id</c>.</summary>
public sealed class ConventionSagaCorrelationResolver : ISagaCorrelationResolver
{
    private const BindingFlags Flags = BindingFlags.Public | BindingFlags.Instance;

    public string? Resolve(Type messageType, Type sagaType)
    {
        var type = MessengerTrimming.Preserved(messageType);
        var attributed = type.GetProperties(Flags).Concat<MemberInfo>(type.GetFields(Flags))
            .FirstOrDefault(m => m.IsDefined(typeof(SagaIdAttribute), true));
        if (attributed is not null) return attributed.Name;

        var name = sagaType.Name;
        string[] candidates = name.EndsWith("Saga", StringComparison.Ordinal) && name.Length > 4
            ? [name[..^4] + "Id", name + "Id", "SagaId", "Id"]
            : [name + "Id", "SagaId", "Id"];

        return candidates.FirstOrDefault(c => type.GetProperty(c, Flags) is not null || type.GetField(c, Flags) is not null);
    }
}

public static class SagaDiagnosticCodes
{
    /// <summary>A method on a saga looks like a handler but does not follow the convention.</summary>
    public const string SuspiciousSagaMethod = "CQRS010";

    /// <summary>Invalid saga method signature (Start must be static, Handle an instance method, NotFound static with the message).</summary>
    public const string SagaMethod = "CQRS011";

    /// <summary>The message has no member with the saga correlation (or the member named in <see cref="AssociatedByAttribute"/>).</summary>
    public const string MissingCorrelation = "CQRS012";

    /// <summary>The saga id type cannot be restored from the string form kept in <see cref="ISagaAssociationStore"/>.</summary>
    public const string AssociationId = "CQRS013";

    /// <summary>A saga <c>Start</c> does not return the saga, or a saga <c>Handle</c> returns a value (messages are recorded, not returned).</summary>
    public const string ReturnType = "CQRS014";

    /// <summary>Saga state versioning: upcaster for an unknown saga/version, gap or duplicate in the chain.</summary>
    public const string StateVersioning = "CQRS015";

    /// <summary>Saga identity collision or invalid identity (error), or a saga without a stable identity (warning).</summary>
    public const string SagaIdentity = "CQRS016";
}
