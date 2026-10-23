using System.Collections.Concurrent;
using System.Reflection;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Identities;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>
/// Identities of saga types: <see cref="SagaIdentityAttribute"/> → convention (<c>o.Identities</c> namespace mapping, kebab-case class name
/// without <see cref="IdentityOptions.SagaSuffixes"/>) → CLR full name. The identity is the key of stored state (JSON stores), associations,
/// saga-stack entries and saga-scoped schedule keys; earlier identities (<see cref="IdentityOptions.Renamed"/>, <see cref="RenamedFromAttribute"/>)
/// are still read and moved to the current one.
/// </summary>
public sealed class SagaIdentities(MessengerOptions options, MessengerIdentities names)
{
    private readonly ConcurrentDictionary<Type, TypeIdentity> _identities = new();
    private readonly ConcurrentDictionary<Type, IReadOnlyList<string>> _previous = new();

    public TypeIdentity Identity(Type sagaType) => _identities.GetOrAdd(sagaType, type =>
        names.ForType(type, type.GetCustomAttribute<SagaIdentityAttribute>(false)?.Name, options.Identities.SagaSuffixes));

    /// <summary>The current identity of the saga type.</summary>
    public string Of(Type sagaType) => Identity(sagaType).Name;

    /// <summary>Earlier identities of the saga type (renames), without the current one.</summary>
    public IReadOnlyList<string> PreviousOf(Type sagaType) => _previous.GetOrAdd(sagaType, type => names.Previous(Of(type), type));

    /// <summary>The current identity followed by the earlier ones.</summary>
    public IReadOnlyList<string> AllOf(Type sagaType) => [Of(sagaType), .. PreviousOf(sagaType)];

    /// <summary>A stored saga type name (e.g. in a saga-stack entry) denotes <paramref name="sagaType"/>.</summary>
    public bool Matches(Type sagaType, string storedName) => storedName == Of(sagaType) || PreviousOf(sagaType).Contains(storedName);

    /// <summary>Schedule key of a message a saga recorded with a key (<c>saga:{saga identity}:{saga id}:{key}</c>), e.g. to cancel it from outside.</summary>
    public string ScheduleKey(Type sagaType, object sagaId, string key) => SagaScheduleKeys.For(Of(sagaType), SagaAssociation.FormatValue(sagaId), key);

    public string ScheduleKey<TSaga>(object sagaId, string key) where TSaga : Saga => ScheduleKey(typeof(TSaga), sagaId, key);
}

/// <summary>
/// Startup checks of saga identities (CQRS016): no two saga types with one identity (current, or an earlier one both were renamed from),
/// no ':' or whitespace, a warning for CLR-name identities.
/// </summary>
public sealed class SagaIdentityValidator(SagaIdentities identities) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        var sagaTypes = SagaTypes(handlers);

        foreach (var type in sagaTypes.Where(t => identities.Of(t) is var name && (name.Contains(':') || name.Any(char.IsWhiteSpace))))
            diagnostics.Error(SagaDiagnosticCodes.SagaIdentity, $"Saga '{type.FullName}' has an invalid identity '{identities.Of(type)}' (no ':' or whitespace).");

        foreach (var group in sagaTypes.GroupBy(identities.Of, StringComparer.Ordinal).Where(g => g.Count() > 1))
            diagnostics.Error(SagaDiagnosticCodes.SagaIdentity,
                $"Saga identity '{group.Key}' is used by more than one saga: {string.Join(", ", group.Select(t => t.FullName))}. " +
                "Give them distinct [SagaIdentity(\"module.name\")] (or adjust the namespace mapping in o.Identities).");

        var current = sagaTypes.Select(identities.Of).ToHashSet(StringComparer.Ordinal);
        foreach (var type in sagaTypes)
        {
            foreach (var previous in identities.PreviousOf(type).Where(current.Contains))
                diagnostics.Error(SagaDiagnosticCodes.SagaIdentity,
                    $"Saga '{type.FullName}' was renamed from '{previous}', but that is the identity of another saga — the rename would take over its state.");
        }

        foreach (var group in sagaTypes.SelectMany(t => identities.PreviousOf(t).Select(previous => (Previous: previous, Type: t)))
                     .Where(p => !current.Contains(p.Previous))
                     .GroupBy(p => p.Previous, StringComparer.Ordinal)
                     .Where(g => g.Count() > 1))
            diagnostics.Error(SagaDiagnosticCodes.SagaIdentity,
                $"Sagas {string.Join(", ", group.Select(p => p.Type.FullName))} were all renamed from '{group.Key}' — only one of them can take over " +
                "its stored state, associations and schedule keys. Declare the rename for one saga only.");

        var fallbacks = sagaTypes.Where(t => !identities.Identity(t).IsStable).Select(t => t.FullName).Order(StringComparer.Ordinal).ToArray();
        if (fallbacks.Length > 0)
            diagnostics.Warning(SagaDiagnosticCodes.SagaIdentity,
                "These sagas have no stable identity — their CLR name keys the stored state, associations and schedule keys, so renaming or moving " +
                $"them orphans every running instance: {string.Join(", ", fallbacks)}. Map their namespace with o.Identities.Namespace(...) or add [SagaIdentity(\"module.name\")].");
    }

    internal static Type[] SagaTypes(IEnumerable<HandlerDescriptor> handlers) => handlers
        .Where(h => h.Kind is CqrsHandlerKinds.Saga or CqrsHandlerKinds.SagaStart)
        .Select(h => h.HandlerType)
        .Distinct()
        .ToArray();
}

/// <summary>Saga identities for snapshots (<c>IdentitySnapshot</c>).</summary>
public sealed class SagaIdentityCatalog(IHandlerRegistry handlers, SagaIdentities identities) : IIdentityCatalog
{
    public IEnumerable<IdentityEntry> GetIdentities() =>
        SagaIdentityValidator.SagaTypes(handlers.Handlers.Select(h => h.Descriptor))
            .Select(t => new IdentityEntry(IdentityKinds.Saga, identities.Of(t), t.FullName ?? t.Name, identities.PreviousOf(t)));
}
