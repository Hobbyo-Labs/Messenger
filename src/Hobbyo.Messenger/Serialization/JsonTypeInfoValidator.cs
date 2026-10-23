using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Serialization;

/// <summary>A type that must have JSON metadata in the chain (<see cref="SerializationOptions.JsonTypeInfoResolver"/>), and why — for MSG015.</summary>
public sealed record JsonTypeRequirement(Type Type, string Reason);

/// <summary>
/// Contributes types that are serialized with the messenger's JSON chain besides the messages it knows on its own (e.g. saga states of a JSON
/// saga store, messages of a durable local queue). Register with <c>TryAddEnumerable</c>; checked by <see cref="JsonTypeInfoValidator"/>.
/// </summary>
public interface IJsonTypeRequirementSource
{
    /// <param name="handlers">The discovered handlers (the registry is still being built — do not resolve it).</param>
    IEnumerable<JsonTypeRequirement> GetRequiredTypes(IReadOnlyList<HandlerDescriptor> handlers);
}

/// <summary>
/// MSG015: when reflection-based JSON is off (<see cref="SerializationOptions.JsonReflectionFallback"/>), every type that is serialized as JSON
/// must resolve through the chain of <c>AddJsonContext</c> contexts — otherwise the first message would fail at runtime. Checked: message
/// types routed to a non-local transport (handled here or only sent), the types of the <see cref="IJsonTypeRequirementSource"/>s, and every
/// other CLR version of those messages (old payloads are read as them). Messages written by a non-JSON serializer are skipped.
/// </summary>
public sealed class JsonTypeInfoValidator(
    MessengerOptions options,
    IMessageTypeRegistry types,
    IMessageSerializerSelector serializers,
    IEnumerable<IJsonTypeRequirementSource> sources) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        if (options.Serialization.JsonReflectionFallback) return;

        var chain = options.Serialization.JsonOptions;
        var missing = new Dictionary<Type, string>();
        foreach (var (type, reason, message) in Requirements(handlers))
        {
            if (missing.ContainsKey(type)) continue;

            var resolves = !message ? chain.TryGetTypeInfo(type, out _)
                : serializers.ForMessageType(type) is not SystemTextJsonMessageSerializer json || json.CanSerialize(type);
            if (!resolves) missing[type] = reason;
        }

        if (missing.Count == 0) return;

        diagnostics.Error(DiagnosticCodes.MissingJsonTypeInfo,
            "Reflection-based JSON is off and these serialized types have no JSON metadata: " +
            string.Join(", ", missing.Select(m => $"'{m.Key.FullName}' ({m.Value})")) + ". " + Fix(missing.Keys));
    }

    /// <summary>The lines to add for the types.</summary>
    public static string Fix(IEnumerable<Type> missing) =>
        "Add " + string.Join(" ", missing.Select(t => $"[JsonSerializable(typeof({t.FullName?.Replace('+', '.') ?? t.Name}))]")) +
        " to a JsonSerializerContext of the app and register it: o.Serialization.AddJsonContext(AppJson.Default).";

    private IEnumerable<(Type Type, string Reason, bool Message)> Requirements(IReadOnlyList<HandlerDescriptor> handlers)
    {
        var identities = types.GetAll()
            .Select(i => (Identity: i, Type: types.TryResolve(i, out var type) ? type : null))
            .Where(x => x.Type is not null)
            .ToArray();
        var names = identities.GroupBy(x => x.Type!).ToDictionary(g => g.Key, g => g.First().Identity.Name);
        var direct = new List<(Type Type, string Reason, bool Message)>();

        var remoteRules = options.Routing.Rules.Where(r => !r.Destination.Scheme.Equals("local", StringComparison.OrdinalIgnoreCase)).ToArray();
        var known = handlers.Where(h => !h.IsInlineOnly).Select(h => h.MessageType)
            .Concat(names.Keys)
            .Where(t => t is { IsInterface: false, IsAbstract: false, ContainsGenericParameters: false })
            .Distinct();
        foreach (var type in known)
        {
            if (remoteRules.FirstOrDefault(r => r.Matches(type)) is { } rule)
                direct.Add((type, $"routed to {rule.Destination}", true));
        }

        direct.AddRange(sources.SelectMany(s => s.GetRequiredTypes(handlers)).Select(r => (r.Type, r.Reason, names.ContainsKey(r.Type))));

        // a stored or transported message may still arrive in an older version: its CLR versions are read as JSON too
        var versions = direct.Select(r => names.GetValueOrDefault(r.Type)).OfType<string>().Distinct(StringComparer.Ordinal)
            .SelectMany(name => types.GetVersions(name).Select(v => (v.Type, $"version {v.Identity.Version} of '{name}'", true)));

        return direct.Concat(versions);
    }
}
