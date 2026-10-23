using System.Collections;
using System.Text.Json.Nodes;
using Hobbyo.Messenger.Handlers;
using Microsoft.Extensions.DependencyInjection;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>Turns saga state into text and back (JSON saga stores). Replaceable through DI.</summary>
public interface ISagaSerializer
{
    string Serialize(Saga saga);

    Saga Deserialize(Type sagaType, string state);
}

/// <summary>
/// System.Text.Json with rules that fit sagas written like aggregates:
/// <list type="bullet">
/// <item>public properties are stored, including ones with a private/protected/init setter,</item>
/// <item>get-only mutable collections (<c>public HashSet&lt;Guid&gt; Pending { get; } = [];</c>) are populated,</item>
/// <item>a non-public parameterless constructor is used when there is no public one,</item>
/// <item>the runtime state of <see cref="Saga"/> itself (completion flag, recorded messages, association changes) is never stored.</item>
/// </list>
/// Fields and computed (get-only, non-collection) properties are not stored. Pass custom <see cref="JsonSerializerOptions"/> to change the rules.
/// </summary>
public sealed class SystemTextJsonSagaSerializer : ISagaSerializer
{
    private readonly JsonSerializerOptions _options;

    public SystemTextJsonSagaSerializer() : this(null) { }

    public SystemTextJsonSagaSerializer(JsonSerializerOptions? options)
    {
        _options = options ?? new JsonSerializerOptions(JsonSerializerDefaults.General)
        {
            TypeInfoResolver = new DefaultJsonTypeInfoResolver { Modifiers = { SagaModifier } },
        };
    }

    public string Serialize(Saga saga) => JsonSerializer.Serialize(saga, saga.GetType(), _options);

    public Saga Deserialize(Type sagaType, string state) =>
        JsonSerializer.Deserialize(state, sagaType, _options) as Saga
        ?? throw new MessengerException($"Stored state of saga '{sagaType.Name}' deserialized to null.");

    private static void SagaModifier(JsonTypeInfo info)
    {
        if (info.Kind != JsonTypeInfoKind.Object || !typeof(Saga).IsAssignableFrom(info.Type)) return;

        if (info.CreateObject is null && info.Type.GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic, Type.EmptyTypes) is { } constructor)
            info.CreateObject = () => constructor.Invoke(null);

        for (var i = info.Properties.Count - 1; i >= 0; i--)
        {
            var property = info.Properties[i];
            if (property.AttributeProvider is not PropertyInfo member) continue;

            if (member.DeclaringType == typeof(Saga))
            {
                info.Properties.RemoveAt(i);
                continue;
            }

            if (property.Set is null && member.GetSetMethod(nonPublic: true) is { } setter)
                property.Set = (target, value) => setter.Invoke(target, [value]);
            else if (property.Set is null && IsMutableCollection(member.PropertyType))
                property.ObjectCreationHandling = JsonObjectCreationHandling.Populate;
            else if (property.Set is null)
                info.Properties.RemoveAt(i); // computed (get-only) — derived from the stored state
        }
    }

    private static bool IsMutableCollection(Type type) =>
        !type.IsArray && (typeof(IList).IsAssignableFrom(type) || typeof(IDictionary).IsAssignableFrom(type) ||
                          type.GetInterfaces().Any(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(ICollection<>)));
}

/// <summary>Known <see cref="ISagaStateUpcaster"/>s (scanned assemblies + DI). Replaceable.</summary>
public interface ISagaStateUpcasterRegistry
{
    IReadOnlyList<ISagaStateUpcaster> Upcasters { get; }

    ISagaStateUpcaster? Find(Type sagaType, int fromVersion);
}

public sealed class SagaStateUpcasterRegistry : ISagaStateUpcasterRegistry
{
    private readonly Lazy<IReadOnlyList<ISagaStateUpcaster>> _upcasters;

    public SagaStateUpcasterRegistry(Configuration.MessengerOptions options, IServiceProvider services, IEnumerable<ISagaStateUpcaster> registered)
    {
        _upcasters = new Lazy<IReadOnlyList<ISagaStateUpcaster>>(() =>
        {
            var upcasting = options.Upcasting;
            var assemblies = upcasting.Assemblies.AsEnumerable();
            if (upcasting.DiscoverInScannedAssemblies) assemblies = assemblies.Concat(options.Discovery.ScannedAssemblies);

            var list = registered.ToList();
            foreach (var type in assemblies.Distinct().SelectMany(LoadableTypes))
            {
                if (type is not { IsClass: true, IsAbstract: false, ContainsGenericParameters: false } ||
                    !typeof(ISagaStateUpcaster).IsAssignableFrom(type) ||
                    list.Any(u => u.GetType() == type))
                    continue;

                list.Add((ISagaStateUpcaster)ActivatorUtilities.CreateInstance(services, type));
            }

            return list;
        });
    }

    public IReadOnlyList<ISagaStateUpcaster> Upcasters => _upcasters.Value;

    public ISagaStateUpcaster? Find(Type sagaType, int fromVersion) =>
        _upcasters.Value.FirstOrDefault(u => u.SagaType == sagaType && u.FromVersion == fromVersion);

    private static IEnumerable<Type> LoadableTypes(Assembly assembly)
    {
        try
        {
            return assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            return ex.Types.Where(t => t is not null)!;
        }
    }
}

/// <summary>
/// Saga state as stored by JSON saga stores: the <see cref="ISagaSerializer"/> output plus the state version
/// (<see cref="SagaVersionAttribute"/>) in a <c>"$version"</c> property — written only from version 2, so version 1 state stays plain JSON.
/// Loading older state runs the <see cref="ISagaStateUpcaster"/> chain first. Independent of the serializer, so replacing
/// <see cref="ISagaSerializer"/> keeps versioning.
/// </summary>
public sealed class SagaStateCodec(ISagaSerializer serializer, ISagaStateUpcasterRegistry upcasters)
{
    public const string VersionProperty = "$version";

    /// <summary>Codec without state upcasters (tests, tools).</summary>
    public SagaStateCodec(ISagaSerializer serializer) : this(serializer, NoUpcasters.Instance) { }

    public string Serialize(Saga saga)
    {
        var state = serializer.Serialize(saga);
        var version = SagaVersionAttribute.Of(saga.GetType());
        if (version == 1) return state;

        var stored = JsonNode.Parse(state) as JsonObject
                     ?? throw new MessengerException($"State of saga '{saga.GetType().Name}' is not a JSON object, so it cannot carry a version.");
        var versioned = new JsonObject { [VersionProperty] = version };
        foreach (var name in stored.Select(p => p.Key).ToArray())
        {
            var value = stored[name];
            stored.Remove(name);
            versioned[name] = value;
        }

        return versioned.ToJsonString();
    }

    public Saga Deserialize(Type sagaType, string state)
    {
        var current = SagaVersionAttribute.Of(sagaType);
        if (current == 1 && !state.Contains($"\"{VersionProperty}\"", StringComparison.Ordinal))
            return serializer.Deserialize(sagaType, state);

        var node = JsonNode.Parse(state) as JsonObject
                   ?? throw new MessengerException($"Stored state of saga '{sagaType.Name}' is not a JSON object.");
        var stored = node[VersionProperty]?.GetValue<int>() ?? 1;
        node.Remove(VersionProperty);

        if (stored > current)
            throw new SagaStateVersionTooNewException(sagaType, stored, current);

        JsonNode upcast = node;
        for (; stored < current; stored++)
        {
            var step = upcasters.Find(sagaType, stored)
                       ?? throw new MessengerException($"No saga state upcaster converts '{sagaType.Name}' v{stored} to v{stored + 1}.");
            upcast = step.Upcast(upcast);
        }

        return serializer.Deserialize(sagaType, upcast.ToJsonString());
    }

    private sealed class NoUpcasters : ISagaStateUpcasterRegistry
    {
        public static readonly NoUpcasters Instance = new();

        public IReadOnlyList<ISagaStateUpcaster> Upcasters => [];

        public ISagaStateUpcaster? Find(Type sagaType, int fromVersion) => null;
    }
}

/// <summary>Stored saga state is newer than this deployment knows. Retried with a cooldown by the default error policy.</summary>
public sealed class SagaStateVersionTooNewException(Type sagaType, int storedVersion, int knownVersion)
    : MessengerException($"Stored state of saga '{sagaType.Name}' is v{storedVersion}, this deployment knows only up to v{knownVersion}.")
{
    public Type SagaType { get; } = sagaType;

    public int StoredVersion { get; } = storedVersion;

    public int KnownVersion { get; } = knownVersion;
}

/// <summary>
/// CQRS015: for every saga with handlers the state upcasters form a complete chain from the lowest declared version to the current one
/// (<see cref="SagaVersionAttribute"/>); upcasters must target a saga type and a version below its current one; no duplicates.
/// </summary>
public sealed class SagaStateVersioningValidator(ISagaStateUpcasterRegistry upcasters) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        var sagas = handlers.Where(h => h.Kind is CqrsHandlerKinds.Saga or CqrsHandlerKinds.SagaStart).Select(h => h.HandlerType).ToHashSet();

        foreach (var upcaster in upcasters.Upcasters)
        {
            if (!typeof(Saga).IsAssignableFrom(upcaster.SagaType))
                diagnostics.Error(SagaDiagnosticCodes.StateVersioning,
                    $"Saga state upcaster '{upcaster.GetType().FullName}' targets '{upcaster.SagaType.Name}', which is not a saga.");
            else if (upcaster.FromVersion < 1 || upcaster.FromVersion >= SagaVersionAttribute.Of(upcaster.SagaType))
                diagnostics.Error(SagaDiagnosticCodes.StateVersioning,
                    $"Saga state upcaster '{upcaster.GetType().FullName}' converts '{upcaster.SagaType.Name}' v{upcaster.FromVersion}, " +
                    $"but the saga is v{SagaVersionAttribute.Of(upcaster.SagaType)} ([SagaVersion]).");
        }

        foreach (var saga in sagas)
        {
            var current = SagaVersionAttribute.Of(saga);
            var steps = upcasters.Upcasters.Where(u => u.SagaType == saga && u.FromVersion >= 1 && u.FromVersion < current).ToArray();
            if (steps.Length == 0) continue; // a saga introduced at its current version — nothing old to read

            for (var version = steps.Min(s => s.FromVersion); version < current; version++)
            {
                var count = steps.Count(s => s.FromVersion == version);
                if (count == 0)
                    diagnostics.Error(SagaDiagnosticCodes.StateVersioning, $"Saga '{saga.Name}' has state upcasters, but none converts v{version} → v{version + 1}.");
                else if (count > 1)
                    diagnostics.Error(SagaDiagnosticCodes.StateVersioning, $"Saga '{saga.Name}' v{version} state is upcast by more than one upcaster.");
            }
        }
    }
}
