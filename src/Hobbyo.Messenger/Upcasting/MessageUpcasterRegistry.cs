using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Upcasting;

/// <summary>One step of an upcasting chain.</summary>
public abstract record UpcastStep(string MessageType, int FromVersion, object Source)
{
    public int ToVersion => FromVersion + 1;

    /// <summary>Typed step: <see cref="FromType"/> instance → <see cref="ToType"/> instance.</summary>
    public sealed record Typed(string MessageType, int FromVersion, Type FromType, Type ToType, Func<object, object> Upcast, object Source)
        : UpcastStep(MessageType, FromVersion, Source);

    /// <summary>JSON step on the payload, no CLR type needed for the old version.</summary>
    public sealed record Json(string MessageType, int FromVersion, Func<JsonNode, JsonNode> Upcast, object Source)
        : UpcastStep(MessageType, FromVersion, Source);
}

/// <summary>All known upcasting steps. Replaceable (e.g. to load steps from elsewhere).</summary>
public interface IMessageUpcasterRegistry
{
    IReadOnlyList<UpcastStep> Steps { get; }

    /// <summary>Typed step whose source is <paramref name="fromType"/>, if any.</summary>
    UpcastStep.Typed? FindTyped(Type fromType);

    UpcastStep.Json? FindJson(string messageType, int fromVersion);

    /// <summary>Problems found while building the registry (invalid upcaster declarations) — reported at startup.</summary>
    IReadOnlyList<string> Errors { get; }
}

public sealed class MessageUpcasterRegistry : IMessageUpcasterRegistry
{
    private readonly Lazy<Model> _model;

    public MessageUpcasterRegistry(MessengerOptions options, IMessageTypeRegistry types, IServiceProvider services, IEnumerable<IJsonUpcaster> jsonUpcasters)
    {
        _model = new Lazy<Model>(() => Build(options, types, services, jsonUpcasters));
    }

    public IReadOnlyList<UpcastStep> Steps => _model.Value.Steps;

    public IReadOnlyList<string> Errors => _model.Value.Errors;

    public UpcastStep.Typed? FindTyped(Type fromType) => _model.Value.Typed.GetValueOrDefault(fromType);

    public UpcastStep.Json? FindJson(string messageType, int fromVersion) => _model.Value.Json.GetValueOrDefault((messageType, fromVersion));

    public static bool IsUpcasterType(Type type) =>
        type is { IsClass: true, IsAbstract: false, ContainsGenericParameters: false } &&
        (typeof(IJsonUpcaster).IsAssignableFrom(type) || TypedInterfaces(MessengerTrimming.Preserved(type)).Any());

    private static IEnumerable<Type> TypedInterfaces([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)] Type type) =>
        type.GetInterfaces().Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IUpcaster<,>));

    private static Model Build(MessengerOptions options, IMessageTypeRegistry types, IServiceProvider services, IEnumerable<IJsonUpcaster> jsonUpcasters)
    {
        var upcasting = options.Upcasting;
        var assemblies = upcasting.Assemblies.AsEnumerable();
        if (upcasting.DiscoverInScannedAssemblies) assemblies = assemblies.Concat(options.Discovery.ScannedAssemblies);

        var upcasterTypes = upcasting.Types
            .Concat(assemblies.Distinct().SelectMany(TypeScanning.GetLoadableTypes).Where(IsUpcasterType))
            .Distinct()
            .ToList();

        var errors = new List<string>();
        var steps = new List<UpcastStep>();
        var instances = new HashSet<object>(ReferenceEqualityComparer.Instance);

        foreach (var type in upcasterTypes)
        {
            object instance;
            try
            {
                instance = ActivatorUtilities.CreateInstance(services, MessengerTrimming.Preserved(type));
            }
            catch (Exception ex)
            {
                errors.Add($"{DiagnosticCodes.InvalidUpcasting}: Upcaster '{type.FullName}' cannot be created: {ex.Message}");
                continue;
            }

            AddSteps(instance, types, steps, errors);
            instances.Add(instance);
        }

        foreach (var upcaster in jsonUpcasters)
        {
            if (upcasterTypes.Contains(upcaster.GetType())) continue; // already discovered — DI registration of the same class
            AddSteps(upcaster, types, steps, errors);
        }

        var typed = new Dictionary<Type, UpcastStep.Typed>();
        var json = new Dictionary<(string, int), UpcastStep.Json>();
        foreach (var step in steps)
        {
            var duplicate = step switch
            {
                UpcastStep.Typed t => !typed.TryAdd(t.FromType, t),
                UpcastStep.Json j => !json.TryAdd((j.MessageType, j.FromVersion), j),
                _ => false,
            };
            if (duplicate)
                errors.Add($"{DiagnosticCodes.InvalidUpcasting}: More than one upcaster converts '{step.MessageType}' v{step.FromVersion} " +
                           $"(again in '{step.Source.GetType().FullName}').");
        }

        return new Model(steps, typed, json, errors);
    }

    private static void AddSteps(object upcaster, IMessageTypeRegistry types, List<UpcastStep> steps, List<string> errors)
    {
        var type = MessengerTrimming.Preserved(upcaster.GetType());

        foreach (var contract in TypedInterfaces(type))
        {
            var (from, to) = (contract.GetGenericArguments()[0], contract.GetGenericArguments()[1]);
            var fromAttribute = from.GetCustomAttribute<MessageIdentityAttribute>(false);
            var toAttribute = to.GetCustomAttribute<MessageIdentityAttribute>(false);
            if (fromAttribute is null || toAttribute is null)
            {
                errors.Add($"{DiagnosticCodes.InvalidUpcasting}: Upcaster '{type.FullName}' converts '{from.Name}' → '{to.Name}', but both types need [MessageIdentity] (same name, consecutive versions).");
                continue;
            }

            if (fromAttribute.Name != toAttribute.Name || toAttribute.Version != fromAttribute.Version + 1)
            {
                errors.Add($"{DiagnosticCodes.InvalidUpcasting}: Upcaster '{type.FullName}' converts '{fromAttribute.Name}' v{fromAttribute.Version} → " +
                           $"'{toAttribute.Name}' v{toAttribute.Version}; a step must keep the name and go to the next version.");
                continue;
            }

            _ = types.GetIdentity(from); // make the old version resolvable even if it lives outside the scanned assemblies
            _ = types.GetIdentity(to);
            if (TypedCall(type, from, to) is not { } invoke)
            {
                errors.Add($"{DiagnosticCodes.InvalidUpcasting}: Upcaster '{type.FullName}' implements IUpcaster<{from.Name}, {to.Name}>.Upcast explicitly; " +
                           "without dynamic code (Native AOT) it must be a public method.");
                continue;
            }

            steps.Add(new UpcastStep.Typed(fromAttribute.Name, fromAttribute.Version, from, to, message => invoke(upcaster, message), upcaster));
        }

        if (upcaster is IJsonUpcaster json)
        {
            if (json.ToVersion != json.FromVersion + 1 || json.FromVersion < 1 || string.IsNullOrWhiteSpace(json.MessageType))
            {
                errors.Add($"{DiagnosticCodes.InvalidUpcasting}: JSON upcaster '{type.FullName}' must convert a named message from v n ≥ 1 to v n+1 " +
                           $"(declares '{json.MessageType}' v{json.FromVersion} → v{json.ToVersion}).");
                return;
            }

            steps.Add(new UpcastStep.Json(json.MessageType, json.FromVersion, json.Upcast, upcaster));
        }
    }

    /// <summary>
    /// The typed call: a generic helper where dynamic code is available, else the upcaster's public <c>Upcast(TFrom)</c> through reflection
    /// (a generic instantiation over a value type may not exist in a Native AOT binary).
    /// </summary>
    private static Func<object, object, object>? TypedCall([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] Type upcasterType, Type from, Type to)
    {
        if (RuntimeFeature.IsDynamicCodeSupported)
            return typeof(MessageUpcasterRegistry).GetMethod(nameof(InvokeTyped), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(from, to)
                .CreateDelegate<Func<object, object, object>>();

        return ReflectionTypedCall(upcasterType, from, to);
    }

    internal static Func<object, object, object>? ReflectionTypedCall(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] Type upcasterType, Type from, Type to)
    {
        var method = upcasterType.GetMethods(BindingFlags.Public | BindingFlags.Instance).FirstOrDefault(m =>
            m.Name == nameof(IUpcaster<object, object>.Upcast) && m.ReturnType == to &&
            m.GetParameters() is [{ } parameter] && parameter.ParameterType == from);
        if (method is null) return null;

        return (upcaster, message) => method.Invoke(upcaster, BindingFlags.DoNotWrapExceptions, null, [message], null)
                                      ?? throw new MessengerException($"Upcaster '{upcaster.GetType().FullName}' returned null.");
    }

    private static object InvokeTyped<TFrom, TTo>(object upcaster, object message) =>
        ((IUpcaster<TFrom, TTo>)upcaster).Upcast((TFrom)message)
        ?? throw new MessengerException($"Upcaster '{upcaster.GetType().FullName}' returned null.");

    private sealed record Model(
        IReadOnlyList<UpcastStep> Steps,
        IReadOnlyDictionary<Type, UpcastStep.Typed> Typed,
        IReadOnlyDictionary<(string, int), UpcastStep.Json> Json,
        IReadOnlyList<string> Errors);
}
