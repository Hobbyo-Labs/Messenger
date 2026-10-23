using System.Collections.Concurrent;
using System.Reflection;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Identities;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger;

public readonly record struct MessageTypeIdentity(string Name, int Version)
{
    public override string ToString() => $"{Name}@v{Version}";
}

/// <summary>Mapping between a CLR type and a stable message identity (name + version).</summary>
public interface IMessageTypeRegistry
{
    MessageTypeIdentity GetIdentity(Type messageType);

    /// <summary>Resolves an identity to its CLR type; an identity renamed since (<see cref="IdentityOptions.Renamed"/>) resolves to the current type.</summary>
    bool TryResolve(MessageTypeIdentity identity, out Type messageType);

    /// <summary>All known versions of the given message (a renamed name gives the versions of the current one).</summary>
    IReadOnlyList<(MessageTypeIdentity Identity, Type Type)> GetVersions(string name);

    /// <summary>All identities known so far (types with <see cref="MessageIdentityAttribute"/> or a conventional identity in the scanned assemblies and types seen at runtime).</summary>
    IReadOnlyList<MessageTypeIdentity> GetAll() => [];

    /// <summary>The identity is explicit or conventional — not the CLR name, which changes with every refactoring.</summary>
    bool HasStableIdentity(Type messageType) => messageType.IsDefined(typeof(MessageIdentityAttribute), false);

    /// <summary>The current name of a possibly renamed message identity.</summary>
    string CurrentName(string name) => name;

    /// <summary>Earlier names of a message identity (renames).</summary>
    IReadOnlyList<string> PreviousNames(string name) => [];

    /// <summary>Identity collisions found while registering types (MSG005) — reported at startup.</summary>
    IReadOnlyList<string> Conflicts => [];
}

/// <summary>Decides whether an object is a "message" (e.g. for cascading return values).</summary>
public interface IMessageTypeClassifier
{
    bool IsMessage(Type type);
}

/// <summary>
/// Default registry. At construction it registers the types with <see cref="MessageIdentityAttribute"/> in the scanned assemblies and the
/// message types with a conventional identity (in a mapped namespace and matching a routing rule, <see cref="MessengerOptions.IsMessageType"/>
/// or <see cref="IdentityOptions.MessagesWhere"/>); other types (e.g. handled messages) when they are first seen.
/// </summary>
public sealed class MessageTypeRegistry : IMessageTypeRegistry
{
    private readonly MessengerOptions _options;
    private readonly MessengerIdentities _names;
    private readonly ConcurrentDictionary<Type, MessageTypeIdentity> _identities = new();
    private readonly ConcurrentDictionary<MessageTypeIdentity, Type> _types = new();
    private readonly ConcurrentDictionary<string, string> _renamedFrom = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _conflicts = new(StringComparer.Ordinal);

    public MessageTypeRegistry(MessengerOptions options) : this(options, new MessengerIdentities(options))
    {
    }

    public MessageTypeRegistry(MessengerOptions options, MessengerIdentities names)
    {
        _options = options;
        _names = names;

        foreach (var type in options.Discovery.ScannedAssemblies.SelectMany(TypeScanning.GetLoadableTypes).Distinct())
        {
            if (type.ContainsGenericParameters) continue;
            if (type.IsDefined(typeof(MessageIdentityAttribute), false) || (options.Identities.PrefixOf(type) is not null && IsConventionalMessage(type)))
                GetIdentity(type);
        }

        if (!_conflicts.IsEmpty)
            throw new MessengerConfigurationException(Conflicts);
    }

    public IReadOnlyList<string> Conflicts => _conflicts.Keys.Order(StringComparer.Ordinal).ToArray();

    public MessageTypeIdentity GetIdentity(Type messageType) => _identities.GetOrAdd(messageType, type =>
    {
        var attribute = type.GetCustomAttribute<MessageIdentityAttribute>(false);
        var identity = new MessageTypeIdentity(_names.Message(type).Name, attribute?.Version ?? 1);
        var registered = _types.GetOrAdd(identity, type);
        if (registered != type)
            _conflicts.TryAdd($"{DiagnosticCodes.DuplicateMessageIdentity}: Message identity '{identity}' is used by both '{registered.FullName}' and '{type.FullName}'. " +
                              "Give one of them an explicit [MessageIdentity(\"module.message-name\")] (or adjust the namespace mapping in o.Identities).", 0);

        foreach (var renamed in type.GetCustomAttributes<RenamedFromAttribute>(false))
            _renamedFrom.TryAdd(renamed.PreviousName, identity.Name);
        return identity;
    });

    public bool HasStableIdentity(Type messageType) => _names.Message(messageType).IsStable;

    /// <summary>A declared rename wins over a type that still carries the old identity (e.g. kept for an older producer).</summary>
    public string CurrentName(string name)
    {
        var current = _names.Current(name);
        if (current != name) return current;
        return _renamedFrom.TryGetValue(name, out var renamed) ? _names.Current(renamed) : name;
    }

    public IReadOnlyList<string> PreviousNames(string name) =>
        _names.Previous(name).Concat(_renamedFrom.Where(p => p.Value == name).Select(p => p.Key)).Distinct(StringComparer.Ordinal).ToArray();

    public bool TryResolve(MessageTypeIdentity identity, out Type messageType) =>
        _types.TryGetValue(identity with { Name = CurrentName(identity.Name) }, out messageType!);

    public IReadOnlyList<MessageTypeIdentity> GetAll() => _types.Keys.ToArray();

    public IReadOnlyList<(MessageTypeIdentity Identity, Type Type)> GetVersions(string name)
    {
        var current = CurrentName(name);
        return _types.Where(p => p.Key.Name == current).OrderBy(p => p.Key.Version).Select(p => (p.Key, p.Value)).ToArray();
    }

    private bool IsConventionalMessage(Type type) =>
        type is { IsInterface: false, IsAbstract: false } &&
        (_options.IsMessageType?.Invoke(type) == true ||
         _options.Routing.Rules.Any(r => r.Matches(type)) ||
         _options.Identities.MessagePredicates.Any(p => p(type)));
}

/// <summary>Default rule: a custom predicate from the options, otherwise [MessageIdentity], an existing handler or an explicit route.</summary>
public sealed class DefaultMessageTypeClassifier(MessengerOptions options, IServiceProvider services) : IMessageTypeClassifier
{
    // The registry is resolved lazily — the invoker factory (and so the classifier) is a dependency of the registry.
    private IHandlerRegistry Registry => field ??= services.GetRequiredService<IHandlerRegistry>();

    private readonly ConcurrentDictionary<Type, bool> _cache = new();

    public bool IsMessage(Type type) => _cache.GetOrAdd(type, t =>
        options.IsMessageType?.Invoke(t) ??
        (t.IsDefined(typeof(MessageIdentityAttribute), false) ||
         (options.Identities.PrefixOf(t) is not null && options.Identities.MessagePredicates.Any(p => p(t))) ||
         Registry.GetHandlers(t).Count > 0 ||
         options.Routing.Rules.Any(r => r.Matches(t))));
}
