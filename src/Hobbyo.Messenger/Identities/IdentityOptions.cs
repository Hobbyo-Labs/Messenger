namespace Hobbyo.Messenger.Identities;

/// <summary>
/// Identities of messages, handlers and sagas (<c>o.Identities</c>). Everything durable keys on them — message types in stored/transported
/// envelopes and NATS subjects, handler ids in the inbox, durable rows and NATS consumer names, saga type keys in saga stores, associations,
/// the saga stack and saga-scoped schedule keys — so they must not change with a refactoring.
/// <para>Precedence for every kind: explicit attribute (<see cref="MessageIdentityAttribute"/>, <see cref="HandlerIdentityAttribute"/>,
/// <c>[SagaIdentity]</c>) → convention → the CLR full name (fallback: messages that are stored or transported fail with MSG010, handlers and
/// sagas get a startup warning).</para>
/// <para>Convention: the type's namespace mapped to a prefix with <see cref="Namespace"/> (longest matching namespace wins, deeper namespaces
/// are ignored), the class name in kebab-case without a configured suffix:
/// <c>App.Modules.Orders.Commands.CreateOrderCommand</c> + <c>Namespace("App.Modules.Orders", "orders")</c> → <c>orders.create-order</c>.
/// Types outside every mapped namespace have no conventional identity.</para>
/// <code>
/// o.Identities.Namespace("App.Modules.Orders", "orders");
/// o.Identities.Renamed("orders.order-saga", "orders.purchase-saga");   // old data/consumers are taken over
/// </code>
/// </summary>
public sealed class IdentityOptions
{
    private readonly List<(string Namespace, string Prefix)> _namespaces = [];
    private readonly Dictionary<string, string> _renames = new(StringComparer.Ordinal);
    private readonly List<Func<Type, bool>> _messages = [];

    /// <summary>
    /// Suffixes removed from message class names (the first that matches; never the whole name). Default: none — opt in with
    /// <see cref="StripMessageSuffixes"/> (e.g. <c>Command</c>, <c>Query</c>: <c>CreateOrderCommand</c> → <c>create-order</c>).
    /// </summary>
    public List<string> MessageSuffixes { get; } = [];

    /// <summary>
    /// Suffixes removed from handler class names. Default: none — opt in with <see cref="StripHandlerSuffixes"/>
    /// (<c>Handler</c>: <c>ChargePaymentHandler</c> → <c>charge-payment</c>).
    /// </summary>
    public List<string> HandlerSuffixes { get; } = [];

    /// <summary>
    /// Suffixes removed from saga class names. Default: none (<c>OrderSaga</c> → <c>order-saga</c>). Careful with <c>Saga</c>: a saga is also a
    /// handler type, and <c>order</c> would collide with an <c>Order</c> aggregate handling the same message.
    /// </summary>
    public List<string> SagaSuffixes { get; } = [];

    public IReadOnlyList<(string Namespace, string Prefix)> Namespaces => _namespaces;

    /// <summary>Renames: previous identity → current identity.</summary>
    public IReadOnlyDictionary<string, string> Renames => _renames;

    internal IReadOnlyList<Func<Type, bool>> MessagePredicates => _messages;

    /// <summary>
    /// Types in <paramref name="namespace"/> (and nested namespaces) get identities <c>{prefix}.{kebab-name}</c>. An empty prefix gives just
    /// <c>{kebab-name}</c>.
    /// </summary>
    public IdentityOptions Namespace(string @namespace, string prefix)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentNullException.ThrowIfNull(prefix);
        _namespaces.RemoveAll(n => n.Namespace == @namespace);
        _namespaces.Add((@namespace, prefix));
        return this;
    }

    /// <summary>Strips these suffixes from message class names (see <see cref="MessageSuffixes"/>).</summary>
    public IdentityOptions StripMessageSuffixes(params string[] suffixes) => AddSuffixes(MessageSuffixes, suffixes);

    /// <summary>Strips these suffixes from handler class names (see <see cref="HandlerSuffixes"/>).</summary>
    public IdentityOptions StripHandlerSuffixes(params string[] suffixes) => AddSuffixes(HandlerSuffixes, suffixes);

    /// <summary>Strips these suffixes from saga class names (see <see cref="SagaSuffixes"/>).</summary>
    public IdentityOptions StripSagaSuffixes(params string[] suffixes) => AddSuffixes(SagaSuffixes, suffixes);

    private IdentityOptions AddSuffixes(List<string> target, string[] suffixes)
    {
        foreach (var suffix in suffixes)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(suffix);
            if (!target.Contains(suffix)) target.Add(suffix);
        }

        return this;
    }

    /// <summary>
    /// The identity <paramref name="previous"/> (of a message, handler type or saga) is now <paramref name="current"/>:
    /// <list type="bullet">
    /// <item>messages: outgoing ones use the new identity, incoming/stored ones with the old identity are read as the new type;</item>
    /// <item>sagas: loaded under the new key, falling back to the old one, saved under the new key (lazy); associations and schedule keys too;</item>
    /// <item>handlers: the inbox checks both ids, durable rows with the old id go to the handler, a NATS consumer under the old name is taken
    /// over (the new consumer starts after the old one's acknowledged position, the old one is deleted).</item>
    /// </list>
    /// Renames chain (<c>a → b</c>, <c>b → c</c>). Keep the rename while data under the old identity may exist.
    /// </summary>
    public IdentityOptions Renamed(string previous, string current)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(previous);
        ArgumentException.ThrowIfNullOrWhiteSpace(current);
        if (previous == current) throw new ArgumentException($"Identity '{previous}' cannot be renamed to itself.", nameof(current));
        if (_renames.TryGetValue(previous, out var existing) && existing != current)
            throw new ArgumentException($"Identity '{previous}' is already renamed to '{existing}'.", nameof(previous));

        _renames[previous] = current;
        return this;
    }

    /// <summary>
    /// Which types in a mapped namespace are messages, so that their conventional identities are known at startup (to read a stored or
    /// received message of a type this process never sent). Message types of handlers, types matching a routing rule and
    /// <see cref="Configuration.MessengerOptions.IsMessageType"/> always count; the CQRS layer adds commands, queries and events.
    /// </summary>
    public IdentityOptions MessagesWhere(Func<Type, bool> predicate)
    {
        _messages.Add(predicate);
        return this;
    }

    /// <summary>The prefix of the longest mapped namespace containing <paramref name="type"/>, or null.</summary>
    public string? PrefixOf(Type type)
    {
        var ns = type.Namespace;
        if (ns is null) return null;

        (string Namespace, string Prefix)? best = null;
        foreach (var mapping in _namespaces)
        {
            var matches = ns == mapping.Namespace || ns.StartsWith(mapping.Namespace + ".", StringComparison.Ordinal);
            if (matches && (best is null || mapping.Namespace.Length > best.Value.Namespace.Length)) best = mapping;
        }

        return best?.Prefix;
    }
}
