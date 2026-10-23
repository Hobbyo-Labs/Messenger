using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Hobbyo.Messenger.Serialization;

/// <summary>
/// How messages are serialized when they are stored (durable outbox) or leave the process (transports). Formats are pluggable:
/// every <see cref="IMessageSerializer"/> is identified by its <see cref="IMessageSerializer.ContentType"/>, which travels with the message,
/// so several formats can coexist (e.g. JSON for most messages, protobuf for a high-volume one, XML for a legacy integration).
/// <code>
/// o.Serialization.Default = new SystemTextJsonMessageSerializer();          // writes everything not configured otherwise
/// o.Serialization.For&lt;TelemetryReading&gt;(new ProtobufMessageSerializer());  // per message type
/// o.Serialization.When(e =&gt; e.Destination?.Host == "legacy", xml);           // per envelope (e.g. route)
/// o.Serialization.Add(new BsonMessageSerializer());                          // read-only format (e.g. still in flight from an older deployment)
/// </code>
/// Typed upcasters (<see cref="IUpcaster{TFrom,TTo}"/>) work with any format; <see cref="IJsonUpcaster"/> steps only with JSON payloads.
/// <para>
/// JSON metadata (trimming / Native AOT): <see cref="AddJsonContext"/> registers a source-generated <see cref="JsonSerializerContext"/> with
/// the app's messages and saga states. The contexts form a chain (<see cref="JsonTypeInfoResolver"/>), followed by the reflection-based
/// resolver only while <see cref="JsonReflectionFallback"/> — by default when reflection is enabled (<see cref="JsonSerializer.IsReflectionEnabledByDefault"/>,
/// off in trimmed and AOT apps). Without the fallback every serialized message and saga-state type must resolve, otherwise startup fails (MSG015).
/// </para>
/// </summary>
public sealed class SerializationOptions
{
    private readonly List<(Func<Envelope, bool> Predicate, IMessageSerializer Serializer)> _envelopeRules = [];
    private readonly List<(Func<Type, bool> Predicate, IMessageSerializer Serializer)> _typeRules = [];
    private readonly List<IMessageSerializer> _additional = [];
    private readonly List<IJsonTypeInfoResolver> _jsonResolvers = [];
    private bool _jsonReflectionFallback = JsonSerializer.IsReflectionEnabledByDefault;
    private JsonSerializerOptions? _jsonOptions;

    /// <summary>
    /// Stored or transported messages must have a stable identity — an explicit <see cref="MessageIdentityAttribute"/> or one from the
    /// conventions in <c>o.Identities</c>; the CLR type name changes with every namespace refactoring, the identity is a contract. Default: true.
    /// </summary>
    public bool RequireStableIdentity { get; set; } = true;

    /// <summary>Serializer for messages no rule matches. Null = the <see cref="IMessageSerializer"/> registered in DI (System.Text.Json by default).</summary>
    public IMessageSerializer? Default { get; set; }

    internal IReadOnlyList<(Func<Envelope, bool> Predicate, IMessageSerializer Serializer)> EnvelopeRules => _envelopeRules;

    internal IReadOnlyList<(Func<Type, bool> Predicate, IMessageSerializer Serializer)> TypeRules => _typeRules;

    /// <summary>All serializers configured here (for reading by content type).</summary>
    public IEnumerable<IMessageSerializer> Serializers =>
        _envelopeRules.Select(r => r.Serializer).Concat(_typeRules.Select(r => r.Serializer)).Concat(_additional)
            .Concat(Default is null ? [] : [Default]);

    /// <summary>Messages of <typeparamref name="TMessage"/> (and derived types) are written with <paramref name="serializer"/>.</summary>
    public SerializationOptions For<TMessage>(IMessageSerializer serializer) => For(t => typeof(TMessage).IsAssignableFrom(t), serializer);

    public SerializationOptions For(Func<Type, bool> messageTypes, IMessageSerializer serializer)
    {
        _typeRules.Add((messageTypes, serializer));
        return this;
    }

    /// <summary>Envelopes matching <paramref name="predicate"/> (e.g. by <see cref="Envelope.Destination"/>) are written with <paramref name="serializer"/>. Checked before type rules.</summary>
    public SerializationOptions When(Func<Envelope, bool> predicate, IMessageSerializer serializer)
    {
        _envelopeRules.Add((predicate, serializer));
        return this;
    }

    /// <summary>
    /// Adds a source-generated JSON context (<c>[JsonSerializable(typeof(OrderPlaced))] partial class AppJson : JsonSerializerContext</c>) to
    /// the JSON chain of messages, saga states and metadata values: <c>o.Serialization.AddJsonContext(AppJson.Default)</c>. Contexts are asked
    /// in the order added. The context's own options (naming policy, ...) are not used — the messenger's <see cref="JsonOptions"/> apply.
    /// </summary>
    public SerializationOptions AddJsonContext(JsonSerializerContext context) => AddJsonTypeInfoResolver(context);

    /// <summary>Adds any <see cref="IJsonTypeInfoResolver"/> to the JSON chain (see <see cref="AddJsonContext"/>).</summary>
    public SerializationOptions AddJsonTypeInfoResolver(IJsonTypeInfoResolver resolver)
    {
        ArgumentNullException.ThrowIfNull(resolver);
        ThrowIfJsonBuilt();
        if (!_jsonResolvers.Contains(resolver)) _jsonResolvers.Add(resolver);
        MetadataSerializer.AddJsonTypeInfoResolver(resolver);
        return this;
    }

    /// <summary>
    /// Append the reflection-based resolver to the JSON chain. Default: <see cref="JsonSerializer.IsReflectionEnabledByDefault"/> (true in a
    /// regular app, false in trimmed / Native AOT apps); it cannot be turned on where reflection is disabled. Set it to false in a test of a
    /// JIT app to verify that the contexts cover every serialized type (MSG015) before publishing with Native AOT.
    /// </summary>
    public bool JsonReflectionFallback
    {
        get => _jsonReflectionFallback && JsonSerializer.IsReflectionEnabledByDefault;
        set
        {
            ThrowIfJsonBuilt();
            _jsonReflectionFallback = value;
        }
    }

    /// <summary>The JSON chain: the added contexts in order, then the reflection resolver when <see cref="JsonReflectionFallback"/>.</summary>
    public IJsonTypeInfoResolver JsonTypeInfoResolver => JsonOptions.TypeInfoResolver!;

    /// <summary>
    /// Options of the default <see cref="SystemTextJsonMessageSerializer"/>: web defaults (camelCase) with <see cref="JsonTypeInfoResolver"/>.
    /// Built (and frozen) on first use — configure the chain inside <c>AddMessenger</c>. For a custom serializer with the same chain:
    /// <c>new SystemTextJsonMessageSerializer(o.Serialization.JsonOptions)</c>.
    /// </summary>
    public JsonSerializerOptions JsonOptions
    {
        get
        {
            if (_jsonOptions is { } built) return built;

            IJsonTypeInfoResolver[] chain = JsonReflectionFallback ? [.. _jsonResolvers, ReflectionResolver()] : [.. _jsonResolvers];
            var options = new JsonSerializerOptions(JsonSerializerDefaults.Web) { TypeInfoResolver = System.Text.Json.Serialization.Metadata.JsonTypeInfoResolver.Combine(chain) };
            options.MakeReadOnly();
            return Interlocked.CompareExchange(ref _jsonOptions, options, null) ?? options;
        }
    }

    private void ThrowIfJsonBuilt()
    {
        if (_jsonOptions is not null)
            throw new InvalidOperationException("The JSON chain of the messenger is already in use; add JSON contexts inside AddMessenger(o => ...).");
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Only called when JsonReflectionFallback, which requires JsonSerializer.IsReflectionEnabledByDefault — a feature switch the " +
                        "SDK turns off for trimmed and Native AOT apps (JsonSerializerIsReflectionEnabledByDefault); same pattern as JsonSerializerOptions.Default.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "See IL2026.")]
    internal static DefaultJsonTypeInfoResolver ReflectionResolver() => new();

    /// <summary>A format that is only read (never chosen for writing unless a rule says so).</summary>
    public SerializationOptions Add(IMessageSerializer serializer)
    {
        _additional.Add(serializer);
        return this;
    }
}
