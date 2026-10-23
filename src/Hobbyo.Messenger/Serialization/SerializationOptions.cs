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
/// </summary>
public sealed class SerializationOptions
{
    private readonly List<(Func<Envelope, bool> Predicate, IMessageSerializer Serializer)> _envelopeRules = [];
    private readonly List<(Func<Type, bool> Predicate, IMessageSerializer Serializer)> _typeRules = [];
    private readonly List<IMessageSerializer> _additional = [];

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

    /// <summary>A format that is only read (never chosen for writing unless a rule says so).</summary>
    public SerializationOptions Add(IMessageSerializer serializer)
    {
        _additional.Add(serializer);
        return this;
    }
}
