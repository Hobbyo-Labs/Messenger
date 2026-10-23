using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Upcasting;

namespace Hobbyo.Messenger.Serialization;

/// <summary>
/// Storage- and transport-neutral form of an <see cref="Envelope"/>: metadata as plain fields, the message as bytes.
/// Durable outboxes store it as a row, transports map it onto their own headers and payload.
/// </summary>
public sealed class SerializedEnvelope
{
    public required Guid Id { get; init; }

    /// <summary>Stable message identity (<see cref="MessageIdentityAttribute"/>), e.g. <c>order.create-order</c>.</summary>
    public required string MessageType { get; init; }

    public required int MessageVersion { get; init; }

    public required DeliveryMode Mode { get; init; }

    public required Guid CorrelationId { get; init; }

    public Guid? CausationId { get; init; }

    public Dictionary<string, string> Headers { get; init; } = new(StringComparer.Ordinal);

    public string? Destination { get; init; }

    public string? HandlerId { get; init; }

    public DateTimeOffset? DueAt { get; init; }

    public string? ScheduleKey { get; init; }

    /// <summary>Ordering key (<see cref="Envelope.OrderingKey"/>); null = no ordering.</summary>
    public string? OrderingKey { get; init; }

    public int Attempts { get; init; }

    public required DateTimeOffset CreatedAt { get; init; }

    /// <summary>Format of <see cref="Body"/>, e.g. <c>application/json</c>.</summary>
    public required string ContentType { get; init; }

    public required byte[] Body { get; init; }

    public override string ToString() => $"{MessageType}@v{MessageVersion}#{Id}";
}

/// <summary>Serializes message payloads. Default: System.Text.Json.</summary>
public interface IMessageSerializer
{
    string ContentType { get; }

    byte[] Serialize(object message, Type type);

    object Deserialize(ReadOnlyMemory<byte> body, Type type);
}

/// <summary>
/// System.Text.Json payloads. The messenger's default instance uses <see cref="SerializationOptions.JsonOptions"/> (web defaults + the
/// <c>AddJsonContext</c> chain). Without <paramref name="options"/>: web defaults with the reflection resolver when reflection is enabled.
/// Type metadata always comes from the options' resolver (<see cref="JsonSerializerOptions.GetTypeInfo"/>), never from reflection directly.
/// </summary>
public sealed class SystemTextJsonMessageSerializer(JsonSerializerOptions? options = null) : IMessageSerializer
{
    private readonly JsonSerializerOptions _options = options ?? DefaultOptions();

    public string ContentType => "application/json";

    public JsonSerializerOptions Options => _options;

    public byte[] Serialize(object message, Type type) => JsonSerializer.SerializeToUtf8Bytes(message, TypeInfo(type));

    public object Deserialize(ReadOnlyMemory<byte> body, Type type) =>
        JsonSerializer.Deserialize(body.Span, TypeInfo(type)) ?? throw new MessengerException($"Payload of '{type.FullName}' deserialized to null.");

    /// <summary>Whether the options' resolver has metadata for the type (startup check MSG015).</summary>
    public bool CanSerialize(Type type)
    {
        try
        {
            return _options.TryGetTypeInfo(type, out _);
        }
        catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException or ArgumentException)
        {
            return false;
        }
    }

    private JsonTypeInfo TypeInfo(Type type)
    {
        try
        {
            return _options.GetTypeInfo(type);
        }
        catch (NotSupportedException ex)
        {
            throw new MessengerException($"{DiagnosticCodes.MissingJsonTypeInfo}: No JSON metadata for '{type.FullName}' (reflection-based serialization is off). " +
                                         JsonTypeInfoValidator.Fix([type]), ex);
        }
    }

    private static JsonSerializerOptions DefaultOptions()
    {
        IJsonTypeInfoResolver resolver = JsonSerializer.IsReflectionEnabledByDefault
            ? SerializationOptions.ReflectionResolver()
            : JsonTypeInfoResolver.Combine();
        return new JsonSerializerOptions(JsonSerializerDefaults.Web) { TypeInfoResolver = resolver };
    }
}

/// <summary>Picks the serializer for writing a message and for reading a payload by its content type.</summary>
public interface IMessageSerializerSelector
{
    IMessageSerializer ForWriting(Envelope envelope);

    /// <summary>Serializer for a message type by type rules / default only (no envelope rules) — for startup checks.</summary>
    IMessageSerializer ForMessageType(Type messageType);

    /// <exception cref="UnsupportedContentTypeException">No serializer reads the content type.</exception>
    IMessageSerializer ForReading(string contentType);
}

/// <summary>
/// Default selector over <see cref="SerializationOptions"/> and the <see cref="IMessageSerializer"/>s registered in DI. Writing: envelope rules,
/// then type rules, then the default. Reading: by media type (case-insensitive, parameters such as <c>charset</c> ignored).
/// </summary>
public sealed class MessageSerializerSelector(MessengerOptions options, IEnumerable<IMessageSerializer> registered) : IMessageSerializerSelector
{
    private readonly IMessageSerializer[] _registered = registered.ToArray();

    private IMessageSerializer Default =>
        options.Serialization.Default ?? _registered.LastOrDefault() ?? throw new MessengerException("No IMessageSerializer is registered.");

    public IMessageSerializer ForWriting(Envelope envelope)
    {
        foreach (var (predicate, serializer) in options.Serialization.EnvelopeRules)
            if (predicate(envelope)) return serializer;

        return ForMessageType(envelope.Message.GetType());
    }

    public IMessageSerializer ForMessageType(Type messageType)
    {
        foreach (var (predicate, serializer) in options.Serialization.TypeRules)
            if (predicate(messageType)) return serializer;

        return Default;
    }

    public IMessageSerializer ForReading(string contentType)
    {
        var mediaType = ContentTypes.MediaType(contentType);
        return options.Serialization.Serializers.Concat(_registered)
                   .FirstOrDefault(s => string.Equals(ContentTypes.MediaType(s.ContentType), mediaType, StringComparison.OrdinalIgnoreCase))
               ?? throw new UnsupportedContentTypeException(contentType);
    }
}

public static class ContentTypes
{
    public const string Json = "application/json";

    /// <summary>The media type without parameters (<c>application/json; charset=utf-8</c> → <c>application/json</c>).</summary>
    public static string MediaType(string contentType)
    {
        var separator = contentType.IndexOf(';');
        return (separator < 0 ? contentType : contentType[..separator]).Trim();
    }

    /// <summary><c>application/json</c> or any <c>+json</c> suffix type (<c>application/vnd.hobbyo+json</c>).</summary>
    public static bool IsJson(string contentType)
    {
        var mediaType = MediaType(contentType);
        return mediaType.Equals(Json, StringComparison.OrdinalIgnoreCase) || mediaType.EndsWith("+json", StringComparison.OrdinalIgnoreCase);
    }
}

/// <summary>
/// Converts envelopes to and from <see cref="SerializedEnvelope"/>. Deserialization resolves the CLR type from the message identity
/// (and is the place where older versions are upcast to the current one).
/// </summary>
public interface IEnvelopeSerializer
{
    SerializedEnvelope Serialize(Envelope envelope);

    /// <exception cref="UnknownMessageTypeException">No CLR type is known for the identity.</exception>
    /// <exception cref="MessageVersionTooNewException">The message is newer than this application knows (an older deployment is running).</exception>
    Envelope Deserialize(SerializedEnvelope serialized);
}

/// <summary>
/// Default <see cref="IEnvelopeSerializer"/>. Deserialization upcasts older versions to the latest known CLR type through the chain of
/// <see cref="IJsonUpcaster"/> (on the JSON payload) and <see cref="IUpcaster{TFrom,TTo}"/> (on instances) steps; the returned envelope
/// carries the latest type and <see cref="Envelope.MessageVersion"/>.
/// </summary>
public sealed class EnvelopeSerializer(
    IMessageTypeRegistry types,
    IMessageSerializerSelector serializers,
    IMessageUpcasterRegistry upcasters,
    MessengerOptions options) : IEnvelopeSerializer
{
    public SerializedEnvelope Serialize(Envelope envelope)
    {
        if (envelope.Message is UnreadableMessage unreadable)
            return unreadable.ToSerialized(envelope);

        var type = envelope.Message.GetType();
        if (options.Serialization.RequireStableIdentity && !types.HasStableIdentity(type))
            throw new MessengerException(
                $"Message '{type.FullName}' is stored or sent over a transport and needs a stable identity: [MessageIdentity(\"module.message-name\")] " +
                "or a namespace mapping in o.Identities.Namespace(...) " +
                $"(or turn off {nameof(MessengerOptions)}.{nameof(MessengerOptions.Serialization)}.{nameof(Serialization.SerializationOptions.RequireStableIdentity)}).");

        var serializer = serializers.ForWriting(envelope);
        return new SerializedEnvelope
        {
            Id = envelope.Id,
            MessageType = envelope.MessageType,
            MessageVersion = envelope.MessageVersion,
            Mode = envelope.Mode,
            CorrelationId = envelope.CorrelationId,
            CausationId = envelope.CausationId,
            Headers = new Dictionary<string, string>(envelope.Headers, StringComparer.Ordinal),
            Destination = envelope.Destination?.ToString(),
            HandlerId = envelope.HandlerId,
            DueAt = envelope.DueAt,
            ScheduleKey = envelope.ScheduleKey,
            OrderingKey = envelope.OrderingKey,
            Attempts = envelope.Attempts,
            CreatedAt = envelope.CreatedAt,
            ContentType = serializer.ContentType,
            Body = serializer.Serialize(envelope.Message, type),
        };
    }

    public Envelope Deserialize(SerializedEnvelope serialized)
    {
        var (message, version) = ReadMessage(serialized);
        return new Envelope(message)
        {
            Id = serialized.Id,
            MessageType = types.CurrentName(serialized.MessageType),
            MessageVersion = version,
            Mode = serialized.Mode,
            CorrelationId = serialized.CorrelationId,
            CausationId = serialized.CausationId,
            Headers = new Dictionary<string, string>(serialized.Headers, StringComparer.Ordinal),
            Destination = serialized.Destination is null ? null : new Uri(serialized.Destination),
            HandlerId = serialized.HandlerId,
            DueAt = serialized.DueAt,
            ScheduleKey = serialized.ScheduleKey,
            OrderingKey = serialized.OrderingKey,
            Attempts = serialized.Attempts,
            CreatedAt = serialized.CreatedAt,
        };
    }

    private (object Message, int Version) ReadMessage(SerializedEnvelope serialized)
    {
        // a renamed message (o.Identities.Renamed / [RenamedFrom]) is read as the current type; upcasters are declared for the current name
        var name = types.CurrentName(serialized.MessageType);
        var version = serialized.MessageVersion;
        var serializer = serializers.ForReading(serialized.ContentType);
        var known = types.GetVersions(name);
        if (known.Count == 0)
            throw new UnknownMessageTypeException(new MessageTypeIdentity(name, version));

        var latest = known[^1].Identity.Version;
        if (version > latest)
            throw new MessageVersionTooNewException(new MessageTypeIdentity(name, version), latest);

        // The message is either still a JSON payload (json != null or nothing touched yet) or an instance (message != null).
        object? message = null;
        JsonNode? json = null;
        while (version < latest)
        {
            if (message is null)
            {
                if (upcasters.FindJson(name, version) is { } jsonStep)
                {
                    json = jsonStep.Upcast(json ?? ParseJson(serialized, version));
                    version++;
                    continue;
                }

                message = Materialize(serializer, serialized, name, version, json);
                json = null;
            }

            if (upcasters.FindTyped(message.GetType()) is { } typedStep)
            {
                message = typedStep.Upcast(message);
                version++;
            }
            else if (upcasters.FindJson(name, version) is { } jsonStep)
            {
                RequireJson(serialized, version);
                json = jsonStep.Upcast(JsonNode.Parse(serializer.Serialize(message, message.GetType()))
                                       ?? throw new MessengerException($"'{name}' v{version} serialized to JSON null."));
                message = null;
                version++;
            }
            else
            {
                throw new MessengerException($"No upcaster converts '{name}' v{version} to v{version + 1}.");
            }
        }

        return (message ?? Materialize(serializer, serialized, name, version, json), version);
    }

    private object Materialize(IMessageSerializer serializer, SerializedEnvelope serialized, string name, int version, JsonNode? json)
    {
        if (!types.TryResolve(new MessageTypeIdentity(name, version), out var type))
            throw new MessengerException($"Message '{name}' v{version} has no CLR type and no upcaster converts it further.");

        return json is null
            ? serializer.Deserialize(serialized.Body, type)
            : serializer.Deserialize(Encoding.UTF8.GetBytes(json.ToJsonString()), type);
    }

    private static JsonNode ParseJson(SerializedEnvelope serialized, int version)
    {
        RequireJson(serialized, version);
        return JsonNode.Parse(serialized.Body) ?? throw new MessengerException($"Payload of '{serialized}' is JSON null.");
    }

    private static void RequireJson(SerializedEnvelope serialized, int version)
    {
        if (!ContentTypes.IsJson(serialized.ContentType))
            throw new MessengerException(
                $"'{serialized.MessageType}' v{version} needs an IJsonUpcaster step, but '{serialized}' is '{serialized.ContentType}'. " +
                "JSON upcasters only work with JSON payloads — use an IUpcaster<,> (typed) step for other formats.");
    }
}

/// <summary>
/// The payload of a received message that could not be read (unknown type or format, a broken upcaster, corrupt data, missing metadata),
/// kept byte for byte. A transport dead-letters it as an <see cref="Envelope"/> carrying this "message": <see cref="EnvelopeSerializer"/>
/// writes the original content type and body back unchanged, so a durable dead-letter store keeps the raw message and a replay — after the
/// deployment learned to read it — delivers the original. Never handled by a handler.
/// </summary>
public sealed record UnreadableMessage(string ContentType, byte[] Body)
{
    internal SerializedEnvelope ToSerialized(Envelope envelope) => new()
    {
        Id = envelope.Id,
        MessageType = envelope.MessageType,
        MessageVersion = envelope.MessageVersion,
        Mode = envelope.Mode,
        CorrelationId = envelope.CorrelationId,
        CausationId = envelope.CausationId,
        Headers = new Dictionary<string, string>(envelope.Headers, StringComparer.Ordinal),
        Destination = envelope.Destination?.ToString(),
        HandlerId = envelope.HandlerId,
        DueAt = envelope.DueAt,
        ScheduleKey = envelope.ScheduleKey,
        OrderingKey = envelope.OrderingKey,
        Attempts = envelope.Attempts,
        CreatedAt = envelope.CreatedAt,
        ContentType = ContentType,
        Body = Body,
    };

    /// <summary>An envelope for dead-lettering a message that could be parsed into a <see cref="SerializedEnvelope"/> but not deserialized.</summary>
    public static Envelope CreateEnvelope(SerializedEnvelope serialized) => new(new UnreadableMessage(serialized.ContentType, serialized.Body))
    {
        Id = serialized.Id,
        MessageType = serialized.MessageType,
        MessageVersion = serialized.MessageVersion,
        Mode = serialized.Mode,
        CorrelationId = serialized.CorrelationId,
        CausationId = serialized.CausationId,
        Headers = new Dictionary<string, string>(serialized.Headers, StringComparer.Ordinal),
        Destination = serialized.Destination is null ? null : new Uri(serialized.Destination),
        HandlerId = serialized.HandlerId,
        DueAt = serialized.DueAt,
        ScheduleKey = serialized.ScheduleKey,
        OrderingKey = serialized.OrderingKey,
        Attempts = serialized.Attempts,
        CreatedAt = serialized.CreatedAt,
    };

    public override string ToString() => $"unreadable {ContentType} payload ({Body.Length} bytes)";
}

public sealed class UnknownMessageTypeException(MessageTypeIdentity identity)
    : MessengerException($"No message type is registered for '{identity}'.")
{
    public MessageTypeIdentity Identity { get; } = identity;
}

/// <summary>No serializer reads the payload's content type (e.g. a format added by a newer deployment). Retried with a cooldown, not dead-lettered right away.</summary>
public sealed class UnsupportedContentTypeException(string contentType)
    : MessengerException($"No IMessageSerializer reads content type '{contentType}'. Register one (o.Serialization.Add(...) or DI).")
{
    public string ContentType { get; } = contentType;
}

/// <summary>The message is newer than this application knows — typically an older deployment receiving a newer message. Retry later, do not dead-letter.</summary>
public sealed class MessageVersionTooNewException(MessageTypeIdentity identity, int latestKnownVersion)
    : MessengerException($"Message '{identity}' is newer than the latest known version {latestKnownVersion}.")
{
    public MessageTypeIdentity Identity { get; } = identity;

    public int LatestKnownVersion { get; } = latestKnownVersion;
}
