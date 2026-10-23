using System.Globalization;
using Hobbyo.Messenger.Delivery;
using Hobbyo.Messenger.Serialization;
using NATS.Client.Core;

namespace Hobbyo.Messenger.Nats;

/// <summary>
/// Maps a <see cref="SerializedEnvelope"/> onto a NATS message: the body is the payload, metadata travels in headers.
/// <c>Nats-Msg-Id</c> = envelope id, so JetStream drops a duplicate publish (e.g. an outbox retry after a lost PubAck); a replayed dead letter
/// (<see cref="MessengerHeaders.ReplayId"/>) gets <c>{id}-r{replay id}</c>, so the stream's duplicate window does not swallow it. The envelope id
/// itself travels in <c>messenger-id</c>.
/// Application headers (trace context, tenant, user, ...) are copied as they are; <c>messenger-*</c>, <c>Nats-*</c> and <c>Content-Type</c> are reserved.
/// </summary>
public static class NatsEnvelopeMapper
{
    public const string MsgIdHeader = "Nats-Msg-Id";
    public const string Prefix = "messenger-";
    public const string IdHeader = Prefix + "id";
    public const string MessageTypeHeader = Prefix + "message-type";
    public const string MessageVersionHeader = Prefix + "message-version";
    public const string ModeHeader = Prefix + "mode";
    public const string CorrelationIdHeader = Prefix + "correlation-id";
    public const string CausationIdHeader = Prefix + "causation-id";
    public const string CreatedAtHeader = Prefix + "created-at";
    /// <summary>Format of the body (<see cref="SerializedEnvelope.ContentType"/>); the transport never assumes JSON.</summary>
    public const string ContentTypeHeader = "Content-Type";

    public static NatsHeaders ToHeaders(SerializedEnvelope envelope)
    {
        var headers = new NatsHeaders
        {
            [MsgIdHeader] = MsgId(envelope),
            [IdHeader] = envelope.Id.ToString(),
            [MessageTypeHeader] = envelope.MessageType,
            [MessageVersionHeader] = envelope.MessageVersion.ToString(CultureInfo.InvariantCulture),
            [ModeHeader] = envelope.Mode.ToString(),
            [CorrelationIdHeader] = envelope.CorrelationId.ToString(),
            [CreatedAtHeader] = envelope.CreatedAt.ToString("O", CultureInfo.InvariantCulture),
            [ContentTypeHeader] = envelope.ContentType,
        };

        if (envelope.CausationId is { } causation)
            headers[CausationIdHeader] = causation.ToString();

        foreach (var (name, value) in envelope.Headers)
        {
            if (!IsReserved(name))
                headers[name] = value;
        }

        return headers;
    }

    /// <exception cref="FormatException">A required <c>messenger-*</c> header is missing or malformed (not a messenger message).</exception>
    public static SerializedEnvelope FromMessage(NatsHeaders? headers, byte[]? body)
    {
        if (headers is null) throw new FormatException("The message has no headers.");

        var custom = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, value) in headers)
        {
            if (!IsReserved(name))
                custom[name] = value.ToString();
        }

        return new SerializedEnvelope
        {
            // messenger-id; older producers sent the id only as Nats-Msg-Id
            Id = Guid.Parse(headers.TryGetLastValue(IdHeader, out var id) && !string.IsNullOrEmpty(id) ? id : Required(headers, MsgIdHeader)),
            MessageType = Required(headers, MessageTypeHeader),
            MessageVersion = int.Parse(Required(headers, MessageVersionHeader), CultureInfo.InvariantCulture),
            Mode = Enum.Parse<DeliveryMode>(Required(headers, ModeHeader)),
            CorrelationId = Guid.Parse(Required(headers, CorrelationIdHeader)),
            CausationId = headers.TryGetLastValue(CausationIdHeader, out var causation) ? Guid.Parse(causation) : null,
            CreatedAt = DateTimeOffset.Parse(Required(headers, CreatedAtHeader), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
            ContentType = Required(headers, ContentTypeHeader),
            Headers = custom,
            Body = body ?? [],
        };
    }

    /// <summary>JetStream's deduplication id: the envelope id, plus the replay id for a replayed dead letter.</summary>
    public static string MsgId(SerializedEnvelope envelope) =>
        envelope.Headers.TryGetValue(MessengerHeaders.ReplayId, out var replay) && !string.IsNullOrEmpty(replay)
            ? $"{envelope.Id}-r{replay}"
            : envelope.Id.ToString();

    /// <summary>All headers of a received message as they are (for dead-lettering a message that cannot be read).</summary>
    public static Dictionary<string, string> RawHeaders(NatsHeaders? headers)
    {
        var raw = new Dictionary<string, string>(StringComparer.Ordinal);
        if (headers is null) return raw;
        foreach (var (name, value) in headers)
            raw[name] = value.ToString();
        return raw;
    }

    private static bool IsReserved(string name) =>
        name.StartsWith(Prefix, StringComparison.OrdinalIgnoreCase) || name.StartsWith("Nats-", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(name, ContentTypeHeader, StringComparison.OrdinalIgnoreCase);

    private static string Required(NatsHeaders headers, string name) =>
        headers.TryGetLastValue(name, out var value) && !string.IsNullOrEmpty(value)
            ? value
            : throw new FormatException($"Header '{name}' is missing.");
}
