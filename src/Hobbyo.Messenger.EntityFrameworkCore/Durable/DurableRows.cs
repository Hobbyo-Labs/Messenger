using System.Text.Json;
using System.Text.Json.Serialization;
using Hobbyo.Messenger.Serialization;
using Microsoft.EntityFrameworkCore;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>
/// One outgoing delivery: a serialized envelope for one route (one handler / one destination). Times are Unix milliseconds,
/// so every provider (SQLite included) can compare and order them.
/// </summary>
public sealed class OutboxMessageRow
{
    /// <summary>Envelope id (a fan-out produces one envelope, and so one row, per route).</summary>
    public Guid Id { get; set; }

    public string MessageType { get; set; } = "";

    public int MessageVersion { get; set; }

    public DeliveryMode Mode { get; set; }

    public Guid CorrelationId { get; set; }

    public Guid? CausationId { get; set; }

    /// <summary>Envelope headers as a JSON object.</summary>
    public string Headers { get; set; } = "{}";

    public string Destination { get; set; } = "";

    public string? HandlerId { get; set; }

    /// <summary>When the row may be delivered (Unix ms). Equals <see cref="CreatedAt"/> for immediate deliveries.</summary>
    public long DueAt { get; set; }

    /// <summary>Scheduling key — unique; scheduling again with the same key replaces the row, cancelling deletes it.</summary>
    public string? ScheduleKey { get; set; }

    /// <summary>Processing attempts so far (durable local queue retries).</summary>
    public int Attempts { get; set; }

    public long CreatedAt { get; set; }

    /// <summary>
    /// Monotonic staging order within an instance (<see cref="OutboxSequence"/>) — ties of <see cref="CreatedAt"/> are common.
    /// Rows with the same <see cref="OrderingKey"/> are delivered in this order.
    /// </summary>
    public long Sequence { get; set; }

    /// <summary>
    /// Ordering key (<see cref="Envelope.OrderingKey"/>): a row is not claimed while an earlier row (by <see cref="Sequence"/>) with the same key,
    /// handler and destination is due, in progress or waiting for a retry.
    /// </summary>
    public string? OrderingKey { get; set; }

    public string ContentType { get; set; } = "";

    public byte[] Body { get; set; } = [];

    /// <summary>Claimed until (Unix ms); null = free.</summary>
    public long? LockedUntil { get; set; }

    /// <summary>Instance that claimed the row.</summary>
    public string? LockedBy { get; set; }

    /// <summary>The claim found the row's lock expired: its previous run never finished (not stored).</summary>
    internal bool Interrupted { get; set; }

    internal bool IsLocal => IsLocalDestination(Destination);

    internal static bool IsLocalDestination(string destination) => destination.StartsWith("local://", StringComparison.OrdinalIgnoreCase);

    internal static string QueueOf(string destination) => new Uri(destination).Host;

    internal static OutboxMessageRow From(SerializedEnvelope envelope, long now) => new()
    {
        Id = envelope.Id,
        MessageType = envelope.MessageType,
        MessageVersion = envelope.MessageVersion,
        Mode = envelope.Mode,
        CorrelationId = envelope.CorrelationId,
        CausationId = envelope.CausationId,
        Headers = DurableJson.Write(envelope.Headers),
        Destination = envelope.Destination ?? throw new MessengerException($"Envelope {envelope} has no destination."),
        HandlerId = envelope.HandlerId,
        DueAt = envelope.DueAt is { } dueAt ? Math.Max(dueAt.ToUnixTimeMilliseconds(), now) : now,
        ScheduleKey = envelope.ScheduleKey,
        Attempts = envelope.Attempts,
        CreatedAt = now,
        Sequence = OutboxSequence.Next(),
        OrderingKey = envelope.OrderingKey,
        ContentType = envelope.ContentType,
        Body = envelope.Body,
    };

    internal SerializedEnvelope ToSerialized() => new()
    {
        Id = Id,
        MessageType = MessageType,
        MessageVersion = MessageVersion,
        Mode = Mode,
        CorrelationId = CorrelationId,
        CausationId = CausationId,
        Headers = DurableJson.Headers(Headers),
        Destination = Destination,
        HandlerId = HandlerId,
        ScheduleKey = ScheduleKey,
        OrderingKey = OrderingKey,
        Attempts = Attempts,
        CreatedAt = DateTimeOffset.FromUnixTimeMilliseconds(CreatedAt),
        ContentType = ContentType,
        Body = Body,
    };
}

/// <summary>A received envelope already processed by a handler (deduplication of redeliveries).</summary>
public sealed class InboxRow
{
    public Guid MessageId { get; set; }

    public string HandlerId { get; set; } = "";

    /// <summary>Unix ms.</summary>
    public long ProcessedAt { get; set; }
}

/// <summary>A message that could not be processed.</summary>
public sealed class DeadLetterRow
{
    public Guid Id { get; set; }

    public Guid MessageId { get; set; }

    public string MessageType { get; set; } = "";

    public int MessageVersion { get; set; }

    public DeliveryMode Mode { get; set; }

    public Guid CorrelationId { get; set; }

    public Guid? CausationId { get; set; }

    public string Headers { get; set; } = "{}";

    public string? Destination { get; set; }

    public string? HandlerId { get; set; }

    public string? OrderingKey { get; set; }

    public int Attempts { get; set; }

    public long CreatedAt { get; set; }

    public string ContentType { get; set; } = "";

    public byte[] Body { get; set; } = [];

    public string ExceptionType { get; set; } = "";

    public string ExceptionMessage { get; set; } = "";

    public string? ExceptionDetails { get; set; }

    /// <summary>Unix ms.</summary>
    public long FailedAt { get; set; }

    /// <summary>
    /// Column values come from the envelope (for a message a transport could not read: from foreign headers) — they are cut to the column
    /// sizes, so an oversized value cannot make the dead-letter insert fail; the full values stay in <see cref="Headers"/> where a transport
    /// keeps them.
    /// </summary>
    internal static DeadLetterRow From(SerializedEnvelope envelope, string? handlerId, Exception exception, long failedAt) => new()
    {
        Id = Guid.CreateVersion7(),
        MessageId = envelope.Id,
        MessageType = Clamp(envelope.MessageType, MessageTypeLength),
        MessageVersion = envelope.MessageVersion,
        Mode = envelope.Mode,
        CorrelationId = envelope.CorrelationId,
        CausationId = envelope.CausationId,
        Headers = DurableJson.Write(envelope.Headers),
        Destination = ClampOrNull(envelope.Destination, DestinationLength),
        HandlerId = ClampOrNull(handlerId ?? envelope.HandlerId, HandlerIdLength),
        OrderingKey = ClampOrNull(envelope.OrderingKey, OrderingKeyLength),
        Attempts = envelope.Attempts,
        CreatedAt = envelope.CreatedAt.ToUnixTimeMilliseconds(),
        ContentType = Clamp(envelope.ContentType, ContentTypeLength),
        Body = envelope.Body,
        ExceptionType = Clamp(exception.GetType().FullName ?? exception.GetType().Name, ExceptionTypeLength),
        ExceptionMessage = exception.Message,
        ExceptionDetails = exception.ToString(),
        FailedAt = failedAt,
    };

    internal const int MessageTypeLength = 256, DestinationLength = 512, HandlerIdLength = 1024, ContentTypeLength = 100, OrderingKeyLength = 512,
        ExceptionTypeLength = 512;

    private static string Clamp(string value, int length) => value.Length <= length ? value : value[..length];

    private static string? ClampOrNull(string? value, int length) => value is null ? null : Clamp(value, length);

    internal static DeadLetterRow From(OutboxMessageRow row, Exception exception, long failedAt) =>
        From(row.ToSerialized(), row.HandlerId, exception, failedAt);

    /// <summary>
    /// The replay as an outbox row: same envelope id (the inbox still recognizes handlers that processed the original), a fresh
    /// <see cref="Delivery.MessengerHeaders.ReplayId"/> so a transport deduplicating by id (NATS) does not drop it.
    /// </summary>
    internal OutboxMessageRow ToOutboxRow(long now) => new()
    {
        Id = MessageId,
        MessageType = MessageType,
        MessageVersion = MessageVersion,
        Mode = Mode,
        CorrelationId = CorrelationId,
        CausationId = CausationId,
        Headers = WithReplayId(Headers),
        Destination = Destination ?? throw new MessengerException($"Dead letter {Id} has no destination and cannot be replayed."),
        HandlerId = HandlerId,
        DueAt = now,
        Attempts = 0,
        CreatedAt = now,
        Sequence = OutboxSequence.Next(),
        OrderingKey = OrderingKey,
        ContentType = ContentType,
        Body = Body,
    };

    private static string WithReplayId(string headersJson)
    {
        var headers = DurableJson.Headers(headersJson);
        headers[Delivery.MessengerHeaders.ReplayId] = Guid.CreateVersion7().ToString("N");
        return DurableJson.Write(headers);
    }
}

/// <summary>
/// Monotonic sequence of staged rows: <c>max(now in ticks, previous + 1)</c>. Exact within one instance; across instances it follows the clocks,
/// which only matters for concurrent producers of the same ordering key (whose relative order is undefined anyway).
/// </summary>
public static class OutboxSequence
{
    private static long _last;

    public static long Next()
    {
        while (true)
        {
            var last = Interlocked.Read(ref _last);
            var next = Math.Max(DateTime.UtcNow.Ticks, last + 1);
            if (Interlocked.CompareExchange(ref _last, next, last) == last) return next;
        }
    }
}

/// <summary>Header columns as JSON — through a source-generated context (no reflection, Native AOT), same output as the default options.</summary>
internal static class DurableJson
{
    public static string Write(Dictionary<string, string> headers) => JsonSerializer.Serialize(headers, DurableJsonContext.Default.DictionaryStringString);

    public static Dictionary<string, string> Headers(string json) =>
        JsonSerializer.Deserialize(json, DurableJsonContext.Default.DictionaryStringString) is { } headers
            ? new Dictionary<string, string>(headers, StringComparer.Ordinal)
            : new Dictionary<string, string>(StringComparer.Ordinal);
}

[JsonSerializable(typeof(Dictionary<string, string>))]
internal sealed partial class DurableJsonContext : JsonSerializerContext;

public static class DurableMessagingModelBuilderExtensions
{
    /// <summary>
    /// Maps the durable messaging tables (<c>messenger_outbox</c>, <c>messenger_inbox</c>, <c>messenger_dead_letters</c>), required by
    /// <see cref="EfCoreMessengerOptions.UseDurableMessaging"/>. Add a migration afterwards.
    /// </summary>
    /// <param name="schema">Database schema, e.g. <c>"bus"</c> on PostgreSQL (SQLite has no schemas — leave null).</param>
    /// <param name="tablePrefix">Prefix of the table names.</param>
    public static ModelBuilder AddMessengerDurableMessaging(this ModelBuilder modelBuilder, string? schema = null, string tablePrefix = "messenger_")
    {
        modelBuilder.Entity<OutboxMessageRow>(entity =>
        {
            entity.ToTable(tablePrefix + "outbox", schema);
            entity.HasKey(r => r.Id);
            entity.Property(r => r.Id).ValueGeneratedNever();
            entity.Property(r => r.MessageType).HasMaxLength(256);
            entity.Property(r => r.Destination).HasMaxLength(512);
            entity.Property(r => r.HandlerId).HasMaxLength(1024);
            entity.Property(r => r.ScheduleKey).HasMaxLength(512);
            entity.Property(r => r.ContentType).HasMaxLength(100);
            entity.Property(r => r.LockedBy).HasMaxLength(100);
            entity.HasIndex(r => r.ScheduleKey).IsUnique();
            entity.Property(r => r.OrderingKey).HasMaxLength(512);
            // property names instead of anonymous types (an expression creating one needs reflection — trimming / Native AOT); same model
            entity.HasIndex(nameof(OutboxMessageRow.DueAt), nameof(OutboxMessageRow.Sequence));                // the claim: due rows in staging order
            entity.HasIndex(nameof(OutboxMessageRow.Destination), nameof(OutboxMessageRow.DueAt), nameof(OutboxMessageRow.Sequence)); // the claim while a lane is full
            entity.HasIndex(nameof(OutboxMessageRow.OrderingKey), nameof(OutboxMessageRow.Sequence));
        });

        modelBuilder.Entity<InboxRow>(entity =>
        {
            entity.ToTable(tablePrefix + "inbox", schema);
            entity.HasKey(nameof(InboxRow.MessageId), nameof(InboxRow.HandlerId));
            entity.Property(r => r.HandlerId).HasMaxLength(1024);
            entity.HasIndex(r => r.ProcessedAt);
        });

        modelBuilder.Entity<DeadLetterRow>(entity =>
        {
            entity.ToTable(tablePrefix + "dead_letters", schema);
            entity.HasKey(r => r.Id);
            entity.Property(r => r.Id).ValueGeneratedNever();
            entity.Property(r => r.MessageType).HasMaxLength(DeadLetterRow.MessageTypeLength);
            entity.Property(r => r.Destination).HasMaxLength(DeadLetterRow.DestinationLength);
            entity.Property(r => r.HandlerId).HasMaxLength(DeadLetterRow.HandlerIdLength);
            entity.Property(r => r.ContentType).HasMaxLength(DeadLetterRow.ContentTypeLength);
            entity.Property(r => r.OrderingKey).HasMaxLength(DeadLetterRow.OrderingKeyLength);
            entity.Property(r => r.ExceptionType).HasMaxLength(DeadLetterRow.ExceptionTypeLength);
            entity.HasIndex(r => r.FailedAt);
        });

        return modelBuilder;
    }
}
