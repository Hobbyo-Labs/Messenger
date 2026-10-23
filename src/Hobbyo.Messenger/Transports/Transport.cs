namespace Hobbyo.Messenger.Transports;

/// <summary>
/// Transport (delivery strategy) — local in-memory queue, durable DB queue, NATS JetStream, ...
/// Identified by the destination URI scheme (<c>local://</c>, <c>nats://</c>).
/// </summary>
public interface ITransport
{
    string Scheme { get; }

    ValueTask SendAsync(Envelope envelope, CancellationToken cancellationToken);

    /// <summary>Starts receiving (listeners / workers).</summary>
    Task StartAsync(CancellationToken cancellationToken);

    Task StopAsync(CancellationToken cancellationToken);

    /// <summary>What the transport guarantees natively — lets the core and the durable outbox decide without special-casing a broker.</summary>
    TransportCapabilities Capabilities => TransportCapabilities.None;
}

/// <summary>Native guarantees of a transport.</summary>
[Flags]
public enum TransportCapabilities
{
    None = 0,

    /// <summary>Messages survive a restart of the broker/process once <see cref="ITransport.SendAsync"/> completed.</summary>
    Durable = 1,

    /// <summary>A repeated send of the same envelope id is dropped by the transport.</summary>
    NativeDeduplication = 2,

    /// <summary>The transport can deliver at <see cref="Envelope.DueAt"/> by itself.</summary>
    NativeDelay = 4,

    /// <summary>Envelopes with the same <see cref="Envelope.OrderingKey"/> are processed in send order (see <see cref="OrderedByAttribute"/>).</summary>
    OrderedPartitions = 8,

    /// <summary>Receipt is acknowledged after processing; unacknowledged messages are redelivered.</summary>
    Acknowledgements = 16,
}

public enum ReceiveResult
{
    Succeeded,
    Retry,
    DeadLettered,
    Discarded,

    /// <summary>
    /// The consumer no longer owns the delivery (<see cref="DeliveryLostException"/>, e.g. its lock expired and another consumer took it over):
    /// the attempt was rolled back and the message is left to its new owner — no retry, no dead letter.
    /// </summary>
    Abandoned,
}

/// <summary>Result of processing a received envelope — the transport acknowledges based on it (ack/nak/term).</summary>
public readonly record struct ReceiveOutcome(ReceiveResult Result, TimeSpan RetryDelay = default)
{
    public static ReceiveOutcome Succeeded => new(ReceiveResult.Succeeded);
    public static ReceiveOutcome DeadLettered => new(ReceiveResult.DeadLettered);
    public static ReceiveOutcome Discarded => new(ReceiveResult.Discarded);
    public static ReceiveOutcome Abandoned => new(ReceiveResult.Abandoned);

    public static ReceiveOutcome RetryAfter(TimeSpan delay) => new(ReceiveResult.Retry, delay);
}

/// <summary>
/// Thrown (typically by a middleware, inside the handler's transaction) when the consumer finds out it no longer owns the delivery — e.g. the
/// durable outbox row's lock expired and another instance claimed it. The receiver abandons the attempt (<see cref="ReceiveResult.Abandoned"/>)
/// instead of consulting the error policy: the new owner processes the message.
/// </summary>
public sealed class DeliveryLostException(string message) : MessengerException(message);

/// <summary>Processes a received envelope (new DI scope, error policy, dead letter). Called by transports.</summary>
public interface IEnvelopeReceiver
{
    Task<ReceiveOutcome> ReceiveAsync(Envelope envelope, CancellationToken cancellationToken);
}
