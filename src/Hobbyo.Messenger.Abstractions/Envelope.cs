namespace Hobbyo.Messenger;

public enum DeliveryMode
{
    /// <summary>Inline processing via <see cref="IMessageBus.InvokeAsync(object, CancellationToken)"/>.</summary>
    Invoke,

    /// <summary>Exactly one receiver.</summary>
    Send,

    /// <summary>0..n subscribers.</summary>
    Publish,
}

/// <summary>Message envelope — metadata that travels with the message through the outbox and transports.</summary>
public sealed class Envelope
{
    public Envelope(object message)
    {
        Message = message ?? throw new ArgumentNullException(nameof(message));
    }

    public Guid Id { get; init; } = Guid.CreateVersion7();

    public object Message { get; set; }

    /// <summary>Stable message identity (see <see cref="MessageIdentityAttribute"/>).</summary>
    public string MessageType { get; set; } = "";

    public int MessageVersion { get; set; } = 1;

    public DeliveryMode Mode { get; set; }

    /// <summary>Id of the whole flow (inherited from the parent message).</summary>
    public Guid CorrelationId { get; set; }

    /// <summary>Id of the message whose processing caused this message.</summary>
    public Guid? CausationId { get; set; }

    public Dictionary<string, string> Headers { get; init; } = new(StringComparer.Ordinal);

    /// <summary>Where the message goes (e.g. <c>local://default</c>, <c>nats://...</c>). Filled in by the router.</summary>
    public Uri? Destination { get; set; }

    /// <summary>The specific handler the message is meant for (publish fan-out). Null = all handlers of the type.</summary>
    public string? HandlerId { get; set; }

    public DateTimeOffset? DueAt { get; set; }

    public string? ScheduleKey { get; set; }

    /// <summary>
    /// Ordering key (see <see cref="OrderedByAttribute"/>): envelopes with the same key are processed in the order they were sent.
    /// Null = no ordering.
    /// </summary>
    public string? OrderingKey { get; set; }

    /// <summary>Number of processing attempts made so far.</summary>
    public int Attempts { get; set; }

    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Shallow copy with a new Id — for fan-out to multiple destinations.</summary>
    public Envelope CloneForDestination(Uri? destination, string? handlerId) => new(Message)
    {
        MessageType = MessageType,
        MessageVersion = MessageVersion,
        Mode = Mode,
        CorrelationId = CorrelationId,
        CausationId = CausationId,
        Headers = new Dictionary<string, string>(Headers, StringComparer.Ordinal),
        Destination = destination,
        HandlerId = handlerId,
        DueAt = DueAt,
        ScheduleKey = ScheduleKey,
        OrderingKey = OrderingKey,
        CreatedAt = CreatedAt,
    };

    public override string ToString() => $"{MessageType}#{Id}";
}
