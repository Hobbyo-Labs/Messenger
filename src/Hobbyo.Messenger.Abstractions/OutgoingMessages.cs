namespace Hobbyo.Messenger;

/// <summary>
/// Handler return value with messages to send after successful processing
/// (cascading messages). Lets handlers be written as pure functions.
/// </summary>
public sealed class OutgoingMessages : List<OutgoingMessage>
{
    public OutgoingMessages Publish(object message, DeliveryOptions? options = null)
    {
        Add(new OutgoingMessage(message, DeliveryMode.Publish, options));
        return this;
    }

    public OutgoingMessages Send(object message, DeliveryOptions? options = null)
    {
        Add(new OutgoingMessage(message, DeliveryMode.Send, options));
        return this;
    }

    public OutgoingMessages Schedule(object message, DateTimeOffset dueAt, string? key = null, DeliveryOptions? options = null)
    {
        Add(new OutgoingMessage(message, DeliveryMode.Send, options, dueAt, key));
        return this;
    }
}

public sealed record OutgoingMessage(
    object Message,
    DeliveryMode Mode,
    DeliveryOptions? Options = null,
    DateTimeOffset? DueAt = null,
    string? ScheduleKey = null);
