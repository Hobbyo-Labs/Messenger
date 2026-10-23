namespace Hobbyo.Messenger.Delivery;

/// <summary>Envelope headers with a meaning for the messenger itself (application headers are free-form).</summary>
public static class MessengerHeaders
{
    /// <summary>
    /// Set by a dead-letter replay to a fresh value on every replay. The envelope id stays the same (the inbox still recognizes handlers that
    /// already processed the original), but a transport with publish deduplication by id must not drop the replay as a duplicate
    /// (NATS: <c>Nats-Msg-Id = {id}-r{replay id}</c>).
    /// </summary>
    public const string ReplayId = "messenger-replay-id";

    /// <summary>Where an unreadable message was received (e.g. the NATS subject) — on dead letters of an <see cref="Serialization.UnreadableMessage"/>.</summary>
    public const string SourceAddress = "messenger-source-address";
}
