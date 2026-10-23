using Hobbyo.Messenger.ErrorHandling;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>Durable messaging over EF Core (<see cref="EfCoreMessengerOptions.UseDurableMessaging"/>): outbox, inbox, scheduler, dead letters.</summary>
public sealed class DurableMessagingOptions
{
    /// <summary>How often the agent looks for due rows when it is not woken up by a commit (other instances, scheduled messages, retries).</summary>
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long a claimed row stays locked without a renewal. The lock is renewed right before the row starts and every third of this while it
    /// runs, so it bounds how long the rows of a crashed instance wait, not how long a handler may take. If an instance stalls longer than this
    /// (and another one takes the row over), its handler transaction rolls back (<see cref="Transports.DeliveryLostException"/>) — only the new
    /// owner's run commits.
    /// </summary>
    public TimeSpan LockDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Maximum number of rows claimed in one round. Each local queue (and all transports together) also holds at most 4 rows per worker
    /// (<c>MaxParallelism</c>; <see cref="TransportParallelism"/> for transports), so rows are claimed only when they can start soon.
    /// </summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>
    /// Workers handing rows to transports (one lane for all non-local destinations; per instance). Default: <c>ProcessorCount</c> — the hand-over
    /// mostly waits for the broker's confirmation, so a higher value can raise throughput on small machines.
    /// </summary>
    public int TransportParallelism { get; set; } = Environment.ProcessorCount;

    /// <summary>
    /// <c>local://</c> deliveries stay in the outbox table, which is the queue: a worker runs the handler and deletes the row in the handler's
    /// own transaction (survives restarts; the handler's database changes commit once, even when an expired lock lets another instance
    /// run it again — side effects outside the database are at-least-once). False = rows are handed to the in-memory local transport.
    /// </summary>
    public bool DurableLocalQueues { get; set; } = true;

    /// <summary>Deduplicates envelopes received from transports per handler (<c>(message id, handler id)</c> stored in the handler's transaction).</summary>
    public bool Inbox { get; set; } = true;

    /// <summary>How long inbox entries are kept (redeliveries older than this are no longer recognized).</summary>
    public TimeSpan InboxRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>How often expired inbox entries (and dead letters, see <see cref="DeadLetterRetention"/>) are deleted.</summary>
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// How long dead letters are kept (by <c>FailedAt</c>); older ones are deleted by the agent every <see cref="CleanupInterval"/>.
    /// Null (default) = kept until replayed or deleted (<see cref="IDeadLetterStore"/>).
    /// </summary>
    public TimeSpan? DeadLetterRetention { get; set; }

    /// <summary>
    /// Run the delivering agent in this process. False = this instance only writes rows (e.g. a web node), other instances deliver them.
    /// </summary>
    public bool RunAgent { get; set; } = true;

    /// <summary>
    /// Rules for a row the agent fails to hand over — the transport refused it (e.g. the broker is down), no transport is registered for its
    /// scheme, or another failure outside the handler. Every failure counts an attempt and postpones the row (keeping its ordering key held)
    /// until the rules end in a dead letter. Default: 5 s, 30 s, 1 min, 2 min, 5 min, then every 10 min for about a day.
    /// Failures before the handler runs (unknown message type or version, no such handler on this node) follow <c>MessengerOptions.ErrorHandling</c>.
    /// <para>
    /// Rules of yours (<c>TransportErrorHandling.On&lt;TException&gt;()</c>) take precedence over the default. To change the default itself, start
    /// over with <c>Default.DeadLetterImmediately()</c> (it clears the steps): calling <c>Default.RetryWithCooldown(...)</c> alone would append to
    /// the day of retries above.
    /// </para>
    /// </summary>
    public ErrorHandlingOptions TransportErrorHandling { get; } = DefaultTransportErrorHandling();

    private static ErrorHandlingOptions DefaultTransportErrorHandling()
    {
        var rules = new ErrorHandlingOptions();
        TimeSpan[] delays =
        [
            TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(5),
            .. Enumerable.Repeat(TimeSpan.FromMinutes(10), 143),
        ];

        // replaces the steps of the handler default (50 ms / 250 ms / 1 s): an outage is waited out, not dead-lettered within a second
        rules.Default.DeadLetterImmediately().RetryWithCooldown(delays);
        return rules;
    }
}
