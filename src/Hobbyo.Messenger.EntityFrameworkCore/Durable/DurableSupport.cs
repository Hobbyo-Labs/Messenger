using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Hobbyo.Messenger.Routing;
using Hobbyo.Messenger.Serialization;
using Microsoft.EntityFrameworkCore;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>Wakes the <see cref="DurableMessagingAgent{TDbContext}"/> up after a commit, so new rows don't wait for the next poll.</summary>
public sealed class DurableMessagingSignal
{
    private TaskCompletionSource _signal = New();

    public void Notify() => _signal.TrySetResult();

    /// <summary>Waits for <see cref="Notify"/> or the timeout, whichever comes first.</summary>
    public async Task WaitAsync(TimeSpan timeout, TimeProvider time, CancellationToken cancellationToken)
    {
        var signal = _signal;
        if (!signal.Task.IsCompleted)
        {
            using var delay = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            await Task.WhenAny(signal.Task, Task.Delay(timeout, time, delay.Token));
            await delay.CancelAsync();
            cancellationToken.ThrowIfCancellationRequested();
        }

        Interlocked.CompareExchange(ref _signal, New(), signal);
    }

    private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>Process-local bookkeeping that links in-memory envelopes to their outbox rows.</summary>
public sealed class DurableDeliveries(DurableMessagingOptions options, TimeProvider time)
{
    private readonly ConditionalWeakTable<Envelope, StrongBox<Guid>> _rows = new();

    // Rows this process announces as dispatched at flush (id → when marked), so its own agent does not announce them again. Kept only when
    // this process runs the agent; an entry leaves when the agent picks the row up, or when the agent finds the row gone (processed by another
    // instance, rolled back) — so it is bounded by the rows still pending.
    private readonly ConcurrentDictionary<Guid, long> _announced = new();

    /// <summary>Identifies this instance in row locks.</summary>
    public string InstanceId { get; } = Truncate($"{Environment.MachineName}:{Environment.ProcessId}:{Guid.NewGuid():N}", 100);

    /// <summary>The envelope is being processed from an outbox row of the durable local queue.</summary>
    internal void Register(Envelope envelope, Guid rowId) => _rows.AddOrUpdate(envelope, new StrongBox<Guid>(rowId));

    public bool TryGetRow(Envelope envelope, out Guid rowId)
    {
        if (_rows.TryGetValue(envelope, out var box))
        {
            rowId = box.Value;
            return true;
        }

        rowId = default;
        return false;
    }

    /// <summary>
    /// Observers are told about the row at flush time, so the agent must not announce it again. Marked when the row is staged (before the
    /// commit) — the agent may claim the row between the commit and the flush.
    /// </summary>
    internal void MarkAnnounced(Guid rowId)
    {
        if (options.RunAgent) _announced[rowId] = time.GetUtcNow().ToUnixTimeMilliseconds();
    }

    /// <summary>The row will not be announced at flush after all (rolled back, replaced, or the agent announces it after the caller's commit).</summary>
    internal void ForgetAnnounced(Guid rowId) => _announced.TryRemove(rowId, out _);

    internal bool TakeAnnounced(Guid rowId) => _announced.TryRemove(rowId, out _);

    internal int AnnouncedCount => _announced.Count;

    /// <summary>Rows marked before <paramref name="markedBefore"/> (Unix ms) — candidates for the sweep of rows that are gone.</summary>
    internal List<Guid> AnnouncedBefore(long markedBefore) => _announced.Where(e => e.Value < markedBefore).Select(e => e.Key).ToList();

    private static string Truncate(string value, int length) => value.Length <= length ? value : value[^length..];
}

/// <summary>
/// No handler for the row's message (or its handler id) on this node — typically a newer deployment staged it while an older one claimed it.
/// Retried with a cooldown like an unknown message type (see <c>DurableMessagingRegistration</c>), then dead-lettered.
/// </summary>
public sealed class HandlerUnavailableException(string? handlerId, Type messageType)
    : MessengerException(handlerId is null
        ? $"No handler for message '{messageType.FullName}' on this node."
        : $"Handler '{handlerId}' for message '{messageType.FullName}' does not exist on this node.")
{
    public string? HandlerId { get; } = handlerId;

    public Type MessageType { get; } = messageType;
}

/// <summary>Operations on a row claimed by this instance — each takes effect only while the instance still holds the row's lock.</summary>
internal static class ClaimedRows
{
    /// <summary>
    /// Moves the row to the dead letters in one transaction. False = another instance took the row over (or it is gone): nothing is written,
    /// the new owner decides its fate.
    /// </summary>
    public static async Task<bool> DeadLetterAsync(DbContext db, Guid rowId, string owner, DeadLetterRow deadLetter, CancellationToken cancellationToken)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        var deleted = await db.Set<OutboxMessageRow>().Where(r => r.Id == rowId && r.LockedBy == owner).ExecuteDeleteAsync(cancellationToken);
        if (deleted == 0) return false; // disposing the transaction rolls it back

        db.Set<DeadLetterRow>().Add(deadLetter);
        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return true;
    }
}

/// <summary>Turns an envelope into outbox rows: one per route (the fan-out is decided at stage time).</summary>
public sealed class OutboxRowFactory(IEnvelopeSerializer serializer, IMessageRouter router)
{
    public IReadOnlyList<(OutboxMessageRow Row, Envelope Envelope)> Create(Envelope envelope, long now)
    {
        List<Envelope> targets;
        if (envelope.Destination is not null)
        {
            targets = [envelope];
        }
        else
        {
            var routes = router.Route(envelope);
            targets = routes.Count == 1
                ? [Target(envelope, routes[0])]
                : routes.Select(r => Target(envelope.CloneForDestination(r.Destination, r.HandlerId), r)).ToList();
        }

        if (envelope.ScheduleKey is not null && targets.Count > 1)
            throw new MessengerException($"Scheduled message {envelope} (key '{envelope.ScheduleKey}') has {targets.Count} routes; a keyed schedule must have exactly one.");

        return targets.Select(t => (OutboxMessageRow.From(serializer.Serialize(t), now), t)).ToArray();
    }

    private static Envelope Target(Envelope envelope, MessageRoute route)
    {
        envelope.Destination = route.Destination;
        envelope.HandlerId = route.HandlerId;
        return envelope;
    }
}
