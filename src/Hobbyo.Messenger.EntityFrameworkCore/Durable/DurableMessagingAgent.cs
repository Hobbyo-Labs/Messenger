using System.Collections.Concurrent;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Observability;
using Hobbyo.Messenger.Serialization;
using Hobbyo.Messenger.Transports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>
/// Delivers outbox rows. Woken up after every commit (<see cref="DurableMessagingSignal"/>) and polling as a fallback (other instances,
/// scheduled messages, retries, rows written inside the caller's own transaction).
/// <list type="bullet">
/// <item>Claim: due, unlocked rows are locked with one conditional <c>UPDATE … WHERE id IN (…) AND unlocked</c> and read back by
/// <c>locked_by = @me</c> — portable and safe with several instances (no leader). Losing every candidate to another instance re-selects
/// right away instead of waiting for the next poll.</item>
/// <item>Lanes: each local queue (and all transports together) is a lane with its own workers (<c>MaxParallelism</c>, 1 = in claim order);
/// a lane holds at most <see cref="ClaimAheadFactor"/> × its parallelism rows (claimed or running), so rows are claimed only when they can
/// start soon, and a slow lane never delays the others. While a lane is full, the claim reads only the rows of the lanes with room, each
/// destination by the <c>(destination, due_at, sequence)</c> index and at most its room — the backlog of a full lane is not walked on every
/// wake-up; a scan of the whole due backlog (which also finds destinations no lane has seen yet) runs at most once per <c>PollingInterval</c>.
/// Lane workers survive any failure (it is logged and the row left to its lock's expiry) — see <see cref="DurableLane"/>.</item>
/// <item>Durable local queue (<c>local://</c>): runs the handler through <see cref="IEnvelopeReceiver"/>; the row is deleted in the handler's
/// own transaction (<see cref="DurableReceiveMiddleware{TDbContext}"/>), a retry moves <c>DueAt</c>, a dead letter moves the row to the dead letter table.</item>
/// <item>Other destinations: handed to the transport (which must confirm, e.g. a NATS PubAck), then deleted — at-least-once to the transport.</item>
/// <item>Locks: a row's lock is renewed right before it starts unless it was claimed less than a third of <c>LockDuration</c> ago, and
/// periodically while it runs; every later write — postpone, delete, dead letter, the in-transaction delete — requires this instance to
/// still hold it, so a row taken over by another instance is left to that instance. On shutdown the locks of unfinished rows are released.</item>
/// <item>Interrupted attempts: claiming a row whose lock expired (its previous run never finished — the instance crashed or stalled) counts
/// an attempt and asks the error rules (<see cref="DeliveryInterruptedException"/>) before running it again, so a message that kills the
/// process is eventually dead-lettered instead of crash-looping.</item>
/// <item>Failures outside the handler (unknown type/version/format, no such handler on this node, transport failures) count an attempt and
/// follow the error handling rules (<c>MessengerOptions.ErrorHandling</c> before the handler, <see cref="DurableMessagingOptions.TransportErrorHandling"/>
/// for the hand-over): postponed, then dead-lettered.</item>
/// <item>Ordering by key (<see cref="OutboxMessageRow.OrderingKey"/>): only the earliest pending row of a key (per handler and destination) is
/// claimable, so the key is processed — or handed to the transport — strictly in staging order; a retry or postponement holds the key back
/// (head-of-line).</item>
/// </list>
/// </summary>
public sealed class DurableMessagingAgent<TDbContext>(
    IServiceScopeFactory scopes,
    DurableMessagingOptions options,
    MessengerOptions messengerOptions,
    DurableMessagingSignal signal,
    DurableDeliveries deliveries,
    IEnvelopeSerializer serializer,
    IEnvelopeReceiver receiver,
    IHandlerRegistry registry,
    IEnumerable<ITransport> transports,
    MessengerObservers observers,
    TimeProvider time,
    ILogger<DurableMessagingAgent<TDbContext>> logger) : BackgroundService where TDbContext : DbContext
{
    /// <summary>A lane holds at most this many rows per worker (running + claimed and waiting).</summary>
    internal const int ClaimAheadFactor = 4;

    private const string TransportQueue = " transports";

    /// <summary>Re-selections in one round after another instance claimed every candidate first.</summary>
    private const int LostRaceRetries = 2;

    private readonly Dictionary<string, ITransport> _transports =
        transports.GroupBy(t => t.Scheme, StringComparer.OrdinalIgnoreCase).ToDictionary(g => g.Key, g => g.Last(), StringComparer.OrdinalIgnoreCase);

    private readonly ConcurrentDictionary<string, DurableLane> _lanes = new(StringComparer.Ordinal);

    /// <summary>Announcement marks still to be checked in the current sweep (see <see cref="SweepAnnouncedIfDueAsync"/>).</summary>
    private readonly Queue<Guid> _sweep = new();

    private DateTimeOffset _nextCleanup;
    private DateTimeOffset _nextSweep;
    private long _nextBacklogScan;
    private int _backlogScans;
    private CancellationToken _stopping;

    /// <summary>Claims that read the whole due backlog while a lane was full (see the class remarks) — at most one per polling interval.</summary>
    internal int BacklogScans => Volatile.Read(ref _backlogScans);

    /// <summary>Announcement marks checked per sweep step (one query).</summary>
    internal const int SweepChunk = 500;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        _stopping = stoppingToken;
        _nextCleanup = time.GetUtcNow();
        _nextSweep = time.GetUtcNow() + options.LockDuration;

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await ReleaseStaleAsync();
                    var claimed = await ClaimAndDispatchAsync(stoppingToken);
                    await CleanupIfDueAsync(stoppingToken);
                    await SweepAnnouncedIfDueAsync(stoppingToken);
                    if (claimed == 0)
                        await signal.WaitAsync(options.PollingInterval < options.LockDuration / 3 ? options.PollingInterval : options.LockDuration / 3,
                            time, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Durable messaging agent failed, retrying after {Interval}", options.PollingInterval);
                    await Task.Delay(options.PollingInterval, time, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                }
            }
        }
        finally
        {
            await StopLanesAsync();
        }
    }

    /// <summary>Claims due rows for the lanes that have room and hands them to the lanes. Returns the number of claimed rows.</summary>
    internal async Task<int> ClaimAndDispatchAsync(CancellationToken cancellationToken)
    {
        var claimed = await ClaimAsync(cancellationToken);
        var now = Now();
        foreach (var row in claimed)
            LaneOf(row.Destination).Enqueue(row, now);
        return claimed.Count;
    }

    /// <summary>Rows (or groups of rows) the lanes have room for, locked by this instance, in claim order.</summary>
    internal async Task<IReadOnlyList<OutboxMessageRow>> ClaimAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<TDbContext>().Set<OutboxMessageRow>();
        var owner = deliveries.InstanceId;

        for (var attempt = 0; ; attempt++)
        {
            var now = Now();
            var lockedUntil = now + (long)options.LockDuration.TotalMilliseconds;
            var candidates = await CandidatesAsync(outbox, now, cancellationToken);

            // only as many rows per lane as it can start soon
            var room = new Dictionary<string, int>(StringComparer.Ordinal);
            var chosen = new List<Guid>(candidates.Count);
            foreach (var candidate in candidates)
            {
                var lane = Group(candidate.Destination);
                if (!room.TryGetValue(lane, out var left)) left = _lanes.TryGetValue(lane, out var existing) ? existing.Room : Capacity(lane);
                if (left <= 0) continue;
                room[lane] = left - 1;
                chosen.Add(candidate.Id);
            }

            if (chosen.Count == 0) return [];

            // one round trip for the whole claim; a row whose lock expired (its previous run never finished) counts an attempt
            await outbox
                .Where(r => chosen.Contains(r.Id) && (r.LockedUntil == null || r.LockedUntil < now))
                .ExecuteUpdateAsync(s => s
                    .SetProperty(r => r.Attempts, r => r.LockedUntil != null ? r.Attempts + 1 : r.Attempts)
                    .SetProperty(r => r.LockedUntil, lockedUntil)
                    .SetProperty(r => r.LockedBy, owner), cancellationToken);

            var rows = await outbox.AsNoTracking()
                .Where(r => chosen.Contains(r.Id) && r.LockedBy == owner && r.LockedUntil == lockedUntil)
                .ToListAsync(cancellationToken);

            if (rows.Count == 0 && attempt < LostRaceRetries) continue; // another instance claimed them first: take the next ones now

            var attemptsBefore = candidates.ToDictionary(c => c.Id, c => c.Attempts);
            foreach (var row in rows)
                row.Interrupted = row.Attempts > attemptsBefore[row.Id];
            return rows.OrderBy(r => r.DueAt).ThenBy(r => r.Sequence).ToArray();
        }
    }

    /// <summary>
    /// Due, claimable rows in claim order. While no lane is full: the first <c>BatchSize</c> due rows (the <c>(due_at, sequence)</c> index walk
    /// stops there). While a lane is full: only the lanes with room, each destination through the <c>(destination, due_at, sequence)</c> index
    /// and at most the lane's room — unless a whole-backlog scan (full lanes excluded) is due, which also finds destinations no lane has seen yet.
    /// </summary>
    private async Task<List<Candidate>> CandidatesAsync(DbSet<OutboxMessageRow> outbox, long now, CancellationToken cancellationToken)
    {
        var lanes = _lanes.Values.Select(l => (Lane: l, Room: l.Room)).ToArray();
        var full = lanes.Where(l => l.Room <= 0).SelectMany(l => l.Lane.Destinations).ToArray();

        if (full.Length == 0 || now >= _nextBacklogScan)
        {
            if (full.Length > 0)
            {
                _nextBacklogScan = now + (long)options.PollingInterval.TotalMilliseconds;
                Interlocked.Increment(ref _backlogScans);
            }

            return await Claimable(outbox, now)
                .Where(r => !full.Contains(r.Destination))
                .OrderBy(r => r.DueAt).ThenBy(r => r.Sequence)
                .Select(r => new Candidate(r.Id, r.Destination, r.Attempts, r.DueAt, r.Sequence))
                .Take(options.BatchSize)
                .ToListAsync(cancellationToken);
        }

        // one UNION ALL round trip; every branch is an ordered range of the (destination, due_at, sequence) index
        IQueryable<Candidate>? query = null;
        foreach (var (lane, room) in lanes.Where(l => l.Room > 0))
        {
            var take = Math.Min(room, options.BatchSize);
            foreach (var destination in lane.Destinations)
            {
                var branch = Claimable(outbox, now)
                    .Where(r => r.Destination == destination)
                    .OrderBy(r => r.DueAt).ThenBy(r => r.Sequence)
                    .Select(r => new Candidate(r.Id, r.Destination, r.Attempts, r.DueAt, r.Sequence))
                    .Take(take);
                query = query is null ? branch : query.Concat(branch);
            }
        }

        if (query is null) return [];
        var rows = await query.ToListAsync(cancellationToken);
        return rows.OrderBy(r => r.DueAt).ThenBy(r => r.Sequence).Take(options.BatchSize).ToList();
    }

    /// <summary>
    /// Due, unlocked rows. Ordering by key: a row is skipped while an earlier row with the same key, handler and destination is due, in
    /// progress (claimed) or postponed (every postponement counts an attempt); a future scheduled row (never attempted) does not hold the key.
    /// </summary>
    private static IQueryable<OutboxMessageRow> Claimable(DbSet<OutboxMessageRow> outbox, long now) =>
        outbox.AsNoTracking()
            .Where(r => r.DueAt <= now && (r.LockedUntil == null || r.LockedUntil < now))
            .Where(r => r.OrderingKey == null || !outbox.Any(e =>
                e.OrderingKey == r.OrderingKey && e.HandlerId == r.HandlerId && e.Destination == r.Destination && e.Sequence < r.Sequence &&
                (e.DueAt <= now || e.Attempts > 0 || e.LockedUntil != null)));

    private sealed record Candidate(Guid Id, string Destination, int Attempts, long DueAt, long Sequence);

    private DurableLane LaneOf(string destination) =>
        _lanes.GetOrAdd(Group(destination), group =>
            new DurableLane(group.Trim(), Parallelism(group), Capacity(group), ProcessAsync, WakeUp, logger, _stopping).Start());

    private string Group(string destination) =>
        OutboxMessageRow.IsLocalDestination(destination) && options.DurableLocalQueues ? OutboxMessageRow.QueueOf(destination) : TransportQueue;

    private int Parallelism(string group) =>
        Math.Max(1, group == TransportQueue ? options.TransportParallelism : messengerOptions.Local.GetQueue(group).MaxParallelism);

    private int Capacity(string group) => Parallelism(group) * ClaimAheadFactor;

    private async Task StopLanesAsync()
    {
        var lanes = _lanes.Values.ToArray();
        foreach (var lane in lanes) lane.Complete();
        await Task.WhenAll(lanes.Select(l => l.Completion)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        // claimed but never started: give them back now instead of letting the lock expire (which would count an interrupted attempt)
        var unstarted = lanes.SelectMany(l => l.Drain()).ToArray();
        foreach (var chunk in unstarted.Chunk(500))
            await ReleaseAsync(chunk);
    }

    /// <summary>Gives back rows that have waited in their lane for a third of <c>LockDuration</c> (see <see cref="DurableLane"/>).</summary>
    private async Task ReleaseStaleAsync()
    {
        var claimedBefore = Now() - (long)(options.LockDuration / 3).TotalMilliseconds;
        var stale = _lanes.Values.SelectMany(l => l.TakeStale(claimedBefore)).ToArray();
        if (stale.Length == 0) return;

        logger.LogDebug("Giving back {Count} outbox rows waiting behind slow ones", stale.Length);
        foreach (var chunk in stale.Chunk(500))
            await ReleaseAsync(chunk);
    }

    /// <summary>
    /// Runs one claimed row. A failure is recorded (postponed, discarded or dead-lettered by the rules) once, after the attempt; if even that
    /// write fails (the database is down) the exception reaches the lane, which logs it and leaves the row to its lock's expiry.
    /// </summary>
    private async Task ProcessAsync(OutboxMessageRow row, CancellationToken cancellationToken)
    {
        Failure? failure;
        try
        {
            failure = await RunAsync(row, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // shutting down: the handler's transaction rolled back — give the row back for another instance (or the next start)
            await ReleaseAsync([row.Id]);
            return;
        }
        catch (Exception ex)
        {
            // the transport refused the row, no transport for its scheme, or an infrastructure failure around the handler
            failure = new Failure(ex, options.TransportErrorHandling);
        }

        if (failure is not null)
            await FailAsync(row, failure.Exception, failure.Rules, CancellationToken.None, failure.Attempts);
    }

    /// <summary>A failure outside the handler to record by the given rules (<paramref name="Attempts"/> null = one more than the row's).</summary>
    private sealed record Failure(Exception Exception, ErrorHandlingOptions Rules, int? Attempts = null);

    private async Task<Failure?> RunAsync(OutboxMessageRow row, CancellationToken cancellationToken)
    {
        // A row may wait in its lane after the claim; unless it was claimed moments ago (at least two thirds of the lock left — what a
        // renewal would leave by the next heartbeat), renew the lock before it starts — no row affected = another instance has taken
        // the row over (or it is gone), so leave it alone.
        var lockedUntil = row.LockedUntil ?? 0;
        if (Now() > lockedUntil - RenewalMargin)
        {
            if (await RenewLockAsync(row.Id, cancellationToken) is not { } renewed)
            {
                logger.LogDebug("Outbox row {Id} was taken over by another instance before it started, skipping", row.Id);
                return null;
            }

            lockedUntil = renewed;
        }

        var local = row.IsLocal && options.DurableLocalQueues;
        if (row.Interrupted && ResumeInterrupted(row, local ? messengerOptions.ErrorHandling : options.TransportErrorHandling) is { } interrupted)
            return interrupted;

        Envelope envelope;
        try
        {
            envelope = serializer.Deserialize(row.ToSerialized());
        }
        catch (Exception ex)
        {
            // newer version / unknown type / unknown format: typically a newer deployment staged it — wait for it (error handling rules)
            return new Failure(ex, messengerOptions.ErrorHandling);
        }

        if (local && !HasHandler(envelope))
            return new Failure(new HandlerUnavailableException(envelope.HandlerId, envelope.Message.GetType()), messengerOptions.ErrorHandling);

        if (local && envelope.HandlerId is null && registry.GetHandlers(envelope.Message.GetType()).Count > 1)
        {
            await SplitPerHandlerAsync(row, envelope, cancellationToken);
            return null;
        }

        if (!deliveries.TakeAnnounced(row.Id))
            observers.Dispatched(envelope);

        using var running = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        // the first renewal when two thirds of the lock are left, like after a renewal at the start
        var heartbeat = KeepLockAsync(row.Id, TimeSpan.FromMilliseconds(Math.Max(0, lockedUntil - RenewalMargin - Now())), running.Token);
        try
        {
            if (local)
                await ProcessLocallyAsync(row, envelope, cancellationToken);
            else
                await SendAsync(row, envelope, cancellationToken);
        }
        finally
        {
            await running.CancelAsync();
            await heartbeat.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        return null;
    }

    /// <summary>
    /// The row's previous run never finished (its lock expired; the claim counted the attempt). The rules decide whether it runs again now,
    /// or — returned as a failure to record — after a delay or as a dead letter: a message that crashes the process must not crash-loop forever.
    /// </summary>
    private Failure? ResumeInterrupted(OutboxMessageRow row, ErrorHandlingOptions rules)
    {
        var exception = new DeliveryInterruptedException(row.Id, row.Attempts);
        if (rules.Decide(exception, row.Attempts) is not ErrorDecision.RetryNowDecision)
            return new Failure(exception, rules, row.Attempts);

        logger.LogWarning("Outbox row {Id} ({Type}@v{Version}): the previous attempt did not finish (attempt {Attempt}), running it again",
            row.Id, row.MessageType, row.MessageVersion, row.Attempts);
        return null;
    }

    /// <summary>
    /// A durable local row without a handler id for a message with several handlers (staged by an older version, before explicit local routes
    /// were fanned out at staging): replaced by one row per handler in one transaction, so every handler gets its own delivery, retries and
    /// dead letter — instead of the first handler deleting the shared row and the others being rolled back.
    /// </summary>
    private async Task SplitPerHandlerAsync(OutboxMessageRow row, Envelope envelope, CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        var owner = deliveries.InstanceId;
        if (await db.Set<OutboxMessageRow>().Where(r => r.Id == row.Id && r.LockedBy == owner).ExecuteDeleteAsync(cancellationToken) == 0)
            return; // taken over meanwhile: its new owner splits it

        var now = Now();
        foreach (var handler in registry.GetHandlers(envelope.Message.GetType()))
        {
            var target = envelope.CloneForDestination(envelope.Destination, handler.Descriptor.Id);
            target.ScheduleKey = null; // the schedule has fired; a key must stay unique
            target.Attempts = row.Attempts;
            db.Set<OutboxMessageRow>().Add(OutboxMessageRow.From(serializer.Serialize(target), now));
        }

        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        logger.LogInformation("Outbox row {Id} ({Type}) had no handler id: split into one row per handler", row.Id, row.MessageType);
        WakeUp();
    }

    private bool HasHandler(Envelope envelope) =>
        envelope.HandlerId is { } handlerId ? registry.FindById(handlerId) is not null : registry.GetHandlers(envelope.Message.GetType()).Count > 0;

    private async Task ProcessLocallyAsync(OutboxMessageRow row, Envelope envelope, CancellationToken cancellationToken)
    {
        deliveries.Register(envelope, row.Id);
        var outcome = await receiver.ReceiveAsync(envelope, cancellationToken);

        switch (outcome.Result)
        {
            case ReceiveResult.Retry:
                await PostponeAsync(row.Id, envelope.Attempts, outcome.RetryDelay, cancellationToken);
                break;
            case ReceiveResult.Abandoned:
                // another instance took the row over while the handler ran; its run is the one that commits
                break;
            default:
                // succeeded / dead-lettered: already deleted in the handler's (or dead letter's) transaction — this only cleans up
                // rows of handlers that run without the transaction middleware; discarded: delete
                await DeleteAsync(row.Id, cancellationToken);
                break;
        }
    }

    private async Task SendAsync(OutboxMessageRow row, Envelope envelope, CancellationToken cancellationToken)
    {
        var scheme = envelope.Destination!.Scheme;
        if (!_transports.TryGetValue(scheme, out var transport))
            throw new MessengerException($"No transport registered for scheme '{scheme}'.");

        await transport.SendAsync(envelope, cancellationToken);
        await DeleteAsync(row.Id, cancellationToken);
    }

    /// <summary>
    /// A failure outside the handler (before it runs, or handing the row to a transport): counts an attempt and asks the rules. A postponed
    /// row keeps <c>Attempts &gt; 0</c>, so it keeps holding its ordering key; when the rules end it is dead-lettered.
    /// </summary>
    private async Task FailAsync(OutboxMessageRow row, Exception exception, ErrorHandlingOptions rules, CancellationToken cancellationToken,
        int? attempts = null)
    {
        var attempt = attempts ?? row.Attempts + 1;
        switch (rules.Decide(exception, attempt))
        {
            case ErrorDecision.RetryNowDecision:
                logger.LogWarning(exception, "Outbox row {Id} ({Type}@v{Version}) failed (attempt {Attempt}), retrying", row.Id, row.MessageType,
                    row.MessageVersion, attempt);
                await PostponeAsync(row.Id, attempt, TimeSpan.Zero, cancellationToken);
                break;

            case ErrorDecision.RetryAfterDecision retry:
                logger.LogWarning(exception, "Outbox row {Id} ({Type}@v{Version}) failed (attempt {Attempt}), retrying after {Delay}", row.Id,
                    row.MessageType, row.MessageVersion, attempt, retry.Delay);
                await PostponeAsync(row.Id, attempt, retry.Delay, cancellationToken);
                break;

            case ErrorDecision.DiscardDecision:
                logger.LogWarning(exception, "Outbox row {Id} ({Type}@v{Version}) failed (attempt {Attempt}), discarding", row.Id, row.MessageType,
                    row.MessageVersion, attempt);
                await DeleteAsync(row.Id, cancellationToken);
                break;

            default:
                logger.LogError(exception, "Outbox row {Id} ({Type}@v{Version}) failed (attempt {Attempt}), moving it to dead letters", row.Id,
                    row.MessageType, row.MessageVersion, attempt);
                row.Attempts = attempt;
                await DeadLetterRowAsync(row, exception, cancellationToken);
                break;
        }
    }

    /// <summary>A lock is renewed once less than this is left (two thirds of <c>LockDuration</c>), in ms.</summary>
    private long RenewalMargin => (long)(options.LockDuration * 2 / 3).TotalMilliseconds;

    /// <summary>The new <c>LockedUntil</c>, or null when this instance no longer holds the row.</summary>
    private async Task<long?> RenewLockAsync(Guid id, CancellationToken cancellationToken)
    {
        var lockedUntil = Now() + (long)options.LockDuration.TotalMilliseconds;
        var owner = deliveries.InstanceId;
        var renewed = await WithOutboxAsync(outbox => outbox
            .Where(r => r.Id == id && r.LockedBy == owner)
            .ExecuteUpdateAsync(s => s.SetProperty(r => r.LockedUntil, lockedUntil), cancellationToken)) == 1;
        return renewed ? lockedUntil : null;
    }

    /// <summary>
    /// Renews the lock while the row runs, so a handler (or transport) slower than <c>LockDuration</c> is not taken over by another instance.
    /// Stops when the row is no longer this instance's (finished, or taken over after a stall — then the in-transaction delete rolls back).
    /// </summary>
    private async Task KeepLockAsync(Guid id, TimeSpan firstRenewal, CancellationToken cancellationToken)
    {
        var interval = options.LockDuration / 3;
        var delay = firstRenewal;
        while (true)
        {
            await Task.Delay(delay, time, cancellationToken);
            delay = interval;
            try
            {
                if (await RenewLockAsync(id, cancellationToken) is null) return;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                logger.LogWarning(ex, "Renewing the lock of outbox row {Id} failed", id);
            }
        }
    }

    private async Task PostponeAsync(Guid id, int attempts, TimeSpan delay, CancellationToken cancellationToken)
    {
        var dueAt = Now() + (long)delay.TotalMilliseconds;
        var owner = deliveries.InstanceId;
        await WithOutboxAsync(outbox => outbox
            .Where(r => r.Id == id && r.LockedBy == owner)
            .ExecuteUpdateAsync(s => s
                .SetProperty(r => r.DueAt, dueAt)
                .SetProperty(r => r.Attempts, attempts)
                .SetProperty(r => r.LockedUntil, (long?)null)
                .SetProperty(r => r.LockedBy, (string?)null), cancellationToken));
    }

    private Task<int> DeleteAsync(Guid id, CancellationToken cancellationToken)
    {
        var owner = deliveries.InstanceId;
        return WithOutboxAsync(outbox => outbox.Where(r => r.Id == id && r.LockedBy == owner).ExecuteDeleteAsync(cancellationToken));
    }

    private async Task DeadLetterRowAsync(OutboxMessageRow row, Exception exception, CancellationToken cancellationToken)
    {
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        if (!await ClaimedRows.DeadLetterAsync(db, row.Id, deliveries.InstanceId, DeadLetterRow.From(row, exception, Now()), cancellationToken))
            logger.LogInformation("Not dead-lettering outbox row {Id}: it was taken over by another instance", row.Id);
    }

    /// <summary>
    /// Drops announcement marks of rows that are gone (processed by another instance, rolled back) — see <see cref="DurableDeliveries"/>.
    /// Every <c>LockDuration</c> a sweep takes the marks old enough to check, then checks one chunk of <see cref="SweepChunk"/> per agent round
    /// (one query), so a large backlog of marks never stalls the claim loop. Returns how many marks this step checked.
    /// </summary>
    internal async Task<int> SweepAnnouncedIfDueAsync(CancellationToken cancellationToken)
    {
        if (_sweep.Count == 0)
        {
            if (time.GetUtcNow() < _nextSweep) return 0;

            _nextSweep = time.GetUtcNow() + options.LockDuration;
            // a mark is set before the row's commit — give the transaction time to commit before taking "not found" for "gone"
            foreach (var id in deliveries.AnnouncedBefore(Now() - (long)options.LockDuration.TotalMilliseconds))
                _sweep.Enqueue(id);
        }

        var chunk = new List<Guid>(Math.Min(_sweep.Count, SweepChunk));
        while (chunk.Count < SweepChunk && _sweep.TryDequeue(out var id))
            chunk.Add(id);
        if (chunk.Count == 0) return 0;

        var existing = await WithOutboxAsync(outbox => outbox.Where(r => chunk.Contains(r.Id)).Select(r => r.Id).ToListAsync(cancellationToken));
        foreach (var id in chunk.Except(existing))
            deliveries.ForgetAnnounced(id);
        return chunk.Count;
    }

    private async Task CleanupIfDueAsync(CancellationToken cancellationToken)
    {
        if ((!options.Inbox && options.DeadLetterRetention is null) || time.GetUtcNow() < _nextCleanup) return;

        _nextCleanup = time.GetUtcNow() + options.CleanupInterval;
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();

        if (options.Inbox)
        {
            var expired = Now() - (long)options.InboxRetention.TotalMilliseconds;
            var removed = await DeleteInBatchesAsync(db.Set<InboxRow>().Where(r => r.ProcessedAt < expired).OrderBy(r => r.ProcessedAt), cancellationToken);
            if (removed > 0) logger.LogDebug("Removed {Count} expired inbox entries", removed);
        }

        if (options.DeadLetterRetention is { } retention)
        {
            var expired = Now() - (long)retention.TotalMilliseconds;
            var removed = await DeleteInBatchesAsync(db.Set<DeadLetterRow>().Where(r => r.FailedAt < expired).OrderBy(r => r.FailedAt), cancellationToken);
            if (removed > 0) logger.LogInformation("Removed {Count} dead letters older than {Retention}", removed, retention);
        }
    }

    /// <summary>Rows deleted per statement by the retention cleanup — short transactions instead of one delete of a whole backlog.</summary>
    internal const int CleanupBatch = 1_000;

    private static async Task<int> DeleteInBatchesAsync<T>(IOrderedQueryable<T> rows, CancellationToken cancellationToken)
    {
        var total = 0;
        while (true)
        {
            var removed = await rows.Take(CleanupBatch).ExecuteDeleteAsync(cancellationToken);
            total += removed;
            if (removed < CleanupBatch) return total;
        }
    }

    /// <summary>Gives rows back (lock cleared) — on shutdown, for rows this instance claimed but did not finish.</summary>
    private async Task ReleaseAsync(Guid[] ids)
    {
        var owner = deliveries.InstanceId;
        try
        {
            await WithOutboxAsync(outbox => outbox
                .Where(r => ids.Contains(r.Id) && r.LockedBy == owner)
                .ExecuteUpdateAsync(s => s.SetProperty(r => r.LockedUntil, (long?)null).SetProperty(r => r.LockedBy, (string?)null),
                    CancellationToken.None));
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Releasing {Count} outbox rows failed; their locks expire after {LockDuration}", ids.Length, options.LockDuration);
        }
    }

    private async Task WithOutboxAsync(Func<DbSet<OutboxMessageRow>, Task> action)
    {
        await using var scope = scopes.CreateAsyncScope();
        await action(scope.ServiceProvider.GetRequiredService<TDbContext>().Set<OutboxMessageRow>());
    }

    private async Task<T> WithOutboxAsync<T>(Func<DbSet<OutboxMessageRow>, Task<T>> action)
    {
        await using var scope = scopes.CreateAsyncScope();
        return await action(scope.ServiceProvider.GetRequiredService<TDbContext>().Set<OutboxMessageRow>());
    }

    private long Now() => time.GetUtcNow().ToUnixTimeMilliseconds();

    private void WakeUp() => signal.Notify();
}

/// <summary>
/// The previous attempt of an outbox row never finished — its lock expired while it was claimed (the instance crashed, was killed or stalled).
/// Counted as a failed attempt and decided by the error rules before the row runs again, so a message that crashes the process ends as a
/// dead letter instead of crash-looping.
/// </summary>
public sealed class DeliveryInterruptedException(Guid rowId, int attempts)
    : MessengerException($"The previous attempt of outbox row {rowId} did not finish (attempt {attempts}): the instance processing it crashed or stalled past its lock.")
{
    public Guid RowId { get; } = rowId;
}
