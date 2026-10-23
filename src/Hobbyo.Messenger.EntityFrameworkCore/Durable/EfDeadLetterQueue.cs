using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Serialization;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>
/// Dead letters as rows of <typeparamref name="TDbContext"/>. For a durable local delivery the outbox row is removed in the same
/// transaction — and only while this instance still holds its lock — so a message is never both queued and dead-lettered.
/// </summary>
public sealed class EfDeadLetterQueue<TDbContext>(
    IServiceScopeFactory scopes,
    IEnvelopeSerializer serializer,
    DurableDeliveries deliveries,
    ILogger<EfDeadLetterQueue<TDbContext>> logger) : IDeadLetterQueue where TDbContext : DbContext
{
    public async ValueTask AddAsync(DeadLetter deadLetter, CancellationToken cancellationToken = default)
    {
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var row = DeadLetterRow.From(Serialize(deadLetter.Envelope), deadLetter.HandlerId, deadLetter.Exception, deadLetter.FailedAt.ToUnixTimeMilliseconds());

        if (!deliveries.TryGetRow(deadLetter.Envelope, out var rowId))
        {
            db.Set<DeadLetterRow>().Add(row);
            await db.SaveChangesAsync(cancellationToken);
            return;
        }

        // a durable local delivery: only while this instance still holds the row — otherwise another instance owns the message now
        if (!await ClaimedRows.DeadLetterAsync(db, rowId, deliveries.InstanceId, row, cancellationToken))
            logger.LogInformation("Not dead-lettering {Envelope}: its outbox row {Id} was taken over by another instance", deadLetter.Envelope, rowId);
    }

    private SerializedEnvelope Serialize(Envelope envelope)
    {
        try
        {
            return serializer.Serialize(envelope);
        }
        catch (Exception ex)
        {
            // e.g. a message without [MessageIdentity] from the in-memory transport: keep the metadata, lose the payload
            logger.LogWarning(ex, "Dead letter {Envelope} cannot be serialized, storing it without the payload", envelope);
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
                Attempts = envelope.Attempts,
                CreatedAt = envelope.CreatedAt,
                ContentType = "",
                Body = [],
            };
        }
    }
}

/// <summary>
/// Which dead letters an operation applies to; every set criterion must match. Listing and counting with no criterion cover every dead letter;
/// the bulk operations that change them (<see cref="IDeadLetterStore.ReplayAsync(DeadLetterFilter, CancellationToken)"/>,
/// <see cref="IDeadLetterStore.PurgeAsync"/>) require at least one criterion, or <see cref="All"/> — an unset filter (e.g. built from input
/// that failed to parse) must not purge the table.
/// </summary>
public sealed record DeadLetterFilter
{
    /// <summary>Every dead letter — the explicit form required by the bulk replay and purge.</summary>
    public static DeadLetterFilter All { get; } = new() { MatchAll = true };

    /// <summary>Set by <see cref="All"/>: the filter matches every dead letter on purpose.</summary>
    public bool MatchAll { get; init; }

    /// <summary>No criterion is set.</summary>
    public bool IsEmpty =>
        MessageType is null && HandlerId is null && ExceptionType is null && CorrelationId is null && FailedFrom is null && FailedBefore is null;

    public string? MessageType { get; init; }

    public string? HandlerId { get; init; }

    /// <summary>Full name of the exception type (<see cref="DeadLetterRow.ExceptionType"/>).</summary>
    public string? ExceptionType { get; init; }

    public Guid? CorrelationId { get; init; }

    /// <summary>Failed at or after this time.</summary>
    public DateTimeOffset? FailedFrom { get; init; }

    /// <summary>Failed before this time.</summary>
    public DateTimeOffset? FailedBefore { get; init; }

    internal IQueryable<DeadLetterRow> Apply(IQueryable<DeadLetterRow> rows)
    {
        if (MessageType is { } messageType) rows = rows.Where(r => r.MessageType == messageType);
        if (HandlerId is { } handlerId) rows = rows.Where(r => r.HandlerId == handlerId);
        if (ExceptionType is { } exceptionType) rows = rows.Where(r => r.ExceptionType == exceptionType);
        if (CorrelationId is { } correlationId) rows = rows.Where(r => r.CorrelationId == correlationId);
        if (FailedFrom is { } from)
        {
            var ms = from.ToUnixTimeMilliseconds();
            rows = rows.Where(r => r.FailedAt >= ms);
        }

        if (FailedBefore is { } before)
        {
            var ms = before.ToUnixTimeMilliseconds();
            rows = rows.Where(r => r.FailedAt < ms);
        }

        return rows;
    }

    /// <summary>For an operation that changes every matching dead letter: an empty filter must be <see cref="All"/>.</summary>
    internal void EnsureIntended(string operation)
    {
        if (IsEmpty && !MatchAll)
            throw new ArgumentException(
                $"The dead letter filter for {operation} has no criterion. Pass DeadLetterFilter.All to {operation} every dead letter.", "filter");
    }
}

/// <summary>The result of a bulk replay: how many dead letters went back to the outbox, and which failed (they stay dead letters).</summary>
public sealed record DeadLetterReplayResult(int Replayed, IReadOnlyList<DeadLetterReplayFailure> Failed);

/// <summary>A dead letter the bulk replay could not put back (e.g. its message id is still in the outbox).</summary>
public sealed record DeadLetterReplayFailure(Guid DeadLetterId, Exception Exception);

/// <summary>
/// Inspecting, replaying and purging dead letters stored by <see cref="EfDeadLetterQueue{TDbContext}"/>. Old dead letters can also be
/// deleted automatically (<see cref="DurableMessagingOptions.DeadLetterRetention"/>).
/// </summary>
public interface IDeadLetterStore
{
    /// <summary>Newest first.</summary>
    Task<IReadOnlyList<DeadLetterRow>> ListAsync(int take = 100, CancellationToken cancellationToken = default);

    /// <summary>Newest first; <paramref name="skip"/>/<paramref name="take"/> page through the matching dead letters.</summary>
    Task<IReadOnlyList<DeadLetterRow>> ListAsync(DeadLetterFilter filter, int skip = 0, int take = 100, CancellationToken cancellationToken = default);

    Task<int> CountAsync(DeadLetterFilter? filter = null, CancellationToken cancellationToken = default);

    Task<DeadLetterRow?> GetAsync(Guid deadLetterId, CancellationToken cancellationToken = default);

    /// <summary>Puts the message back into the outbox (due now, attempts reset) and removes the dead letter — in one transaction.</summary>
    Task<bool> ReplayAsync(Guid deadLetterId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Replays every matching dead letter (oldest first, each in its own transaction); one that fails is reported and the rest go on.
    /// An empty filter throws — pass <see cref="DeadLetterFilter.All"/> to replay everything.
    /// </summary>
    Task<DeadLetterReplayResult> ReplayAsync(DeadLetterFilter filter, CancellationToken cancellationToken = default);

    Task<bool> DeleteAsync(Guid deadLetterId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes every matching dead letter. Returns how many were deleted. An empty filter throws — pass <see cref="DeadLetterFilter.All"/> to
    /// purge everything.
    /// </summary>
    Task<int> PurgeAsync(DeadLetterFilter filter, CancellationToken cancellationToken = default);
}

public sealed class EfDeadLetterStore<TDbContext>(TDbContext db, DurableMessagingSignal signal, TimeProvider time) : IDeadLetterStore
    where TDbContext : DbContext
{
    private DbSet<DeadLetterRow> DeadLetters => db.Set<DeadLetterRow>();

    public Task<IReadOnlyList<DeadLetterRow>> ListAsync(int take = 100, CancellationToken cancellationToken = default) =>
        ListAsync(new DeadLetterFilter(), 0, take, cancellationToken);

    public async Task<IReadOnlyList<DeadLetterRow>> ListAsync(DeadLetterFilter filter, int skip = 0, int take = 100,
        CancellationToken cancellationToken = default) =>
        await filter.Apply(DeadLetters.AsNoTracking())
            .OrderByDescending(r => r.FailedAt).ThenByDescending(r => r.Id)
            .Skip(skip).Take(take)
            .ToListAsync(cancellationToken);

    public Task<int> CountAsync(DeadLetterFilter? filter = null, CancellationToken cancellationToken = default) =>
        (filter ?? new DeadLetterFilter()).Apply(DeadLetters).CountAsync(cancellationToken);

    public Task<DeadLetterRow?> GetAsync(Guid deadLetterId, CancellationToken cancellationToken = default) =>
        DeadLetters.AsNoTracking().FirstOrDefaultAsync(r => r.Id == deadLetterId, cancellationToken);

    public async Task<bool> ReplayAsync(Guid deadLetterId, CancellationToken cancellationToken = default)
    {
        if (await DeadLetters.FindAsync([deadLetterId], cancellationToken) is not { } deadLetter) return false;

        db.Set<OutboxMessageRow>().Add(deadLetter.ToOutboxRow(time.GetUtcNow().ToUnixTimeMilliseconds()));
        DeadLetters.Remove(deadLetter);
        await db.SaveChangesAsync(cancellationToken);
        signal.Notify();
        return true;
    }

    public async Task<DeadLetterReplayResult> ReplayAsync(DeadLetterFilter filter, CancellationToken cancellationToken = default)
    {
        filter.EnsureIntended("replay");
        var ids = await filter.Apply(DeadLetters.AsNoTracking()).OrderBy(r => r.FailedAt).ThenBy(r => r.Id).Select(r => r.Id)
            .ToListAsync(cancellationToken);
        var replayed = 0;
        var failed = new List<DeadLetterReplayFailure>();
        foreach (var id in ids)
        {
            try
            {
                if (await ReplayAsync(id, cancellationToken)) replayed++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed.Add(new DeadLetterReplayFailure(id, ex));
            }
            finally
            {
                db.ChangeTracker.Clear(); // a failed replay must not stay tracked and fail every later SaveChanges
            }
        }

        return new DeadLetterReplayResult(replayed, failed);
    }

    public async Task<bool> DeleteAsync(Guid deadLetterId, CancellationToken cancellationToken = default) =>
        await DeadLetters.Where(r => r.Id == deadLetterId).ExecuteDeleteAsync(cancellationToken) > 0;

    public Task<int> PurgeAsync(DeadLetterFilter filter, CancellationToken cancellationToken = default)
    {
        filter.EnsureIntended("purge");
        return filter.Apply(DeadLetters).ExecuteDeleteAsync(cancellationToken);
    }
}
