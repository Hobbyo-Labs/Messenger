using Hobbyo.Messenger.Observability;
using Hobbyo.Messenger.Outbox;
using Hobbyo.Messenger.Runtime;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>
/// Transactional outbox: staged messages become <see cref="OutboxMessageRow"/>s in <typeparamref name="TDbContext"/>, so they are written by the
/// same <c>SaveChanges</c> and transaction as the domain changes (<see cref="TransactionMiddleware{TDbContext}"/>). After the commit
/// <see cref="FlushAsync"/> only wakes the <see cref="DurableMessagingAgent{TDbContext}"/> up — the agent delivers the rows.
/// <list type="bullet">
/// <item>Rows still unsaved at flush time (staged outside a transaction, e.g. <c>bus.SendAsync</c> from a controller or a handler without the
/// transaction middleware) are saved at flush through a separate DbContext — nothing else of the caller's unit of work is saved.</item>
/// <item>Inside a transaction the caller opened itself (<c>db.Database.BeginTransaction()</c> + <c>bus.SendAsync</c>), the rows are written
/// into that transaction right away (through a DbContext sharing the caller's connection), so they commit or roll back with it — whether or
/// not the caller calls <c>SaveChanges</c>; the agent finds them by polling after the commit.</item>
/// <item>A keyed schedule replaces the existing row with that key; cancelling deletes it. In a transaction both are part of it; outside one
/// they are deferred to the flush and applied there together with the new row in one transaction — a failure before the flush keeps the
/// existing schedule.</item>
/// <item>The row being delivered (a durable local delivery) is never deleted by its key: a handler re-arming or cancelling the key it was
/// delivered under (a timeout that schedules its next run) only clears the key of its own row in the transaction — the row is deleted once,
/// by the owner-checked delete of <see cref="DurableReceiveMiddleware{TDbContext}"/>, and the new keyed row can be inserted before that.</item>
/// </list>
/// </summary>
public sealed class EfCoreOutbox<TDbContext>(
    TDbContext db,
    OutboxRowFactory rows,
    IServiceScopeFactory scopes,
    DurableMessagingSignal signal,
    DurableDeliveries deliveries,
    MessengerObservers observers,
    ExecutionScope execution,
    TimeProvider time) : IOutbox where TDbContext : DbContext
{
    // rows added to the caller's DbContext (saved by its SaveChanges, or at flush)
    private readonly List<(OutboxMessageRow Row, Envelope Envelope)> _staged = [];

    // keyed rows staged outside a transaction: kept out of the caller's DbContext and written at flush together with the deletes of their keys
    private readonly List<(OutboxMessageRow Row, Envelope Envelope)> _deferred = [];
    private readonly HashSet<string> _deferredDeletes = new(StringComparer.Ordinal);

    // existing keyed rows marked for deletion in the caller's DbContext (inside a transaction)
    private readonly List<OutboxMessageRow> _removed = [];
    private readonly List<string> _cancelled = [];

    private DbSet<OutboxMessageRow> Outbox => db.Set<OutboxMessageRow>();

    private bool InTransaction => db.Database.CurrentTransaction is not null;

    public async ValueTask StageAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        var created = rows.Create(envelope, time.GetUtcNow().ToUnixTimeMilliseconds());
        var deferred = envelope.ScheduleKey is not null && !InTransaction;
        if (envelope.ScheduleKey is { } key)
            await RemoveScheduledAsync(key, cancellationToken);

        foreach (var (row, target) in created)
        {
            if (deferred)
            {
                _deferred.Add((row, target));
            }
            else
            {
                Outbox.Add(row);
                _staged.Add((row, target));
            }

            if (IsImmediate(row)) deliveries.MarkAnnounced(row.Id); // before the commit: the agent may claim the row before the flush
        }
    }

    public async ValueTask StageCancellationAsync(string scheduleKey, CancellationToken cancellationToken)
    {
        await RemoveScheduledAsync(scheduleKey, cancellationToken);
        _cancelled.Add(scheduleKey);
    }

    public async ValueTask FlushAsync(CancellationToken cancellationToken)
    {
        if (_staged.Count == 0 && _deferred.Count == 0 && _removed.Count == 0 && _cancelled.Count == 0) return;

        var staged = _staged.ToArray();
        var deferred = _deferred.ToArray();
        var deletes = _deferredDeletes.ToArray();
        var removed = _removed.ToArray();
        var cancelled = _cancelled.ToArray();
        ClearPending();

        // the caller's own transaction (BeginTransaction + bus.SendAsync): the rows are written into it now; the caller may commit without
        // SaveChanges, and may still roll back — so the agent announces them once it picks them up after the commit
        var transaction = db.Database.CurrentTransaction;

        var unsaved = new List<OutboxMessageRow>();
        var pending = new List<(OutboxMessageRow Row, Envelope Envelope)>();
        foreach (var (row, envelope) in staged)
        {
            switch (db.Entry(row).State)
            {
                case EntityState.Detached:
                    deliveries.ForgetAnnounced(row.Id); // discarded (replaced by a later schedule with the same key, or rolled back)
                    continue;
                case EntityState.Added:
                    unsaved.Add(row);
                    break;
            }

            pending.Add((row, envelope));
        }

        unsaved.AddRange(deferred.Select(d => d.Row)); // never tracked
        pending.AddRange(deferred);

        var announce = new List<(OutboxMessageRow Row, Envelope Envelope)>();
        foreach (var (row, envelope) in pending)
        {
            if (transaction is not null)
                deliveries.ForgetAnnounced(row.Id);
            else
                announce.Add((row, envelope));
        }

        // existing keyed rows still waiting for the caller's SaveChanges: deleted now, before the replacement is inserted
        var removedKeys = removed.Where(r => db.Entry(r).State == EntityState.Deleted).Select(r => r.ScheduleKey!).ToArray();
        foreach (var row in removed)
            if (db.Entry(row).State == EntityState.Deleted) db.Entry(row).State = EntityState.Detached;

        if (transaction is not null)
            await WriteInTransactionAsync(transaction, [.. deletes, .. removedKeys], unsaved, cancellationToken);
        else if (unsaved.Count > 0 || deletes.Length > 0 || removedKeys.Length > 0)
            await SaveSeparatelyAsync([.. deletes, .. removedKeys], unsaved, cancellationToken);

        foreach (var (row, envelope) in announce)
        {
            if (IsImmediate(row))
                observers.Dispatched(envelope);
            else
                observers.Scheduled(envelope); // announced as dispatched by the agent once due
        }

        foreach (var key in cancelled)
            observers.ScheduleCancelled(key);

        signal.Notify();
    }

    public ValueTask DiscardAsync(CancellationToken cancellationToken)
    {
        foreach (var (row, _) in _staged)
        {
            deliveries.ForgetAnnounced(row.Id);
            var entry = db.Entry(row);
            if (entry.State == EntityState.Added) entry.State = EntityState.Detached;
        }

        foreach (var (row, _) in _deferred)
            deliveries.ForgetAnnounced(row.Id);

        ClearPending();
        return ValueTask.CompletedTask;
    }

    private void ClearPending()
    {
        _staged.Clear();
        _deferred.Clear();
        _deferredDeletes.Clear();
        _removed.Clear();
        _cancelled.Clear();
    }

    private async Task RemoveScheduledAsync(string key, CancellationToken cancellationToken)
    {
        // staged in this unit of work and not saved yet
        foreach (var (row, _) in _staged.Where(s => s.Row.ScheduleKey == key).ToArray())
        {
            var entry = db.Entry(row);
            if (entry.State == EntityState.Added) entry.State = EntityState.Detached;
        }

        foreach (var staged in _deferred.Where(s => s.Row.ScheduleKey == key).ToArray())
        {
            _deferred.Remove(staged);
            deliveries.ForgetAnnounced(staged.Row.Id);
        }

        if (InTransaction)
        {
            // deleted by the caller's SaveChanges — atomic with the rest of the unit of work (this also covers rows a deferred delete targeted)
            _deferredDeletes.Remove(key);

            // the row being delivered keeps its own (owner-checked) delete; it only gives up the key, so the replacement can take it
            Guid? delivered = execution.Current?.Root.Envelope is { } root && deliveries.TryGetRow(root, out var rowId) ? rowId : null;
            if (delivered is { } current)
                await Outbox.Where(r => r.Id == current && r.ScheduleKey == key)
                    .ExecuteUpdateAsync(s => s.SetProperty(r => r.ScheduleKey, (string?)null), cancellationToken);

            var existing = await Outbox.Where(r => r.ScheduleKey == key && r.Id != delivered).ToListAsync(cancellationToken);
            foreach (var row in existing.Where(r => db.Entry(r).State != EntityState.Deleted))
            {
                Outbox.Remove(row);
                _removed.Add(row);
            }
        }
        else
        {
            // outside a transaction nothing may take effect before the flush (the processing can still fail)
            _deferredDeletes.Add(key);
        }
    }

    /// <summary>Due at staging (not scheduled for later) — announced as dispatched at flush.</summary>
    private static bool IsImmediate(OutboxMessageRow row) => row.DueAt <= row.CreatedAt;

    /// <summary>Outside a transaction: the deletes of replaced/cancelled keys and the new rows in one transaction of a separate DbContext.</summary>
    private async Task SaveSeparatelyAsync(string[] deleteKeys, List<OutboxMessageRow> unsaved, CancellationToken cancellationToken)
    {
        Detach(unsaved);

        await using var scope = scopes.CreateAsyncScope();
        var separate = scope.ServiceProvider.GetRequiredService<TDbContext>();
        if (deleteKeys.Length == 0)
        {
            separate.Set<OutboxMessageRow>().AddRange(unsaved);
            await separate.SaveChangesAsync(cancellationToken);
            return;
        }

        await using var transaction = await separate.Database.BeginTransactionAsync(cancellationToken);
        await DeleteKeysAsync(separate, deleteKeys, cancellationToken);
        separate.Set<OutboxMessageRow>().AddRange(unsaved);
        await separate.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>
    /// Inside the caller's own transaction: written now through a DbContext sharing the caller's connection and transaction — nothing else
    /// of the caller's DbContext is saved, and a commit without <c>SaveChanges</c> still commits the rows.
    /// </summary>
    private async Task WriteInTransactionAsync(IDbContextTransaction transaction, string[] deleteKeys, List<OutboxMessageRow> unsaved,
        CancellationToken cancellationToken)
    {
        Detach(unsaved);
        if (deleteKeys.Length > 0)
            await DeleteKeysAsync(db, deleteKeys, cancellationToken); // the caller's DbContext: its connection and transaction
        if (unsaved.Count == 0) return;

        await using var scope = scopes.CreateAsyncScope();
        var separate = scope.ServiceProvider.GetRequiredService<TDbContext>();
        separate.Database.SetDbConnection(db.Database.GetDbConnection());
        try
        {
            await separate.Database.UseTransactionAsync(transaction.GetDbTransaction(), cancellationToken);
            separate.Set<OutboxMessageRow>().AddRange(unsaved);
            await separate.SaveChangesAsync(cancellationToken);
        }
        finally
        {
            await separate.Database.UseTransactionAsync(null, CancellationToken.None);
            separate.Database.SetDbConnection(null);
        }
    }

    private void Detach(List<OutboxMessageRow> unsaved)
    {
        foreach (var row in unsaved)
            db.Entry(row).State = EntityState.Detached;
    }

    private static Task<int> DeleteKeysAsync(DbContext context, string[] keys, CancellationToken cancellationToken) =>
        context.Set<OutboxMessageRow>().Where(r => r.ScheduleKey != null && keys.Contains(r.ScheduleKey)).ExecuteDeleteAsync(cancellationToken);
}
