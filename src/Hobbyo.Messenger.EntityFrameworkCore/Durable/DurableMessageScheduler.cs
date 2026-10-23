using Hobbyo.Messenger.Scheduling;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>
/// Scheduler for code paths outside the outbox (e.g. the in-memory local transport's delayed retries): writes outbox rows with a <c>DueAt</c>
/// in a unit of work of its own. Messages scheduled by handlers go through <see cref="EfCoreOutbox{TDbContext}"/> and the caller's transaction.
/// </summary>
public sealed class DurableMessageScheduler<TDbContext>(
    IServiceScopeFactory scopes,
    OutboxRowFactory rows,
    DurableMessagingSignal signal,
    TimeProvider time) : IMessageScheduler where TDbContext : DbContext
{
    public async ValueTask ScheduleAsync(Envelope envelope, CancellationToken cancellationToken = default)
    {
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var outbox = db.Set<OutboxMessageRow>();
        var created = rows.Create(envelope, time.GetUtcNow().ToUnixTimeMilliseconds()).Select(r => r.Row).ToArray();

        if (envelope.ScheduleKey is not { } key)
        {
            outbox.AddRange(created);
            await db.SaveChangesAsync(cancellationToken);
            signal.Notify();
            return;
        }

        // replacing a keyed schedule: the delete and the insert commit together (a failure keeps the existing row)
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await outbox.Where(r => r.ScheduleKey == key).ExecuteDeleteAsync(cancellationToken);
        outbox.AddRange(created);
        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        signal.Notify();
    }

    public async ValueTask CancelAsync(string scheduleKey, CancellationToken cancellationToken = default)
    {
        await using var scope = scopes.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<TDbContext>().Set<OutboxMessageRow>()
            .Where(r => r.ScheduleKey == scheduleKey)
            .ExecuteDeleteAsync(cancellationToken);
    }
}
