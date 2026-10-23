using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>
/// Unit of work around processing. Without an active transaction it begins one, and on success saves the changes and commits;
/// inside an active transaction (nested <c>InvokeAsync</c>) it only saves the changes — everything commits or rolls back together.
/// Exception → rollback and the ChangeTracker is cleared (the scope must not pretend the changes still exist).
/// <para>
/// Rollback-only: a nested invocation that fails marks the unit of work rollback-only, even when the parent catches the exception —
/// its changes and staged messages are already part of the shared transaction and cannot be taken back alone. The root then rolls back
/// and throws <see cref="UnitOfWorkRollbackOnlyException"/> instead of committing. The error rules decide by the nested failure
/// (<c>ErrorHandling.Library.Unwrap</c>), so e.g. a concurrency conflict is still retried.
/// </para>
/// <para>
/// A transaction the caller opened itself (<c>db.Database.BeginTransaction()</c> + <c>bus.InvokeAsync</c>) has no messenger root to roll it
/// back: a failed invocation inside it marks the caller's DbContext instead — every further <c>SaveChanges</c> in that transaction throws
/// <see cref="UnitOfWorkRollbackOnlyException"/>, so the failed handler's tracked changes cannot be committed by accident. The caller must
/// roll the transaction back (and clear the ChangeTracker or use a new DbContext before working on).
/// </para>
/// </summary>
public sealed class TransactionMiddleware<TDbContext> : IMessageMiddleware where TDbContext : DbContext
{
    /// <summary>Key in <see cref="IExecution.Items"/>: the first nested failure that made the unit of work rollback-only.</summary>
    internal static readonly string RollbackOnlyKey = $"Hobbyo.Messenger.EntityFrameworkCore.RollbackOnly:{typeof(TDbContext).FullName}";

    /// <summary>Key in <see cref="IExecution.Items"/>: this processing began (and owns) the transaction.</summary>
    private static readonly string OwnerKey = $"Hobbyo.Messenger.EntityFrameworkCore.TransactionOwner:{typeof(TDbContext).FullName}";

    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var db = context.Services.GetRequiredService<TDbContext>();
        var ct = context.CancellationToken;

        if (db.Database.CurrentTransaction is not null)
        {
            try
            {
                var nestedResult = await next(context);
                await db.SaveChangesAsync(ct);
                return nestedResult;
            }
            catch (Exception ex)
            {
                MarkRollbackOnly(context, ex);
                if (!context.Execution.Items.ContainsKey(OwnerKey))
                    CallerTransactionGuard.Mark(db, context.ToString() ?? context.Handler.ToString(), ex); // the caller's own transaction
                throw;
            }
        }

        await using var transaction = await db.Database.BeginTransactionAsync(ct);
        context.Execution.Items[OwnerKey] = true;
        try
        {
            var result = await next(context);
            ThrowIfRollbackOnly(context);
            await db.SaveChangesAsync(ct);
            ThrowIfRollbackOnly(context);
            await transaction.CommitAsync(ct);
            return result;
        }
        catch
        {
            await transaction.RollbackAsync(CancellationToken.None);
            db.ChangeTracker.Clear();
            throw;
        }
        finally
        {
            context.Execution.Items.Remove(RollbackOnlyKey);
            context.Execution.Items.Remove(OwnerKey);
        }
    }

    private static void MarkRollbackOnly(IMessageContext context, Exception exception) =>
        context.Execution.Items.TryAdd(RollbackOnlyKey, new RollbackOnlyMark(context.ToString() ?? context.Handler.ToString(), exception));

    private static void ThrowIfRollbackOnly(IMessageContext context)
    {
        if (context.Execution.Items.TryGetValue(RollbackOnlyKey, out var value) && value is RollbackOnlyMark mark)
            throw new UnitOfWorkRollbackOnlyException(mark.Invocation, mark.Exception);
    }

    private sealed record RollbackOnlyMark(string Invocation, Exception Exception);
}

/// <summary>
/// Makes <c>SaveChanges</c> throw in a caller-owned transaction in which an invocation failed (see <see cref="TransactionMiddleware{TDbContext}"/>)
/// — until that transaction ends (a later transaction of the same DbContext is not affected).
/// </summary>
internal static class CallerTransactionGuard
{
    private static readonly ConditionalWeakTable<DbContext, object> Marked = new();

    public static void Mark(DbContext db, string invocation, Exception exception)
    {
        var transaction = db.Database.CurrentTransaction;
        if (transaction is null || Marked.TryGetValue(db, out var marked) && ReferenceEquals(marked, transaction)) return;

        Marked.AddOrUpdate(db, transaction);
        EventHandler<SavingChangesEventArgs>? guard = null;
        guard = (_, _) =>
        {
            if (ReferenceEquals(db.Database.CurrentTransaction, transaction))
                throw new UnitOfWorkRollbackOnlyException(invocation, exception);

            db.SavingChanges -= guard; // the transaction ended (rolled back): the DbContext is usable again
            Marked.Remove(db);
        };
        db.SavingChanges += guard;
    }
}

/// <summary>
/// A nested invocation failed inside the unit of work and its exception was caught: the transaction is rollback-only, so the root
/// processing rolls back instead of committing the failed invocation's partial changes. <see cref="Exception.InnerException"/> is the
/// nested failure; the error rules decide by it.
/// </summary>
public sealed class UnitOfWorkRollbackOnlyException(string invocation, Exception nested)
    : MessengerException(
        $"The unit of work is rollback-only: the nested invocation {invocation} failed ({nested.GetType().Name}: {nested.Message}) and its exception " +
        "was caught, but its changes share the transaction and cannot be undone alone — rolled back. Validate before invoking, or let the failure propagate.",
        nested);
