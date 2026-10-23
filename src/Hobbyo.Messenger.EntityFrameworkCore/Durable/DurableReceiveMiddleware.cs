using Hobbyo.Messenger.Transports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>
/// Runs inside the transaction middleware, on the root of a received envelope:
/// <list type="bullet">
/// <item>durable local queue: deletes the envelope's outbox row in the handler's transaction (rollback = the row stays and is retried) — only
/// while this instance still holds the row's lock; otherwise another instance took the row over and the transaction rolls back
/// (<see cref="DeliveryLostException"/>), so the handler's changes commit once,</item>
/// <item>inbox: an envelope received from a transport that this handler already processed is skipped; otherwise <c>(message id, handler id)</c>
/// is stored in the handler's transaction, so a concurrent duplicate fails on the primary key and is retried (then skipped).</item>
/// </list>
/// Root <c>InvokeAsync</c> (not a delivery) and nested invocations pass through.
/// </summary>
public sealed class DurableReceiveMiddleware<TDbContext>(
    DurableDeliveries deliveries,
    DurableMessagingOptions options,
    TimeProvider time,
    ILogger<DurableReceiveMiddleware<TDbContext>> logger) : IMessageMiddleware where TDbContext : DbContext
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        if (!context.IsRoot || context.Envelope.Mode == DeliveryMode.Invoke)
            return await next(context);

        var db = context.Services.GetRequiredService<TDbContext>();
        var ct = context.CancellationToken;

        if (deliveries.TryGetRow(context.Envelope, out var rowId))
        {
            var result = await next(context);
            var owner = deliveries.InstanceId;
            var deleted = await db.Set<OutboxMessageRow>().Where(r => r.Id == rowId && r.LockedBy == owner).ExecuteDeleteAsync(ct);
            if (deleted == 0)
                throw new DeliveryLostException(
                    $"outbox row {rowId} is no longer locked by this instance (the lock expired and another instance took the row over); rolled back");
            return result;
        }

        if (options.Inbox)
        {
            var messageId = context.Envelope.Id;
            var handlerId = context.Handler.Id;
            var inbox = db.Set<InboxRow>();
            // a renamed handler (o.Identities.Renamed) also finds the entries written under its earlier ids
            var previousIds = context.Handler.PreviousIds.ToArray();
            var processed = previousIds.Length == 0
                ? await inbox.AnyAsync(r => r.MessageId == messageId && r.HandlerId == handlerId, ct)
                : await inbox.AnyAsync(r => r.MessageId == messageId && (r.HandlerId == handlerId || previousIds.Contains(r.HandlerId)), ct);
            if (processed)
            {
                logger.LogInformation("Skipping {Envelope} for {Handler}: already processed (inbox)", context.Envelope, context.Handler);
                return null;
            }

            inbox.Add(new InboxRow { MessageId = messageId, HandlerId = handlerId, ProcessedAt = time.GetUtcNow().ToUnixTimeMilliseconds() });
        }

        return await next(context);
    }
}
