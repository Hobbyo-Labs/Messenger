using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Scheduling;
using Hobbyo.Messenger.Transports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

/// <summary>Adds its own order, then invokes a failing <see cref="PlaceOrder"/> and swallows its exception.</summary>
[MessageIdentity("durable-tests.catch-nested-failure")]
public record CatchNestedFailure(Guid OuterId, Guid InnerId);

/// <summary>Replaces (or cancels) the keyed reminder <c>key</c>, then optionally fails — run without the transaction middleware.</summary>
[MessageIdentity("durable-tests.reschedule-outside-transaction")]
public record RescheduleOutsideTransaction(Guid Id, string Key, bool Cancel, bool Fail);

/// <summary>Adds its own order, then looks a customer up (a nested query that throws <see cref="KeyNotFoundException"/>) and handles "not found".</summary>
[MessageIdentity("durable-tests.place-order-for-unknown-customer")]
public record PlaceOrderForUnknownCustomer(Guid OrderId);

[MessageIdentity("durable-tests.find-customer")]
public record FindCustomer(Guid Id);

public static class UnitOfWorkHandlers
{
    public static async Task Handle(PlaceOrderForUnknownCustomer command, DurableDb db, IMessageContext context, Journal journal)
    {
        journal.Entries.Enqueue($"unknown-customer:{command.OrderId}");
        db.Orders.Add(new OrderRow { Id = command.OrderId });
        try
        {
            await context.InvokeAsync(new FindCustomer(command.OrderId));
        }
        catch (KeyNotFoundException)
        {
            // "handled" — the nested failure still makes the unit of work rollback-only
        }
    }

    public static void Handle(FindCustomer query) => throw new KeyNotFoundException($"Customer {query.Id} not found");

    public static async Task Handle(CatchNestedFailure command, DurableDb db, IMessageContext context)
    {
        db.Orders.Add(new OrderRow { Id = command.OuterId });
        try
        {
            await context.InvokeAsync(new PlaceOrder(command.InnerId, Fail: true));
        }
        catch (InvalidOperationException)
        {
            // "handled" — but the nested order and its OrderPlaced are already in the shared unit of work
        }
    }

    public static async Task Handle(RescheduleOutsideTransaction command, IMessageContext context, TimeProvider time)
    {
        if (command.Cancel)
            await context.CancelScheduledAsync(command.Key);
        else
            await context.ScheduleAsync(new Remind(command.Id, "replacement"), time.GetUtcNow().AddHours(1), command.Key);
        if (command.Fail) throw new InvalidOperationException("Rescheduling failed");
    }
}

public abstract partial class DurableMessagingTests
{
    private async Task<DurableTestHost> StartUnitOfWorkHostAsync() =>
        await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: false, Parallelism,
            messenger: o => o.Discovery.AddHandler(typeof(UnitOfWorkHandlers)),
            transactionsFor: h => h.MessageType != typeof(RescheduleOutsideTransaction));

    private static Task<List<OutboxMessageRow>> RowsAsync(DurableTestHost host) =>
        host.DbAsync(db => db.Set<OutboxMessageRow>().AsNoTracking().ToListAsync());

    private static string BodyText(OutboxMessageRow row) => System.Text.Encoding.UTF8.GetString(row.Body);

    // T4-12: a caught nested failure makes the unit of work rollback-only — nothing of the failed child (nor of the root) commits
    [Fact]
    public async Task A_caught_nested_failure_rolls_the_whole_unit_of_work_back()
    {
        await using var host = await StartUnitOfWorkHostAsync();

        var error = await Assert.ThrowsAsync<UnitOfWorkRollbackOnlyException>(() =>
            host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new CatchNestedFailure(Guid.NewGuid(), Guid.NewGuid()))));

        Assert.IsType<InvalidOperationException>(error.InnerException);
        Assert.Equal(0, await host.DbAsync(db => db.Orders.CountAsync()));
        Assert.Empty(await RowsAsync(host)); // the child's OrderPlaced is not sent either

        // the scope's unit of work is usable again afterwards
        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(Guid.NewGuid())));
        Assert.Equal(1, await host.DbAsync(db => db.Orders.CountAsync()));
    }

    // T4-13: outside a transaction a keyed replace/cancel takes effect only when the processing succeeds
    [Fact]
    public async Task A_keyed_replace_or_cancel_outside_a_transaction_is_undone_when_the_handler_fails()
    {
        await using var host = await StartUnitOfWorkHostAsync();
        var id = Guid.NewGuid();
        var key = $"expiry:{id}";
        Task InvokeAsync(object message) => host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(message));

        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().ScheduleAsync(new Remind(id, "original"), DateTimeOffset.UtcNow.AddHours(1), key).AsTask());
        Assert.Contains("original", BodyText(Assert.Single(await RowsAsync(host))));

        await Assert.ThrowsAsync<InvalidOperationException>(() => InvokeAsync(new RescheduleOutsideTransaction(id, key, Cancel: false, Fail: true)));
        Assert.Contains("original", BodyText(Assert.Single(await RowsAsync(host))));

        await Assert.ThrowsAsync<InvalidOperationException>(() => InvokeAsync(new RescheduleOutsideTransaction(id, key, Cancel: true, Fail: true)));
        Assert.Contains("original", BodyText(Assert.Single(await RowsAsync(host))));

        await InvokeAsync(new RescheduleOutsideTransaction(id, key, Cancel: false, Fail: false));
        var replaced = Assert.Single(await RowsAsync(host));
        Assert.Equal(key, replaced.ScheduleKey);
        Assert.Contains("replacement", BodyText(replaced));

        await InvokeAsync(new RescheduleOutsideTransaction(id, key, Cancel: true, Fail: false));
        Assert.Empty(await RowsAsync(host));
    }

    // T4-13: the scheduler's keyed replace (delete + insert) commits as one — a failed insert keeps the existing schedule
    [Fact]
    public async Task The_scheduler_replaces_a_keyed_row_atomically()
    {
        await using var host = await StartUnitOfWorkHostAsync();
        var id = Guid.NewGuid();
        await host.InScopeAsync(async sp =>
        {
            var bus = sp.GetRequiredService<IMessageBus>();
            await bus.ScheduleAsync(new Remind(id, "first"), DateTimeOffset.UtcNow.AddHours(1), "k1");
            await bus.ScheduleAsync(new Remind(id, "second"), DateTimeOffset.UtcNow.AddHours(1), "k2");
        });
        var second = (await RowsAsync(host)).Single(r => r.ScheduleKey == "k2");

        // replacing k1 with a row whose id collides with k2's row: the insert fails
        var envelope = new Envelope(new Remind(id, "replacement"))
        {
            Id = second.Id,
            MessageType = "durable-tests.remind",
            Mode = DeliveryMode.Send,
            CorrelationId = Guid.NewGuid(),
            ScheduleKey = "k1",
            DueAt = DateTimeOffset.UtcNow.AddHours(1),
        };
        await Assert.ThrowsAnyAsync<DbUpdateException>(() => host.Services.GetRequiredService<IMessageScheduler>().ScheduleAsync(envelope).AsTask());

        Assert.Equal(["k1", "k2"], (await RowsAsync(host)).Select(r => r.ScheduleKey).Order());
    }

    // T4-14: rows staged inside the caller's own transaction commit with it even without SaveChanges (and still roll back with it)
    [Fact]
    public async Task Rows_staged_in_the_callers_transaction_commit_without_save_changes()
    {
        await using var host = await StartUnitOfWorkHostAsync();
        var committed = Guid.NewGuid();
        var rolledBack = Guid.NewGuid();
        var key = $"expiry:{committed}";
        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().ScheduleAsync(new Remind(committed, "original"), DateTimeOffset.UtcNow.AddHours(1), key).AsTask());

        await host.InScopeAsync(async sp =>
        {
            var db = sp.GetRequiredService<DurableDb>();
            var bus = sp.GetRequiredService<IMessageBus>();
            await using var transaction = await db.Database.BeginTransactionAsync();
            await db.Orders.Where(o => o.Id == committed).ExecuteDeleteAsync(); // set-based work, nothing tracked
            await bus.PublishAsync(new OrderPlaced(committed));
            await bus.ScheduleAsync(new Remind(committed, "replacement"), DateTimeOffset.UtcNow.AddHours(1), key);
            await transaction.CommitAsync();                                     // no SaveChanges
        });

        await host.InScopeAsync(async sp =>
        {
            var db = sp.GetRequiredService<DurableDb>();
            var bus = sp.GetRequiredService<IMessageBus>();
            await using var transaction = await db.Database.BeginTransactionAsync();
            await bus.PublishAsync(new OrderPlaced(rolledBack));
            await bus.CancelScheduledAsync(key);
            db.Orders.Add(new OrderRow { Id = rolledBack });
            await db.SaveChangesAsync(); // the caller's SaveChanges does not write (or delete) the rows a second time
            await transaction.RollbackAsync();
        });

        var rows = await RowsAsync(host);
        Assert.Equal(2, rows.Count(r => r.MessageType == "durable-tests.order-placed")); // shipping + billing of the committed one
        var reminder = Assert.Single(rows, r => r.ScheduleKey == key);
        Assert.Contains("replacement", BodyText(reminder));
        Assert.Equal(0, await host.DbAsync(db => db.Orders.CountAsync()));
    }

    // F-05: the rollback-only wrapper is decided by the real (nested) failure — a rule for it applies; the unit of work still rolls back
    [Fact]
    public async Task Error_rules_decide_a_rolled_back_unit_of_work_by_the_nested_failure()
    {
        var journal = new Journal();
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: true, Parallelism, journal, o =>
        {
            o.Discovery.AddHandler(typeof(UnitOfWorkHandlers));
            o.ErrorHandling.On<KeyNotFoundException>().DiscardImmediately();
        });
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.SendAsync(new PlaceOrderForUnknownCustomer(id)).AsTask());

        var processed = Assert.Single(tracker.Processed, p => p.Envelope.Message is PlaceOrderForUnknownCustomer);
        Assert.Equal(ReceiveResult.Discarded, processed.Outcome.Result);
        Assert.IsType<UnitOfWorkRollbackOnlyException>(processed.Exception);
        Assert.Equal(1, journal.Count($"unknown-customer:{id}")); // not retried by the default rule
        Assert.Equal(0, await host.DbAsync(db => db.Orders.CountAsync()));
        Assert.Empty(await DeadLettersAsync(host));
    }

    // F-05: a rule declared for the wrapper itself still wins over the nested failure's rule
    [Fact]
    public void A_rule_for_the_rollback_only_exception_itself_wins_over_the_nested_failure()
    {
        var rules = new ErrorHandlingOptions();
        rules.Library.Unwrap<UnitOfWorkRollbackOnlyException>();
        var nested = rules.On<KeyNotFoundException>().DiscardImmediately();
        var wrapped = new UnitOfWorkRollbackOnlyException("FindCustomer", new KeyNotFoundException());
        Assert.Same(nested, rules.RuleFor(wrapped));

        var own = rules.On<UnitOfWorkRollbackOnlyException>().DeadLetterImmediately();
        Assert.Same(own, rules.RuleFor(wrapped));
    }

    // F-08: InvokeAsync failing inside the caller's own transaction — its tracked changes must not be committed by the caller's SaveChanges
    [Fact]
    public async Task A_failed_invocation_in_the_callers_transaction_makes_save_changes_throw()
    {
        await using var host = await StartUnitOfWorkHostAsync();
        var failed = Guid.NewGuid();
        var later = Guid.NewGuid();

        await host.InScopeAsync(async sp =>
        {
            var db = sp.GetRequiredService<DurableDb>();
            var bus = sp.GetRequiredService<IMessageBus>();
            await using (var transaction = await db.Database.BeginTransactionAsync())
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => bus.InvokeAsync(new PlaceOrder(failed, Fail: true)));

                var error = await Assert.ThrowsAsync<UnitOfWorkRollbackOnlyException>(() => db.SaveChangesAsync());
                Assert.IsType<InvalidOperationException>(error.InnerException);
                await transaction.RollbackAsync();
            }

            // a new transaction of the same DbContext works again
            db.ChangeTracker.Clear();
            await using (var transaction = await db.Database.BeginTransactionAsync())
            {
                await bus.InvokeAsync(new PlaceOrder(later));
                await db.SaveChangesAsync();
                await transaction.CommitAsync();
            }
        });

        Assert.Equal([later], await host.DbAsync(db => db.Orders.Select(o => o.Id).ToListAsync()));
    }
}
