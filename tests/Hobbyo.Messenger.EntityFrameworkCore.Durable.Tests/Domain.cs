using System.Collections.Concurrent;
using Microsoft.EntityFrameworkCore;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

[MessageIdentity("durable-tests.place-order")]
public record PlaceOrder(Guid OrderId, bool Fail = false);

[MessageIdentity("durable-tests.order-placed")]
public record OrderPlaced(Guid OrderId);

[MessageIdentity("durable-tests.flaky")]
public record Flaky(Guid Id, int FailTimes);

[MessageIdentity("durable-tests.poison")]
public record Poison(Guid Id);

[MessageIdentity("durable-tests.remind")]
public record Remind(Guid Id, string Text);

[MessageIdentity("durable-tests.schedule-reminders")]
public record ScheduleReminders(Guid Id, TimeSpan Delay, bool Fail = false);

public sealed class OrderRow
{
    public Guid Id { get; set; }
}

/// <summary>One committed handler execution — duplicates show up as extra rows.</summary>
public sealed class ProcessedRow
{
    public Guid Id { get; set; }

    public string Handler { get; set; } = "";

    public Guid MessageId { get; set; }
}

/// <summary>A handler's committed effect without a unique constraint — a duplicate commit shows up as a second row.</summary>
public sealed class EffectRow
{
    public Guid Id { get; set; }

    public Guid MessageId { get; set; }
}

public sealed class DurableDb(DbContextOptions<DurableDb> options) : DbContext(options)
{
    public DbSet<OrderRow> Orders => Set<OrderRow>();

    public DbSet<ProcessedRow> Processed => Set<ProcessedRow>();

    public DbSet<EffectRow> Effects => Set<EffectRow>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddMessengerDurableMessaging();
        modelBuilder.Entity<ProcessedRow>().HasIndex(r => new { r.Handler, r.MessageId }).IsUnique();
    }
}

/// <summary>In-memory record of every handler run, committed or not.</summary>
public sealed class Journal
{
    public ConcurrentQueue<string> Entries { get; } = new();

    public ConcurrentDictionary<Guid, int> Attempts { get; } = new();

    public volatile bool PoisonHealed;

    public int Count(string prefix) => Entries.Count(e => e.StartsWith(prefix, StringComparison.Ordinal));
}

public static class OrderHandler
{
    public static async Task Handle(PlaceOrder command, DurableDb db, IMessageContext context)
    {
        db.Orders.Add(new OrderRow { Id = command.OrderId });
        await context.PublishAsync(new OrderPlaced(command.OrderId));
        if (command.Fail) throw new InvalidOperationException("Order failed");
    }
}

public static class ShippingSubscriber
{
    public static void Handle(OrderPlaced e, DurableDb db, Journal journal)
    {
        journal.Entries.Enqueue($"shipping:{e.OrderId}");
        db.Processed.Add(new ProcessedRow { Id = Guid.NewGuid(), Handler = "shipping", MessageId = e.OrderId });
    }
}

public static class BillingSubscriber
{
    public static void Handle(OrderPlaced e, DurableDb db, Journal journal)
    {
        journal.Entries.Enqueue($"billing:{e.OrderId}");
        db.Processed.Add(new ProcessedRow { Id = Guid.NewGuid(), Handler = "billing", MessageId = e.OrderId });
    }
}

public static class FlakyHandler
{
    public static void Handle(Flaky message, Journal journal)
    {
        var attempt = journal.Attempts.AddOrUpdate(message.Id, 1, (_, n) => n + 1);
        if (attempt <= message.FailTimes) throw new InvalidOperationException($"Flaky attempt {attempt}");
        journal.Entries.Enqueue($"flaky:{message.Id}");
    }
}

public static class PoisonHandler
{
    public static void Handle(Poison message, Journal journal)
    {
        if (!journal.PoisonHealed) throw new InvalidOperationException("Poison");
        journal.Entries.Enqueue($"poison:{message.Id}");
    }
}

public static class ReminderHandlers
{
    public static void Handle(Remind message, Journal journal) => journal.Entries.Enqueue($"remind:{message.Text}");

    public static async Task Handle(ScheduleReminders command, IMessageContext context, TimeProvider time)
    {
        var due = time.GetUtcNow() + command.Delay;
        await context.ScheduleAsync(new Remind(command.Id, "first"), due, key: $"remind:{command.Id}");
        await context.ScheduleAsync(new Remind(command.Id, "second"), due, key: $"remind:{command.Id}");   // upsert
        await context.ScheduleAsync(new Remind(command.Id, "cancelled"), due, key: $"cancel:{command.Id}");
        await context.CancelScheduledAsync($"cancel:{command.Id}");
        if (command.Fail) throw new InvalidOperationException("Scheduling failed");
    }
}
