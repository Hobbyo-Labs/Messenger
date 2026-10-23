using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

public enum TickMode
{
    /// <summary>Schedules the next tick under the key it was delivered under (a timeout that re-arms itself).</summary>
    Rearm,

    /// <summary>Re-arms, then runs a nested covered invocation (its <c>SaveChanges</c> writes the new row before the delivered one is deleted).</summary>
    RearmThenNested,

    /// <summary>Cancels the key it was delivered under.</summary>
    Cancel,

    /// <summary>Moves the schedule to a new key and cancels the old one it was delivered under (a renamed saga's schedule keys).</summary>
    MoveKey,
}

/// <summary>A scheduled message whose handler re-arms or cancels its own schedule key.</summary>
[MessageIdentity("durable-tests.tick")]
public record Tick(Guid Id, int N, int Last, TickMode Mode)
{
    public static string KeyOf(Guid id) => $"tick:{id}";

    public static string MovedKeyOf(Guid id) => $"tick-moved:{id}";
}

[MessageIdentity("durable-tests.record-effect")]
public record RecordEffect(Guid Id);

public static class TickHandlers
{
    public static async Task Handle(Tick tick, IMessageContext context, Journal journal, TimeProvider time)
    {
        journal.Entries.Enqueue($"tick:{tick.Id}:{tick.N}");
        var next = tick with { N = tick.N + 1 };
        var due = time.GetUtcNow().AddMilliseconds(150);
        switch (tick.Mode)
        {
            case TickMode.Rearm when tick.N < tick.Last:
                await context.ScheduleAsync(next, due, Tick.KeyOf(tick.Id));
                break;
            case TickMode.RearmThenNested when tick.N < tick.Last:
                await context.ScheduleAsync(next, due, Tick.KeyOf(tick.Id));
                await context.InvokeAsync(new RecordEffect(tick.Id));
                break;
            case TickMode.Cancel:
                await context.CancelScheduledAsync(Tick.KeyOf(tick.Id));
                break;
            case TickMode.MoveKey when tick.N < tick.Last:
                await context.ScheduleAsync(next, due, Tick.MovedKeyOf(tick.Id));
                await context.CancelScheduledAsync(Tick.KeyOf(tick.Id));
                break;
        }
    }

    public static void Handle(RecordEffect command, DurableDb db) => db.Effects.Add(new EffectRow { Id = Guid.NewGuid(), MessageId = command.Id });
}

public abstract partial class DurableMessagingTests
{
    // F-02: a handler that re-arms or cancels the key it was delivered under used to delete its own row twice (DbUpdateConcurrencyException,
    // or a lost delivery after a nested SaveChanges) — it ran again and again and ended as a dead letter
    [Theory]
    [InlineData(TickMode.Rearm, 2)]
    [InlineData(TickMode.RearmThenNested, 2)]
    [InlineData(TickMode.Cancel, 0)]
    [InlineData(TickMode.MoveKey, 1)]
    public async Task A_handler_can_rearm_or_cancel_the_key_it_was_delivered_under(TickMode mode, int last)
    {
        var journal = new Journal();
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: true, Parallelism, journal,
            messenger: o => o.Discovery.AddHandler(typeof(TickHandlers)));
        var id = Guid.NewGuid();

        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>()
            .ScheduleAsync(new Tick(id, 0, last, mode), DateTimeOffset.UtcNow.AddMilliseconds(100), Tick.KeyOf(id)).AsTask());

        await Eventually.TrueAsync(() => Task.FromResult(journal.Count($"tick:{id}:{last}") == 1));
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        await Task.Delay(300);
        Assert.Equal(Enumerable.Range(0, last + 1).Select(n => $"tick:{id}:{n}"), journal.Entries); // each tick ran once, in order
        Assert.Empty(await DeadLettersAsync(host));
        Assert.Equal(mode == TickMode.RearmThenNested ? last : 0, await EffectsAsync(host, id));
    }
}
