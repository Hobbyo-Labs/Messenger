using System.Collections.Concurrent;
using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

[MessageIdentity("durable-tests.ordered-step"), OrderedBy(nameof(Key))]
public record OrderedStep(string Key, int Number);

/// <summary>Stages the steps of several keys interleaved, in one transaction (so their <c>CreatedAt</c> ties).</summary>
[MessageIdentity("durable-tests.publish-steps")]
public record PublishSteps(string[] Keys, int Count);

public sealed class OrderedStepFailure() : Exception("ordered step failed");

public sealed class StepJournal
{
    public ConcurrentQueue<(string Key, int Number)> Processed { get; } = new();

    public ConcurrentDictionary<(string Key, int Number), int> FailOnce { get; } = new();
}

public static class OrderedStepHandlers
{
    public static async Task Handle(PublishSteps command, IMessageContext context)
    {
        for (var i = 0; i < command.Count; i++)
            foreach (var key in command.Keys)
                await context.PublishAsync(new OrderedStep(key, i));
    }

    public static async Task Handle(OrderedStep step, StepJournal journal)
    {
        await Task.Delay(Random.Shared.Next(0, 3));
        if (journal.FailOnce.TryRemove((step.Key, step.Number), out _))
            throw new OrderedStepFailure();
        journal.Processed.Enqueue((step.Key, step.Number));
    }
}

public abstract partial class DurableMessagingTests
{
    private async Task<(DurableTestHost Host, StepJournal Journal)> StartOrderedAsync(bool runAgent = true)
    {
        var steps = new StepJournal();
        var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent, Parallelism,
            messenger: o =>
            {
                o.Discovery.AddHandler(typeof(OrderedStepHandlers));
                o.ErrorHandling.On<OrderedStepFailure>().RetryWithCooldown(TimeSpan.FromMilliseconds(500));
            },
            services: s => s.AddSingleton(steps));
        return (host, steps);
    }

    private static IEnumerable<int> NumbersOf(StepJournal journal, string key) => journal.Processed.Where(p => p.Key == key).Select(p => p.Number);

    [Fact]
    public async Task Ordered_rows_of_a_key_are_processed_in_staging_order()
    {
        var (host, steps) = await StartOrderedAsync();
        await using var _ = host;
        string[] keys = ["a", "b", "c"];

        await host.TrackAsync(bus => bus.InvokeAsync(new PublishSteps(keys, 10)));

        foreach (var key in keys)
            Assert.Equal(Enumerable.Range(0, 10), NumbersOf(steps, key));
        Assert.Equal(0, await host.DbAsync(db => db.Set<OutboxMessageRow>().CountAsync()));
    }

    [Fact]
    public async Task A_row_waiting_for_a_retry_holds_back_only_its_key()
    {
        var (host, steps) = await StartOrderedAsync();
        await using var _ = host;
        steps.FailOnce[("slow", 0)] = 1;

        await host.TrackAsync(bus => bus.InvokeAsync(new PublishSteps(["slow", "fast"], 4)));

        Assert.Equal(Enumerable.Range(0, 4), NumbersOf(steps, "slow"));
        Assert.Equal(Enumerable.Range(0, 4), NumbersOf(steps, "fast"));
        var order = steps.Processed.ToArray();
        Assert.True(Array.IndexOf(order, ("fast", 3)) < Array.IndexOf(order, ("slow", 0)), "the other key must not wait for the retry");
    }

    [Fact]
    public async Task Ordering_key_and_sequence_are_stored_on_the_row()
    {
        var (host, _) = await StartOrderedAsync(runAgent: false);
        await using var __ = host;

        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PublishSteps(["k"], 3)));

        var rows = await host.DbAsync(db => db.Set<OutboxMessageRow>().Where(r => r.MessageType == "durable-tests.ordered-step").ToListAsync());
        Assert.Equal(3, rows.Count);
        Assert.All(rows, r => Assert.Equal("k", r.OrderingKey));
        Assert.Equal(3, rows.Select(r => r.Sequence).Distinct().Count());
    }
}
