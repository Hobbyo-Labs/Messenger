using System.Collections.Concurrent;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Ordering;
using Hobbyo.Messenger.Upcasting.Fixtures;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class OrderingTests
{
    [OrderedBy(nameof(Key))]
    public sealed record Step(string Key, int Number);

    public sealed record ConfiguredStep(string Key, int Number);

    public sealed class FlakyStepException() : Exception("flaky step");

    public sealed class StepLog
    {
        public ConcurrentQueue<(string Key, int Number)> Processed { get; } = new();

        /// <summary>Steps that fail on their first attempt.</summary>
        public ConcurrentDictionary<(string Key, int Number), int> FailOnce { get; } = new();

        public int Running;

        public int MaxRunning;
    }

    public static class StepHandler
    {
        public static async Task Handle(Step step, StepLog log)
        {
            var running = Interlocked.Increment(ref log.Running);
            InterlockedMax(ref log.MaxRunning, running);
            try
            {
                await Task.Delay(Random.Shared.Next(0, 4));
                if (log.FailOnce.TryRemove((step.Key, step.Number), out _))
                    throw new FlakyStepException();
                log.Processed.Enqueue((step.Key, step.Number));
            }
            finally
            {
                Interlocked.Decrement(ref log.Running);
            }
        }

        public static void Handle(ConfiguredStep step, StepLog log) => log.Processed.Enqueue((step.Key, step.Number));

        private static void InterlockedMax(ref int target, int value)
        {
            int current;
            while ((current = Volatile.Read(ref target)) < value && Interlocked.CompareExchange(ref target, value, current) != current) { }
        }
    }

    private static Task<TestHost> StartAsync(Action<MessengerOptions>? configure = null) => TestHost.StartAsync(o =>
    {
        o.Discovery.AddHandler(typeof(StepHandler));
        o.Local.Queue("default", q => q.MaxParallelism = 4);
        o.ErrorHandling.On<FlakyStepException>().RetryWithCooldown(TimeSpan.FromMilliseconds(300));
        configure?.Invoke(o);
    }, s => s.AddSingleton<StepLog>());

    private static IEnumerable<int> NumbersOf(StepLog log, string key) => log.Processed.Where(p => p.Key == key).Select(p => p.Number);

    [Fact]
    public async Task Same_key_is_processed_in_send_order_while_keys_run_in_parallel()
    {
        await using var host = await StartAsync();
        var log = host.Services.GetRequiredService<StepLog>();
        string[] keys = ["a", "b", "c", "d"];

        await host.TrackAsync(async bus =>
        {
            for (var i = 0; i < 25; i++)
                foreach (var key in keys)
                    await bus.PublishAsync(new Step(key, i));
        });

        foreach (var key in keys)
            Assert.Equal(Enumerable.Range(0, 25), NumbersOf(log, key));
        Assert.True(log.MaxRunning > 1, "different keys should be processed in parallel");
        Assert.True(log.MaxRunning <= 4, "the queue's MaxParallelism caps ordered work too");
    }

    [Fact]
    public async Task A_retry_holds_back_only_its_own_key()
    {
        await using var host = await StartAsync(o => o.Local.Queue("default", q => q.MaxParallelism = 8));
        var log = host.Services.GetRequiredService<StepLog>();
        log.FailOnce[("slow", 0)] = 1;

        await host.TrackAsync(async bus =>
        {
            for (var i = 0; i < 5; i++)
            {
                await bus.PublishAsync(new Step("slow", i));
                await bus.PublishAsync(new Step("fast", i));
            }
        });

        Assert.Equal(Enumerable.Range(0, 5), NumbersOf(log, "slow"));
        Assert.Equal(Enumerable.Range(0, 5), NumbersOf(log, "fast"));
        // "fast" finished while "slow" #0 was waiting for its retry; "slow" #1.. waited behind #0
        var order = log.Processed.ToArray();
        Assert.True(Array.IndexOf(order, ("fast", 4)) < Array.IndexOf(order, ("slow", 0)));
    }

    [Fact]
    public async Task Configured_key_sets_the_envelope_ordering_key()
    {
        await using var host = await StartAsync(o => o.Ordering.For<ConfiguredStep>(s => s.Key));

        var tracker = await host.TrackAsync(async bus =>
        {
            await bus.PublishAsync(new ConfiguredStep("k1", 1));
            await bus.PublishAsync(new Step("k2", 1));
        });

        Assert.Equal(["k1", "k2"], tracker.Dispatched.Select(e => e.OrderingKey).Order());
    }

    [Fact]
    public async Task Unordered_messages_have_no_key_and_invocations_never_do()
    {
        var resolver = new DefaultOrderingKeyResolver(new MessengerOptions());

        Assert.Null(resolver.GetKey(new ConfiguredStep("x", 1)));
        Assert.Equal("x", resolver.GetKey(new Step("x", 1)));
        Assert.True(resolver.IsOrdered(typeof(Step)));
        Assert.False(resolver.IsOrdered(typeof(ConfiguredStep)));

        await using var host = await StartAsync();
        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new Step("inline", 1)));
        Assert.Empty(tracker.Dispatched);
    }

    [Fact]
    public void Partition_is_stable_and_within_range()
    {
        Assert.Equal(OrderingPartitioner.Partition("order-42", 16), OrderingPartitioner.Partition("order-42", 16));
        Assert.All(Enumerable.Range(0, 200), i => Assert.InRange(OrderingPartitioner.Partition($"k{i}", 7), 0, 6));
        Assert.Equal(0, OrderingPartitioner.Partition("anything", 1));
        Assert.True(Enumerable.Range(0, 200).Select(i => OrderingPartitioner.Partition($"k{i}", 16)).Distinct().Count() > 10);
    }

    [Fact]
    public void OrderedBy_with_a_missing_member_is_a_startup_error()
    {
        var options = new MessengerOptions();
        var method = typeof(OrderingTests).GetMethod(nameof(BrokenHandle), System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!;
        var diagnostics = new DiagnosticBag();

        new OrderingValidator(options).Validate([new HandlerDescriptor(typeof(BrokenOrdered), typeof(OrderingTests), method)], diagnostics);

        var error = Assert.Single(diagnostics.Errors);
        Assert.StartsWith(DiagnosticCodes.InvalidOrdering, error);
        Assert.Contains("Missing", error);
    }

    private static void BrokenHandle(BrokenOrdered message) { }
}
