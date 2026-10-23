using System.Collections.Concurrent;
using NATS.Client.JetStream;
using Hobbyo.Messenger.Ordering;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Nats.Tests;

[MessageIdentity("test.ordered-step"), OrderedBy(nameof(Key))]
public record NatsStep(string Key, int Number);

public sealed class NatsStepFailure() : Exception("step failed");

public sealed class NatsStepLog
{
    public ConcurrentQueue<(string Key, int Number)> Processed { get; } = new();

    public ConcurrentDictionary<(string Key, int Number), int> FailOnce { get; } = new();
}

public static class NatsStepHandler
{
    public static async Task Handle(NatsStep step, NatsStepLog log)
    {
        await Task.Delay(Random.Shared.Next(0, 5));
        if (log.FailOnce.TryRemove((step.Key, step.Number), out _))
            throw new NatsStepFailure();
        log.Processed.Enqueue((step.Key, step.Number));
    }
}

[Collection(NatsCollection.Name)]
public class NatsOrderingTests(NatsFixture nats)
{
    private const int Partitions = 4;

    private Task<NatsTestHost> StartAsync(TestScope scope, int partitions = Partitions) => NatsTestHost.StartAsync(nats, scope, o =>
    {
        o.Discovery.AddHandler(typeof(NatsStepHandler));
        o.Routing.Route<NatsStep>(NatsUri.Default);
        o.Ordering.Partitions = partitions;
        o.ErrorHandling.On<NatsStepFailure>().RetryWithCooldown(TimeSpan.FromMilliseconds(500));
    }, services: s => s.AddSingleton<NatsStepLog>());

    private static IEnumerable<int> NumbersOf(NatsStepLog log, string key) => log.Processed.Where(p => p.Key == key).Select(p => p.Number);

    [Fact]
    public async Task Ordered_message_gets_one_consumer_per_partition()
    {
        var scope = TestScope.Create();
        await using var host = await StartAsync(scope);

        var bindings = host.Get<NatsTransport>().Bindings;

        Assert.Equal(Partitions, bindings.Count);
        Assert.Equal(Enumerable.Range(0, Partitions).Select(p => $"{scope.Prefix}.test.ordered-step.p{p}"), bindings.Select(b => b.Subject));
        Assert.Equal(Enumerable.Range(0, Partitions).Select(p => (int?)p), bindings.Select(b => b.Partition));
    }

    [Fact]
    public async Task Same_key_is_processed_in_publish_order()
    {
        var scope = TestScope.Create();
        await using var host = await StartAsync(scope);
        string[] keys = ["a", "b", "c", "d", "e"];

        for (var i = 0; i < 10; i++)
            foreach (var key in keys)
                await host.SendAsync(new NatsStep(key, i));

        var log = host.Get<NatsStepLog>();
        await WaitAsync(() => log.Processed.Count == 50);
        foreach (var key in keys)
            Assert.Equal(Enumerable.Range(0, 10), NumbersOf(log, key));
    }

    [Fact]
    public async Task A_retry_holds_back_only_its_partition()
    {
        var scope = TestScope.Create();
        await using var host = await StartAsync(scope);
        const string slow = "slow";
        var fast = Enumerable.Range(0, 100).Select(i => $"fast{i}")
            .First(k => OrderingPartitioner.Partition(k, Partitions) != OrderingPartitioner.Partition(slow, Partitions));
        var log = host.Get<NatsStepLog>();
        log.FailOnce[(slow, 0)] = 1;

        for (var i = 0; i < 4; i++)
        {
            await host.SendAsync(new NatsStep(slow, i));
            await host.SendAsync(new NatsStep(fast, i));
        }

        await WaitAsync(() => log.Processed.Count == 8);
        Assert.Equal(Enumerable.Range(0, 4), NumbersOf(log, slow));
        Assert.Equal(Enumerable.Range(0, 4), NumbersOf(log, fast));
        var order = log.Processed.ToArray();
        Assert.True(Array.IndexOf(order, (fast, 3)) < Array.IndexOf(order, (slow, 0)), "another partition must not wait for the retry");
    }

    [Fact]
    public async Task Fewer_partitions_fail_the_startup_while_a_dropped_partition_still_holds_messages()
    {
        var scope = TestScope.Create();
        await (await StartAsync(scope)).DisposeAsync(); // creates the consumers of partitions 0..3

        // a message left on partition 3 (e.g. published by a producer still on 4 partitions while this service was down)
        var (connection, js) = await nats.ConnectAsync();
        await using (connection)
            (await js.PublishAsync($"{scope.Prefix}.test.ordered-step.p3", new byte[] { 1 })).EnsureSuccess();

        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => StartAsync(scope, partitions: 2));
        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(NatsDiagnosticCodes.PartitionCountChanged, error);
        Assert.Contains("-p3 (1 pending)", error);
        Assert.DoesNotContain("-p2", error); // drained partitions are no obstacle
    }

    [Fact]
    public async Task A_changed_partition_count_starts_when_nothing_is_stranded()
    {
        var scope = TestScope.Create();
        await (await StartAsync(scope)).DisposeAsync();

        await using var fewer = await StartAsync(scope, partitions: 2);
        Assert.Equal(2, fewer.Get<NatsTransport>().Bindings.Count);
    }

    private static async Task WaitAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("The expected messages were not processed in time.");
            await Task.Delay(25);
        }
    }
}
