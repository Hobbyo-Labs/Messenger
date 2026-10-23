using System.Collections.Concurrent;
using Hobbyo.Messenger.Transports;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class AsyncDeliveryTests
{
    public record PlaceOrder(Guid OrderId, bool Fail = false);
    public record OrderPlaced(Guid OrderId);
    public record Ping(int N);

    public class Journal
    {
        public ConcurrentQueue<string> Entries { get; } = new();
    }

    public static class PlaceOrderHandler
    {
        /// <summary>The returned event is published only after successful completion.</summary>
        public static OrderPlaced Handle(PlaceOrder command, Journal journal)
        {
            journal.Entries.Enqueue("place");
            if (command.Fail) throw new InvalidOperationException("boom");
            return new OrderPlaced(command.OrderId);
        }
    }

    public static class EmailHandler
    {
        public static void Handle(OrderPlaced e, Journal journal) => journal.Entries.Enqueue($"email:{e.OrderId}");
    }

    public static class StockHandler
    {
        public static void Handle(OrderPlaced e, Journal journal) => journal.Entries.Enqueue($"stock:{e.OrderId}");
    }

    public static class FlakyHandler
    {
        public static int Calls;

        public static void Handle(Ping ping)
        {
            Interlocked.Increment(ref Calls);
            throw new TimeoutException("flaky");
        }
    }

    private static Task<TestHost> StartAsync(Action<Configuration.MessengerOptions>? configure = null) => TestHost.StartAsync(
        o =>
        {
            o.Discovery.AddHandler(typeof(PlaceOrderHandler)).AddHandler(typeof(EmailHandler)).AddHandler(typeof(StockHandler));
            configure?.Invoke(o);
        },
        s => s.AddSingleton<Journal>());

    [Fact]
    public async Task Cascaded_event_is_published_to_all_subscribers_after_success()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new PlaceOrder(id)));

        var journal = host.Services.GetRequiredService<Journal>();
        Assert.Equal("place", journal.Entries.First());
        Assert.Contains($"email:{id}", journal.Entries);
        Assert.Contains($"stock:{id}", journal.Entries);
        Assert.Equal(2, tracker.ProcessedMessages<OrderPlaced>().Count());

        // each subscriber got its own envelope, with the same correlation
        var envelopes = tracker.Dispatched.ToArray();
        Assert.Equal(2, envelopes.Select(e => e.HandlerId).Distinct().Count());
        Assert.Single(envelopes.Select(e => e.CorrelationId).Distinct());
    }

    [Fact]
    public async Task Nothing_is_published_when_handler_fails()
    {
        await using var host = await StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.TrackAsync(bus => bus.InvokeAsync(new PlaceOrder(Guid.NewGuid(), Fail: true))));
        await host.Tracker.WaitForIdleAsync();

        Assert.Empty(host.Tracker.Dispatched);
        Assert.Equal(["place"], host.Services.GetRequiredService<Journal>().Entries);
    }

    [Fact]
    public async Task Send_is_processed_asynchronously_in_its_own_scope()
    {
        await using var host = await StartAsync();

        var tracker = await host.TrackAsync(bus => bus.SendAsync(new PlaceOrder(Guid.NewGuid())).AsTask());

        Assert.Single(tracker.ProcessedMessages<PlaceOrder>());
        Assert.Equal(2, tracker.ProcessedMessages<OrderPlaced>().Count());
    }

    [Fact]
    public async Task Send_with_multiple_handlers_fails_immediately()
    {
        await using var host = await StartAsync();

        await Assert.ThrowsAsync<MultipleHandlersException>(() => host.InScopeAsync(bus => bus.SendAsync(new OrderPlaced(Guid.NewGuid())).AsTask()));
    }

    [Fact]
    public async Task Failing_message_is_retried_then_dead_lettered()
    {
        FlakyHandler.Calls = 0;
        await using var host = await TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(FlakyHandler));
            o.ErrorHandling.On<TimeoutException>().Retry(2).RetryWithCooldown(TimeSpan.FromMilliseconds(10)).ThenDeadLetter();
        });

        var tracker = await host.TrackAsync(bus => bus.SendAsync(new Ping(1)).AsTask());

        Assert.Equal(4, FlakyHandler.Calls); // 1 + 2 inline + 1 po cooldownu
        var dead = Assert.Single(tracker.DeadLettered);
        Assert.IsType<TimeoutException>(dead.Exception);
        Assert.Contains(tracker.Processed, p => p.Outcome.Result == ReceiveResult.Retry);
    }
}
