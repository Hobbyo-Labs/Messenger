using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class LocalQueueTests
{
    public sealed record Invoice(int Number);

    public sealed class Concurrency
    {
        public int Running;
        public int MaxRunning;
        public int Done;
    }

    public static class InvoiceHandler
    {
        public static async Task Handle(Invoice invoice, Concurrency concurrency)
        {
            var running = Interlocked.Increment(ref concurrency.Running);
            int current;
            while ((current = Volatile.Read(ref concurrency.MaxRunning)) < running &&
                   Interlocked.CompareExchange(ref concurrency.MaxRunning, running, current) != current) { }
            await Task.Delay(20);
            Interlocked.Decrement(ref concurrency.Running);
            Interlocked.Increment(ref concurrency.Done);
        }
    }

    [Fact]
    public async Task Options_of_a_queue_with_an_upper_case_name_apply()
    {
        // the queue travels as local://billing (URI hosts are lower-cased) — it used to fall back to the defaults (ProcessorCount workers)
        await using var host = await TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(InvoiceHandler));
            o.Local.Queue("Billing", q => q.MaxParallelism = 1);
            o.Local.AssignQueue(h => h.MessageType == typeof(Invoice) ? "Billing" : null);
        }, s => s.AddSingleton<Concurrency>());
        var concurrency = host.Services.GetRequiredService<Concurrency>();

        await host.TrackAsync(async bus =>
        {
            for (var i = 0; i < 12; i++)
                await bus.SendAsync(new Invoice(i));
        });

        Assert.Equal(12, concurrency.Done);
        Assert.Equal(1, concurrency.MaxRunning);
    }

    [Fact]
    public void Queue_names_are_case_insensitive_and_lookups_do_not_add_queues()
    {
        var local = new LocalTransportOptions();
        var billing = local.Queue("Billing", q => q.MaxParallelism = 2);

        Assert.Same(billing, local.GetQueue("billing"));
        Assert.Same(billing, local.Queue("BILLING"));

        // a lookup of an unconfigured queue (hot path, many threads) returns defaults without touching the configuration
        Parallel.For(0, 1000, i => Assert.Equal(Environment.ProcessorCount, local.GetQueue($"q{i}").MaxParallelism));
        Assert.Equal([billing], local.Queues);
    }

    [Theory]
    [InlineData("")]
    [InlineData("billing queue")]
    [InlineData("billing/eu")]
    public void Invalid_queue_names_are_rejected(string name) =>
        Assert.Throws<ArgumentException>(() => new LocalTransportOptions().Queue(name));

    [Fact]
    public async Task A_handler_assigned_to_an_invalid_queue_name_fails_the_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(InvoiceHandler));
            o.Local.AssignQueue(_ => "billing queue");
        }, s => s.AddSingleton<Concurrency>()));

        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(DiagnosticCodes.InvalidQueueName, error);
        Assert.Contains("billing queue", error);
    }
}
