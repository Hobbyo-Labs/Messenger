using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Transports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

/// <summary>The same suite against every provider (see <see cref="SqliteDurableMessagingTests"/>, <see cref="PostgresDurableMessagingTests"/>).</summary>
public abstract partial class DurableMessagingTests
{
    /// <summary>Configures a fresh, empty database for one test.</summary>
    protected abstract Task<Action<DbContextOptionsBuilder>> NewDatabaseAsync();

    /// <summary>Concurrency the provider handles well (SQLite serializes writers).</summary>
    protected abstract int Parallelism { get; }

    private async Task<DurableTestHost> StartAsync(bool runAgent = true, Journal? journal = null) =>
        await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent, Parallelism, journal);

    private static Task<int> OutboxCountAsync(DurableTestHost host) => host.DbAsync(db => db.Set<OutboxMessageRow>().CountAsync());

    [Fact]
    public async Task Commit_writes_rows_with_the_domain_changes_and_delivers_each_subscriber_once()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync(new PlaceOrder(id)));

        Assert.Equal(1, host.Journal.Count($"shipping:{id}"));
        Assert.Equal(1, host.Journal.Count($"billing:{id}"));
        Assert.Equal(2, await host.DbAsync(db => db.Processed.CountAsync()));
        Assert.Equal(1, await host.DbAsync(db => db.Orders.CountAsync()));
        Assert.Equal(0, await OutboxCountAsync(host));
    }

    [Fact]
    public async Task Rollback_writes_no_rows()
    {
        await using var host = await StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.TrackAsync(bus => bus.InvokeAsync(new PlaceOrder(Guid.NewGuid(), Fail: true))));
        await Task.Delay(300);

        Assert.Equal(0, await OutboxCountAsync(host));
        Assert.Equal(0, await host.DbAsync(db => db.Orders.CountAsync()));
        Assert.Empty(host.Journal.Entries);
    }

    [Fact]
    public async Task Committed_rows_survive_a_crash_and_are_delivered_by_the_next_instance()
    {
        var database = await NewDatabaseAsync();
        var id = Guid.NewGuid();

        await using (var crashed = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism))
        {
            await crashed.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(id)));
            Assert.Equal(2, await OutboxCountAsync(crashed)); // one row per subscriber
            Assert.Empty(crashed.Journal.Entries);
        }

        await using var restarted = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism);
        await Eventually.TrueAsync(async () => await restarted.DbAsync(db => db.Processed.CountAsync()) == 2);
        await Eventually.TrueAsync(async () => await OutboxCountAsync(restarted) == 0);
    }

    [Fact]
    public async Task Inbox_skips_a_redelivered_envelope()
    {
        await using var host = await StartAsync();
        var handler = host.Services.GetRequiredService<IHandlerRegistry>().GetHandlers(typeof(OrderPlaced))
            .Single(h => h.Descriptor.HandlerType == typeof(ShippingSubscriber));
        var receiver = host.Services.GetRequiredService<IEnvelopeReceiver>();
        var messageId = Guid.NewGuid();
        var orderId = Guid.NewGuid();

        Envelope Delivery() => new(new OrderPlaced(orderId))
        {
            Id = messageId,
            MessageType = "durable-tests.order-placed",
            Mode = DeliveryMode.Publish,
            CorrelationId = messageId,
            HandlerId = handler.Descriptor.Id,
            Destination = new Uri("test://broker"),
        };

        Assert.Equal(ReceiveResult.Succeeded, (await receiver.ReceiveAsync(Delivery(), default)).Result);
        Assert.Equal(ReceiveResult.Succeeded, (await receiver.ReceiveAsync(Delivery(), default)).Result);

        Assert.Equal(1, host.Journal.Count($"shipping:{orderId}"));
        Assert.Equal(1, await host.DbAsync(db => db.Processed.CountAsync()));
        Assert.Equal(1, await host.DbAsync(db => db.Set<InboxRow>().CountAsync()));
    }

    [Fact]
    public async Task Keyed_schedule_is_an_upsert_and_cancel_is_transactional()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.InvokeAsync(new ScheduleReminders(id, TimeSpan.FromMilliseconds(500))));

        var rows = await host.DbAsync(db => db.Set<OutboxMessageRow>().ToListAsync());
        Assert.Equal($"remind:{id}", Assert.Single(rows).ScheduleKey);

        await Eventually.TrueAsync(() => Task.FromResult(host.Journal.Count("remind:") > 0));
        await Task.Delay(300);
        Assert.Equal(["remind:second"], host.Journal.Entries);
        Assert.Equal(0, await OutboxCountAsync(host));
    }

    [Fact]
    public async Task Schedule_rolled_back_with_the_handler()
    {
        await using var host = await StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            host.TrackAsync(bus => bus.InvokeAsync(new ScheduleReminders(Guid.NewGuid(), TimeSpan.FromMilliseconds(200), Fail: true))));
        await Task.Delay(500);

        Assert.Equal(0, await OutboxCountAsync(host));
        Assert.Empty(host.Journal.Entries);
    }

    [Fact]
    public async Task Durable_local_queue_retries_with_a_delay_until_success()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.SendAsync(new Flaky(id, FailTimes: 2)).AsTask());

        Assert.Equal(3, host.Journal.Attempts[id]); // 1, immediate retry, delayed retry from the table
        Assert.Equal(1, host.Journal.Count($"flaky:{id}"));
        Assert.Equal(0, await OutboxCountAsync(host));
    }

    [Fact]
    public async Task Failing_message_moves_to_dead_letters_and_can_be_replayed()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.TrackAsync(bus => bus.SendAsync(new Poison(id)).AsTask());

        Assert.Equal(0, await OutboxCountAsync(host));
        var deadLetter = Assert.Single(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ListAsync()));
        Assert.Equal("durable-tests.poison", deadLetter.MessageType);
        Assert.Contains("Poison", deadLetter.ExceptionMessage);

        host.Journal.PoisonHealed = true;
        Assert.True(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ReplayAsync(deadLetter.Id)));

        await Eventually.TrueAsync(() => Task.FromResult(host.Journal.Count($"poison:{id}") == 1));
        Assert.Empty(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ListAsync()));
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
    }

    [Fact]
    public async Task Two_instances_never_process_a_row_twice()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        await using var first = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal);
        await using var second = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal);
        var orders = Parallelism > 1 ? 30 : 10;

        for (var i = 0; i < orders; i++)
            await first.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(Guid.NewGuid())));

        await Eventually.TrueAsync(async () => await first.DbAsync(db => db.Processed.CountAsync()) == 2 * orders, TimeSpan.FromSeconds(30));
        await Eventually.TrueAsync(async () => await OutboxCountAsync(first) == 0);
        Assert.Equal(2 * orders, journal.Entries.Count); // no handler ran twice (not even a rolled-back duplicate)
    }

    [Fact]
    public async Task Rows_join_a_transaction_opened_by_the_caller()
    {
        await using var host = await StartAsync();
        var committed = Guid.NewGuid();
        var rolledBack = Guid.NewGuid();

        await host.InScopeAsync(async sp =>
        {
            var db = sp.GetRequiredService<DurableDb>();
            await using var transaction = await db.Database.BeginTransactionAsync();
            db.Orders.Add(new OrderRow { Id = committed });
            await sp.GetRequiredService<IMessageBus>().PublishAsync(new OrderPlaced(committed));
            await db.SaveChangesAsync();
            await transaction.CommitAsync();
        });

        await host.InScopeAsync(async sp =>
        {
            var db = sp.GetRequiredService<DurableDb>();
            await using var transaction = await db.Database.BeginTransactionAsync();
            await sp.GetRequiredService<IMessageBus>().PublishAsync(new OrderPlaced(rolledBack));
            await db.SaveChangesAsync();
            await transaction.RollbackAsync();
        });

        await Eventually.TrueAsync(async () => await host.DbAsync(db => db.Processed.CountAsync()) == 2);
        await Task.Delay(300);
        Assert.Equal(0, host.Journal.Count($"shipping:{rolledBack}"));
        Assert.Equal(0, await OutboxCountAsync(host));
    }

    [Fact]
    public async Task Rows_for_other_transports_are_handed_over_and_retried_when_the_transport_fails()
    {
        var broker = new RecordingTransport(failures: 1);
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), parallelism: Parallelism,
            messenger: o => o.Routing.Route<Remind>(new Uri("test://broker")),
            services: s => s.AddSingleton<ITransport>(broker));
        var id = Guid.NewGuid();

        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().SendAsync(new Remind(id, "remote")).AsTask());

        await Eventually.TrueAsync(() => Task.FromResult(broker.Sent.Count == 1));
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        var sent = Assert.Single(broker.Sent);
        Assert.Equal(new Remind(id, "remote"), sent.Message);
        Assert.Equal("durable-tests.remind", sent.MessageType);
        Assert.Empty(host.Journal.Entries); // not delivered locally
    }

    [Fact]
    public async Task Send_outside_a_transaction_saves_only_the_outbox_rows()
    {
        await using var host = await StartAsync();
        var id = Guid.NewGuid();

        await host.InScopeAsync(async sp =>
        {
            sp.GetRequiredService<DurableDb>().Orders.Add(new OrderRow { Id = id }); // the caller's own, unsaved change
            await sp.GetRequiredService<IMessageBus>().SendAsync(new Remind(id, "outside"));
        });

        await Eventually.TrueAsync(() => Task.FromResult(host.Journal.Count("remind:outside") == 1));
        Assert.Equal(0, await host.DbAsync(db => db.Orders.CountAsync()));
    }
}

public sealed class RecordingTransport(int failures) : ITransport
{
    private int _failures = failures;

    public string Scheme => "test";

    public System.Collections.Concurrent.ConcurrentQueue<Envelope> Sent { get; } = new();

    public ValueTask SendAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        if (Interlocked.Decrement(ref _failures) >= 0) throw new IOException("Broker unavailable");
        Sent.Enqueue(envelope);
        return ValueTask.CompletedTask;
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
