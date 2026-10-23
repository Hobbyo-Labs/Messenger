using System.Collections.Concurrent;
using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Hobbyo.Messenger.Transports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

[MessageIdentity("durable-tests.slow-step")]
public record SlowStep(Guid Id, int DelayMs);

/// <summary>On its first run, simulates another instance taking its row over in the middle of the handler.</summary>
[MessageIdentity("durable-tests.stolen-step")]
public record StolenStep(Guid Id);

[MessageIdentity("durable-tests.remote-step"), OrderedBy(nameof(Key))]
public record RemoteStep(string Key, int Number);

public static class ResilienceHandlers
{
    public static void Handle(SlowStep step, DurableDb db) => db.Effects.Add(new EffectRow { Id = Guid.NewGuid(), MessageId = step.Id });

    public static void Handle(StolenStep step, DurableDb db) => db.Effects.Add(new EffectRow { Id = Guid.NewGuid(), MessageId = step.Id });
}

/// <summary>
/// The slow part of a <see cref="SlowStep"/> run, outside the transaction: SQLite serializes writers, so a delay inside the handler's
/// transaction would keep the other instance from claiming anything meanwhile.
/// </summary>
public sealed class SlowStepMiddleware(Journal journal) : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var step = (SlowStep)context.Envelope.Message;
        journal.Entries.Enqueue($"slow:{step.Id}");
        journal.Entries.Enqueue($"attempts:{context.Envelope.Attempts}");
        await Task.Delay(step.DelayMs);
        return await next(context);
    }
}

/// <summary>
/// Outside the transaction (SQLite would block a second writer inside it): on the first run of a <see cref="StolenStep"/> hands its row to
/// "another instance", as if this instance had stalled past its lock.
/// </summary>
public sealed class StealRowMiddleware(Journal journal, IServiceScopeFactory scopes) : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        if (context.Envelope.Message is StolenStep step && journal.Attempts.AddOrUpdate(step.Id, 1, (_, n) => n + 1) == 1)
        {
            await using var scope = scopes.CreateAsyncScope();
            var rowId = context.Envelope.Id;
            var lockedUntil = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds();
            await scope.ServiceProvider.GetRequiredService<DurableDb>().Set<OutboxMessageRow>()
                .Where(r => r.Id == rowId)
                .ExecuteUpdateAsync(s => s.SetProperty(r => r.LockedBy, "another-instance").SetProperty(r => r.LockedUntil, lockedUntil));
            journal.Entries.Enqueue($"stolen:{step.Id}");
        }

        return await next(context);
    }
}

/// <summary>Fails the given number of sends of each listed step, records every attempt.</summary>
public sealed class FlakyTransport : ITransport
{
    public string Scheme => "flaky";

    public ConcurrentDictionary<int, int> Failures { get; } = new();

    public ConcurrentQueue<string> Log { get; } = new();

    public ValueTask SendAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        var step = (RemoteStep)envelope.Message;
        if (Failures.TryGetValue(step.Number, out var left) && left > 0)
        {
            Failures[step.Number] = left - 1;
            Log.Enqueue($"fail{step.Number}");
            throw new IOException("Broker unavailable");
        }

        Log.Enqueue($"ok{step.Number}");
        return ValueTask.CompletedTask;
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

public abstract partial class DurableMessagingTests
{
    // short enough to expire within a test, long enough that a GC pause or a busy CI machine does not expire a lock that is being renewed
    private static readonly TimeSpan ShortLock = TimeSpan.FromSeconds(1);

    private static void AddResilienceHandlers(Configuration.MessengerOptions o)
    {
        o.Discovery.AddHandler(typeof(ResilienceHandlers));
        o.Middleware.Use<StealRowMiddleware>().When(h => h.MessageType == typeof(StolenStep)).WithOrder(0);
        o.Middleware.Use<SlowStepMiddleware>().When(h => h.MessageType == typeof(SlowStep)).WithOrder(0);
    }

    private Task<DurableTestHost> StartResilienceHostAsync(Action<DbContextOptionsBuilder> database, Journal journal, bool runAgent = true) =>
        DurableTestHost.StartAsync(database, runAgent, parallelism: 1, journal, AddResilienceHandlers, durable: d => d.LockDuration = ShortLock);

    private static Task<int> EffectsAsync(DurableTestHost host, Guid? messageId = null) =>
        host.DbAsync(db => db.Effects.CountAsync(e => messageId == null || e.MessageId == messageId));

    private static async Task SendAllAsync(DurableTestHost host, IEnumerable<object> messages)
    {
        foreach (var message in messages)
            await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().SendAsync(message).AsTask());
    }

    // T4-01: a serial queue's backlog outlives the claim's lock; the other instance takes the rest over — no row may run on both
    [Fact]
    public async Task Two_instances_with_an_expiring_lock_run_each_row_of_a_backlog_once()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        const int count = 16;
        await using (var writer = await StartResilienceHostAsync(database, journal, runAgent: false))
            await SendAllAsync(writer, Enumerable.Range(0, count).Select(_ => new SlowStep(Guid.NewGuid(), 60)));

        await using var first = await StartResilienceHostAsync(database, journal);
        await using var second = await StartResilienceHostAsync(database, journal);

        await Eventually.TrueAsync(async () => await OutboxCountAsync(first) == 0, TimeSpan.FromSeconds(30));
        var effects = await first.DbAsync(db => db.Effects.ToListAsync());
        Assert.Equal(count, effects.Count);
        Assert.Equal(count, effects.Select(e => e.MessageId).Distinct().Count());
        Assert.Equal(count, journal.Count("slow:")); // no row started on an expired lock (not even a rolled-back duplicate)
    }

    // T4-01: a handler slower than LockDuration keeps its lock (heartbeat) instead of being taken over and run again
    [Fact]
    public async Task A_handler_slower_than_the_lock_duration_runs_once_on_two_instances()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        var steps = Enumerable.Range(0, 3).Select(_ => new SlowStep(Guid.NewGuid(), (int)ShortLock.TotalMilliseconds * 2)).ToArray();
        await using (var writer = await StartResilienceHostAsync(database, journal, runAgent: false))
            await SendAllAsync(writer, steps);

        await using var first = await StartResilienceHostAsync(database, journal);
        await using var second = await StartResilienceHostAsync(database, journal);

        await Eventually.TrueAsync(async () => await OutboxCountAsync(first) == 0, TimeSpan.FromSeconds(30));
        foreach (var step in steps)
            Assert.Equal(1, await EffectsAsync(first, step.Id));
        Assert.Equal(steps.Length, journal.Count("slow:"));
        // rows waiting behind the slow one are given back, not left to expire — no interrupted attempt is counted (rec 5)
        Assert.Equal(steps.Length, journal.Count("attempts:1"));
    }

    // T4-01: the row was taken over while the handler ran — its transaction must roll back, without a retry or a dead letter
    [Fact]
    public async Task A_row_taken_over_during_the_handler_rolls_the_handler_back()
    {
        var journal = new Journal();
        await using var host = await StartResilienceHostAsync(await NewDatabaseAsync(), journal);
        var step = new StolenStep(Guid.NewGuid());

        await SendAllAsync(host, [step]);

        await Eventually.TrueAsync(() => Task.FromResult(journal.Count("stolen:") == 1));
        await Eventually.TrueAsync(() => Task.FromResult(host.Tracker.Processed.Any(p => p.Outcome.Result == ReceiveResult.Abandoned)));
        Assert.Equal(0, await EffectsAsync(host, step.Id)); // rolled back: the new owner's run is the one that commits
        var row = await host.DbAsync(db => db.Set<OutboxMessageRow>().SingleAsync());
        Assert.Equal("another-instance", row.LockedBy);
        Assert.Equal(0, row.Attempts);
        Assert.Empty(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ListAsync()));

        // the "other instance" dies: its lock expires and the row is processed once
        await host.DbAsync(db => db.Set<OutboxMessageRow>().ExecuteUpdateAsync(s => s.SetProperty(r => r.LockedUntil, 1L)));
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        Assert.Equal(1, await EffectsAsync(host, step.Id));
        Assert.Empty(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ListAsync()));
    }

    // T4-02: a row postponed after a transport failure keeps holding its ordering key
    [Fact]
    public async Task A_transport_failure_holds_the_ordering_key()
    {
        var transport = new FlakyTransport();
        transport.Failures[1] = 1;
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), parallelism: Parallelism,
            messenger: o => o.Routing.Route<RemoteStep>(new Uri("flaky://broker")),
            services: s => s.AddSingleton<ITransport>(transport),
            durable: d => d.TransportErrorHandling.Default.DeadLetterImmediately().RetryWithCooldown(TimeSpan.FromMilliseconds(700)));

        await SendAllAsync(host, [new RemoteStep("k", 1)]);
        await Eventually.TrueAsync(() => Task.FromResult(transport.Log.Contains("fail1")));
        await SendAllAsync(host, [new RemoteStep("k", 2)]);

        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        Assert.Equal(["fail1", "ok1", "ok2"], transport.Log);
    }

    // T4-02: transport failures count attempts and end in a dead letter when the rules end
    [Fact]
    public async Task A_permanently_failing_transport_dead_letters_the_row_when_the_rules_end()
    {
        var transport = new FlakyTransport();
        transport.Failures[1] = int.MaxValue;
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), parallelism: Parallelism,
            messenger: o => o.Routing.Route<RemoteStep>(new Uri("flaky://broker")),
            services: s => s.AddSingleton<ITransport>(transport),
            durable: d => d.TransportErrorHandling.Default.DeadLetterImmediately().RetryWithCooldown(TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50)));

        await SendAllAsync(host, [new RemoteStep("k", 1)]);

        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        var deadLetter = Assert.Single(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ListAsync()));
        Assert.Equal(3, deadLetter.Attempts);
        Assert.Equal(typeof(IOException).FullName, deadLetter.ExceptionType);
        Assert.Equal(3, transport.Log.Count);
    }

    // T4-03: an older node claims rows of a newer deployment (new message type / new handler) — it waits instead of dead-lettering
    [Fact]
    public async Task An_older_node_postpones_rows_with_an_unknown_type_or_handler()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        Guid unknownType, unknownHandler, lastAttempt;
        await using (var writer = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism, journal))
        {
            await SendAllAsync(writer, [new Remind(Guid.NewGuid(), "a"), new Remind(Guid.NewGuid(), "b"), new Remind(Guid.NewGuid(), "c")]);
            var ids = await writer.DbAsync(db => db.Set<OutboxMessageRow>().OrderBy(r => r.Sequence).Select(r => r.Id).ToListAsync());
            (unknownType, unknownHandler, lastAttempt) = (ids[0], ids[1], ids[2]);
            await writer.DbAsync(db => db.Set<OutboxMessageRow>().Where(r => r.Id == unknownType || r.Id == lastAttempt)
                .ExecuteUpdateAsync(s => s.SetProperty(r => r.MessageType, "durable-tests.from-a-newer-deployment")));
            await writer.DbAsync(db => db.Set<OutboxMessageRow>().Where(r => r.Id == unknownHandler)
                .ExecuteUpdateAsync(s => s.SetProperty(r => r.HandlerId, "Newer.Deployment.Handler")));
            // the default rules wait 5 s, 30 s, 2 min, 10 min — the fifth attempt is the last one
            await writer.DbAsync(db => db.Set<OutboxMessageRow>().Where(r => r.Id == lastAttempt)
                .ExecuteUpdateAsync(s => s.SetProperty(r => r.Attempts, 4)));
        }

        await using var host = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal);

        await Eventually.TrueAsync(async () => await host.DbAsync(db => db.Set<OutboxMessageRow>().CountAsync(r => r.Attempts == 1)) == 2);
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 2);
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var rows = await host.DbAsync(db => db.Set<OutboxMessageRow>().ToListAsync());
        Assert.Equal([unknownType, unknownHandler], rows.OrderBy(r => r.Sequence).Select(r => r.Id));
        Assert.All(rows, r =>
        {
            Assert.Null(r.LockedBy);
            Assert.InRange(r.DueAt - now, 3_000, 5_000);
        });

        var deadLetter = Assert.Single(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ListAsync()));
        Assert.Equal(lastAttempt, deadLetter.MessageId);
        Assert.Equal(5, deadLetter.Attempts);
        Assert.Empty(journal.Entries);
    }

    // T4-05: a node that only writes rows keeps no per-row bookkeeping; a delivering node forgets rows processed elsewhere
    [Fact]
    public async Task Announcement_bookkeeping_does_not_grow()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        await using var writer = await StartResilienceHostAsync(database, journal, runAgent: false);
        await using var worker = await StartResilienceHostAsync(database, journal);

        await SendAllAsync(writer, Enumerable.Range(0, 10).Select(_ => new SlowStep(Guid.NewGuid(), 0)));
        await worker.TrackAsync(bus => bus.SendAsync(new SlowStep(Guid.NewGuid(), 0)).AsTask());

        await Eventually.TrueAsync(async () => await OutboxCountAsync(worker) == 0);
        Assert.Equal(0, writer.Deliveries.AnnouncedCount);
        Assert.Equal(0, worker.Deliveries.AnnouncedCount);
        var dispatched = worker.Tracker.Dispatched.ToArray();
        Assert.Equal(dispatched.Length, dispatched.Select(e => e.Id).Distinct().Count()); // each row announced once

        // a row announced by a delivering node but processed (or rolled back) elsewhere is forgotten once it is gone
        worker.Deliveries.MarkAnnounced(Guid.NewGuid());
        Assert.Equal(1, worker.Deliveries.AnnouncedCount);
        await Eventually.TrueAsync(() => Task.FromResult(worker.Deliveries.AnnouncedCount == 0), TimeSpan.FromSeconds(5));
    }
}
