using System.Data.Common;
using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

/// <summary>Counts the <c>UPDATE</c> statements on the outbox table (claims and lock renewals).</summary>
public sealed class OutboxUpdateCounter : DbCommandInterceptor
{
    private int _updates;

    public int Updates => Volatile.Read(ref _updates);

    /// <summary>Runs once, right before the first claim <c>UPDATE</c> (the one that also counts interrupted attempts).</summary>
    public Func<Task>? BeforeFirstClaim { get; set; }

    public override async ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(DbCommand command, CommandEventData eventData,
        InterceptionResult<int> result, CancellationToken cancellationToken = default)
    {
        var sql = command.CommandText;
        if (sql.TrimStart().StartsWith("UPDATE", StringComparison.OrdinalIgnoreCase) && sql.Contains("messenger_outbox", StringComparison.Ordinal))
        {
            Interlocked.Increment(ref _updates);
            if (sql.Contains("Attempts", StringComparison.Ordinal) && Interlocked.Exchange(ref _beforeFirstClaimRan, 1) == 0 && BeforeFirstClaim is { } before)
                await before();
        }

        return result;
    }

    private int _beforeFirstClaimRan;
}

public abstract partial class DurableMessagingTests
{
    private static void AddSlowQueue(Configuration.MessengerOptions o)
    {
        AddResilienceHandlers(o);
        o.Local.Queue("slow", q => q.MaxParallelism = 1);
        o.Local.AssignQueue(h => h.MessageType == typeof(SlowStep) ? "slow" : null);
    }

    private static Task<int> LockedAsync(DurableTestHost host) => host.DbAsync(db => db.Set<OutboxMessageRow>().CountAsync(r => r.LockedBy != null));

    // T4-15: a slow serial queue no longer holds back other queues (no batch barrier)
    [Fact]
    public async Task A_slow_serial_queue_does_not_delay_other_queues()
    {
        var journal = new Journal();
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: true, Parallelism, journal, AddSlowQueue);

        await SendAllAsync(host, Enumerable.Range(0, 3).Select(_ => new SlowStep(Guid.NewGuid(), 1_500)));
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count("slow:") == 1));

        var started = DateTime.UtcNow;
        await SendAllAsync(host, [new Remind(Guid.NewGuid(), "fast")]);
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count("remind:fast") == 1));

        Assert.True(DateTime.UtcNow - started < TimeSpan.FromSeconds(1.2), "the fast queue waited for the slow one");
        Assert.True(journal.Count("slow:") < 3, "the slow queue should still be running");
    }

    // T4-15: a serial queue claims only what it can start soon — the rest stays free for other instances
    [Fact]
    public async Task A_serial_queue_claims_only_a_few_rows_ahead()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        await using (var writer = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism, journal, AddSlowQueue))
            await SendAllAsync(writer, Enumerable.Range(0, 12).Select(_ => new SlowStep(Guid.NewGuid(), 300)));

        await using var host = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal, AddSlowQueue);
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count("slow:") >= 1));

        Assert.InRange(await LockedAsync(host), 1, DurableMessagingAgent<DurableDb>.ClaimAheadFactor);
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0, TimeSpan.FromSeconds(30));
        Assert.Equal(12, await EffectsAsync(host));
    }

    // T4-15: one UPDATE per claim round (not one per row), and no extra renewal for a row that starts right after its claim
    [Fact]
    public async Task Claiming_a_backlog_takes_one_update_per_round()
    {
        var database = await NewDatabaseAsync();
        var broker = new RecordingTransport(failures: 0);
        const int count = 20;
        await using (var writer = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism,
                         messenger: o => o.Routing.Route<Remind>(new Uri("test://broker")), services: s => s.AddSingleton<Transports.ITransport>(new RecordingTransport(failures: 0))))
            await SendAllAsync(writer, Enumerable.Range(0, count).Select(i => new Remind(Guid.NewGuid(), $"r{i}")));

        var counter = new OutboxUpdateCounter();
        await using var host = await DurableTestHost.StartAsync(o => { database(o); o.AddInterceptors(counter); }, runAgent: true, Parallelism,
            messenger: o => o.Routing.Route<Remind>(new Uri("test://broker")),
            services: s => s.AddSingleton<Transports.ITransport>(broker));

        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        Assert.Equal(count, broker.Sent.Count);
        Assert.InRange(counter.Updates, 1, count / 2); // before: a claim UPDATE and a renewal per row (2 × count)
    }

    // T4-15: losing every candidate to another instance re-selects right away instead of waiting for the next poll
    [Fact]
    public async Task Losing_the_claim_race_takes_the_next_rows_in_the_same_round()
    {
        var database = await NewDatabaseAsync();
        var counter = new OutboxUpdateCounter();
        await using var host = await DurableTestHost.StartAsync(o => { database(o); o.AddInterceptors(counter); }, runAgent: false, Parallelism,
            durable: d => d.BatchSize = 2);
        await SendAllAsync(host, Enumerable.Range(0, 4).Select(i => new Remind(Guid.NewGuid(), $"r{i}")));
        var ids = await host.DbAsync(db => db.Set<OutboxMessageRow>().OrderBy(r => r.Sequence).Select(r => r.Id).ToListAsync());

        // "another instance" claims the first two right before this instance's claim UPDATE
        counter.BeforeFirstClaim = () => host.InScopeAsync(async sp =>
        {
            var lockedUntil = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds();
            var first = ids.Take(2).ToArray();
            await sp.GetRequiredService<DurableDb>().Set<OutboxMessageRow>().Where(r => first.Contains(r.Id))
                .ExecuteUpdateAsync(s => s.SetProperty(r => r.LockedBy, "another-instance").SetProperty(r => r.LockedUntil, lockedUntil));
        });

        var agent = ActivatorUtilities.CreateInstance<DurableMessagingAgent<DurableDb>>(host.Services);
        var claimed = await agent.ClaimAsync(CancellationToken.None);

        Assert.Equal(ids.Skip(2), claimed.Select(r => r.Id));
        Assert.All(claimed, r => Assert.Equal(host.Deliveries.InstanceId, r.LockedBy));
    }
}
