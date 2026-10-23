using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Hobbyo.Messenger.ErrorHandling;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

/// <summary>A database outage for the outbox table: while <see cref="On"/>, every write to it fails.</summary>
public sealed class OutboxOutage : DbCommandInterceptor
{
    private int _failures;

    public volatile bool On;

    public int Failures => Volatile.Read(ref _failures);

    public override ValueTask<InterceptionResult<int>> NonQueryExecutingAsync(DbCommand command, CommandEventData eventData,
        InterceptionResult<int> result, CancellationToken cancellationToken = default)
    {
        if (On && command.CommandText.Contains("messenger_outbox", StringComparison.Ordinal))
        {
            Interlocked.Increment(ref _failures);
            throw new InvalidOperationException("The database is down");
        }

        return base.NonQueryExecutingAsync(command, eventData, result, cancellationToken);
    }
}

/// <summary>
/// The first attempt of a failing <see cref="Flaky"/> starts an outage that lasts until the attempt has failed and its failure path
/// (postpone, then the agent's own failure handling) hit the database — the outage the agent's lane workers must survive.
/// </summary>
public sealed class OutageOnFirstAttemptMiddleware(OutboxOutage outage) : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        if (context.Envelope.Message is Flaky { FailTimes: > 0 } && context.Envelope.Attempts == 1)
        {
            outage.On = true;
            _ = Task.Run(async () =>
            {
                await Eventually.TrueAsync(() => Task.FromResult(outage.Failures >= 2));
                outage.On = false;
            });
        }

        return await next(context);
    }
}

public abstract partial class DurableMessagingTests
{
    // F-01: a database error in the agent's failure path (postpone after a failed handler) used to end the lane's only worker for good:
    // the serial queue stopped on this instance until a restart
    [Fact]
    public async Task A_database_outage_in_the_failure_path_does_not_stop_the_queue()
    {
        var database = await NewDatabaseAsync();
        var outage = new OutboxOutage();
        var journal = new Journal();
        await using var host = await DurableTestHost.StartAsync(o => { database(o); o.AddInterceptors(outage); }, runAgent: true, parallelism: 1, journal,
            messenger: o => o.Middleware.Use<OutageOnFirstAttemptMiddleware>().When(h => h.MessageType == typeof(Flaky)).WithOrder(0),
            services: s => s.AddSingleton(outage),
            durable: d => d.LockDuration = TimeSpan.FromSeconds(2));
        var failing = new Flaky(Guid.NewGuid(), FailTimes: 2);

        await SendAllAsync(host, [failing]);
        await Eventually.TrueAsync(() => Task.FromResult(outage.Failures >= 2 && !outage.On));

        var next = new Flaky(Guid.NewGuid(), FailTimes: 0);
        await SendAllAsync(host, [next]);
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count($"flaky:{next.Id}") == 1));

        // the row whose failure could not be written is left to its lock's expiry, then runs again
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count($"flaky:{failing.Id}") == 1));
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
    }

    // F-10: while a lane is full, a claim reads the lanes with room by destination; the whole due backlog is read at most once per polling interval
    [Fact]
    public async Task A_full_lane_does_not_make_every_claim_read_its_backlog()
    {
        var journal = new Journal();
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: true, Parallelism, journal, AddSlowQueue,
            durable: d => d.PollingInterval = TimeSpan.FromSeconds(1));
        var agent = host.Services.GetRequiredService<DurableMessagingAgent<DurableDb>>();

        await SendAllAsync(host, Enumerable.Range(0, 12).Select(_ => new SlowStep(Guid.NewGuid(), 400)));
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count("slow:") >= 1));
        await SendAllAsync(host, [new Remind(Guid.NewGuid(), "first")]); // the default queue's lane is found by a backlog scan
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count("remind:first") == 1));

        var started = DateTime.UtcNow;
        var scansBefore = agent.BacklogScans;
        for (var i = 0; i < 20; i++)
        {
            await SendAllAsync(host, [new Remind(Guid.NewGuid(), $"r{i}")]); // every commit wakes the agent up
            await Eventually.TrueAsync(() => Task.FromResult(journal.Count($"remind:r{i}") == 1));
        }

        var elapsed = DateTime.UtcNow - started;
        Assert.True(journal.Count("slow:") < 12, "the slow queue should still be busy (its lane full)");
        Assert.InRange(agent.BacklogScans - scansBefore, 0, (int)elapsed.TotalSeconds + 2);
    }

    // F-04: a lane that gave rows back takes no new ones while one of its rows runs — but once nothing runs it takes rows again (it used
    // to be a latch, cleared only by a finishing row: given back right after the last row finished, the lane stopped claiming for good)
    [Fact]
    public void A_lane_that_gave_rows_back_takes_rows_again_once_nothing_runs()
    {
        var lane = new DurableLane("test", parallelism: 1, capacity: 4, (_, _) => Task.CompletedTask, () => { }, NullLogger.Instance,
            CancellationToken.None); // not started: no worker takes the rows
        lane.Enqueue(new OutboxMessageRow { Id = Guid.NewGuid(), Destination = "local://test" }, claimedAt: 0);
        lane.Enqueue(new OutboxMessageRow { Id = Guid.NewGuid(), Destination = "local://test" }, claimedAt: 0);
        Assert.Equal(2, lane.Room);

        Assert.Equal(2, lane.TakeStale(claimedBefore: 1).Length);

        Assert.Equal(4, lane.Room);
    }

    // F-04: while a row runs, a lane that gave rows back is congested; the finished row opens it again
    [Fact]
    public async Task A_lane_that_gave_rows_back_is_congested_while_its_row_runs()
    {
        var running = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        using var stopping = new CancellationTokenSource();
        var lane = new DurableLane("test", parallelism: 1, capacity: 4, async (_, _) =>
        {
            running.TrySetResult();
            await release.Task;
        }, () => { }, NullLogger.Instance, stopping.Token).Start();

        lane.Enqueue(new OutboxMessageRow { Id = Guid.NewGuid(), Destination = "local://test" }, claimedAt: 0);
        await running.Task;
        lane.Enqueue(new OutboxMessageRow { Id = Guid.NewGuid(), Destination = "local://test" }, claimedAt: 0);
        Assert.Single(lane.TakeStale(claimedBefore: 1));
        Assert.Equal(0, lane.Room);

        release.SetResult();
        await Eventually.TrueAsync(() => Task.FromResult(lane.Room == 4));
        lane.Complete();
        await lane.Completion;
    }

    // F-01: a worker survives a row whose processing (failure handling included) throws, and goes on with the next row
    [Fact]
    public async Task A_lane_worker_survives_a_failing_row()
    {
        var processed = new List<Guid>();
        var failing = Guid.NewGuid();
        var next = Guid.NewGuid();
        var lane = new DurableLane("test", parallelism: 1, capacity: 4, (row, _) =>
        {
            if (row.Id == failing) throw new InvalidOperationException("The database is down");
            lock (processed) processed.Add(row.Id);
            return Task.CompletedTask;
        }, () => { }, NullLogger.Instance, CancellationToken.None).Start();

        lane.Enqueue(new OutboxMessageRow { Id = failing, Destination = "local://test" }, claimedAt: 0);
        lane.Enqueue(new OutboxMessageRow { Id = next, Destination = "local://test" }, claimedAt: 0);

        await Eventually.TrueAsync(() => Task.FromResult(lane.Room == 4));
        Assert.Equal([next], processed);
        lane.Complete();
        await lane.Completion;
    }

    // F-15: the announcement sweep checks one bounded chunk per agent round instead of every mark at once
    [Fact]
    public async Task The_announcement_sweep_checks_one_chunk_per_round()
    {
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: false, Parallelism);
        var options = new DurableMessagingOptions { RunAgent = true, LockDuration = TimeSpan.FromMilliseconds(50) };
        var deliveries = new DurableDeliveries(options, TimeProvider.System);
        var agent = ActivatorUtilities.CreateInstance<DurableMessagingAgent<DurableDb>>(host.Services, options, deliveries);
        const int marks = 1_200;
        for (var i = 0; i < marks; i++) deliveries.MarkAnnounced(Guid.NewGuid());
        await Task.Delay(100);

        Assert.Equal(DurableMessagingAgent<DurableDb>.SweepChunk, await agent.SweepAnnouncedIfDueAsync(CancellationToken.None));
        Assert.Equal(marks - DurableMessagingAgent<DurableDb>.SweepChunk, deliveries.AnnouncedCount);
        Assert.Equal(DurableMessagingAgent<DurableDb>.SweepChunk, await agent.SweepAnnouncedIfDueAsync(CancellationToken.None));
        Assert.Equal(marks - 2 * DurableMessagingAgent<DurableDb>.SweepChunk, await agent.SweepAnnouncedIfDueAsync(CancellationToken.None));
        Assert.Equal(0, deliveries.AnnouncedCount);
        Assert.Equal(0, await agent.SweepAnnouncedIfDueAsync(CancellationToken.None)); // the next sweep is not due yet
    }

    // F-20: an interrupted attempt (the instance crashed) is decided by its own library rule — a catch-all rule of the app does not dead-letter it
    [Fact]
    public async Task A_catch_all_rule_does_not_dead_letter_an_interrupted_row()
    {
        var (database, journal, ids) = await CrashedRowsAsync(1);

        await using var host = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal,
            o => o.ErrorHandling.On<Exception>().DeadLetterImmediately());

        await Eventually.TrueAsync(async () => await host.DbAsync(db => db.Set<OutboxMessageRow>().CountAsync(r => r.Attempts == 2 && r.LockedBy == null)) == 1);
        var row = await host.DbAsync(db => db.Set<OutboxMessageRow>().SingleAsync());
        Assert.Equal(ids[0], row.Id);
        Assert.InRange(row.DueAt - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 3_000, 5_000); // the second interruption waits 5 s
        Assert.Empty(await DeadLettersAsync(host));
    }

    // F-20: a handler only a newer deployment has is waited for through a slow rollout (~2 h), not ~12 minutes
    [Fact]
    public async Task A_missing_handler_is_waited_for_through_a_slow_rollout()
    {
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: false, Parallelism);
        var rule = host.Services.GetRequiredService<Configuration.MessengerOptions>().ErrorHandling
            .RuleFor(new HandlerUnavailableException("newer:handler", typeof(Remind)));

        var waited = Enumerable.Range(1, 100).Select(rule.DecisionFor).TakeWhile(d => d is ErrorDecision.RetryAfterDecision)
            .Sum(d => ((ErrorDecision.RetryAfterDecision)d).Delay.TotalMinutes);
        Assert.InRange(waited, 120, 180);
        Assert.IsType<ErrorDecision.DeadLetterDecision>(rule.DecisionFor(100));
    }
}
