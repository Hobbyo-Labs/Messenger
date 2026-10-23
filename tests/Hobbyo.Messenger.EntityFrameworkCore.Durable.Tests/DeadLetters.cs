using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

public abstract partial class DurableMessagingTests
{
    private static Task<IReadOnlyList<DeadLetterRow>> DeadLettersAsync(DurableTestHost host, DeadLetterFilter? filter = null) =>
        host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ListAsync(filter ?? new DeadLetterFilter()));

    /// <summary>Writes reminders without an agent, then makes them look claimed by an instance that died (lock expired).</summary>
    private async Task<(Action<DbContextOptionsBuilder> Database, Journal Journal, Guid[] Ids)> CrashedRowsAsync(params int[] attempts)
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        await using var writer = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism, journal);
        await SendAllAsync(writer, attempts.Select((_, i) => new Remind(Guid.NewGuid(), $"crashed{i}")));
        var ids = await writer.DbAsync(db => db.Set<OutboxMessageRow>().OrderBy(r => r.Sequence).Select(r => r.Id).ToListAsync());
        for (var i = 0; i < ids.Count; i++)
        {
            var (id, attempt) = (ids[i], attempts[i]);
            await writer.DbAsync(db => db.Set<OutboxMessageRow>().Where(r => r.Id == id).ExecuteUpdateAsync(s => s
                .SetProperty(r => r.LockedBy, "crashed-instance").SetProperty(r => r.LockedUntil, 1L).SetProperty(r => r.Attempts, attempt)));
        }

        return (database, journal, ids.ToArray());
    }

    // rec 5: a row whose runs keep killing the process (lock expires every time) ends as a dead letter instead of crash-looping
    [Fact]
    public async Task A_row_that_keeps_crashing_the_process_is_dead_lettered()
    {
        var (database, journal, ids) = await CrashedRowsAsync(3, 0);

        await using var host = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal);

        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        var deadLetter = Assert.Single(await DeadLettersAsync(host));
        Assert.Equal(ids[0], deadLetter.MessageId);
        Assert.Equal(typeof(DeliveryInterruptedException).FullName, deadLetter.ExceptionType);
        Assert.Equal(4, deadLetter.Attempts); // three crashes before, the fourth found by this claim
        Assert.Equal(["remind:crashed1"], journal.Entries); // the first interruption is retried; the poison row never ran again
    }

    // rec 5: stopping the agent gives unfinished rows back, so a graceful restart is not counted as a crash
    [Fact]
    public async Task Stopping_the_agent_releases_the_rows_it_has_not_finished()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        await using (var writer = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism, journal, AddSlowQueue))
            await SendAllAsync(writer, Enumerable.Range(0, 4).Select(_ => new SlowStep(Guid.NewGuid(), 2_000)));

        var host = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal, AddSlowQueue);
        await Eventually.TrueAsync(() => Task.FromResult(journal.Count("slow:") == 1));
        Assert.True(await LockedAsync(host) > 1);
        await host.DisposeAsync();

        await using var reader = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism, journal, AddSlowQueue);
        var rows = await reader.DbAsync(db => db.Set<OutboxMessageRow>().ToListAsync());
        Assert.Equal(4, rows.Count); // the running one rolled back, the others never started
        Assert.All(rows, r =>
        {
            Assert.Null(r.LockedBy);
            Assert.Null(r.LockedUntil);
            Assert.Equal(0, r.Attempts);
        });
    }

    // rec 2: filters, counts, bulk replay and purge
    [Fact]
    public async Task Dead_letters_can_be_filtered_counted_replayed_and_purged_in_bulk()
    {
        await using var host = await StartAsync();
        var poisons = Enumerable.Range(0, 3).Select(_ => new Poison(Guid.NewGuid())).ToArray();
        foreach (var poison in poisons)
            await host.TrackAsync(bus => bus.SendAsync(poison).AsTask());
        await SeedDeadLetterAsync(host, "durable-tests.other", DateTimeOffset.UtcNow.AddDays(-2));

        var store = (Func<IServiceProvider, IDeadLetterStore>)(sp => sp.GetRequiredService<IDeadLetterStore>());
        var poisonFilter = new DeadLetterFilter { MessageType = "durable-tests.poison" };
        Assert.Equal(4, await host.InScopeAsync(sp => store(sp).CountAsync()));
        Assert.Equal(3, await host.InScopeAsync(sp => store(sp).CountAsync(poisonFilter)));
        Assert.Equal(1, await host.InScopeAsync(sp => store(sp).CountAsync(new DeadLetterFilter { FailedBefore = DateTimeOffset.UtcNow.AddDays(-1) })));
        var page = await host.InScopeAsync(sp => store(sp).ListAsync(poisonFilter, skip: 1, take: 1));
        var listed = Assert.Single(page);
        Assert.Equal(listed.Id, (await host.InScopeAsync(sp => store(sp).GetAsync(listed.Id)))!.Id);

        host.Journal.PoisonHealed = true;
        Assert.Equal(3, (await host.InScopeAsync(sp => store(sp).ReplayAsync(poisonFilter))).Replayed);
        await Eventually.TrueAsync(() => Task.FromResult(poisons.All(p => host.Journal.Count($"poison:{p.Id}") == 1)));

        Assert.Equal(1, await host.InScopeAsync(sp => store(sp).PurgeAsync(DeadLetterFilter.All)));
        Assert.Empty(await DeadLettersAsync(host));
    }

    // rec 2: the agent deletes dead letters older than the retention
    [Fact]
    public async Task Dead_letters_older_than_the_retention_are_deleted()
    {
        var database = await NewDatabaseAsync();
        await using (var writer = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism))
        {
            await SeedDeadLetterAsync(writer, "durable-tests.old", DateTimeOffset.UtcNow.AddDays(-8));
            await SeedDeadLetterAsync(writer, "durable-tests.recent", DateTimeOffset.UtcNow.AddDays(-1));
        }

        await using var host = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism,
            durable: d => d.DeadLetterRetention = TimeSpan.FromDays(7));

        await Eventually.TrueAsync(async () => (await DeadLettersAsync(host)).Count == 1);
        Assert.Equal("durable-tests.recent", Assert.Single(await DeadLettersAsync(host)).MessageType);
    }

    private static Task SeedDeadLetterAsync(DurableTestHost host, string messageType, DateTimeOffset failedAt) =>
        host.DbAsync(async db =>
        {
            db.Set<DeadLetterRow>().Add(new DeadLetterRow
            {
                Id = Guid.NewGuid(),
                MessageId = Guid.NewGuid(),
                MessageType = messageType,
                Destination = "local://default",
                Headers = """{"app-header":"kept"}""",
                ExceptionType = "Test",
                ExceptionMessage = "seeded",
                FailedAt = failedAt.ToUnixTimeMilliseconds(),
            });
            return await db.SaveChangesAsync();
        });

    // T4-08: every replay carries a fresh replay id (NATS publishes it as {id}-r{replay id}, outside the duplicate window of the original)
    [Fact]
    public async Task Each_replay_of_a_dead_letter_gets_a_fresh_replay_id()
    {
        await using var host = await StartAsync(runAgent: false);
        await SeedDeadLetterAsync(host, "durable-tests.remind", DateTimeOffset.UtcNow);
        var deadLetter = Assert.Single(await DeadLettersAsync(host));

        async Task<string> ReplayOnceAsync()
        {
            Assert.True(await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ReplayAsync(deadLetter.Id)));
            var row = await host.DbAsync(db => db.Set<OutboxMessageRow>().AsNoTracking().SingleAsync());
            Assert.Equal(deadLetter.MessageId, row.Id); // the envelope id stays (inbox)
            var headers = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(row.Headers)!;
            Assert.Equal("kept", headers["app-header"]);
            await host.DbAsync(async db =>
            {
                // back to the dead letters, as if it failed again
                db.Set<DeadLetterRow>().Add(new DeadLetterRow
                {
                    Id = deadLetter.Id, MessageId = row.Id, MessageType = row.MessageType, Destination = row.Destination,
                    Headers = deadLetter.Headers, ExceptionType = "Test", ExceptionMessage = "again", FailedAt = deadLetter.FailedAt,
                });
                await db.Set<OutboxMessageRow>().ExecuteDeleteAsync();
                return await db.SaveChangesAsync();
            });
            return headers[Delivery.MessengerHeaders.ReplayId];
        }

        var first = await ReplayOnceAsync();
        var second = await ReplayOnceAsync();
        Assert.False(string.IsNullOrEmpty(first));
        Assert.NotEqual(first, second);
    }

    // F-11: an empty filter (e.g. built from input that failed to parse) no longer purges or replays everything — DeadLetterFilter.All does
    [Fact]
    public async Task Bulk_purge_and_replay_require_a_criterion_or_the_explicit_all_filter()
    {
        await using var host = await StartAsync(runAgent: false);
        await SeedDeadLetterAsync(host, "durable-tests.remind", DateTimeOffset.UtcNow);
        await SeedDeadLetterAsync(host, "durable-tests.remind", DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<ArgumentException>(() => host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().PurgeAsync(new DeadLetterFilter())));
        await Assert.ThrowsAsync<ArgumentException>(() => host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ReplayAsync(new DeadLetterFilter { CorrelationId = null })));
        Assert.Equal(2, (await DeadLettersAsync(host)).Count);

        Assert.Equal(2, await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().PurgeAsync(DeadLetterFilter.All)));
        Assert.Empty(await DeadLettersAsync(host));
    }

    // F-11: a dead letter that cannot be replayed (its message id is still in the outbox) is reported; the bulk replay goes on with the rest
    [Fact]
    public async Task A_bulk_replay_reports_a_failing_dead_letter_and_replays_the_rest()
    {
        await using var host = await StartAsync(runAgent: false);
        var now = DateTimeOffset.UtcNow;
        await SeedDeadLetterAsync(host, "durable-tests.remind", now.AddMinutes(-3));
        await SeedDeadLetterAsync(host, "durable-tests.remind", now.AddMinutes(-2));
        await SeedDeadLetterAsync(host, "durable-tests.remind", now.AddMinutes(-1));
        var deadLetters = (await DeadLettersAsync(host)).OrderBy(d => d.FailedAt).ToArray();
        var blocked = deadLetters[1];
        await host.DbAsync(async db =>
        {
            db.Set<OutboxMessageRow>().Add(new OutboxMessageRow
            {
                Id = blocked.MessageId, MessageType = "durable-tests.remind", Destination = "local://default", DueAt = long.MaxValue,
            });
            return await db.SaveChangesAsync();
        });

        var result = await host.InScopeAsync(sp => sp.GetRequiredService<IDeadLetterStore>().ReplayAsync(new DeadLetterFilter { MessageType = "durable-tests.remind" }));

        Assert.Equal(2, result.Replayed);
        Assert.Equal(blocked.Id, Assert.Single(result.Failed).DeadLetterId);
        Assert.Equal([blocked.Id], (await DeadLettersAsync(host)).Select(d => d.Id));
        Assert.Equal(3, await OutboxCountAsync(host));
    }

    // F-09 (R2 request): header-derived columns of a dead letter (e.g. a foreign producer's oversized content type) are cut to the column
    // sizes instead of failing the dead-letter insert (Postgres enforces the lengths)
    [Fact]
    public async Task A_dead_letter_with_oversized_metadata_is_stored()
    {
        await using var host = await StartAsync(runAgent: false);
        var envelope = new Envelope(new Serialization.UnreadableMessage(new string('c', 150), [1, 2, 3]))
        {
            MessageType = new string('t', 300),
            Mode = DeliveryMode.Send,
            CorrelationId = Guid.NewGuid(),
            OrderingKey = new string('k', 600),
        };

        await host.Services.GetRequiredService<ErrorHandling.IDeadLetterQueue>()
            .AddAsync(new ErrorHandling.DeadLetter(envelope, new string('h', 1100), new InvalidOperationException("unreadable"), DateTimeOffset.UtcNow));

        var deadLetter = Assert.Single(await DeadLettersAsync(host));
        Assert.Equal(DeadLetterRow.MessageTypeLength, deadLetter.MessageType.Length);
        Assert.Equal(DeadLetterRow.HandlerIdLength, deadLetter.HandlerId!.Length);
        Assert.Equal(DeadLetterRow.OrderingKeyLength, deadLetter.OrderingKey!.Length);
        Assert.True(deadLetter.ContentType.Length <= DeadLetterRow.ContentTypeLength);
    }
}
