using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

public abstract partial class DurableMessagingTests
{
    private static void RouteOrderPlacedToTheDefaultQueue(Configuration.MessengerOptions o) =>
        o.Routing.Route<OrderPlaced>(new Uri("local://default"));

    // F-03: an explicit local:// route used to stage one row for every handler — the first handler deleted it, the others were rolled back
    [Fact]
    public async Task An_explicit_local_route_delivers_to_every_handler()
    {
        var journal = new Journal();
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: true, Parallelism, journal,
            RouteOrderPlacedToTheDefaultQueue);
        var id = Guid.NewGuid();

        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(id)));

        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        Assert.Equal(["billing", "shipping"], await host.DbAsync(db => db.Processed.Select(p => p.Handler).OrderBy(h => h).ToListAsync()));
        Assert.Equal(1, journal.Count($"shipping:{id}"));
        Assert.Equal(1, journal.Count($"billing:{id}"));
    }

    // F-03: like the default route, an explicit local route stages one row per handler — each with its own retries and dead letter
    [Fact]
    public async Task An_explicit_local_route_stages_one_row_per_handler()
    {
        await using var host = await DurableTestHost.StartAsync(await NewDatabaseAsync(), runAgent: false, Parallelism,
            messenger: RouteOrderPlacedToTheDefaultQueue);

        await host.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(Guid.NewGuid())));

        var rows = await RowsAsync(host);
        Assert.Equal(2, rows.Count);
        Assert.All(rows, r => Assert.Equal("local://default", r.Destination.TrimEnd('/')));
        Assert.Equal(2, rows.Select(r => r.HandlerId).Distinct().Count());
        Assert.All(rows, r => Assert.NotNull(r.HandlerId));
    }

    // F-03: a row staged without a handler id for a message with several handlers (an older deployment) is split per handler, not lost
    [Fact]
    public async Task A_local_row_without_a_handler_id_runs_every_handler()
    {
        var database = await NewDatabaseAsync();
        var journal = new Journal();
        var id = Guid.NewGuid();
        await using (var writer = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism, journal))
        {
            await writer.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(id)));
            var keep = (await RowsAsync(writer)).OrderBy(r => r.Sequence).First().Id;
            await writer.DbAsync(db => db.Set<OutboxMessageRow>().Where(r => r.Id != keep).ExecuteDeleteAsync());
            await writer.DbAsync(db => db.Set<OutboxMessageRow>().ExecuteUpdateAsync(s => s.SetProperty(r => r.HandlerId, (string?)null)));
        }

        await using var host = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, journal);

        await Eventually.TrueAsync(async () => await host.DbAsync(db => db.Processed.CountAsync()) == 2);
        await Eventually.TrueAsync(async () => await OutboxCountAsync(host) == 0);
        Assert.Equal(1, journal.Count($"shipping:{id}"));
        Assert.Equal(1, journal.Count($"billing:{id}"));
        Assert.Empty(await DeadLettersAsync(host));
    }
}
