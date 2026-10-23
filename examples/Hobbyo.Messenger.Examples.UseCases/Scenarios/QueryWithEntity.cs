using Shop.Infrastructure.Output;
using Shop.Modules.Ordering.Application.Queries;

namespace Shop.Scenarios;

public sealed class QueryWithEntity : Scenario
{
    public override string Title => "Query with [Entity] — the order is loaded from the DB by the id in the message";

    public override string Description => "The order from the happy path, then an id that does not exist.";

    public override async Task RunAsync(ShopClient shop)
    {
        var detail = await shop.RequestAsync(null, bus => bus.InvokeAsync<OrderDetail>(new GetOrderDetail(shop.LastConfirmedOrder!.Value)));
        Narrator.Result($"order detail: {detail}");

        await shop.RequestAsync(null, bus => bus.InvokeAsync<OrderDetail>(new GetOrderDetail(Guid.Parse("22222222-2222-2222-2222-222222222222"))));
    }
}
