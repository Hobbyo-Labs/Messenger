using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class HappyPath : Scenario
{
    public override string Title => "Happy path";

    public override string Description => "Alice buys 2× Catan: reserve stock → payment → confirmation. The payment timeout gets cancelled.";

    public override async Task RunAsync(ShopClient shop) =>
        await shop.ShowStateAsync(await shop.PlaceOrderAsync(SeedData.Alice, (SeedData.Catan, 2)));
}
