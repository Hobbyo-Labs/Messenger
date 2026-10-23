using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class OutOfStock : Scenario
{
    public override string Title => "Out of stock";

    public override string Description => "Alice wants 10 pieces. The reservation fails → the saga just cancels the order, nothing to compensate.";

    public override async Task RunAsync(ShopClient shop) =>
        await shop.ShowStateAsync(await shop.PlaceOrderAsync(SeedData.Alice, (SeedData.Catan, 10)));
}
