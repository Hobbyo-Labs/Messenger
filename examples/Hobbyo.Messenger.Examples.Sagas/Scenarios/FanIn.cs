using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class FanIn : Scenario
{
    public override string Title => "Fan-out / fan-in: three products";

    public override string Description =>
        "Alice buys Catan, 2× Carcassonne and Dixit. The saga sends three ReserveStock commands and charges the payment only after all three answered.";

    public override async Task RunAsync(ShopClient shop) =>
        await shop.ShowStateAsync(await shop.PlaceOrderAsync(SeedData.Alice, (SeedData.Catan, 1), (SeedData.Carcassonne, 2), (SeedData.Dixit, 1)));
}

public sealed class FanInPartialFailure : Scenario
{
    public override string Title => "Fan-in with a partial failure → release what was reserved";

    public override string Description =>
        "Alice wants 3× Dixit (1 left) besides Catan and Carcassonne. Two reservations succeed, one fails → the saga releases the two and cancels.";

    public override async Task RunAsync(ShopClient shop) =>
        await shop.ShowStateAsync(await shop.PlaceOrderAsync(SeedData.Alice, (SeedData.Catan, 1), (SeedData.Carcassonne, 1), (SeedData.Dixit, 3)));
}
