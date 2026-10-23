using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class PaymentDeclined : Scenario
{
    public override string Title => "Payment declined → compensation";

    public override string Description => "Bob cannot afford it. The stock is already reserved → the saga sends ReleaseStock + CancelOrder.";

    public override async Task RunAsync(ShopClient shop) =>
        await shop.ShowStateAsync(await shop.PlaceOrderAsync(SeedData.Bob, (SeedData.Catan, 1)));
}
