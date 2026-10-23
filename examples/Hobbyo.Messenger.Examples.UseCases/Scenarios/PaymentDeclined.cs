using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class PaymentDeclined : Scenario
{
    public override string Title => "Payment declined → rollback instead of compensation";

    public override string Description => "Bob cannot afford it. The stock was already reserved in this transaction → the rollback releases it by itself.";

    public override async Task RunAsync(ShopClient shop)
    {
        await shop.ExpectRollbackAsync(() => shop.PlaceOrderAsync(SeedData.Bob, quantity: 1));
        Narrator.Contrast("async saga: the reservation is already committed, so the saga has to send ReleaseStock + CancelOrder — " +
                          "compensation code you write and test yourself. Here there is none.");
    }
}
