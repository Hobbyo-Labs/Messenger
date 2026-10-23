using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class OutOfStock : Scenario
{
    public override string Title => "Out of stock";

    public override string Description => "Alice wants 10 pieces. ReserveStock throws two levels deep → the order created a step earlier is rolled back.";

    public override async Task RunAsync(ShopClient shop)
    {
        await shop.ExpectRollbackAsync(() => shop.PlaceOrderAsync(SeedData.Alice, quantity: 10));
        Narrator.Contrast("async saga: the order is stored first and the saga cancels it after StockReservationFailed — " +
                          "the customer sees an order appear and then get cancelled.");
    }
}
