using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class GatewayOutage : Scenario
{
    public override string Title => "Gateway outage → the caller gets the error right away";

    public override string Description => "The gateway is down. ChargePayment fails, the whole order is rolled back and the caller sees why.";

    public override async Task RunAsync(ShopClient shop)
    {
        shop.Gateway.IsDown = true;
        try
        {
            await shop.ExpectRollbackAsync(() => shop.PlaceOrderAsync(SeedData.Alice, quantity: 1));
        }
        finally
        {
            shop.Gateway.IsDown = false;
        }

        Narrator.Contrast("async saga: ChargePayment is retried 3×, ends in the dead letter queue, and only the saga's timeout " +
                          "(2 s later) cancels the order and releases the stock. Resilient, but slow to tell the customer.");
    }
}
