using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Application.Sagas;

namespace Shop.Scenarios;

public sealed class GatewayOutage : Scenario
{
    public override string Title => "Gateway outage → retry → dead letter → saga timeout → compensation";

    public override string Description =>
        $"The gateway is down. ChargePayment is retried 3× and ends in the dead letter queue; after {OrderSaga.PaymentTimeout.TotalSeconds} s the scheduled PaymentTimedOut arrives.";

    public override async Task RunAsync(ShopClient shop)
    {
        shop.Gateway.IsDown = true;
        var orderId = await shop.PlaceOrderAsync(SeedData.Alice, (SeedData.Catan, 1));
        await shop.ShowStateAsync(orderId);

        // The tracker does not wait for scheduled messages — wait until the timeout is dispatched, then for its cascade.
        Narrator.Trace($"… waiting for the saga timeout ({OrderSaga.PaymentTimeout.TotalSeconds} s)");
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!shop.Tracker.Dispatched.Any(e => e.Message is PaymentTimedOut) && DateTime.UtcNow < deadline)
            await Task.Delay(50);
        await shop.Tracker.WaitForIdleAsync();
        await shop.ShowStateAsync(orderId);

        foreach (var dead in shop.DeadLetters.Items)
            Narrator.Problem($"dead letter: {dead.Envelope.Message.GetType().Name} after {dead.Envelope.Attempts} attempts — {dead.Exception.Message}");

        shop.Gateway.IsDown = false;
    }
}
