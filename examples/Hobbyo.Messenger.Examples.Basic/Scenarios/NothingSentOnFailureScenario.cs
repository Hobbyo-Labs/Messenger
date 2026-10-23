using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Ordering;

namespace CoffeeShop.Scenarios;

public sealed class NothingSentOnFailureScenario : Scenario
{
    public override string Title => "Nothing is sent when the handler fails";

    public override string Description =>
        "The handler calls PublishAsync(OrderCancelled) and then throws. Messages wait in the outbox until processing ends → discarded.";

    public override async Task RunAsync(ShopClient shop)
    {
        await shop.Tracker.TrackAsync(async () =>
        {
            try
            {
                await shop.AsAsync("Alice", false, bus => bus.InvokeAsync(new CancelOrder(shop.Receipt.OrderId)));
            }
            catch (InvalidOperationException ex)
            {
                Narrator.Problem(ex.Message);
            }
        });

        Narrator.Result($"messages sent: {shop.Tracker.Dispatched.Count} (the display knows nothing about the cancellation)");
    }
}
