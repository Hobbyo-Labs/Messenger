using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Ordering;

namespace CoffeeShop.Scenarios;

public sealed class SchedulingScenario : Scenario
{
    public override string Title => "Keyed scheduling: upsert and cancel";

    public override string Description =>
        "The same key reschedules (replaces) the earlier message, CancelScheduledAsync cancels it. Outside a handler it is sent right away.";

    public override async Task RunAsync(ShopClient shop)
    {
        var orderId = shop.Receipt.OrderId;
        var now = DateTimeOffset.UtcNow;
        Narrator.Trace($"{DateTime.Now:HH:mm:ss.fff} scheduling");

        await shop.AsAsync("system", true, async bus =>
        {
            await bus.ScheduleAsync(new RemindPickup(orderId, "first version (must not arrive)"), now.AddMilliseconds(400), key: "pickup:alice");
            await bus.ScheduleAsync(new RemindPickup(orderId, "Alice, your coffee is waiting! (rescheduled to +700 ms)"), now.AddMilliseconds(700), key: "pickup:alice");
            await bus.ScheduleAsync(new RemindPickup(orderId, "cancelled reminder (must not arrive)"), now.AddMilliseconds(500), key: "pickup:bob");
            await bus.CancelScheduledAsync("pickup:bob");
        });

        // the tracker doesn't wait for messages scheduled into the future — wait for them in real time
        await Task.Delay(1000);
        await shop.Tracker.WaitForIdleAsync();
        Narrator.Result("only one reminder arrived");
    }
}
