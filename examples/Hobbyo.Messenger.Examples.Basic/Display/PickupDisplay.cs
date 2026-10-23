using CoffeeShop.Barista;
using CoffeeShop.Infrastructure.Messaging;
using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;

namespace CoffeeShop.Display;

/// <summary>The screen above the pickup counter.</summary>
[Handler]
public static class PickupDisplay
{
    /// <summary>
    /// <c>[FromMetadata]</c> binds a header straight into a parameter. The branch header was set once, at the entry point,
    /// and travelled PlaceOrder → OrderPlaced → BrewCoffee → CoffeeReady thanks to <c>PropagateHeaders</c>.
    /// Nullable = optional (orders without a branch still work).
    /// </summary>
    public static void Handle(CoffeeReady e, [FromMetadata(ShopMetadata.BranchHeader)] string? branch) =>
        Narrator.Say($"Display{(branch is null ? "" : $" @ {branch}")}: {e.Customer}, your {e.Drink} is waiting at the counter!");

    public static void Handle(OrderCancelled e) => Narrator.Say($"Display: order {OrderDesk.Short(e.OrderId)} cancelled");

    public static void Handle(RemindPickup e) => Narrator.Say($"⏰ {DateTime.Now:HH:mm:ss.fff} reminder: {e.Text}");
}
