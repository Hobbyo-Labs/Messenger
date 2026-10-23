using CoffeeShop.Infrastructure.Messaging;
using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;

namespace CoffeeShop.Scenarios;

public sealed class MetadataScenario : Scenario
{
    public override string Title => "Metadata: custom propagator, [FromMetadata], header propagation, correlation";

    public override string Description =>
        "Bob orders at the 'prague-1' branch (header set once at the entry point). The branch header flows through the whole cascade, " +
        "CurrentUserPropagator restores Bob as CurrentUser in every async handler, the display reads the branch via [FromMetadata].";

    public override async Task RunAsync(ShopClient shop)
    {
        // metadata for an inline call: InvokeAsync overload with DeliveryOptions
        var options = new DeliveryOptions().WithMetadata(ShopMetadata.Branch, "prague-1");
        await shop.Tracker.TrackAsync(() =>
            shop.AsAsync("Bob", false, bus => bus.InvokeAsync<OrderReceipt>(new PlaceOrder(Guid.Empty, "Bob", "Flat white"), options)));

        // Every hop is a new envelope: same CorrelationId (the whole flow), CausationId = the envelope that caused it.
        var root = shop.Tracker.Dispatched.First().CorrelationId; // the root InvokeAsync envelope starts the correlation
        Narrator.Result($"envelopes of the flow (id ← caused by, correlation); {Short(root)} = the root PlaceOrder invoke:");
        foreach (var envelope in shop.Tracker.Dispatched)
        {
            envelope.TryGetMetadata(ShopMetadata.Branch, out var branch);
            envelope.TryGetMetadata(ShopMetadata.UserName, out var user);
            envelope.TryGetMetadata(ShopMetadata.UserIsStaff, out var staff);
            Narrator.Trace($"  {envelope.Message.GetType().Name,-12} {Short(envelope.Id)} ← {Short(envelope.CausationId)}  " +
                           $"corr {Short(envelope.CorrelationId)}  branch={branch} user={user} staff={staff}");
        }
    }

    private static string Short(Guid? id) => id?.ToString()[^6..] ?? "(root)";
}
