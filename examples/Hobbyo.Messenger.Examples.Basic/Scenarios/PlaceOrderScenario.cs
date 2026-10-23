using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;
using Hobbyo.Messenger.Handlers;
using Microsoft.Extensions.DependencyInjection;

namespace CoffeeShop.Scenarios;

public sealed class PlaceOrderScenario : Scenario
{
    public override string Title => "InvokeAsync with a result + [Generated] id + cascading fan-out";

    public override string Description =>
        "A synchronous call returns a receipt. The order id is [Generated] — a spoofed id from the client is overwritten. " +
        "OrderPlaced returned from the handler is published after success; two subscribers get it, the Barista sends another command.";

    public override async Task RunAsync(ShopClient shop)
    {
        var spoofed = Guid.Parse("66666666-6666-6666-6666-666666666666");
        await shop.Tracker.TrackAsync(async () =>
            shop.Receipt = await shop.AsAsync("Alice", false, bus => bus.InvokeAsync<OrderReceipt>(new PlaceOrder(spoofed, "Alice", "Cappuccino"))));

        Narrator.Result($"receipt: {shop.Receipt.Drink} for {shop.Receipt.Price} CZK");
        Narrator.Result($"the client sent id {spoofed}, the server assigned {shop.Receipt.OrderId}");

        var registry = shop.Services.GetRequiredService<IHandlerRegistry>();
        foreach (var processed in shop.Tracker.Processed)
            Narrator.Result($"processed async: {processed.Envelope.Message.GetType().Name,-12} → {registry.FindById(processed.Envelope.HandlerId!)?.Descriptor}");
    }
}
