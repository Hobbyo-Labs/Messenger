using System.Collections.Concurrent;
using CoffeeShop.Infrastructure.Output;
using Hobbyo.Messenger;

namespace CoffeeShop.Ordering;

public sealed class OrderBook
{
    public ConcurrentDictionary<Guid, OrderPlaced> Orders { get; } = new();
}

[Handler]
public static class OrderDesk
{
    private static readonly Dictionary<string, decimal> Prices = new() { ["Espresso"] = 45, ["Cappuccino"] = 65, ["Flat white"] = 75 };

    /// <summary>
    /// Tuple return value: <see cref="OrderReceipt"/> is the result of <c>InvokeAsync&lt;OrderReceipt&gt;</c>,
    /// <see cref="OrderPlaced"/> is a message → published (cascading) only after the processing succeeds.
    /// </summary>
    public static (OrderReceipt, OrderPlaced) Handle(PlaceOrder command, OrderBook book)
    {
        var placed = new OrderPlaced(command.OrderId, command.Customer, command.Drink);
        book.Orders[command.OrderId] = placed;
        Narrator.Say($"Till: {command.Customer} orders a {command.Drink}");
        return (new OrderReceipt(command.OrderId, command.Drink, Prices.GetValueOrDefault(command.Drink, 55)), placed);
    }

    /// <summary>Publishes an event and then fails — the event is never sent (the outbox is discarded).</summary>
    public static async Task HandleAsync(CancelOrder command, IMessageContext context)
    {
        await context.PublishAsync(new OrderCancelled(command.OrderId));
        Narrator.Say("Till: OrderCancelled staged for sending… and now it fails");
        throw new InvalidOperationException("The order is already being prepared, it cannot be cancelled.");
    }

    public static void Handle(RefundOrder command) => Narrator.Say($"Till: refunding {Short(command.OrderId)} ({command.Reason})");

    /// <summary>Nested InvokeAsync — runs in the same scope; the root-only middleware (role check) does not apply to it.</summary>
    public static async Task HandleAsync(ComplainAboutCoffee command, IMessageBus bus)
    {
        Narrator.Say($"Till: complaint \"{command.Complaint}\" — resolving it with a refund");
        await bus.InvokeAsync(new RefundOrder(command.OrderId, command.Complaint));
    }

    public static string Short(Guid id) => id.ToString()[..8];
}
