using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Infrastructure.Security;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;

namespace CoffeeShop.Barista;

public record BrewCoffee(Guid OrderId, string Drink);

public record CoffeeReady(Guid OrderId, string Customer, string Drink);

/// <summary>
/// Barista and Loyalty both subscribe to <see cref="OrderPlaced"/> = fan-out: each gets its own copy
/// and processes it independently (own scope, own retries).
/// </summary>
[Handler]
public static class Barista
{
    /// <summary><see cref="OutgoingMessages"/> = an explicit list of messages to send (the handler stays a pure function).</summary>
    public static OutgoingMessages Handle(OrderPlaced e, CurrentUser user)
    {
        // async handler in a brand-new scope — CurrentUser was restored from the envelope by CurrentUserPropagator
        Narrator.Say($"Barista: taking order {OrderDesk.Short(e.OrderId)} (placed by {user.Name})");
        return new OutgoingMessages().Send(new BrewCoffee(e.OrderId, e.Drink));
    }

    public static CoffeeReady Handle(BrewCoffee command, OrderBook book)
    {
        Narrator.Say($"Barista: the {command.Drink} is ready ☕");
        return new CoffeeReady(command.OrderId, book.Orders[command.OrderId].Customer, command.Drink);
    }
}
