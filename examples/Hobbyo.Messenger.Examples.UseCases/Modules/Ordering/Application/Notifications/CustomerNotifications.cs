using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Shop.Infrastructure.Output;
using Shop.Modules.Ordering.Contracts;
using Shop.Modules.Ordering.Domain;

namespace Shop.Modules.Ordering.Application.Notifications;

/// <summary>
/// Ordinary async subscriber: receives the event through the outbox only AFTER the commit, in its own scope and transaction —
/// so it loads the order from the DB via <c>[Entity]</c>. A rolled-back order never sends an e-mail.
/// </summary>
[Handler]
public static class CustomerNotifications
{
    public static void Handle(OrderConfirmed e, [Entity] Order order) =>
        Narrator.Say($"📧 Order {Narrator.Short(e.OrderId)} confirmed ({order.Quantity} pcs, {order.Amount:0.##}), thank you!");
}
