using Hobbyo.Messenger;
using Shop.Infrastructure.Output;
using Shop.Modules.Ordering.Contracts;

namespace Shop.Modules.Ordering.Application.Notifications;

/// <summary>Async subscriber — receives the event only after commit, in its own scope.</summary>
[Handler]
public static class CustomerNotifications
{
    public static void Handle(OrderConfirmed e) => Narrator.Say($"📧 Order {Narrator.Short(e.OrderId)} confirmed, thank you!");

    public static void Handle(OrderCancelled e) => Narrator.Say($"📧 Order {Narrator.Short(e.OrderId)} cancelled: {e.Reason}");
}
