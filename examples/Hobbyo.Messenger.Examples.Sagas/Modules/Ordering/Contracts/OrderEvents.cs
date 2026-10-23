using Hobbyo.Messenger.Cqrs;

namespace Shop.Modules.Ordering.Contracts;

/// <summary>Base of all <c>Order</c> events — lets <c>Order.Apply</c> be a single <c>switch</c>.</summary>
public abstract record OrderEvent(Guid OrderId) : IEvent;

public record OrderPlaced(Guid OrderId, Guid CustomerId, IReadOnlyList<OrderLine> Lines) : OrderEvent(OrderId);

public record OrderConfirmed(Guid OrderId) : OrderEvent(OrderId);

public record OrderCancelled(Guid OrderId, string Reason) : OrderEvent(OrderId);
