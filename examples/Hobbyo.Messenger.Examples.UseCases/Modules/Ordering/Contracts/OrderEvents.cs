using Hobbyo.Messenger.Cqrs;

namespace Shop.Modules.Ordering.Contracts;

/// <summary>Base of all <c>Order</c> events — lets <c>Order.Apply</c> be a single <c>switch</c>.</summary>
public abstract record OrderEvent(Guid OrderId) : IEvent;

public record OrderPlaced(Guid OrderId, Guid CustomerId, Guid ProductId, int Quantity, decimal Amount) : OrderEvent(OrderId);

public record OrderConfirmed(Guid OrderId) : OrderEvent(OrderId);
