using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;

namespace Shop.Ordering.Application;

// Module-internal messages: handled inside this service (durable local queues), never routed to NATS.
// They still have identities — the durable outbox stores them serialized.

/// <summary><c>[Generated]</c>: the id a client sends is ignored, the server assigns a new one.</summary>
[MessageIdentity("ordering.place-order")]
public record PlaceOrder([Generated] Guid OrderId, Guid CustomerId, Guid ProductId, int Quantity) : ICommand;

[MessageIdentity("ordering.confirm-order")]
public record ConfirmOrder(Guid OrderId, string PaymentReference) : ICommand;

[MessageIdentity("ordering.cancel-order")]
public record CancelOrder(Guid OrderId, string Reason) : ICommand;

[MessageIdentity("ordering.change-delivery-address")]
public record ChangeDeliveryAddress(Guid OrderId, string Address) : ICommand;

[MessageIdentity("ordering.order-placed")]
public record OrderPlaced(Guid OrderId, Guid CustomerId, Guid ProductId, int Quantity) : IEvent;

[MessageIdentity("ordering.order-confirmed")]
public record OrderConfirmed(Guid OrderId, string PaymentReference) : IEvent;

[MessageIdentity("ordering.order-cancelled")]
public record OrderCancelled(Guid OrderId, string Reason) : IEvent;
