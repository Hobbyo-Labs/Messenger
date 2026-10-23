using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;

namespace Shop.Contracts;

// Owned by the Ordering module (stream ORDERING, subjects hobbyo.order.>).

/// <summary>
/// The latest address wins on the shipping side, so the changes of one order must be processed in the order they were made.
/// <c>[OrderedBy]</c>: same <c>OrderId</c> → in order (one NATS partition), different orders → in parallel.
/// </summary>
[MessageIdentity("order.delivery-address-changed")]
[OrderedBy(nameof(OrderId))]
public record DeliveryAddressChanged(Guid OrderId, int Revision, string Address) : IEvent, IIntegrationMessage;
