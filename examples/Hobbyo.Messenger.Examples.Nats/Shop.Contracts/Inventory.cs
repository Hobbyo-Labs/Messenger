using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;

namespace Shop.Contracts;

// Owned by the Inventory module (stream INVENTORY, subjects hobbyo.inventory.>).

[MessageIdentity("inventory.reserve-stock")]
public record ReserveStock(Guid ProductId, Guid OrderId, int Quantity) : ICommand, IIntegrationMessage;

/// <summary>Compensation of <see cref="ReserveStock"/>.</summary>
[MessageIdentity("inventory.release-stock")]
public record ReleaseStock(Guid ProductId, Guid OrderId, int Quantity) : ICommand, IIntegrationMessage;

[MessageIdentity("inventory.stock-reserved")]
public record StockReserved(Guid OrderId, Guid ProductId, int Quantity, decimal Amount) : IEvent, IIntegrationMessage;

[MessageIdentity("inventory.stock-reservation-failed")]
public record StockReservationFailed(Guid OrderId, Guid ProductId, string Reason) : IEvent, IIntegrationMessage;

[MessageIdentity("inventory.stock-released")]
public record StockReleased(Guid OrderId, Guid ProductId, int Quantity) : IEvent, IIntegrationMessage;
