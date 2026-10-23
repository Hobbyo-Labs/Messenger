using Hobbyo.Messenger.Cqrs;

namespace Shop.Modules.Inventory.Contracts;

public record ReserveStock(Guid ProductId, Guid OrderId, int Quantity) : ICommand;

/// <summary>Compensation of <see cref="ReserveStock"/>.</summary>
public record ReleaseStock(Guid ProductId, Guid OrderId, int Quantity) : ICommand;

/// <summary>Base of all <c>Product</c> events.</summary>
public abstract record ProductEvent(Guid ProductId) : IEvent;

public record ProductListed(Guid ProductId, string Name, decimal Price, int Stock) : ProductEvent(ProductId);

/// <summary>Carries the price of the reserved quantity — the saga sums it up into the amount to charge.</summary>
public record StockReserved(Guid OrderId, Guid ProductId, int Quantity, decimal Amount) : ProductEvent(ProductId);

/// <summary>A business outcome, not an error — the saga reacts to it.</summary>
public record StockReservationFailed(Guid OrderId, Guid ProductId, string Reason) : ProductEvent(ProductId);

public record StockReleased(Guid OrderId, Guid ProductId, int Quantity) : ProductEvent(ProductId);
