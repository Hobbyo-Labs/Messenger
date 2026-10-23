using Hobbyo.Messenger.Cqrs;

namespace Shop.Modules.Inventory.Contracts;

public record ReserveStock(Guid ProductId, Guid OrderId, int Quantity) : ICommand;

// No ReleaseStock: a reservation of a failed order disappears with the rollback.

/// <summary>Base of all <c>Product</c> events.</summary>
public abstract record ProductEvent(Guid ProductId) : IEvent;

public record ProductListed(Guid ProductId, string Name, decimal Price, int Stock) : ProductEvent(ProductId);

public record StockReserved(Guid OrderId, Guid ProductId, int Quantity) : ProductEvent(ProductId);
