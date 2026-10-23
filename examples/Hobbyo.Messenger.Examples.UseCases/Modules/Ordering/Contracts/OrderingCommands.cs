using Hobbyo.Messenger.Cqrs;

namespace Shop.Modules.Ordering.Contracts;

/// <summary>Step of the PlaceOrder use case — creates the order. (In the Sagas example this is <c>PlaceOrder</c> itself.)</summary>
public record CreateOrder(Guid OrderId, Guid CustomerId, Guid ProductId, int Quantity) : ICommand;

public record ConfirmOrder(Guid OrderId) : ICommand;

// No CancelOrder: a failed order is rolled back, so there is nothing to cancel.
