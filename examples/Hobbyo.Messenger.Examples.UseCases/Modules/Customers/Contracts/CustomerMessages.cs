using Hobbyo.Messenger.Cqrs;

namespace Shop.Modules.Customers.Contracts;

public record RegisterCustomer(Guid CustomerId, string Name, string Email) : ICommand;

/// <summary>Base of all <c>Customer</c> events.</summary>
public abstract record CustomerEvent(Guid CustomerId) : IEvent;

public record CustomerRegistered(Guid CustomerId, string Name, string Email) : CustomerEvent(CustomerId);
