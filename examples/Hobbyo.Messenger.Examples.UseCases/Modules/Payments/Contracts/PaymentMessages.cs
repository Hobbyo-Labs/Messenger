using Hobbyo.Messenger.Cqrs;
using Shop.Infrastructure.Security;

namespace Shop.Modules.Payments.Contracts;

/// <summary><see cref="IRequiresLogin"/> — but as a nested step of the use case it is not authorized again (root only).</summary>
public record ChargePayment(Guid OrderId, Guid CustomerId, decimal Amount) : ICommand, IRequiresLogin;

public record PaymentCompleted(Guid OrderId, decimal Amount) : IEvent;

// No PaymentFailed event: a declined payment is an exception that rolls the whole order back.

/// <summary>Base of all <c>Wallet</c> events.</summary>
public abstract record WalletEvent(Guid CustomerId) : IEvent;

public record WalletOpened(Guid CustomerId, string Owner, decimal Balance) : WalletEvent(CustomerId);

public record WalletDebited(Guid CustomerId, Guid OrderId, decimal Amount) : WalletEvent(CustomerId);
