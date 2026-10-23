using Hobbyo.Messenger.Cqrs;

namespace Shop.Modules.Payments.Contracts;

public record ChargePayment(Guid OrderId, Guid CustomerId, decimal Amount) : ICommand;

public record PaymentCompleted(Guid OrderId, decimal Amount) : IEvent;

public record PaymentFailed(Guid OrderId, string Reason) : IEvent;

/// <summary>Base of all <c>Wallet</c> events.</summary>
public abstract record WalletEvent(Guid CustomerId) : IEvent;

public record WalletOpened(Guid CustomerId, string Owner, decimal Balance) : WalletEvent(CustomerId);

public record WalletDebited(Guid CustomerId, Guid OrderId, decimal Amount) : WalletEvent(CustomerId);
