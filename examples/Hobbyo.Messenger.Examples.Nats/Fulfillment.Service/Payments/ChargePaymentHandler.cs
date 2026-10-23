using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Shop.Contracts;

namespace Shop.Fulfillment.Payments;

/// <summary>The wallet is loaded from this service's DB by <c>ChargePayment.CustomerId</c>; the returned event is published after commit.</summary>
[Handler]
public static class ChargePaymentHandler
{
    public static object Handle(ChargePayment command, [Entity(nameof(ChargePayment.CustomerId))] Wallet wallet)
    {
        if (!wallet.CanPay(command.Amount))
            return new PaymentFailed(command.OrderId, $"balance is only {wallet.Balance:0.##}");

        wallet.Debit(command.OrderId, command.Amount);

        // The legacy provider adapter has not been migrated yet and still publishes v1 of the contract;
        // Ordering only knows v2 and upcasts on receive (Shop.Contracts.PaymentCompletedV1ToV2).
        return wallet.Provider == Wallet.LegacyProvider
            ? new LegacyPaymentCompleted(command.OrderId, command.Amount)
            : new PaymentCompleted(command.OrderId, command.Amount, $"pay_{Guid.NewGuid():N}"[..16]);
    }
}

/// <summary>v1 of <see cref="PaymentCompleted"/> — kept only by the not-yet-upgraded legacy provider adapter.</summary>
[MessageIdentity("payment.payment-completed", Version = 1)]
public record LegacyPaymentCompleted(Guid OrderId, decimal Amount) : IEvent, IIntegrationMessage;
