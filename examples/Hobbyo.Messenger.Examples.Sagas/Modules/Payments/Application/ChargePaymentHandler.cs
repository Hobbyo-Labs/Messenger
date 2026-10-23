using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Payments.Contracts;
using Shop.Modules.Payments.Domain;
using Shop.Modules.Payments.Infrastructure;

namespace Shop.Modules.Payments.Application;

/// <summary>A standalone handler (not on an aggregate): the wallet is loaded from the DB by <c>ChargePayment.CustomerId</c>.</summary>
[Handler]
public static class ChargePaymentHandler
{
    public static async Task<object> Handle(
        ChargePayment command,
        [Entity(nameof(ChargePayment.CustomerId))] Wallet wallet,
        PaymentGateway gateway,
        CancellationToken cancellationToken)
    {
        await gateway.AuthorizeAsync(wallet.Owner, command.Amount, cancellationToken);

        if (!wallet.CanPay(command.Amount))
            return new PaymentFailed(command.OrderId, $"balance is only {wallet.Balance:0.##}");

        wallet.Debit(command.OrderId, command.Amount);
        return new PaymentCompleted(command.OrderId, command.Amount); // a returned event is published after commit
    }
}
