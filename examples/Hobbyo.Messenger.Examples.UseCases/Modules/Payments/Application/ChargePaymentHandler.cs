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
    public static async Task<PaymentCompleted> Handle(
        ChargePayment command,
        [Entity(nameof(ChargePayment.CustomerId))] Wallet wallet,
        PaymentGateway gateway,
        CancellationToken cancellationToken)
    {
        await gateway.AuthorizeAsync(wallet.Owner, command.Amount, cancellationToken);

        wallet.Debit(command.OrderId, command.Amount); // not enough money → PaymentDeclinedException → rollback
        return new PaymentCompleted(command.OrderId, command.Amount); // a returned event reaches the use-case listeners too
    }
}
