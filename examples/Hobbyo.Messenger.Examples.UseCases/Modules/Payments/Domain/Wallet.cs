using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Payments.Contracts;

namespace Shop.Modules.Payments.Domain;

public sealed class PaymentDeclinedException(string owner, decimal amount, decimal balance)
    : InvalidOperationException($"{owner} cannot pay {amount:0.##}, the balance is only {balance:0.##}.");

/// <summary>Customer's wallet (Id = customer id). It has no message handlers — <c>ChargePaymentHandler</c> loads it via <c>[Entity]</c>.</summary>
public sealed class Wallet : Aggregate<Guid, WalletEvent>
{
    private Wallet() { } // EF

    public string Owner { get; private set; } = "";
    public decimal Balance { get; private set; }

    public static Wallet Open(Guid customerId, string owner, decimal balance)
    {
        var wallet = new Wallet();
        wallet.Record(new WalletOpened(customerId, owner, balance));
        return wallet;
    }

    public void Debit(Guid orderId, decimal amount)
    {
        if (Balance < amount)
            throw new PaymentDeclinedException(Owner, amount, Balance);

        Record(new WalletDebited(Id, orderId, amount));
    }

    protected override void Apply(WalletEvent @event)
    {
        switch (@event)
        {
            case WalletOpened e:
                Id = e.CustomerId;
                Owner = e.Owner;
                Balance = e.Balance;
                break;
            case WalletDebited e:
                Balance -= e.Amount;
                break;
        }
    }
}
