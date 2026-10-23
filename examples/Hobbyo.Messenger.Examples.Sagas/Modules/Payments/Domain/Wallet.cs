using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Payments.Contracts;

namespace Shop.Modules.Payments.Domain;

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

    public bool CanPay(decimal amount) => Balance >= amount;

    public void Debit(Guid orderId, decimal amount)
    {
        if (!CanPay(amount))
            throw new InvalidOperationException($"{Owner} cannot pay {amount}, balance is {Balance}.");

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
