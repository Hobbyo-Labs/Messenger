using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;

namespace Shop.Fulfillment.Payments;

[MessageIdentity("fulfillment.wallet-opened")]
public record WalletOpened(Guid CustomerId, string Owner, decimal Balance, string Provider) : IEvent;

[MessageIdentity("fulfillment.wallet-debited")]
public record WalletDebited(Guid CustomerId, Guid OrderId, decimal Amount) : IEvent;

/// <summary>Customer's wallet (Id = customer id), loaded by <c>ChargePaymentHandler</c> via <c>[Entity]</c>.</summary>
public sealed class Wallet : Aggregate<Guid>
{
    public const string LegacyProvider = "legacy-pay";

    private Wallet() { } // EF

    public string Owner { get; private set; } = "";
    public decimal Balance { get; private set; }
    public string Provider { get; private set; } = "";

    public static Wallet Open(Guid customerId, string owner, decimal balance, string provider = "card")
    {
        var wallet = new Wallet();
        wallet.Record(new WalletOpened(customerId, owner, balance, provider));
        return wallet;
    }

    public bool CanPay(decimal amount) => Balance >= amount;

    public void Debit(Guid orderId, decimal amount)
    {
        if (!CanPay(amount)) throw new InvalidOperationException($"{Owner} cannot pay {amount}, balance is {Balance}.");
        Record(new WalletDebited(Id, orderId, amount));
    }

    protected override void Apply(object @event)
    {
        switch (@event)
        {
            case WalletOpened e:
                (Id, Owner, Balance, Provider) = (e.CustomerId, e.Owner, e.Balance, e.Provider);
                break;
            case WalletDebited e:
                Balance -= e.Amount;
                break;
        }
    }
}
