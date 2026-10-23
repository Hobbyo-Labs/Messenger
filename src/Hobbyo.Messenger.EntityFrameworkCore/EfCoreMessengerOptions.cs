namespace Hobbyo.Messenger.EntityFrameworkCore;

public sealed class EfCoreMessengerOptions
{
    internal Func<HandlerDescriptor, bool> TransactionPredicate { get; private set; } = _ => true;

    /// <summary>Order of the transaction middleware. Default 1000 = inside user middlewares (Order 0), outside the CQRS middlewares.</summary>
    public int TransactionMiddlewareOrder { get; set; } = 1000;

    internal Durable.DurableMessagingOptions? Durable { get; private set; }

    /// <summary>
    /// Durable messaging: transactional outbox (rows written in the same <c>SaveChanges</c> as the domain changes), durable local queues,
    /// scheduler and dead letters in the database, inbox for received envelopes. Requires <c>modelBuilder.AddMessengerDurableMessaging()</c>.
    /// </summary>
    public EfCoreMessengerOptions UseDurableMessaging(Action<Durable.DurableMessagingOptions>? configure = null)
    {
        Durable = new Durable.DurableMessagingOptions();
        configure?.Invoke(Durable);
        return this;
    }

    /// <summary>Which handlers the transaction middleware applies to. Default: all.</summary>
    public EfCoreMessengerOptions TransactionsFor(Func<HandlerDescriptor, bool> predicate)
    {
        TransactionPredicate = predicate;
        return this;
    }
}
