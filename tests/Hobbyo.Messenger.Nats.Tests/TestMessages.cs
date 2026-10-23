using System.Collections.Concurrent;
using System.Diagnostics;

namespace Hobbyo.Messenger.Nats.Tests;

[MessageIdentity("test.ping")]
public record Ping(string Text);

[MessageIdentity("order.order-placed")]
public record OrderPlaced(Guid OrderId);

[MessageIdentity("payment.payment-requested")]
public record PaymentRequested(Guid OrderId);

[MessageIdentity("test.flaky")]
public record Flaky(Guid Id, int FailTimes);

[MessageIdentity("test.poison")]
public record Poison(Guid Id);

public record WithoutIdentity(string Text);

public static class PingHandler
{
    public static void Handle(Ping message, Envelope envelope, Journal journal)
    {
        envelope.Headers["seen-trace-id"] = Activity.Current?.TraceId.ToString() ?? "";
        journal.Add(nameof(PingHandler), envelope);
    }
}

public static class ShippingOnOrderPlaced
{
    public static void Handle(OrderPlaced message, Envelope envelope, Journal journal) => journal.Add(nameof(ShippingOnOrderPlaced), envelope);
}

public static class LoyaltyOnOrderPlaced
{
    public static void Handle(OrderPlaced message, Envelope envelope, Journal journal) => journal.Add(nameof(LoyaltyOnOrderPlaced), envelope);
}

public static class BillingOnOrderPlaced
{
    public static void Handle(OrderPlaced message, Envelope envelope, Journal journal) => journal.Add(nameof(BillingOnOrderPlaced), envelope);
}

public static class PaymentRequestedHandler
{
    public static void Handle(PaymentRequested message, Envelope envelope, Journal journal) => journal.Add(nameof(PaymentRequestedHandler), envelope);
}

public sealed class FlakyState
{
    public ConcurrentDictionary<Guid, int> Calls { get; } = new();
}

public static class FlakyHandler
{
    public static void Handle(Flaky message, Envelope envelope, FlakyState state, Journal journal)
    {
        var call = state.Calls.AddOrUpdate(message.Id, 1, (_, n) => n + 1);
        if (call <= message.FailTimes)
            throw new InvalidOperationException($"Failing on purpose (call {call}).");

        journal.Add(nameof(FlakyHandler), envelope);
    }
}

public static class PoisonHandler
{
    public static void Handle(Poison message, FlakyState state)
    {
        state.Calls.AddOrUpdate(message.Id, 1, (_, n) => n + 1);
        throw new InvalidOperationException("Always fails.");
    }
}

public static class WithoutIdentityHandler
{
    public static void Handle(WithoutIdentity message) { }
}
