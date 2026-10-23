using CoffeeShop.Ordering;
using Hobbyo.Messenger;

namespace CoffeeShop.Diagnostics;

// Deliberately broken configuration for the startup-validation scenario. The class has NO [Handler],
// so the main host doesn't see it — it is added explicitly to a second host only.

public interface IPaymentGateway;

public record PayOrder(Guid OrderId, decimal Amount);

public record TipBarista(decimal Amount);

public record CreateVoucher
{
    /// <summary>Generated value without a setter — cannot be overwritten (MSG007).</summary>
    [Generated] public Guid VoucherId { get; }
}

public static class BrokenHandlers
{
    /// <summary>Typo in the name — this handler would never be called (MSG001).</summary>
    public static void HandleOrder(PlaceOrder command) { }

    /// <summary>A dependency that isn't registered in DI (MSG002).</summary>
    public static void Handle(PayOrder command, IPaymentGateway gateway) { }

    public static void Handle(CreateVoucher command) { }

    /// <summary>A header can't be converted to an interface (MSG008).</summary>
    public static void Handle(TipBarista command, [FromMetadata("payment")] IPaymentGateway payment) { }
}
