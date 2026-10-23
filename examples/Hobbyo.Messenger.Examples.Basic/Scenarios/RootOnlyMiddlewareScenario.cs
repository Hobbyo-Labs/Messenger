using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Ordering;

namespace CoffeeShop.Scenarios;

public sealed class RootOnlyMiddlewareScenario : Scenario
{
    public override string Title => "Entry-point-only middleware + [UseMiddleware] on a message";

    public override string Description =>
        "Only staff may send RefundOrder (StaffOnlyMiddleware checks ctx.IsRoot only). AuditMiddleware is attached to the message type.";

    public override async Task RunAsync(ShopClient shop)
    {
        try
        {
            await shop.AsAsync("Alice", false, bus => bus.InvokeAsync(new RefundOrder(shop.Receipt.OrderId, "I want my money back")));
        }
        catch (UnauthorizedAccessException ex)
        {
            Narrator.Problem(ex.Message);
        }

        await shop.AsAsync("Barbara (barista)", true, bus => bus.InvokeAsync(new RefundOrder(shop.Receipt.OrderId, "spilled coffee")));
        Narrator.Result("staff may refund");

        await shop.AsAsync("Alice", false, bus => bus.InvokeAsync(new ComplainAboutCoffee(shop.Receipt.OrderId, "cold milk")));
        Narrator.Result("customer via a complaint: the nested RefundOrder (depth 1) skips the role check — trusted handler code invoked it");
    }
}
