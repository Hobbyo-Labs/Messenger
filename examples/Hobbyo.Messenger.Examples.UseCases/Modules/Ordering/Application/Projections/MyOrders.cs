using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Contracts;

namespace Shop.Modules.Ordering.Application.Projections;

/// <summary>Read model "my orders" — one row per order, shaped for the customer's order list page.</summary>
public sealed class MyOrderRow
{
    public Guid OrderId { get; set; }
    public Guid CustomerId { get; set; }
    public string Product { get; set; } = "";
    public int Quantity { get; set; }
    public decimal Amount { get; set; }
    public string Status { get; set; } = "";
}

/// <summary>
/// <c>[InTransaction]</c>: the rows are written in the same transaction as the order, so the list page loaded right
/// after "Place order" already shows it (read-your-writes) — and a rolled-back order never shows up in it.
/// </summary>
[Handler, InTransaction]
public static class MyOrdersProjection
{
    public static async Task Handle(OrderPlaced e, ShopDbContext db, CancellationToken ct)
    {
        var product = await db.Products.FindAsync([e.ProductId], ct); // already tracked in this scope — no DB round trip
        db.MyOrders.Add(new MyOrderRow
        {
            OrderId = e.OrderId, CustomerId = e.CustomerId, Product = product!.Name, Quantity = e.Quantity, Amount = e.Amount, Status = "Placed",
        });
    }

    public static async Task Handle(OrderConfirmed e, ShopDbContext db, CancellationToken ct) =>
        (await db.MyOrders.FindAsync([e.OrderId], ct))!.Status = "Confirmed";
}
