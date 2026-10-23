using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Domain;

namespace Shop.Modules.Ordering.Application.Queries;

public sealed record GetOrderDetail(Guid OrderId) : IQuery<OrderDetail>;

public sealed record OrderDetail(string Status, string Product, int Quantity, decimal Amount)
{
    public override string ToString() => $"{Quantity}× {Product}, {Amount:0.##}, {Status}";
}

[Handler]
public static class GetOrderDetailHandler
{
    // [Entity] loads the order by GetOrderDetail.OrderId; a missing one → EntityNotFoundException.
    public static async Task<OrderDetail> Handle(GetOrderDetail query, [Entity] Order order, ShopDbContext db, CancellationToken ct)
    {
        var product = await db.Products.FindAsync([order.ProductId], ct);
        return new OrderDetail(order.Status.ToString(), product!.Name, order.Quantity, order.Amount);
    }
}
