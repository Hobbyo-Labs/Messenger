using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Microsoft.EntityFrameworkCore;
using Shop.Infrastructure.Persistence;
using Shop.Infrastructure.Security;
using Shop.Modules.Ordering.Application.Projections;

namespace Shop.Modules.Ordering.Application.Queries;

public sealed record GetMyOrders : IQuery<IReadOnlyList<MyOrderRow>>, IRequiresLogin;

[Handler]
public static class GetMyOrdersHandler
{
    public static async Task<IReadOnlyList<MyOrderRow>> Handle(GetMyOrders query, CurrentUser user, ShopDbContext db, CancellationToken ct) =>
        await db.MyOrders.AsNoTracking().Where(r => r.CustomerId == user.CustomerId).ToListAsync(ct);
}
