using Hobbyo.Messenger;
using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Microsoft.EntityFrameworkCore;
using Shop.Ordering.Application;
using Shop.Ordering.Domain;
using Shop.Ordering.Persistence;

namespace Shop.Ordering.Api;

public record PlaceOrderRequest(Guid CustomerId, Guid ProductId, int Quantity);

public record ChangeAddressRequest(string Address);

public static class OrderEndpoints
{
    public static void MapOrderEndpoints(this WebApplication app)
    {
        // InvokeAsync runs inline in this request's transaction; the saga continues asynchronously after the commit.
        app.MapPost("/orders", async (PlaceOrderRequest request, IMessageBus bus) =>
        {
            var order = await bus.InvokeAsync<Order>(new PlaceOrder(Guid.Empty, request.CustomerId, request.ProductId, request.Quantity));
            return Results.Accepted($"/orders/{order.Id}", new { orderId = order.Id });
        });

        app.MapGet("/orders/{id:guid}", async (Guid id, OrderingDb db) =>
            await db.Orders.AsNoTracking().FirstOrDefaultAsync(o => o.Id == id) is { } order
                ? Results.Ok(new
                {
                    order.Id, Status = order.Status.ToString(), order.CancelReason, order.PaymentReference,
                    order.DeliveryAddress, order.AddressRevision,
                })
                : Results.NotFound());

        app.MapPost("/orders/{id:guid}/address", async (Guid id, ChangeAddressRequest request, IMessageBus bus) =>
        {
            await bus.InvokeAsync(new ChangeDeliveryAddress(id, request.Address));
            return Results.NoContent();
        });

        // Rows still waiting in this service's outbox (e.g. while NATS is down).
        app.MapGet("/diagnostics/outbox", async (OrderingDb db) =>
            Results.Ok(new { pending = await db.Set<OutboxMessageRow>().CountAsync() }));

        app.MapGet("/health", () => Results.Ok());
    }
}
