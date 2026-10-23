using Microsoft.EntityFrameworkCore;
using Shop.Fulfillment.Persistence;

namespace Shop.Fulfillment.Api;

/// <summary>Read-only endpoints for the driver; all writes arrive as messages from NATS.</summary>
public static class FulfillmentEndpoints
{
    public static void MapFulfillmentEndpoints(this WebApplication app)
    {
        app.MapGet("/stock/{id:guid}", async (Guid id, FulfillmentDb db) =>
            await db.Products.FindAsync(id) is { } p ? Results.Ok(new { p.Name, p.Available, p.Reserved }) : Results.NotFound());

        app.MapGet("/wallets/{id:guid}", async (Guid id, FulfillmentDb db) =>
            await db.Wallets.FindAsync(id) is { } w ? Results.Ok(new { w.Owner, w.Balance, w.Provider }) : Results.NotFound());

        app.MapGet("/shipments/{orderId:guid}", async (Guid orderId, FulfillmentDb db) =>
            await db.Shipments.AsNoTracking().FirstOrDefaultAsync(s => s.OrderId == orderId) is { } s
                ? Results.Ok(new { s.Address, s.ReceivedRevisions, s.InOrder })
                : Results.NotFound());

        app.MapGet("/health", () => Results.Ok());
    }
}
