using Hobbyo.Messenger;
using Shop.Contracts;
using Shop.Fulfillment.Persistence;

namespace Shop.Fulfillment.Shipping;

/// <summary>Where to ship an order. The latest address wins — correct only if the changes are processed in order.</summary>
public sealed class Shipment
{
    public Guid OrderId { get; set; }
    public string Address { get; set; } = "";
    public List<int> ReceivedRevisions { get; set; } = [];

    public bool InOrder => ReceivedRevisions.SequenceEqual(Enumerable.Range(1, ReceivedRevisions.Count));
}

[Handler]
public static class ShipmentHandler
{
    public static async Task Handle(DeliveryAddressChanged e, FulfillmentDb db, CancellationToken cancellationToken)
    {
        // Simulated work of varying length: with parallel consumers and no ordering, later revisions could overtake earlier ones.
        await Task.Delay(Random.Shared.Next(0, 40), cancellationToken);

        var shipment = await db.Shipments.FindAsync([e.OrderId], cancellationToken);
        if (shipment is null) db.Shipments.Add(shipment = new Shipment { OrderId = e.OrderId });

        shipment.Address = e.Address;
        shipment.ReceivedRevisions = [.. shipment.ReceivedRevisions, e.Revision];
    }
}
