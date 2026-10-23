using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Shop.Contracts;

namespace Shop.Fulfillment.Inventory;

[MessageIdentity("fulfillment.product-listed")]
public record ProductListed(Guid ProductId, string Name, decimal Price, int Stock) : IEvent;

/// <summary>
/// Stock of one product. <c>ReserveStock</c>/<c>ReleaseStock</c> arrive from NATS and load it by <c>ProductId</c>;
/// the recorded <c>StockReserved</c>/… go back through this service's outbox → NATS.
/// </summary>
public sealed class Product : Aggregate<Guid>
{
    private Product() { } // EF

    public string Name { get; private set; } = "";
    public decimal Price { get; private set; }
    public int Available { get; private set; }
    public int Reserved { get; private set; }

    public static Product List(Guid id, string name, decimal price, int stock)
    {
        var product = new Product();
        product.Record(new ProductListed(id, name, price, stock));
        return product;
    }

    public void Handle(ReserveStock command) =>
        Record(Available < command.Quantity
            ? new StockReservationFailed(command.OrderId, Id, $"only {Available} in stock")
            : new StockReserved(command.OrderId, Id, command.Quantity, Price * command.Quantity));

    public void Handle(ReleaseStock command)
    {
        if (Reserved < command.Quantity) throw new InvalidOperationException($"Cannot release {command.Quantity}, only {Reserved} reserved.");
        Record(new StockReleased(command.OrderId, Id, command.Quantity));
    }

    protected override void Apply(object @event)
    {
        switch (@event)
        {
            case ProductListed e:
                (Id, Name, Price, Available) = (e.ProductId, e.Name, e.Price, e.Stock);
                break;
            case StockReserved e:
                Available -= e.Quantity;
                Reserved += e.Quantity;
                break;
            case StockReleased e:
                Available += e.Quantity;
                Reserved -= e.Quantity;
                break;
        }
    }
}
