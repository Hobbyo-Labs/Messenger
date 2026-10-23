using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Inventory.Contracts;

namespace Shop.Modules.Inventory.Domain;

/// <summary>Stock of one product. Commands find it by <c>ProductId</c> ({Aggregate}Id convention).</summary>
public sealed class Product : Aggregate<Guid, ProductEvent>
{
    private Product() { } // EF

    public string Name { get; private set; } = "";
    public decimal Price { get; private set; }
    public int Available { get; private set; }
    public int Reserved { get; private set; }

    public static Product List(Guid id, string name, decimal price, int stock)
    {
        if (price <= 0) throw new ArgumentOutOfRangeException(nameof(price), "Price must be positive.");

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
        if (Reserved < command.Quantity)
            throw new InvalidOperationException($"Cannot release {command.Quantity}, only {Reserved} reserved.");

        Record(new StockReleased(command.OrderId, Id, command.Quantity));
    }

    protected override void Apply(ProductEvent @event)
    {
        switch (@event)
        {
            case ProductListed e:
                Id = e.ProductId;
                Name = e.Name;
                Price = e.Price;
                Available = e.Stock;
                break;
            case StockReserved e:
                Available -= e.Quantity;
                Reserved += e.Quantity;
                break;
            case StockReleased e:
                Available += e.Quantity;
                Reserved -= e.Quantity;
                break;
            case StockReservationFailed:
                break; // a fact worth publishing, but it changes nothing
        }
    }
}
