using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Inventory.Contracts;

namespace Shop.Modules.Inventory.Domain;

public sealed class OutOfStockException(string product, int available)
    : InvalidOperationException($"Only {available}× {product} in stock.");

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

    /// <summary>Synchronous flow: not enough stock is an exception (the async saga gets a StockReservationFailed event instead).</summary>
    public void Handle(ReserveStock command)
    {
        if (Available < command.Quantity)
            throw new OutOfStockException(Name, Available);

        Record(new StockReserved(command.OrderId, Id, command.Quantity));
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
        }
    }
}
