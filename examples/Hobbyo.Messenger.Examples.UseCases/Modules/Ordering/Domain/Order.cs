using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Inventory.Domain;
using Shop.Modules.Ordering.Contracts;

namespace Shop.Modules.Ordering.Domain;

/// <summary>No <c>Cancelled</c> — in the synchronous flow a failed order never gets stored.</summary>
public enum OrderStatus { Placed, Confirmed }

/// <summary>
/// Aggregate with message handlers. The static <c>Handle</c> creates it (the messenger stores it through EF),
/// instance <c>Handle</c>s get it loaded from the DB by the id in the message (<c>{Aggregate}Id</c> → <c>OrderId</c>).
/// Every command method validates and then only records an event; <see cref="Apply"/> is the only place that changes state.
/// </summary>
public sealed class Order : Aggregate<Guid, OrderEvent>
{
    private Order() { } // EF

    public Guid CustomerId { get; private set; }
    public Guid ProductId { get; private set; }
    public int Quantity { get; private set; }
    public decimal Amount { get; private set; }
    public OrderStatus Status { get; private set; }

    /// <summary>The product is loaded from the DB by <c>CreateOrder.ProductId</c> thanks to <c>[Entity]</c>.</summary>
    public static Order Handle(CreateOrder command, [Entity] Product product)
    {
        if (command.Quantity < 1)
            throw new InvalidOperationException("Quantity must be at least 1.");

        var order = new Order();
        order.Record(new OrderPlaced(command.OrderId, command.CustomerId, product.Id, command.Quantity, product.Price * command.Quantity));
        return order;
    }

    public void Handle(ConfirmOrder command)
    {
        if (Status != OrderStatus.Placed)
            throw new InvalidOperationException($"Order {Id} is {Status}, it cannot be confirmed.");

        Record(new OrderConfirmed(Id));
    }

    protected override void Apply(OrderEvent @event)
    {
        switch (@event)
        {
            case OrderPlaced e:
                Id = e.OrderId;
                CustomerId = e.CustomerId;
                ProductId = e.ProductId;
                Quantity = e.Quantity;
                Amount = e.Amount;
                Status = OrderStatus.Placed;
                break;
            case OrderConfirmed:
                Status = OrderStatus.Confirmed;
                break;
        }
    }
}
