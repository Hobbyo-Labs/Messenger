using Hobbyo.Messenger.Cqrs;
using Shop.Modules.Ordering.Contracts;

namespace Shop.Modules.Ordering.Domain;

public enum OrderStatus { Placed, Confirmed, Cancelled }

/// <summary>
/// Aggregate with message handlers. The static <c>Handle</c> creates it (the messenger stores it through EF),
/// instance <c>Handle</c>s get it loaded from the DB by the id in the message (<c>{Aggregate}Id</c> → <c>OrderId</c>).
/// Every command method validates and then only records an event; <see cref="Apply"/> is the only place that changes state.
/// </summary>
public sealed class Order : Aggregate<Guid, OrderEvent>
{
    private Order() { } // EF

    public Guid CustomerId { get; private set; }
    public List<OrderLine> Lines { get; private set; } = [];
    public OrderStatus Status { get; private set; }
    public string? CancelReason { get; private set; }

    public static Order Handle(PlaceOrder command)
    {
        if (command.Lines.Count == 0)
            throw new InvalidOperationException("An order needs at least one line.");
        if (command.Lines.Any(l => l.Quantity < 1))
            throw new InvalidOperationException("Quantity must be at least 1.");
        if (command.Lines.DistinctBy(l => l.ProductId).Count() != command.Lines.Count)
            throw new InvalidOperationException("Each product may appear only once.");

        var order = new Order();
        order.Record(new OrderPlaced(command.OrderId, command.CustomerId, command.Lines));
        return order;
    }

    public void Handle(ConfirmOrder command)
    {
        if (Status != OrderStatus.Placed)
            throw new InvalidOperationException($"Order {Id} is {Status}, it cannot be confirmed.");

        Record(new OrderConfirmed(Id));
    }

    public void Handle(CancelOrder command)
    {
        if (Status == OrderStatus.Confirmed)
            throw new InvalidOperationException($"Order {Id} is already confirmed.");

        Record(new OrderCancelled(Id, command.Reason));
    }

    protected override void Apply(OrderEvent @event)
    {
        switch (@event)
        {
            case OrderPlaced e:
                Id = e.OrderId;
                CustomerId = e.CustomerId;
                Lines = [.. e.Lines];
                Status = OrderStatus.Placed;
                break;
            case OrderConfirmed:
                Status = OrderStatus.Confirmed;
                break;
            case OrderCancelled e:
                Status = OrderStatus.Cancelled;
                CancelReason = e.Reason;
                break;
        }
    }
}
