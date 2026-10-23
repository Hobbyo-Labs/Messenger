using Hobbyo.Messenger.Cqrs;
using Shop.Contracts;
using Shop.Ordering.Application;

namespace Shop.Ordering.Domain;

public enum OrderStatus { Placed, Confirmed, Cancelled }

/// <summary>Command methods validate, then only record events; <see cref="Apply"/> is the only place that changes state.</summary>
public sealed class Order : Aggregate<Guid>
{
    private Order() { } // EF

    public Guid CustomerId { get; private set; }
    public Guid ProductId { get; private set; }
    public int Quantity { get; private set; }
    public OrderStatus Status { get; private set; }
    public string? CancelReason { get; private set; }
    public string? PaymentReference { get; private set; }
    public string? DeliveryAddress { get; private set; }
    public int AddressRevision { get; private set; }

    public static Order Handle(PlaceOrder command)
    {
        if (command.Quantity < 1) throw new InvalidOperationException("Quantity must be at least 1.");

        var order = new Order();
        order.Record(new OrderPlaced(command.OrderId, command.CustomerId, command.ProductId, command.Quantity));
        return order;
    }

    public void Handle(ConfirmOrder command)
    {
        if (Status != OrderStatus.Placed) throw new InvalidOperationException($"Order {Id} is {Status}, it cannot be confirmed.");
        Record(new OrderConfirmed(Id, command.PaymentReference));
    }

    public void Handle(CancelOrder command)
    {
        if (Status == OrderStatus.Confirmed) throw new InvalidOperationException($"Order {Id} is already confirmed.");
        Record(new OrderCancelled(Id, command.Reason));
    }

    /// <summary>Records the integration event directly — it goes to NATS, ordered by <c>OrderId</c>.</summary>
    public void Handle(ChangeDeliveryAddress command)
    {
        if (string.IsNullOrWhiteSpace(command.Address)) throw new InvalidOperationException("Address must not be empty.");
        Record(new DeliveryAddressChanged(Id, AddressRevision + 1, command.Address));
    }

    protected override void Apply(object @event)
    {
        switch (@event)
        {
            case OrderPlaced e:
                (Id, CustomerId, ProductId, Quantity, Status) = (e.OrderId, e.CustomerId, e.ProductId, e.Quantity, OrderStatus.Placed);
                break;
            case OrderConfirmed e:
                (Status, PaymentReference) = (OrderStatus.Confirmed, e.PaymentReference);
                break;
            case OrderCancelled e:
                (Status, CancelReason) = (OrderStatus.Cancelled, e.Reason);
                break;
            case DeliveryAddressChanged e:
                (DeliveryAddress, AddressRevision) = (e.Address, e.Revision);
                break;
        }
    }
}
