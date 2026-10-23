using Hobbyo.Messenger.Cqrs;
using Shop.Contracts;

namespace Shop.Ordering.Application;

/// <summary>
/// Spans both services: reserve stock (Fulfillment) → charge payment (Fulfillment) → confirm (here).
/// Each step is its own transaction in its own service, so a failure is <b>compensated</b> (ReleaseStock), not rolled back.
/// Commands go out through the outbox of this service → NATS; replies come back through NATS → the inbox → this saga.
/// Correlation: every reply carries <c>OrderId</c> (<c>{Saga name without "Saga"}Id</c>).
/// </summary>
public sealed class OrderSaga : Saga
{
    public Guid Id { get; private set; }
    public Guid CustomerId { get; private set; }
    public Guid ProductId { get; private set; }
    public int Quantity { get; private set; }
    public string Step { get; private set; } = "";

    public static OrderSaga Start(OrderPlaced e)
    {
        var saga = new OrderSaga { Id = e.OrderId, CustomerId = e.CustomerId, ProductId = e.ProductId, Quantity = e.Quantity, Step = "stock" };
        saga.Send(new ReserveStock(e.ProductId, e.OrderId, e.Quantity));
        return saga;
    }

    public void Handle(StockReserved e)
    {
        Step = "payment";
        Send(new ChargePayment(Id, CustomerId, e.Amount));
    }

    public void Handle(StockReservationFailed e) => Finish(new CancelOrder(Id, e.Reason));

    public void Handle(PaymentCompleted e) => Finish(new ConfirmOrder(Id, e.PaymentReference));

    public void Handle(PaymentFailed e)
    {
        Send(new ReleaseStock(ProductId, Id, Quantity)); // compensation in the other service
        Finish(new CancelOrder(Id, $"payment declined: {e.Reason}"));
    }

    private void Finish(object command)
    {
        Send(command);
        MarkCompleted();
    }
}
