using Hobbyo.Messenger.Cqrs;
using Shop.Infrastructure.Output;
using Shop.Modules.Inventory.Contracts;
using Shop.Modules.Ordering.Contracts;
using Shop.Modules.Payments.Contracts;

namespace Shop.Modules.Ordering.Application.Sagas;

/// <summary>The saga's own timeout message, scheduled when the payment starts.</summary>
public record PaymentTimedOut(Guid OrderId) : IEvent;

public enum ReservationStatus { Pending, Reserved, Failed }

/// <summary>Progress of one order line inside the saga state.</summary>
public sealed class OrderSagaLine
{
    public Guid ProductId { get; set; }
    public int Quantity { get; set; }
    public ReservationStatus Status { get; set; }
    public decimal Amount { get; set; }
}

/// <summary>
/// Classic saga: a process spanning several asynchronous steps, each in its own transaction.
/// It cannot be undone by one DB rollback, so on failure it sends <b>compensating</b> commands.
///
/// Written like an aggregate: handlers only change state and <b>record</b> outgoing messages (<c>Send</c>, <c>Schedule</c>, …);
/// the runtime sends them after the handler, in the same unit of work as the saved state. Nothing is returned.
/// The state is stored as JSON in the generic saga table (the library default). Correlation: messages carry <c>OrderId</c>.
/// </summary>
public sealed class OrderSaga : Saga
{
    public static readonly TimeSpan PaymentTimeout = TimeSpan.FromSeconds(3);

    /// <summary>Saga-local schedule key — the runtime scopes it to this saga instance.</summary>
    private const string TimeoutKey = "payment-timeout";

    public Guid Id { get; private set; }
    public Guid CustomerId { get; private set; }
    public List<OrderSagaLine> Lines { get; private set; } = [];
    public string Step { get; private set; } = "";
    public int PaymentAttempts { get; private set; }
    public string? FailureReason { get; private set; }

    /// <summary>Computed, so it is neither serialized nor mapped.</summary>
    public decimal Amount => Lines.Sum(l => l.Amount);

    /// <summary>Like a static Handle on an aggregate: creates the saga and records the first commands — one reservation per line (fan-out).</summary>
    public static OrderSaga Start(OrderPlaced e)
    {
        var saga = new OrderSaga { Id = e.OrderId, CustomerId = e.CustomerId, Step = "reserving stock" };
        foreach (var line in e.Lines)
        {
            saga.Lines.Add(new OrderSagaLine { ProductId = line.ProductId, Quantity = line.Quantity });
            saga.Send(new ReserveStock(line.ProductId, e.OrderId, line.Quantity));
        }

        return saga;
    }

    public void Handle(StockReserved e)
    {
        var line = Line(e.ProductId);
        line.Status = ReservationStatus.Reserved;
        line.Amount = e.Amount;
        ContinueWhenAllReplied();
    }

    public void Handle(StockReservationFailed e)
    {
        Line(e.ProductId).Status = ReservationStatus.Failed;
        FailureReason ??= e.Reason;
        ContinueWhenAllReplied();
    }

    public void Handle(PaymentCompleted e)
    {
        CancelSchedule(TimeoutKey);
        Send(new ConfirmOrder(Id));
        MarkCompleted(); // a completed saga is deleted; the recorded messages are still sent
    }

    public void Handle(PaymentFailed e)
    {
        CancelSchedule(TimeoutKey);
        Compensate($"payment declined: {e.Reason}");
    }

    public void Handle(PaymentTimedOut e) => Compensate("the payment gateway did not respond in time");

    public void Handle(RetryPayment command)
    {
        if (Step == "payment") RequestPayment();
    }

    /// <summary>A late message for a saga that no longer exists (e.g. a timeout that could not be cancelled in time).</summary>
    public static void NotFound(PaymentTimedOut e) =>
        Narrator.Trace($"PaymentTimedOut for {Narrator.Short(e.OrderId)} — the saga no longer exists, ignoring");

    /// <summary>Fan-in: continue only once every reservation has answered.</summary>
    private void ContinueWhenAllReplied()
    {
        if (Lines.Any(l => l.Status == ReservationStatus.Pending)) return;

        if (FailureReason is not null) Compensate(FailureReason);
        else RequestPayment();
    }

    private void RequestPayment()
    {
        Step = "payment";
        PaymentAttempts++;

        // The saga timeout is a scheduled message with a key: scheduling again replaces it, the payment result cancels it.
        Schedule(new PaymentTimedOut(Id), PaymentTimeout, TimeoutKey);
        Send(new ChargePayment(Id, CustomerId, Amount));
    }

    /// <summary>Compensation: release what was reserved and cancel the order.</summary>
    private void Compensate(string reason)
    {
        foreach (var line in Lines.Where(l => l.Status == ReservationStatus.Reserved))
            Send(new ReleaseStock(line.ProductId, Id, line.Quantity));

        Send(new CancelOrder(Id, reason));
        MarkCompleted();
    }

    private OrderSagaLine Line(Guid productId) => Lines.Single(l => l.ProductId == productId);
}
