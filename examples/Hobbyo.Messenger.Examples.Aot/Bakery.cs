using System.Collections.Concurrent;
using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;

namespace Bakery;

// --- messages (identities by convention: o.Identities.Namespace("Bakery", "bakery")) ---------------------------------------

/// <summary>Entry point: the use case. The order id is generated server-side ([Generated] at the root invoke).</summary>
public record PlaceOrder([Generated] Guid OrderId, string Customer, string[] Breads);

public record OpenOrder(Guid OrderId, string Customer) : ICommand;

public record AddLoaf(Guid OrderId, string Bread) : ICommand;

public abstract record OrderEvent : IEvent;

public sealed record OrderOpened(Guid OrderId, string Customer) : OrderEvent;

public sealed record LoafAdded(Guid OrderId, string Bread) : OrderEvent;

/// <summary>v2 of <c>bakery.order-placed</c>: knows the sales channel.</summary>
[MessageIdentity("bakery.order-placed", Version = 2)]
public sealed record OrderPlaced(Guid OrderId, int Loaves, string Channel) : IEvent;

/// <summary>v1, still in old payloads (stored before the deployment that added <see cref="OrderPlaced.Channel"/>).</summary>
[MessageIdentity("bakery.order-placed", Version = 1)]
public sealed record OrderPlacedV1(Guid OrderId, int Loaves) : IEvent;

public sealed class OrderPlacedUpcaster : IUpcaster<OrderPlacedV1, OrderPlaced>
{
    public OrderPlaced Upcast(OrderPlacedV1 message) => new(message.OrderId, message.Loaves, "phone");
}

/// <summary>Batches of one order are baked in send order (ordering by key), batches of different orders in parallel.</summary>
[OrderedBy(nameof(OrderId))]
public record BakeBatch(Guid OrderId, int Batch, int Loaves) : ICommand;

public record BatchBaked([property: SagaId] Guid OrderId, int Batch, string Oven) : IEvent;

/// <summary>A metadata value serialized as JSON (through the app's JsonSerializerContext).</summary>
public sealed record Origin(string Channel, int Terminal);

public static class BakeryMetadata
{
    public static readonly MetadataKey<string> Shift = new("shift");
    public static readonly MetadataKey<Guid> Oven = new("oven-id");
    public static readonly MetadataKey<Origin> Origin = new("origin");
}

// --- aggregate -------------------------------------------------------------------------------------------------------------------

public sealed class Order : Aggregate<Guid, OrderEvent>
{
    private Order() { }

    public string Customer { get; private set; } = "";

    public List<string> Loaves { get; } = [];

    public static Order Handle(OpenOrder command)
    {
        var order = new Order();
        order.Record(new OrderOpened(command.OrderId, command.Customer));
        return order;
    }

    public void Handle(AddLoaf command)
    {
        if (Loaves.Count >= 10) throw new InvalidOperationException("At most 10 loaves per order.");
        Record(new LoafAdded(Id, command.Bread));
    }

    protected override void Apply(OrderEvent @event)
    {
        switch (@event)
        {
            case OrderOpened opened:
                Id = opened.OrderId;
                Customer = opened.Customer;
                break;
            case LoafAdded added:
                Loaves.Add(added.Bread);
                break;
        }
    }
}

public sealed class OrderRepository : IEntityLoader<Order, Guid>, IEntityStore<Order>
{
    private readonly ConcurrentDictionary<Guid, Order> _orders = new();

    public ValueTask<Order?> FindAsync(Guid id, CancellationToken cancellationToken) => ValueTask.FromResult(_orders.GetValueOrDefault(id));

    public ValueTask AddAsync(Order entity, CancellationToken cancellationToken)
    {
        _orders[entity.Id] = entity;
        return ValueTask.CompletedTask;
    }
}

// --- use case ---------------------------------------------------------------------------------------------------------------------

/// <summary>Opens the order and adds the loaves in one scope; reacts inline to the aggregate's events; publishes OrderPlaced.</summary>
public sealed class PlaceOrderUseCase : UseCase<PlaceOrder, Guid>
{
    private int _loaves;

    public override async Task<Guid> ExecuteAsync(PlaceOrder input, IMessageContext context, CancellationToken cancellationToken)
    {
        await context.InvokeAsync(new OpenOrder(input.OrderId, input.Customer), cancellationToken);
        foreach (var bread in input.Breads)
            await context.InvokeAsync(new AddLoaf(input.OrderId, bread), cancellationToken);

        await context.PublishAsync(new OrderPlaced(input.OrderId, _loaves, "web"), cancellationToken: cancellationToken);
        return input.OrderId;
    }

    public void On(LoafAdded e) => _loaves++;
}

// --- saga -------------------------------------------------------------------------------------------------------------------------

/// <summary>Bakes an order in batches of two loaves (JSON saga store — its state goes through the app's JsonSerializerContext).</summary>
public sealed class BakingSaga : Saga
{
    public Guid Id { get; set; }

    public int Batches { get; set; }

    public List<int> Baked { get; set; } = [];

    public static BakingSaga Start(OrderPlaced e)
    {
        var saga = new BakingSaga { Id = e.OrderId, Batches = (e.Loaves + 1) / 2 };
        for (var batch = 1; batch <= saga.Batches; batch++)
            saga.Send(new BakeBatch(e.OrderId, batch, Math.Min(2, e.Loaves - (batch - 1) * 2)));
        return saga;
    }

    public void Handle(BatchBaked e, Journal journal)
    {
        Baked.Add(e.Batch);
        if (Baked.Count < Batches) return;

        journal.Completed(Id, Baked);
        MarkCompleted();
    }
}

// --- plain handlers and middleware ----------------------------------------------------------------------------------------------

[Handler]
public static class Oven
{
    /// <summary>Headers bound by [FromMetadata]: a typed Guid, an optional string and a JSON record.</summary>
    public static BatchBaked Handle(
        BakeBatch command,
        Envelope envelope,
        [FromMetadata("oven-id")] Guid ovenId,
        [FromMetadata("origin")] Origin origin,
        Journal journal,
        [FromMetadata("shift")] string? shift = null)
    {
        journal.Note($"bake {command.OrderId:N}/{command.Batch} key={envelope.OrderingKey} shift={shift ?? "-"} from={origin.Channel}#{origin.Terminal}");
        return new BatchBaked(command.OrderId, command.Batch, ovenId.ToString("N")[..8]);
    }
}

/// <summary>Counts every handled message (global middleware, created through ActivatorUtilities).</summary>
public sealed class CountingMiddleware(Journal journal) : IMessageMiddleware
{
    public ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        journal.Handled(context.Message.GetType().Name);
        return next(context);
    }
}

public sealed class Journal
{
    private readonly ConcurrentDictionary<string, int> _handled = new();
    private readonly ConcurrentDictionary<Guid, IReadOnlyList<int>> _completed = new();
    private readonly ConcurrentQueue<string> _notes = new();

    public IReadOnlyDictionary<string, int> HandledCounts => _handled;

    public IReadOnlyDictionary<Guid, IReadOnlyList<int>> CompletedSagas => _completed;

    public IEnumerable<string> Notes => _notes;

    public void Handled(string message) => _handled.AddOrUpdate(message, 1, (_, count) => count + 1);

    public void Completed(Guid orderId, IEnumerable<int> batches) => _completed[orderId] = batches.ToArray();

    public void Note(string note) => _notes.Enqueue(note);
}
