using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Cqrs.Sagas;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Application.Sagas;
using Shop.Modules.Ordering.Contracts;
using Shop.Modules.Ordering.Domain;
using Shop.Modules.Payments.Infrastructure;

namespace Shop.Scenarios;

/// <summary>What the scenarios use: the "API" (PlaceOrder, RetryPayment), a DB view of the state, and demo-only hooks.</summary>
public sealed class ShopClient(IServiceProvider services)
{
    public MessageTracker Tracker { get; } = services.GetRequiredService<MessageTracker>();

    public PaymentGateway Gateway { get; } = services.GetRequiredService<PaymentGateway>();

    public InMemoryDeadLetterQueue DeadLetters { get; } = (InMemoryDeadLetterQueue)services.GetRequiredService<IDeadLetterQueue>();

    public IServiceProvider Services => services;

    /// <summary>
    /// PlaceOrder is the only synchronous call (like an HTTP endpoint); the rest runs asynchronously — the tracker waits for it.
    /// The client sends an empty id, <c>[Generated]</c> assigns a new one.
    /// </summary>
    public async Task<Guid> PlaceOrderAsync(Guid customerId, params (Guid ProductId, int Quantity)[] lines)
    {
        Order order = null!;
        await Tracker.TrackAsync(async () =>
        {
            await using var scope = services.CreateAsyncScope();
            var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
            var command = new PlaceOrder(Guid.Empty, customerId, [.. lines.Select(l => new OrderLine(l.ProductId, l.Quantity))]);
            order = await bus.InvokeAsync<Order>(command);
        });
        return order.Id;
    }

    /// <summary>Sends a command asynchronously (like a support tool would) and waits for its cascade.</summary>
    public Task SendAsync(object command) => Tracker.TrackAsync(async () =>
    {
        await using var scope = services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IMessageBus>().SendAsync(command);
    });

    public async Task ShowStateAsync(Guid orderId)
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        var order = await db.Orders.AsNoTracking().SingleAsync(o => o.Id == orderId);
        var productIds = order.Lines.Select(l => l.ProductId).ToList();
        var products = await db.Products.AsNoTracking().Where(p => productIds.Contains(p.Id)).ToDictionaryAsync(p => p.Id);
        var wallet = await db.Wallets.AsNoTracking().SingleAsync(w => w.Id == order.CustomerId);
        var saga = await FindSagaAsync(scope.ServiceProvider, orderId);

        Narrator.Result($"order: {order.Status}{(order.CancelReason is { } reason ? $" ({reason})" : "")}");
        foreach (var line in order.Lines)
        {
            var product = products[line.ProductId];
            Narrator.Result($"stock {product.Name}: {product.Available} available, {product.Reserved} reserved");
        }

        Narrator.Result($"wallet {wallet.Owner}: {wallet.Balance:0.##}");
        Narrator.Result(saga is null ? "saga: completed and deleted" : $"saga: running (step: {saga.Step}, payment attempts: {saga.PaymentAttempts})");
    }

    /// <summary>Loads the saga through the configured store — wherever it currently lives (JSON table, entity table, mid-migration).</summary>
    private static async Task<OrderSaga?> FindSagaAsync(IServiceProvider scope, Guid orderId)
    {
        var store = scope.GetRequiredService<SagaStoreProvider>().Create(scope, typeof(OrderSaga));
        var loaded = await store.LoadAsync(typeof(OrderSaga), SagaAssociation.FormatValue(orderId), CancellationToken.None);
        return (OrderSaga?)loaded?.Saga;
    }
}
