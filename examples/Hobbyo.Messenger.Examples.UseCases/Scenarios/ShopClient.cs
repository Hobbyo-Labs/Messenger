using Hobbyo.Messenger;
using Hobbyo.Messenger.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Infrastructure.Security;
using Shop.Modules.Ordering.Application.UseCases;
using Shop.Modules.Payments.Infrastructure;

namespace Shop.Scenarios;

/// <summary>What the scenarios use: the "API" (one request = one scope), a DB view of the state, and demo-only hooks.</summary>
public sealed class ShopClient(IServiceProvider services)
{
    public MessageTracker Tracker { get; } = services.GetRequiredService<MessageTracker>();

    public PaymentGateway Gateway { get; } = services.GetRequiredService<PaymentGateway>();

    /// <summary>The order from the happy path — later scenarios query it.</summary>
    public Guid? LastConfirmedOrder { get; set; }

    /// <summary>
    /// One "HTTP request": a new scope with the signed-in customer. Exceptions are shown as the caller would see them.
    /// The tracker waits for the async subscribers too, so their output lands in the right scenario.
    /// </summary>
    public async Task<T?> RequestAsync<T>(Guid? customer, Func<IMessageBus, Task<T>> action)
    {
        await using var scope = services.CreateAsyncScope();
        scope.ServiceProvider.GetRequiredService<CurrentUser>().CustomerId = customer;
        var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();

        var result = default(T);
        try
        {
            await Tracker.TrackAsync(async () => result = await action(bus));
        }
        catch (Exception ex)
        {
            Narrator.Problem($"caller got {ex.GetType().Name}: {ex.Message}");
            await Tracker.WaitForIdleAsync();
        }

        return result;
    }

    /// <summary>The client sends some id; <c>[Generated]</c> replaces it with a server-generated one.</summary>
    public Task<Guid> PlaceOrderAsync(Guid customer, int quantity, Guid? clientOrderId = null) =>
        RequestAsync(customer, bus => bus.InvokeAsync<Guid>(new PlaceOrder(clientOrderId ?? Guid.Empty, SeedData.Catan, quantity)));

    public async Task ShowStateAsync(Guid orderId, Guid customer)
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        var order = await db.Orders.AsNoTracking().SingleOrDefaultAsync(o => o.Id == orderId);
        var product = await db.Products.AsNoTracking().SingleAsync(p => p.Id == SeedData.Catan);
        var wallet = await db.Wallets.AsNoTracking().SingleAsync(w => w.Id == customer);

        Narrator.Result(order is null ? "order: does not exist — nothing was stored" : $"order: {order.Status}");
        Narrator.Result($"stock {product.Name}: {product.Available} available, {product.Reserved} reserved");
        Narrator.Result($"wallet {wallet.Owner}: {wallet.Balance:0.##}");
    }

    /// <summary>Row counts and balances — compared before/after a failed request.</summary>
    public async Task<string> SnapshotAsync()
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        var product = await db.Products.AsNoTracking().SingleAsync(p => p.Id == SeedData.Catan);
        var wallets = await db.Wallets.AsNoTracking().OrderBy(w => w.Owner).Select(w => $"{w.Owner} {w.Balance:0.##}").ToListAsync();

        return $"orders {await db.Orders.CountAsync()}, my-orders rows {await db.MyOrders.CountAsync()}, " +
               $"customers {await db.Customers.CountAsync()}, e-mails {await db.CustomerEmails.CountAsync()} | " +
               $"Catan {product.Available}/{product.Reserved} | wallets {string.Join(", ", wallets)}";
    }

    /// <summary>Runs a request that is expected to fail and shows that the database did not change at all.</summary>
    public async Task ExpectRollbackAsync(Func<Task> request)
    {
        var before = await SnapshotAsync();
        await request();
        Narrator.Say($"before: {before}");
        Narrator.Say($"after:  {await SnapshotAsync()}");
        Narrator.Say($"messages sent to async subscribers: {Tracker.Dispatched.Count}");
    }
}
