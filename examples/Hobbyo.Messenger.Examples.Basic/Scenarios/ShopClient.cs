using CoffeeShop.Infrastructure.Security;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;
using Hobbyo.Messenger.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace CoffeeShop.Scenarios;

/// <summary>Plays the role of the HTTP layer: every call is a new DI scope (= request) with a signed-in user.</summary>
public sealed class ShopClient(IServiceProvider services)
{
    public IServiceProvider Services { get; } = services;

    public MessageTracker Tracker { get; } = services.GetRequiredService<MessageTracker>();

    /// <summary>Receipt from the first scenario; later scenarios refund, cancel and remind about this order.</summary>
    public OrderReceipt Receipt { get; set; } = null!;

    public async Task<T> AsAsync<T>(string user, bool staff, Func<IMessageBus, Task<T>> action)
    {
        await using var scope = Services.CreateAsyncScope();
        var current = scope.ServiceProvider.GetRequiredService<CurrentUser>();
        current.Name = user;
        current.IsStaff = staff;
        return await action(scope.ServiceProvider.GetRequiredService<IMessageBus>());
    }

    public Task AsAsync(string user, bool staff, Func<IMessageBus, Task> action) => AsAsync<object?>(user, staff, async bus =>
    {
        await action(bus);
        return null;
    });
}

public abstract class Scenario
{
    public abstract string Title { get; }

    public abstract string Description { get; }

    public abstract Task RunAsync(ShopClient shop);
}
