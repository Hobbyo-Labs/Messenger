using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Hobbyo.Messenger.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

public sealed class DurableTestHost : IAsyncDisposable
{
    private readonly IHost _host;

    private DurableTestHost(IHost host) => _host = host;

    public IServiceProvider Services => _host.Services;

    public MessageTracker Tracker => Services.GetRequiredService<MessageTracker>();

    public Journal Journal => Services.GetRequiredService<Journal>();

    public DurableDeliveries Deliveries => Services.GetRequiredService<DurableDeliveries>();

    public static async Task<DurableTestHost> StartAsync(
        Action<DbContextOptionsBuilder> database,
        bool runAgent = true,
        int parallelism = 1,
        Journal? journal = null,
        Action<Configuration.MessengerOptions>? messenger = null,
        Action<IServiceCollection>? services = null,
        Action<DurableMessagingOptions>? durable = null,
        Func<HandlerDescriptor, bool>? transactionsFor = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddDbContext<DurableDb>(database);
        builder.Services.AddSingleton(journal ?? new Journal());
        builder.Services
            .AddMessenger(o =>
            {
                o.Discovery.ClearConventions()
                    .AddHandler(typeof(OrderHandler)).AddHandler(typeof(ShippingSubscriber)).AddHandler(typeof(BillingSubscriber))
                    .AddHandler(typeof(FlakyHandler)).AddHandler(typeof(PoisonHandler)).AddHandler(typeof(ReminderHandlers));
                o.Local.Queue("default", q => q.MaxParallelism = parallelism);
                o.ErrorHandling.On<InvalidOperationException>().Retry(1).RetryWithCooldown(TimeSpan.FromMilliseconds(100)).ThenDeadLetter();
                messenger?.Invoke(o);
            })
            .AddEntityFrameworkCore<DurableDb>(o =>
            {
                o.UseDurableMessaging(d =>
                {
                    d.PollingInterval = TimeSpan.FromMilliseconds(100);
                    d.RunAgent = runAgent;
                    d.TransportErrorHandling.Default.DeadLetterImmediately().RetryWithCooldown(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(100));
                    durable?.Invoke(d);
                });
                if (transactionsFor is not null) o.TransactionsFor(transactionsFor);
            })
            .AddTracking();
        services?.Invoke(builder.Services);

        var host = builder.Build();
        await using (var scope = host.Services.CreateAsyncScope())
            await scope.ServiceProvider.GetRequiredService<DurableDb>().Database.EnsureCreatedAsync();

        await host.StartAsync();
        return new DurableTestHost(host);
    }

    public async Task<T> InScopeAsync<T>(Func<IServiceProvider, Task<T>> action)
    {
        await using var scope = Services.CreateAsyncScope();
        return await action(scope.ServiceProvider);
    }

    public Task InScopeAsync(Func<IServiceProvider, Task> action) => InScopeAsync<object?>(async sp =>
    {
        await action(sp);
        return null;
    });

    public Task<T> DbAsync<T>(Func<DurableDb, Task<T>> query) => InScopeAsync(sp => query(sp.GetRequiredService<DurableDb>()));

    public Task<MessageTracker> TrackAsync(Func<IMessageBus, Task> action) =>
        Tracker.TrackAsync(() => InScopeAsync(sp => action(sp.GetRequiredService<IMessageBus>())));

    public async ValueTask DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
    }
}

public static class Eventually
{
    public static async Task TrueAsync(Func<Task<bool>> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(15));
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("The condition was not met in time.");
            await Task.Delay(50);
        }
    }
}
