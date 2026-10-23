using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Cqrs.Tests;

public sealed class CqrsTestHost : IAsyncDisposable
{
    private readonly IHost _host;

    private CqrsTestHost(IHost host) => _host = host;

    public IServiceProvider Services => _host.Services;

    public MessageTracker Tracker => Services.GetRequiredService<MessageTracker>();

    public T Get<T>() where T : notnull => Services.GetRequiredService<T>();

    /// <summary>Default configuration like in hobbyo: aggregates = subclasses of Aggregate&lt;&gt;, events via FlushEvents().</summary>
    public static async Task<CqrsTestHost> StartAsync(
        Action<MessengerOptions>? messenger = null,
        Action<CqrsOptions>? cqrs = null,
        Action<IServiceCollection>? services = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services
            .AddMessenger(o =>
            {
                o.Discovery.ClearConventions().IncludeAssemblyOf<CqrsTestHost>()
                    .AddHandler(typeof(EventQueries)).AddHandler(typeof(EventSubscribers));
                messenger?.Invoke(o);
            })
            .AddCqrs(o =>
            {
                o.Aggregates(t => t == typeof(Event)).DomainEventsFrom<IAggregate>(a => a.FlushEvents());
                o.SagaStorage.UseEntityStore(); // the saga tests inspect their in-memory repositories; JSON stores are covered by SagaStoreTests
                cqrs?.Invoke(o);
            })
            .AddTracking();

        builder.Services.AddSingleton<Journal>();
        builder.Services.AddSingleton<EventRepository>();
        builder.Services.AddSingleton<IEntityLoader<Event, Id<Event>>>(sp => sp.GetRequiredService<EventRepository>());
        builder.Services.AddSingleton<IEntityStore<Event>>(sp => sp.GetRequiredService<EventRepository>());
        SagaTestDomain.Register(builder.Services);
        AggregateBaseTestDomain.Register(builder.Services);
        SagaAssociationTestDomain.Register(builder.Services);
        SagaRecordingTestDomain.Register(builder.Services);
        services?.Invoke(builder.Services);

        var host = builder.Build();
        await host.StartAsync();
        return new CqrsTestHost(host);
    }

    public async Task<T> InScopeAsync<T>(Func<IServiceProvider, Task<T>> action)
    {
        await using var scope = Services.CreateAsyncScope();
        return await action(scope.ServiceProvider);
    }

    public async Task InScopeAsync(Func<IServiceProvider, Task> action)
    {
        await using var scope = Services.CreateAsyncScope();
        await action(scope.ServiceProvider);
    }

    public Task<MessageTracker> TrackAsync(Func<IMessageBus, Task> action) =>
        Tracker.TrackAsync(() => InScopeAsync(sp => action(sp.GetRequiredService<IMessageBus>())));

    public async ValueTask DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
    }
}
