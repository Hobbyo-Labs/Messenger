using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Tests;

/// <summary>Host with the Messenger where only explicitly listed handlers are registered.</summary>
public sealed class TestHost : IAsyncDisposable
{
    private readonly IHost _host;

    private TestHost(IHost host) => _host = host;

    public IServiceProvider Services => _host.Services;

    public MessageTracker Tracker => Services.GetRequiredService<MessageTracker>();

    public static async Task<TestHost> StartAsync(Action<MessengerOptions> configure, Action<IServiceCollection>? services = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddMessenger(o =>
        {
            o.Discovery.ClearConventions().IncludeAssemblyOf<TestHost>();
            configure(o);
        }).AddTracking();
        services?.Invoke(builder.Services);

        var host = builder.Build();
        await host.StartAsync();
        return new TestHost(host);
    }

    /// <summary>Runs the action in a new scope with an <see cref="IMessageBus"/> (like an HTTP request).</summary>
    public async Task<T> InScopeAsync<T>(Func<IMessageBus, Task<T>> action)
    {
        await using var scope = Services.CreateAsyncScope();
        return await action(scope.ServiceProvider.GetRequiredService<IMessageBus>());
    }

    public async Task InScopeAsync(Func<IMessageBus, Task> action)
    {
        await using var scope = Services.CreateAsyncScope();
        await action(scope.ServiceProvider.GetRequiredService<IMessageBus>());
    }

    /// <summary>Runs the action and waits for the asynchronous cascade to finish.</summary>
    public Task<MessageTracker> TrackAsync(Func<IMessageBus, Task> action) => Tracker.TrackAsync(() => InScopeAsync(action));

    public async ValueTask DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
    }
}
