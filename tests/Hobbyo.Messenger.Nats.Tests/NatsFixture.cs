using System.Collections.Concurrent;
using Hobbyo.Messenger.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Client.JetStream;
using Testcontainers.Nats;

namespace Hobbyo.Messenger.Nats.Tests;

/// <summary>One NATS server with JetStream for all tests (Testcontainers). Tests isolate themselves by a unique subject prefix and stream names.</summary>
public sealed class NatsFixture : IAsyncLifetime
{
    /// <summary>The NATS server image; CI runs the suite against every supported server version via <c>HOBBYO_NATS_IMAGE</c>.</summary>
    public static string Image { get; } = Environment.GetEnvironmentVariable("HOBBYO_NATS_IMAGE") is { Length: > 0 } image ? image : "nats:2.11";

    private readonly NatsContainer _container = new NatsBuilder(Image).Build();

    public string Url => _container.GetConnectionString();

    public Task InitializeAsync() => _container.StartAsync();

    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    /// <summary>A direct JetStream client for assertions on the server state.</summary>
    public async Task<(NatsConnection Connection, NatsJSContext Js)> ConnectAsync()
    {
        var connection = new NatsConnection(NatsOpts.Default with { Url = Url });
        await connection.ConnectAsync();
        return (connection, new NatsJSContext(connection));
    }
}

[CollectionDefinition(Name)]
public sealed class NatsCollection : ICollectionFixture<NatsFixture>
{
    public const string Name = "nats";
}

/// <summary>A unique namespace for one test: subject prefix and stream name never collide with other tests on the shared server.</summary>
public sealed record TestScope(string Prefix, string Stream)
{
    public static TestScope Create()
    {
        var id = Guid.NewGuid().ToString("N")[..8];
        return new TestScope($"t{id}", $"T{id}");
    }
}

/// <summary>A messenger host on NATS.</summary>
public sealed class NatsTestHost : IAsyncDisposable
{
    private readonly IHost _host;

    private NatsTestHost(IHost host) => _host = host;

    public IServiceProvider Services => _host.Services;

    public T Get<T>() where T : notnull => Services.GetRequiredService<T>();

    public static async Task<NatsTestHost> StartAsync(
        NatsFixture nats,
        TestScope scope,
        Action<MessengerOptions> messenger,
        Action<NatsMessengerOptions>? configure = null,
        string service = "service",
        bool ownsStream = true,
        Action<IServiceCollection>? services = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services
            .AddMessenger(o =>
            {
                o.Discovery.ClearConventions();
                messenger(o);
            })
            .AddNats(n =>
            {
                n.Url = nats.Url;
                n.ServiceName = service;
                n.SubjectPrefix = scope.Prefix;
                if (ownsStream) n.Stream(scope.Stream, $"{scope.Prefix}.>", s => s.InMemory = true);
                n.Consumers.MaxParallelism = 2;
                configure?.Invoke(n);
            });

        builder.Services.AddSingleton<Journal>();
        services?.Invoke(builder.Services);

        var host = builder.Build();
        await host.StartAsync();
        return new NatsTestHost(host);
    }

    public async Task SendAsync(object message, DeliveryOptions? options = null)
    {
        await using var scope = Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IMessageBus>().SendAsync(message, options);
    }

    public async Task PublishAsync(object message, DeliveryOptions? options = null)
    {
        await using var scope = Services.CreateAsyncScope();
        await scope.ServiceProvider.GetRequiredService<IMessageBus>().PublishAsync(message, options);
    }

    public async ValueTask DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
    }
}

/// <summary>What the handlers saw. Waits are bounded so a broken test fails instead of hanging.</summary>
public sealed class Journal
{
    private readonly ConcurrentQueue<(string Handler, Envelope Envelope)> _entries = new();

    public IReadOnlyList<(string Handler, Envelope Envelope)> Entries => _entries.ToArray();

    public void Add(string handler, Envelope envelope) => _entries.Enqueue((handler, envelope));

    public IEnumerable<Envelope> For(string handler) => Entries.Where(e => e.Handler == handler).Select(e => e.Envelope);

    public async Task WaitForAsync(Func<Journal, bool> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(15));
        while (!condition(this))
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("The expected messages did not arrive.");
            await Task.Delay(25);
        }
    }
}
