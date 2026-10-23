using System.Collections.Concurrent;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Transports;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

public record UnversionedSagaStarted(Guid Id) : IEvent;
public record UnversionedSagaTouched(Guid UnversionedId) : IEvent;

/// <summary>JSON by default (other hosts of this assembly); the EF002 test stores it as an entity without a concurrency token.</summary>
[JsonSagaStorage]
public sealed class UnversionedSaga : Saga
{
    public Guid Id { get; set; }

    public static UnversionedSaga Start(UnversionedSagaStarted e) => new() { Id = e.Id };

    public void Handle(UnversionedSagaTouched e)
    {
    }
}

public sealed class UnversionedSagaDb(DbContextOptions<UnversionedSagaDb> options) : DbContext(options)
{
    public DbSet<UnversionedSaga> Sagas => Set<UnversionedSaga>(); // no HasSagaVersion()
}

public sealed class CapturingLoggerProvider : ILoggerProvider
{
    public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();

    public ILogger CreateLogger(string categoryName) => new Logger(this);

    public void Dispose()
    {
    }

    private sealed class Logger(CapturingLoggerProvider provider) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            provider.Entries.Enqueue((logLevel, formatter(state, exception)));
    }
}

public sealed class FakeRemoteTransport : ITransport
{
    public string Scheme => "fake";

    public ValueTask SendAsync(Envelope envelope, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

public class StartupChecksEfTests
{
    private static async Task<CapturingLoggerProvider> StartWithTransportAsync(bool durable, bool remoteTransport)
    {
        var logs = new CapturingLoggerProvider();
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders().AddProvider(logs);
        builder.Services.AddDbContext<TestDb>(o => o.UseSqlite($"Data Source=ef-checks-{Guid.NewGuid():N};Mode=Memory;Cache=Shared"));
        if (remoteTransport) builder.Services.AddSingleton<ITransport, FakeRemoteTransport>();
        builder.Services
            .AddMessenger(o => o.Discovery.ClearConventions())
            .AddEntityFrameworkCore<TestDb>(o =>
            {
                if (durable) o.UseDurableMessaging(d => d.RunAgent = false);
            });

        using var host = builder.Build();
        await host.StartAsync();
        await host.StopAsync();
        return logs;
    }

    private static bool HasEf001(CapturingLoggerProvider logs) =>
        logs.Entries.Any(e => e.Level == LogLevel.Warning && e.Message.Contains(EfDiagnosticCodes.NonDurableOutbox, StringComparison.Ordinal));

    // rec 1: a remote transport without durable messaging is a dual write — warn at startup
    [Fact]
    public async Task A_remote_transport_without_durable_messaging_is_reported()
    {
        var logs = await StartWithTransportAsync(durable: false, remoteTransport: true);
        var warning = Assert.Single(logs.Entries, e => e.Message.Contains(EfDiagnosticCodes.NonDurableOutbox, StringComparison.Ordinal));
        Assert.Equal(LogLevel.Warning, warning.Level);
        Assert.Contains("fake", warning.Message);
        Assert.Contains("UseDurableMessaging", warning.Message);

        Assert.False(HasEf001(await StartWithTransportAsync(durable: true, remoteTransport: true)));
        Assert.False(HasEf001(await StartWithTransportAsync(durable: false, remoteTransport: false)));
    }

    // T4-17: an entity-stored saga without a concurrency token would silently lose updates — refuse to start
    [Fact]
    public async Task An_entity_stored_saga_without_a_concurrency_token_fails_at_startup()
    {
        await using var keeper = new SqliteConnection($"Data Source=ef-unversioned-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddDbContext<UnversionedSagaDb>(o => o.UseSqlite(keeper.ConnectionString));
        builder.Services.AddSingleton<StackJournal>();
        builder.Services
            .AddMessenger(o => o.Discovery.ClearConventions().IncludeAssemblyOf<StartupChecksEfTests>()) // sagas are found by scanning
            .AddEntityFrameworkCore<UnversionedSagaDb>()
            .AddCqrs(o => o.SagaStorage.For<UnversionedSaga>().UseEntityStore());

        using var host = builder.Build();
        var error = await Assert.ThrowsAsync<MessengerConfigurationException>(() => host.StartAsync());

        var message = Assert.Single(error.Errors, e => e.Contains(EfDiagnosticCodes.MissingSagaConcurrencyToken, StringComparison.Ordinal));
        Assert.Contains(nameof(UnversionedSaga), message);
        Assert.Contains("HasSagaVersion()", message);
    }
}
