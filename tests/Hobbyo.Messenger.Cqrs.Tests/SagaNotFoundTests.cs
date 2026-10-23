using System.Collections.Concurrent;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Hobbyo.Messenger.Cqrs.Tests;

public record StrictStarted(Guid StrictId) : IEvent;
public record StrictPing(Guid StrictId) : IEvent;
public record StrictLate(Guid StrictId) : IEvent;

/// <summary>Every message must find the saga — except a late one, which is expected after completion.</summary>
[JsonSagaStorage]
[SagaNotFound(SagaNotFoundBehavior.Throw)]
public sealed class StrictSaga : Saga
{
    public Guid Id { get; set; }

    public static StrictSaga Start(StrictStarted e) => new() { Id = e.StrictId };

    public void Handle(StrictPing e) { }

    [SagaNotFound(SagaNotFoundBehavior.Ignore)]
    public void Handle(StrictLate e) { }
}

/// <summary>Collects log entries of the host (the test host clears the default providers).</summary>
public sealed class CapturingLoggerProvider : ILoggerProvider
{
    public ConcurrentQueue<(string Category, LogLevel Level, string Message)> Entries { get; } = new();

    public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);

    public void Dispose() { }

    private sealed class Logger(CapturingLoggerProvider provider, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            provider.Entries.Enqueue((category, logLevel, formatter(state, exception)));
    }
}

public class SagaNotFoundTests
{
    private static Task<CqrsTestHost> StartAsync(FakeTimeProvider time, CapturingLoggerProvider logs, Action<CqrsOptions>? cqrs = null) =>
        CqrsTestHost.StartAsync(
            o => o.Discovery.AddHandler(typeof(ReserveItemsHandler)),
            cqrs: cqrs,
            services: s =>
            {
                s.AddSingleton<TimeProvider>(time);
                s.AddSingleton<ILoggerProvider>(logs);
                s.AddLogging(b => b.SetMinimumLevel(LogLevel.Debug));
            });

    private static IEnumerable<(LogLevel Level, string Message)> NotFoundLogs(CapturingLoggerProvider logs, string saga) =>
        logs.Entries.Where(e => e.Category == typeof(SagaMiddleware).FullName && e.Message.StartsWith($"No {saga} found", StringComparison.Ordinal))
            .Select(e => (e.Level, e.Message));

    private static Task PublishAsync(CqrsTestHost host, params object[] messages) =>
        host.InScopeAsync(async sp =>
        {
            foreach (var message in messages)
                await sp.GetRequiredService<IMessageBus>().PublishAsync(message);
        });

    /// <summary>Retries of a failed message wait on the fake clock (the tracker is not idle meanwhile): advance it until it is dead-lettered.</summary>
    private static async Task RunRetriesUntilDeadLetteredAsync<TMessage>(CqrsTestHost host, FakeTimeProvider time)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!host.Tracker.DeadLettered.Any(p => p.Envelope.Message is TMessage) && DateTime.UtcNow < deadline)
        {
            time.Advance(TimeSpan.FromSeconds(10));
            await Task.Delay(10);
        }
    }

    [Fact]
    public async Task Missing_saga_without_NotFound_is_a_warning_by_default()
    {
        var logs = new CapturingLoggerProvider();
        await using var host = await StartAsync(new FakeTimeProvider(DateTimeOffset.UtcNow), logs);

        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new PaymentReminder(Guid.NewGuid())).AsTask());

        Assert.Single(tracker.ProcessedMessages<PaymentReminder>()); // acknowledged
        Assert.Empty(tracker.DeadLettered);
        Assert.Equal(LogLevel.Warning, Assert.Single(NotFoundLogs(logs, nameof(OrderSaga))).Level);
    }

    [Fact]
    public async Task Ignore_logs_only_at_debug_level()
    {
        var logs = new CapturingLoggerProvider();
        await using var host = await StartAsync(new FakeTimeProvider(DateTimeOffset.UtcNow), logs, o => o.SagaNotFound = SagaNotFoundBehavior.Ignore);

        var tracker = await host.TrackAsync(bus => bus.PublishAsync(new PaymentReminder(Guid.NewGuid())).AsTask());

        Assert.Single(tracker.ProcessedMessages<PaymentReminder>());
        Assert.Equal(LogLevel.Debug, Assert.Single(NotFoundLogs(logs, nameof(OrderSaga))).Level);
    }

    [Fact]
    public async Task Throw_retries_the_message_and_then_dead_letters_it()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(time, new CapturingLoggerProvider(), o => o.SagaNotFound = SagaNotFoundBehavior.Throw);

        await PublishAsync(host, new PaymentReminder(Guid.NewGuid()));
        await RunRetriesUntilDeadLetteredAsync<PaymentReminder>(host, time);

        var failed = host.Tracker.Processed.Where(p => p.Envelope.Message is PaymentReminder).ToArray();
        Assert.Equal(4, failed.Length); // first attempt + 3 retries with cooldown
        Assert.All(failed, p => Assert.IsType<SagaNotFoundException>(p.Exception));
        Assert.Single(host.Tracker.DeadLettered, p => p.Envelope.Message is PaymentReminder);
    }

    [Fact]
    public async Task NotFound_method_wins_over_Throw()
    {
        await using var host = await StartAsync(new FakeTimeProvider(DateTimeOffset.UtcNow), new CapturingLoggerProvider(),
            o => o.SagaNotFound = SagaNotFoundBehavior.Throw);
        var missing = new OrderTimedOut(Guid.NewGuid());

        var tracker = await host.TrackAsync(bus => bus.PublishAsync(missing).AsTask());

        Assert.Equal([missing], host.Get<SagaJournal>().NotFound);
        Assert.Empty(tracker.DeadLettered);
    }

    [Fact]
    public async Task Attribute_on_the_saga_and_on_the_handler_overrides_the_global_option()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var logs = new CapturingLoggerProvider();
        await using var host = await StartAsync(time, logs); // global: Warn

        await PublishAsync(host, new StrictLate(Guid.NewGuid()), new StrictPing(Guid.NewGuid())); // method: Ignore; class: Throw
        await RunRetriesUntilDeadLetteredAsync<StrictPing>(host, time);

        Assert.Single(host.Tracker.DeadLettered, p => p.Envelope.Message is StrictPing);
        Assert.Single(host.Tracker.ProcessedMessages<StrictLate>()); // acknowledged, not retried
        Assert.Equal(LogLevel.Debug, Assert.Single(NotFoundLogs(logs, nameof(StrictSaga))).Level);
    }
}
