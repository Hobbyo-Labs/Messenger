using System.Collections.Concurrent;
using Hobbyo.Messenger.Observability;
using Hobbyo.Messenger.Transports;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Hobbyo.Messenger.Testing;

public sealed record ProcessedEnvelope(Envelope Envelope, ReceiveOutcome Outcome, Exception? Exception);

/// <summary>
/// Tracks in-flight messages so tests can wait until the whole asynchronous cascade has finished.
/// Messages scheduled for the future are not awaited (advance time with FakeTimeProvider).
/// </summary>
public sealed class MessageTracker : IMessengerObserver
{
    private readonly object _lock = new();
    private int _inFlight;
    private TaskCompletionSource _idle = NewIdleSource(completed: true);

    public ConcurrentQueue<Envelope> Dispatched { get; } = new();

    public ConcurrentQueue<Envelope> Scheduled { get; } = new();

    public ConcurrentQueue<ProcessedEnvelope> Processed { get; } = new();

    public IEnumerable<T> ProcessedMessages<T>() =>
        Processed.Where(p => p.Outcome.Result == ReceiveResult.Succeeded).Select(p => p.Envelope.Message).OfType<T>();

    public IEnumerable<T> DispatchedMessages<T>() => Dispatched.Select(e => e.Message).OfType<T>();

    public IEnumerable<ProcessedEnvelope> DeadLettered => Processed.Where(p => p.Outcome.Result == ReceiveResult.DeadLettered);

    public void Reset()
    {
        Dispatched.Clear();
        Scheduled.Clear();
        Processed.Clear();
    }

    /// <summary>Runs the action and waits until all sent messages (including cascaded ones) are processed.</summary>
    public async Task<MessageTracker> TrackAsync(Func<Task> action, TimeSpan? timeout = null)
    {
        Reset();
        await action();
        await WaitForIdleAsync(timeout);
        return this;
    }

    public Task WaitForIdleAsync(TimeSpan? timeout = null)
    {
        Task idle;
        lock (_lock) idle = _idle.Task;
        return idle.WaitAsync(timeout ?? TimeSpan.FromSeconds(10));
    }

    void IMessengerObserver.Dispatched(Envelope envelope)
    {
        Dispatched.Enqueue(envelope);
        if (envelope.Attempts > 0) return; // redelivery after a retry — already counted

        lock (_lock)
        {
            if (_inFlight++ == 0) _idle = NewIdleSource(completed: false);
        }
    }

    void IMessengerObserver.Scheduled(Envelope envelope) => Scheduled.Enqueue(envelope);

    void IMessengerObserver.Processed(Envelope envelope, ReceiveOutcome outcome, Exception? exception)
    {
        Processed.Enqueue(new ProcessedEnvelope(envelope, outcome, exception));
        if (outcome.Result == ReceiveResult.Retry) return;

        lock (_lock)
        {
            if (--_inFlight == 0) _idle.TrySetResult();
        }
    }

    private static TaskCompletionSource NewIdleSource(bool completed)
    {
        var source = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (completed) source.SetResult();
        return source;
    }
}

public static class MessageTrackerExtensions
{
    public static MessengerBuilder AddTracking(this MessengerBuilder builder)
    {
        builder.Services.TryAddSingleton<MessageTracker>();
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IMessengerObserver, MessageTracker>(sp => sp.GetRequiredService<MessageTracker>()));
        return builder;
    }
}
