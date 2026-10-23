using Hobbyo.Messenger.Delivery;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Scheduling;

/// <summary>
/// Holds messages scheduled for the future. The key (<see cref="Envelope.ScheduleKey"/>) makes it an upsert:
/// scheduling again with the same key replaces the previous entry; <see cref="CancelAsync"/> cancels it.
/// </summary>
public interface IMessageScheduler
{
    ValueTask ScheduleAsync(Envelope envelope, CancellationToken cancellationToken = default);

    ValueTask CancelAsync(string scheduleKey, CancellationToken cancellationToken = default);
}

/// <summary>Non-durable scheduler on top of <see cref="TimeProvider"/> (tests can advance time with FakeTimeProvider).</summary>
public sealed class InMemoryMessageScheduler(IServiceProvider services, TimeProvider time, ILogger<InMemoryMessageScheduler> logger)
    : IMessageScheduler, IDisposable
{
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);

    // The dispatcher depends on the scheduler — resolved lazily.
    private IEnvelopeDispatcher Dispatcher => field ??= services.GetRequiredService<IEnvelopeDispatcher>();

    public int Count
    {
        get
        {
            lock (_entries) return _entries.Count;
        }
    }

    public ValueTask ScheduleAsync(Envelope envelope, CancellationToken cancellationToken = default)
    {
        var key = envelope.ScheduleKey ?? $"envelope:{envelope.Id}";
        var delay = envelope.DueAt is { } dueAt ? dueAt - time.GetUtcNow() : TimeSpan.Zero;
        if (delay < TimeSpan.Zero) delay = TimeSpan.Zero;

        var entry = new Entry(key, envelope);
        lock (_entries)
        {
            if (_entries.Remove(key, out var previous))
                previous.Timer?.Dispose();

            _entries[key] = entry;
            // The callback waits for the lock, so Timer is assigned before FireAsync completes.
            entry.Timer = time.CreateTimer(_ => _ = FireAsync(entry), null, delay, Timeout.InfiniteTimeSpan);
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask CancelAsync(string scheduleKey, CancellationToken cancellationToken = default)
    {
        lock (_entries)
        {
            if (_entries.Remove(scheduleKey, out var entry))
                entry.Timer?.Dispose();
        }

        return ValueTask.CompletedTask;
    }

    private async Task FireAsync(Entry entry)
    {
        lock (_entries)
        {
            if (!_entries.TryGetValue(entry.Key, out var current) || !ReferenceEquals(current, entry))
                return; // replaced or cancelled in the meantime

            _entries.Remove(entry.Key);
            entry.Timer?.Dispose();
        }

        try
        {
            entry.Envelope.DueAt = null;
            await Dispatcher.DispatchAsync(entry.Envelope);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to dispatch scheduled {Envelope}", entry.Envelope);
        }
    }

    public void Dispose()
    {
        lock (_entries)
        {
            foreach (var entry in _entries.Values) entry.Timer?.Dispose();
            _entries.Clear();
        }
    }

    private sealed class Entry(string key, Envelope envelope)
    {
        public string Key { get; } = key;
        public Envelope Envelope { get; } = envelope;
        public ITimer? Timer { get; set; }
    }
}
