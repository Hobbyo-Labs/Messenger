using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

/// <summary>
/// The rows of one local queue (or of all transports) an instance holds: claimed and waiting, or running. Its workers take them in claim
/// order; it holds at most <c>capacity</c> rows and wakes the agent up when it has drained to half. Rows that wait longer than a third of
/// <c>LockDuration</c> (behind a slow row) are given back — another instance may take them — and the lane takes no new rows while one of its
/// rows still runs; so a lock only expires when its instance died or stalled.
/// <para>
/// Workers never die: a failure of a row (even of its failure handling) is logged and the row is left to its lock's expiry; a worker that
/// stopped unexpectedly anyway is restarted.
/// </para>
/// </summary>
internal sealed class DurableLane
{
    private readonly Func<OutboxMessageRow, CancellationToken, Task> _process;
    private readonly Action _wakeUp;
    private readonly ILogger _logger;
    private readonly CancellationToken _stopping;
    private readonly Channel<OutboxMessageRow> _rows = Channel.CreateUnbounded<OutboxMessageRow>(new UnboundedChannelOptions { SingleWriter = true });
    private readonly ConcurrentDictionary<Guid, long> _waiting = new(); // row id → claimed at (Unix ms)
    private readonly ConcurrentDictionary<string, byte> _destinations = new(StringComparer.Ordinal);
    private readonly int _capacity;
    private readonly int _parallelism;
    private int _held;
    private int _running;
    private volatile bool _gaveBack;
    private Task _completion = Task.CompletedTask;

    public DurableLane(
        string name, int parallelism, int capacity, Func<OutboxMessageRow, CancellationToken, Task> process, Action wakeUp, ILogger logger,
        CancellationToken stopping)
    {
        Name = name;
        _parallelism = parallelism;
        _capacity = capacity;
        _process = process;
        _wakeUp = wakeUp;
        _logger = logger;
        _stopping = stopping;
    }

    public string Name { get; }

    public Task Completion => _completion;

    /// <summary>
    /// How many more rows the lane takes. None while rows were given back and one of its rows still runs (the lane is congested) — derived,
    /// not latched: once nothing runs, the lane takes rows again.
    /// </summary>
    public int Room => _gaveBack && Volatile.Read(ref _running) > 0 ? 0 : _capacity - Volatile.Read(ref _held);

    public IEnumerable<string> Destinations => _destinations.Keys;

    public DurableLane Start()
    {
        _completion = Task.WhenAll(Enumerable.Range(0, _parallelism).Select(i => Task.Run(() => SuperviseAsync(i))));
        return this;
    }

    public void Enqueue(OutboxMessageRow row, long claimedAt)
    {
        Interlocked.Increment(ref _held);
        _destinations.TryAdd(row.Destination, 0);
        _waiting[row.Id] = claimedAt;
        _rows.Writer.TryWrite(row);
    }

    /// <summary>Takes the rows claimed before <paramref name="claimedBefore"/> that have not started out of the lane (to be released).</summary>
    public Guid[] TakeStale(long claimedBefore)
    {
        var stale = _waiting.Where(w => w.Value < claimedBefore).Select(w => w.Key).Where(id => _waiting.TryRemove(id, out _)).ToArray();
        if (stale.Length > 0)
        {
            _gaveBack = true;
            Interlocked.Add(ref _held, -stale.Length);
        }

        return stale;
    }

    public void Complete() => _rows.Writer.TryComplete();

    /// <summary>Rows that never started (after <see cref="Complete"/> and the workers stopped).</summary>
    public Guid[] Drain() => TakeStale(long.MaxValue);

    private async Task SuperviseAsync(int worker)
    {
        while (true)
        {
            try
            {
                await RunAsync();
                return;
            }
            catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
            {
                return; // the rest is released by the agent
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker {Worker} of durable lane {Lane} stopped unexpectedly, restarting it", worker, Name);
            }
        }
    }

    private async Task RunAsync()
    {
        while (await _rows.Reader.WaitToReadAsync(_stopping))
        {
            while (!_stopping.IsCancellationRequested && _rows.Reader.TryRead(out var row))
            {
                if (!_waiting.TryRemove(row.Id, out _)) continue; // given back meanwhile

                Interlocked.Increment(ref _running);
                try
                {
                    await _process(row, _stopping);
                }
                catch (Exception ex) when (!(ex is OperationCanceledException && _stopping.IsCancellationRequested))
                {
                    // even the failure handling failed (e.g. the database is down): the row keeps its lock until it expires, then it is
                    // claimed again (as an interrupted attempt) — the worker goes on with the next row
                    _logger.LogError(ex, "Outbox row {Id} failed and its failure could not be recorded; it is retried after its lock expires", row.Id);
                }
                finally
                {
                    Interlocked.Decrement(ref _running);
                    _gaveBack = false;
                    if (Interlocked.Decrement(ref _held) <= _capacity / 2) _wakeUp();
                }
            }
        }
    }
}
