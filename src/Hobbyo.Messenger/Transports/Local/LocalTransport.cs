using System.Collections.Concurrent;
using System.Threading.Channels;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Ordering;
using Hobbyo.Messenger.Scheduling;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Transports.Local;

/// <summary>
/// Non-durable in-process transport: queue = <see cref="Channel{T}"/>, N workers per queue.
/// Messages are processed asynchronously in a new scope — the same semantics as an external transport.
/// <para>
/// Envelopes with an <see cref="Envelope.OrderingKey"/> go to one of the queue's partitions (one per <c>MaxParallelism</c> slot, one worker each),
/// so the same key is processed in send order; a retry is waited out in the partition (head-of-line), not rescheduled.
/// Ordered and unordered work share the queue's <c>MaxParallelism</c>.
/// </para>
/// </summary>
public sealed class LocalTransport(
    MessengerOptions options,
    IEnvelopeReceiver receiver,
    IMessageScheduler scheduler,
    TimeProvider time,
    ILogger<LocalTransport> logger) : ITransport
{
    private readonly ConcurrentDictionary<string, LocalQueue> _queues = new(StringComparer.OrdinalIgnoreCase);
    private CancellationTokenSource? _stopping;

    public string Scheme => "local";

    public TransportCapabilities Capabilities => TransportCapabilities.OrderedPartitions;

    public ValueTask SendAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        var queue = GetQueue(envelope.Destination!.Host);
        return envelope.OrderingKey is { } key
            ? queue.Partition(key, _stopping?.Token).Writer.WriteAsync(envelope, cancellationToken)
            : queue.Channel.Writer.WriteAsync(envelope, cancellationToken);
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        lock (_queues)
        {
            _stopping ??= new CancellationTokenSource();
            foreach (var queue in _queues.Values) queue.Start(_stopping.Token);
        }

        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        LocalQueue[] queues;
        lock (_queues)
        {
            queues = _queues.Values.ToArray();
            _stopping?.Cancel();
        }

        await Task.WhenAll(queues.Select(q => q.Completion)).WaitAsync(cancellationToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private LocalQueue GetQueue(string name)
    {
        if (_queues.TryGetValue(name, out var existing)) return existing;

        lock (_queues)
        {
            if (_queues.TryGetValue(name, out existing)) return existing;

            var queue = new LocalQueue(options.Local.GetQueue(name), this);
            _queues[name] = queue;
            if (_stopping is not null) queue.Start(_stopping.Token);
            return queue;
        }
    }

    /// <summary>Ordered processing: retries are waited out here, so later envelopes with the same key stay behind this one.</summary>
    private async Task ProcessInOrderAsync(Envelope envelope, SemaphoreSlim slots, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                ReceiveOutcome outcome;
                await slots.WaitAsync(cancellationToken);
                try
                {
                    outcome = await receiver.ReceiveAsync(envelope, cancellationToken);
                }
                finally
                {
                    slots.Release();
                }

                if (outcome.Result != ReceiveResult.Retry) return;
                await Task.Delay(outcome.RetryDelay, time, cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Local queue failed to process {Envelope}", envelope);
        }
    }

    private async Task ProcessAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        try
        {
            var outcome = await receiver.ReceiveAsync(envelope, cancellationToken);
            if (outcome.Result == ReceiveResult.Retry)
            {
                envelope.DueAt = time.GetUtcNow() + outcome.RetryDelay;
                envelope.ScheduleKey = null;
                await scheduler.ScheduleAsync(envelope, cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Local queue failed to process {Envelope}", envelope);
        }
    }

    private sealed class LocalQueue(LocalQueueOptions options, LocalTransport transport)
    {
        private readonly int _parallelism = Math.Max(1, options.MaxParallelism);
        private readonly Lock _partitionsLock = new();
        private Task[] _workers = [];
        private Channel<Envelope>[]? _partitions;
        private Task[] _partitionWorkers = [];

        public Channel<Envelope> Channel { get; } = System.Threading.Channels.Channel.CreateUnbounded<Envelope>(new UnboundedChannelOptions
        {
            SingleReader = options.MaxParallelism == 1,
        });

        /// <summary>Caps ordered + unordered processing at <c>MaxParallelism</c>.</summary>
        public SemaphoreSlim Slots { get; } = new(Math.Max(1, options.MaxParallelism));

        public Task Completion => Task.WhenAll(_workers.Concat(_partitionWorkers));

        public void Start(CancellationToken stopping)
        {
            lock (_partitionsLock)
            {
                if (_partitions is not null && _partitionWorkers.Length == 0)
                    _partitionWorkers = StartWorkers(_partitions.Select(p => (Func<Task>)(() => WorkPartitionAsync(p, stopping))));
            }

            if (_workers.Length > 0) return;

            _workers = StartWorkers(Enumerable.Range(0, _parallelism).Select(_ => (Func<Task>)(() => WorkAsync(stopping))));
        }

        /// <summary>The partition of an ordering key (created on the first ordered envelope).</summary>
        public Channel<Envelope> Partition(string key, CancellationToken? stopping)
        {
            lock (_partitionsLock)
            {
                if (_partitions is null)
                {
                    _partitions = Enumerable.Range(0, _parallelism)
                        .Select(_ => System.Threading.Channels.Channel.CreateUnbounded<Envelope>(new UnboundedChannelOptions { SingleReader = true }))
                        .ToArray();
                    if (stopping is { } token)
                        _partitionWorkers = StartWorkers(_partitions.Select(p => (Func<Task>)(() => WorkPartitionAsync(p, token))));
                }

                return _partitions[OrderingPartitioner.Partition(key, _parallelism)];
            }
        }

        private static Task[] StartWorkers(IEnumerable<Func<Task>> workers)
        {
            // Queues start lazily on the first send — do not let workers inherit the sender's execution context
            // (Activity.Current, AsyncLocals of the running handler).
            using (ExecutionContext.SuppressFlow())
                return workers.Select(work => Task.Run(work, CancellationToken.None)).ToArray();
        }

        private async Task WorkAsync(CancellationToken stopping)
        {
            try
            {
                await foreach (var envelope in Channel.Reader.ReadAllAsync(stopping))
                {
                    await Slots.WaitAsync(stopping);
                    try
                    {
                        await transport.ProcessAsync(envelope, stopping);
                    }
                    finally
                    {
                        Slots.Release();
                    }
                }
            }
            catch (OperationCanceledException) when (stopping.IsCancellationRequested)
            {
            }
        }

        private async Task WorkPartitionAsync(Channel<Envelope> partition, CancellationToken stopping)
        {
            try
            {
                await foreach (var envelope in partition.Reader.ReadAllAsync(stopping))
                    await transport.ProcessInOrderAsync(envelope, Slots, stopping);
            }
            catch (OperationCanceledException) when (stopping.IsCancellationRequested)
            {
            }
        }
    }
}

/// <summary>Startup check: every handler's local queue (<see cref="LocalTransportOptions.AssignQueue"/>) has a valid name (MSG013).</summary>
internal sealed class LocalQueueValidator(MessengerOptions options) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        foreach (var handler in handlers.Where(h => !h.IsInlineOnly))
        {
            if (LocalTransportOptions.ValidateQueueName(options.Local.QueueFor(handler)) is { } error)
                diagnostics.Error(DiagnosticCodes.InvalidQueueName, $"Handler {handler}: {error}.");
        }
    }
}
