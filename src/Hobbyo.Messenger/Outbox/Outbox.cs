using Hobbyo.Messenger.Delivery;

namespace Hobbyo.Messenger.Outbox;

/// <summary>
/// Scoped buffer of outgoing messages. During processing messages are only "staged" and leave
/// only after the root processing completes successfully (<see cref="FlushAsync"/>).
/// A durable implementation (EF Core) writes to the DB in the same transaction as the domain changes.
/// </summary>
public interface IOutbox
{
    ValueTask StageAsync(Envelope envelope, CancellationToken cancellationToken);

    ValueTask StageCancellationAsync(string scheduleKey, CancellationToken cancellationToken);

    /// <summary>Sends everything staged (after commit).</summary>
    ValueTask FlushAsync(CancellationToken cancellationToken);

    /// <summary>Discards everything staged (after a failure).</summary>
    ValueTask DiscardAsync(CancellationToken cancellationToken);
}

/// <summary>Non-durable outbox — keeps operations in memory and hands them to the dispatcher on flush.</summary>
public sealed class InMemoryOutbox(IEnvelopeDispatcher dispatcher) : IOutbox
{
    private readonly List<OutboxOperation> _pending = [];

    public IReadOnlyList<OutboxOperation> Pending => _pending;

    public ValueTask StageAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        _pending.Add(new OutboxOperation.Dispatch(envelope));
        return ValueTask.CompletedTask;
    }

    public ValueTask StageCancellationAsync(string scheduleKey, CancellationToken cancellationToken)
    {
        _pending.Add(new OutboxOperation.CancelSchedule(scheduleKey));
        return ValueTask.CompletedTask;
    }

    public async ValueTask FlushAsync(CancellationToken cancellationToken)
    {
        while (_pending.Count > 0)
        {
            var batch = _pending.ToArray();
            _pending.Clear();

            foreach (var operation in batch)
            {
                switch (operation)
                {
                    case OutboxOperation.Dispatch dispatch:
                        await dispatcher.DispatchAsync(dispatch.Envelope, cancellationToken);
                        break;
                    case OutboxOperation.CancelSchedule cancel:
                        await dispatcher.CancelScheduledAsync(cancel.ScheduleKey, cancellationToken);
                        break;
                }
            }
        }
    }

    public ValueTask DiscardAsync(CancellationToken cancellationToken)
    {
        _pending.Clear();
        return ValueTask.CompletedTask;
    }
}

public abstract record OutboxOperation
{
    public sealed record Dispatch(Envelope Envelope) : OutboxOperation;

    public sealed record CancelSchedule(string ScheduleKey) : OutboxOperation;
}
