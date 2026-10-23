namespace Hobbyo.Messenger.Cqrs;

/// <summary>Typed CQRS facades over <see cref="IMessageBus"/>. They add no semantics, only type safety.</summary>
public interface ICommandBus
{
    /// <summary>Executes the command inline (same scope and transaction).</summary>
    Task ExecuteAsync(ICommand command, CancellationToken cancellationToken = default);

    Task<TResult> ExecuteAsync<TResult>(ICommand<TResult> command, CancellationToken cancellationToken = default);

    /// <summary>Enqueues the command for asynchronous processing (through the outbox).</summary>
    ValueTask EnqueueAsync(ICommand command, DeliveryOptions? options = null, CancellationToken cancellationToken = default);

    ValueTask ScheduleAsync(ICommand command, DateTimeOffset dueAt, string? key = null, CancellationToken cancellationToken = default);
}

public interface IQueryBus
{
    Task<TResult> QueryAsync<TResult>(IQuery<TResult> query, CancellationToken cancellationToken = default);
}

public interface IEventBus
{
    ValueTask PublishAsync(IEvent @event, DeliveryOptions? options = null, CancellationToken cancellationToken = default);
}
