namespace Hobbyo.Messenger.Cqrs;

internal sealed class CqrsBuses(IMessageBus bus) : ICommandBus, IQueryBus, IEventBus
{
    public Task ExecuteAsync(ICommand command, CancellationToken cancellationToken = default) =>
        bus.InvokeAsync(command, cancellationToken);

    public Task<TResult> ExecuteAsync<TResult>(ICommand<TResult> command, CancellationToken cancellationToken = default) =>
        bus.InvokeAsync<TResult>(command, cancellationToken);

    public ValueTask EnqueueAsync(ICommand command, DeliveryOptions? options = null, CancellationToken cancellationToken = default) =>
        bus.SendAsync(command, options, cancellationToken);

    public ValueTask ScheduleAsync(ICommand command, DateTimeOffset dueAt, string? key = null, CancellationToken cancellationToken = default) =>
        bus.ScheduleAsync(command, dueAt, key, cancellationToken: cancellationToken);

    public Task<TResult> QueryAsync<TResult>(IQuery<TResult> query, CancellationToken cancellationToken = default) =>
        bus.InvokeAsync<TResult>(query, cancellationToken);

    public ValueTask PublishAsync(IEvent @event, DeliveryOptions? options = null, CancellationToken cancellationToken = default) =>
        bus.PublishAsync(@event, options, cancellationToken);
}
