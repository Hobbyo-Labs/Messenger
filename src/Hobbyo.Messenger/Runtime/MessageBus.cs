namespace Hobbyo.Messenger.Runtime;

/// <summary>
/// Scoped implementation of <see cref="IMessageBus"/>. When called inside a running processing
/// in the same scope (e.g. from a service injected into a handler), it behaves as a nested call.
/// </summary>
internal sealed class MessageBus(MessageExecutor executor, IServiceProvider services) : IMessageBus
{
    public async Task InvokeAsync(object message, CancellationToken cancellationToken = default) =>
        await executor.InvokeAsync(services, message, null, NestedParent(), null, cancellationToken);

    public async Task<TResult> InvokeAsync<TResult>(object message, CancellationToken cancellationToken = default) =>
        MessageExecutor.CastResult<TResult>(await executor.InvokeAsync(services, message, typeof(TResult), NestedParent(), null, cancellationToken), message);

    public async Task InvokeAsync(object message, DeliveryOptions options, CancellationToken cancellationToken = default) =>
        await executor.InvokeAsync(services, message, null, NestedParent(), options, cancellationToken);

    public async Task<TResult> InvokeAsync<TResult>(object message, DeliveryOptions options, CancellationToken cancellationToken = default) =>
        MessageExecutor.CastResult<TResult>(await executor.InvokeAsync(services, message, typeof(TResult), NestedParent(), options, cancellationToken), message);

    public ValueTask SendAsync(object message, DeliveryOptions? options = null, CancellationToken cancellationToken = default) =>
        executor.StageAsync(services, message, DeliveryMode.Send, options, null, null, null, cancellationToken);

    public ValueTask PublishAsync(object message, DeliveryOptions? options = null, CancellationToken cancellationToken = default) =>
        executor.StageAsync(services, message, DeliveryMode.Publish, options, null, null, null, cancellationToken);

    public ValueTask ScheduleAsync(object message, DateTimeOffset dueAt, string? key = null, DeliveryOptions? options = null, CancellationToken cancellationToken = default) =>
        executor.StageAsync(services, message, DeliveryMode.Send, options, dueAt, key, null, cancellationToken);

    public ValueTask CancelScheduledAsync(string key, CancellationToken cancellationToken = default) =>
        executor.StageCancellationAsync(services, key, cancellationToken);

    private MessageContext? NestedParent() =>
        MessageExecutor.Current is MessageContext current && ReferenceEquals(current.Services, services) ? current : null;
}
