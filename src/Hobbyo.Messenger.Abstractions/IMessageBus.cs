namespace Hobbyo.Messenger;

/// <summary>
/// Entry point for working with messages.
///
/// The semantics are given by the call, not by the transport:
/// <list type="bullet">
/// <item><c>InvokeAsync</c> — synchronous, inline, in the same DI scope (and transaction) as the caller.</item>
/// <item><c>SendAsync</c> / <c>PublishAsync</c> / <c>ScheduleAsync</c> — asynchronous, through the outbox;
/// the message leaves only after the current processing completes successfully, and the receiver processes it in its own scope.</item>
/// </list>
/// </summary>
public interface IMessageBus
{
    /// <summary>Processes the message inline by exactly one handler.</summary>
    Task InvokeAsync(object message, CancellationToken cancellationToken = default);

    /// <summary>Processes the message inline by exactly one handler and returns its result.</summary>
    Task<TResult> InvokeAsync<TResult>(object message, CancellationToken cancellationToken = default);

    /// <summary>Processes the message inline by exactly one handler, with headers (metadata) from <paramref name="options"/>.
    /// <see cref="DeliveryOptions.Destination"/> is ignored — an invocation never leaves the process.</summary>
    Task InvokeAsync(object message, DeliveryOptions options, CancellationToken cancellationToken = default);

    /// <summary>Processes the message inline by exactly one handler with headers from <paramref name="options"/> and returns its result.</summary>
    Task<TResult> InvokeAsync<TResult>(object message, DeliveryOptions options, CancellationToken cancellationToken = default);

    /// <summary>Sends the message to exactly one receiver (command).</summary>
    ValueTask SendAsync(object message, DeliveryOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Publishes the message to all subscribers (0..n).</summary>
    ValueTask PublishAsync(object message, DeliveryOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>
    /// Schedules the message to be sent at the given time. With a <paramref name="key"/>, an existing
    /// scheduled message with the same key is replaced.
    /// </summary>
    ValueTask ScheduleAsync(object message, DateTimeOffset dueAt, string? key = null, DeliveryOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Cancels a scheduled message by key. The cancellation takes effect only after the current processing completes successfully.</summary>
    ValueTask CancelScheduledAsync(string key, CancellationToken cancellationToken = default);
}
