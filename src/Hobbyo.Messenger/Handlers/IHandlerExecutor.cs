namespace Hobbyo.Messenger.Handlers;

/// <summary>
/// Runs a specific handler as a nested processing (same scope, same <see cref="IExecution"/>, full pipeline).
/// Used by extensions for inline-only handlers (<see cref="HandlerDescriptor.IsInlineOnly"/>) — use-case listeners,
/// <c>[InTransaction]</c> event handlers etc.
/// </summary>
public interface IHandlerExecutor
{
    Task<object?> InvokeAsync(IMessageContext parent, HandlerEntry handler, object message, Type? expectedResultType = null, CancellationToken cancellationToken = default);
}
