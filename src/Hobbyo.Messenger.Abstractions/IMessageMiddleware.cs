namespace Hobbyo.Messenger;

/// <summary>Next step of the pipeline. Returns the handler result (for <c>InvokeAsync&lt;T&gt;</c>), otherwise null.</summary>
public delegate ValueTask<object?> MessageHandlerDelegate(IMessageContext context);

/// <summary>
/// Middleware wrapping a handler ("russian doll"). The instance is resolved from the processing DI scope,
/// so it can have scoped dependencies.
/// </summary>
public interface IMessageMiddleware
{
    ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next);
}
