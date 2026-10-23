using Hobbyo.Messenger.Invocation;

namespace Hobbyo.Messenger.Cqrs.Handlers;

/// <summary>
/// A command returned from a handler is sent via <c>SendAsync</c> (exactly one receiver, error when the handler is missing),
/// not via <c>PublishAsync</c> like other cascading messages.
/// </summary>
public sealed class CommandCascadeReturnValueHandler(CqrsOptions options) : IReturnValueHandler
{
    public int Order => ReturnValueOrder.Cascade - 1;

    public async ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        if (options.GetRole(value.GetType()) != MessageRole.Command)
            return false;

        await context.Context.SendAsync(value, cancellationToken: context.Context.CancellationToken);
        return true;
    }
}
