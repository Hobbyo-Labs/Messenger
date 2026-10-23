using Hobbyo.Messenger;
using Shop.Infrastructure.Security;

namespace Shop.Infrastructure.Messaging;

/// <summary>
/// Authorization at the entry point only (<see cref="IMessageContext.IsRoot"/>): when the use case invokes
/// <c>ChargePayment</c> (also <see cref="IRequiresLogin"/>) as a nested step, it is not checked again — the root already was.
/// </summary>
public sealed class AuthorizationMiddleware(CurrentUser user) : IMessageMiddleware
{
    public ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        if (context.IsRoot && context.Envelope.Mode == DeliveryMode.Invoke && user.CustomerId is null)
            throw new UnauthorizedAccessException($"{context.Message.GetType().Name} requires a signed-in customer.");

        return next(context);
    }
}
