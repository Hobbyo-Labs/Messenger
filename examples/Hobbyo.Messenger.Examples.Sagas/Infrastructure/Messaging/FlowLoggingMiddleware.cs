using Hobbyo.Messenger;
using Shop.Infrastructure.Output;

namespace Shop.Infrastructure.Messaging;

/// <summary>
/// Prints every handler execution with its CorrelationId — the whole flow from PlaceOrder through the saga
/// to the notifications shares one id, even though it runs asynchronously in separate scopes and transactions.
/// </summary>
public sealed class FlowLoggingMiddleware : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var envelope = context.Envelope;
        var line = $"[{Narrator.Short(envelope.CorrelationId)}] {context.Message.GetType().Name,-22} → " +
                   $"{context.Handler.HandlerType.Name}.{context.Handler.Method.Name}";
        var attempt = envelope.Attempts > 1 ? $" (attempt {envelope.Attempts})" : "";

        try
        {
            var result = await next(context);
            Narrator.Trace(line + attempt);
            return result;
        }
        catch (Exception ex)
        {
            Narrator.Problem($"{line}{attempt}: {ex.Message}");
            throw;
        }
    }
}
