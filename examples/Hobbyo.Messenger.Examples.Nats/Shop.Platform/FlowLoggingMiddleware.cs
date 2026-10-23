using Hobbyo.Messenger;

namespace Shop.Platform;

/// <summary>
/// One line per handler execution: service, CorrelationId, message and handler. The CorrelationId travels in the NATS headers,
/// so <c>docker compose logs | grep &lt;corr&gt;</c> shows one order's whole flow across both services.
/// </summary>
public sealed class FlowLoggingMiddleware(ShopService service) : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var envelope = context.Envelope;
        var line = $"{service.Name,-11} [corr {envelope.CorrelationId.ToString()[^6..]}] " +
                   $"{envelope.MessageType}@v{envelope.MessageVersion,-2} → {context.Handler.HandlerType.Name}.{context.Handler.Method.Name}";

        try
        {
            var result = await next(context);
            Console.WriteLine(line);
            return result;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"{line}  ✖ {ex.GetType().Name}: {ex.Message}");
            throw;
        }
    }
}
