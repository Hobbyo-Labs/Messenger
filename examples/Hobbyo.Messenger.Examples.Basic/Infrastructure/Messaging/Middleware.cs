using System.Diagnostics;
using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Infrastructure.Security;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;

namespace CoffeeShop.Infrastructure.Messaging;

/// <summary>Global middleware: every processing (inline and async), indented by nesting depth, with its duration.</summary>
public sealed class LoggingMiddleware : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var indent = new string(' ', context.Depth * 2);
        var mode = context.IsRoot ? context.Envelope.Mode.ToString().ToLowerInvariant() : "nested";
        Narrator.Trace($"{indent}▶ {context.Handler} [{mode}, attempt {Math.Max(1, context.Envelope.Attempts)}]");

        var stopwatch = Stopwatch.StartNew();
        try
        {
            var result = await next(context);
            Narrator.Trace($"{indent}◀ {context.Handler.MessageType.Name} ({stopwatch.Elapsed.TotalMilliseconds:0.0} ms)");
            return result;
        }
        catch (Exception ex)
        {
            Narrator.Trace($"{indent}✖ {context.Handler.MessageType.Name}: {ex.GetType().Name}");
            throw;
        }
    }
}

/// <summary>
/// Authorization at the entry point only (<see cref="IMessageContext.IsRoot"/>): a user must not send an <see cref="IStaffOnly"/>
/// message, but a handler (trusted code) may invoke it.
/// </summary>
public sealed class StaffOnlyMiddleware(CurrentUser user) : IMessageMiddleware
{
    public ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        if (context.IsRoot && !user.IsStaff)
            throw new UnauthorizedAccessException($"{user.Name} may not send {context.Message.GetType().Name} — staff only.");

        return next(context);
    }
}

/// <summary>Middleware attached with <c>[UseMiddleware]</c> directly on the message type.</summary>
public sealed class AuditMiddleware(CurrentUser user) : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var result = await next(context);
        Narrator.Trace($"AUDIT: {context.Message} (signed in: {user.Name}, depth: {context.Depth})");
        return result;
    }
}
