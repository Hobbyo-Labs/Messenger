using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Shop.Infrastructure.Output;

namespace Shop.Infrastructure.Messaging;

/// <summary>Prints the processing tree: indentation = <see cref="IMessageContext.Depth"/> (nested InvokeAsync, listeners, inline handlers).</summary>
public sealed class CallTreeMiddleware : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var indent = new string(' ', context.Depth * 3);
        var prefix = context.Envelope.Mode == DeliveryMode.Invoke ? "▶" : "⇢ async";
        Narrator.Trace($"{indent}{prefix} {context.Message.GetType().Name,-16} {Describe(context.Handler)}");

        try
        {
            var result = await next(context);
            if (IsEntryPoint(context))
                Narrator.Trace($"{indent}✔ {(context.Handler.IsQuery() ? "done" : "commit → outbox flushed")}");
            return result;
        }
        catch (Exception ex)
        {
            // only the level where the exception was thrown prints it; the root then reports the rollback
            if (ex.Data["logged"] is null)
            {
                ex.Data["logged"] = true;
                Narrator.Failure($"{indent}   ✗ {ex.GetType().Name}: {ex.Message}");
            }

            if (IsEntryPoint(context) && !context.Handler.IsQuery())
                Narrator.Trace($"{indent}↺ nothing stored (rollback), outbox discarded");
            throw;
        }
    }

    private static bool IsEntryPoint(IMessageContext context) => context.IsRoot && context.Envelope.Mode == DeliveryMode.Invoke;

    private static string Describe(HandlerDescriptor handler)
    {
        var kind = handler.Kind switch
        {
            CqrsHandlerKinds.UseCase => "use case",
            CqrsHandlerKinds.UseCaseListener => "use-case listener",
            CqrsHandlerKinds.AggregateFactory => "creates aggregate",
            CqrsHandlerKinds.Aggregate => "aggregate loaded from DB",
            _ when handler.IsInlineOnly => "[InTransaction]",
            _ => "handler",
        };
        return $"→ {handler.HandlerType.Name}.{handler.Method.Name}  ({kind})";
    }
}
