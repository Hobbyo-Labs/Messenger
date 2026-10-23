using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Invocation;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Pipeline;

/// <summary>Builds the pipeline (middleware around the invoker) for one handler. Built once at startup.</summary>
public interface IMiddlewarePipelineFactory
{
    MessageHandlerDelegate Build(HandlerDescriptor handler, IHandlerInvoker invoker, DiagnosticBag diagnostics);
}

/// <summary>
/// Order (outside in): global registrations from <see cref="MiddlewareOptions"/> by Order and registration order,
/// then <see cref="UseMiddlewareAttribute"/> on the message type, on the handler class and on the method.
/// </summary>
public sealed class MiddlewarePipelineFactory(MessengerOptions options) : IMiddlewarePipelineFactory
{
    public MessageHandlerDelegate Build(HandlerDescriptor handler, IHandlerInvoker invoker, DiagnosticBag diagnostics)
    {
        var middlewareTypes = options.Middleware.Registrations
            .Where(r => r.AppliesTo(handler))
            .OrderBy(r => r.Order).ThenBy(r => r.Sequence)
            .Select(r => r.MiddlewareType)
            .Concat(handler.MessageType.GetCustomAttributes<UseMiddlewareAttribute>(true).Select(a => a.MiddlewareType))
            .Concat(handler.GetAttributes<UseMiddlewareAttribute>().Select(a => a.MiddlewareType))
            .ToArray();

        foreach (var type in middlewareTypes.Where(t => !IsMiddleware(t)))
            diagnostics.Error(DiagnosticCodes.InvalidMiddleware, $"Middleware '{type.FullName}' on handler {handler} does not implement {nameof(IMessageMiddleware)}.");

        MessageHandlerDelegate pipeline = invoker.InvokeAsync;
        foreach (var type in middlewareTypes.Where(IsMiddleware).Reverse())
        {
            var next = pipeline;
            var factory = CreateFactory(type);
            pipeline = ctx =>
            {
                var middleware = (IMessageMiddleware)(ctx.Services.GetService(type) ?? factory(ctx.Services, null));
                return middleware.InvokeAsync(ctx, next);
            };
        }

        return pipeline;
    }

    [UnconditionalSuppressMessage("Trimming", "IL2067",
        Justification = "Middleware types come only from MiddlewareOptions.Use<T>()/Use(Type) and [UseMiddleware(typeof(T))]; both carry " +
                        "[DynamicallyAccessedMembers(PublicConstructors)], so the constructors are kept — the types lose the annotation in the list above.")]
    private static ObjectFactory CreateFactory(Type type) => ActivatorUtilities.CreateFactory(type, Type.EmptyTypes);

    private static bool IsMiddleware(Type type) =>
        typeof(IMessageMiddleware).IsAssignableFrom(type) && type is { IsClass: true, IsAbstract: false };
}
