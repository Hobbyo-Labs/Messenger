using System.Reflection;
using Hobbyo.Messenger.Handlers;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Invocation;

/// <summary>Gets the value of one handler parameter at runtime.</summary>
public delegate ValueTask<object?> ParameterBinding(IMessageContext context);

/// <summary>Gets the instance an instance handler method is called on.</summary>
public delegate ValueTask<object> TargetBinding(IMessageContext context);

public sealed class BindingContext(IServiceProviderIsService isService, DiagnosticBag diagnostics)
{
    /// <summary>Whether a type is registered in DI (for validation at startup).</summary>
    public IServiceProviderIsService IsService { get; } = isService;

    public DiagnosticBag Diagnostics { get; } = diagnostics;
}

/// <summary>
/// Strategy for binding a handler parameter. There are several binders, tried by <see cref="Order"/>
/// (lower first); the first one that returns a binding wins.
/// </summary>
public interface IParameterBinder
{
    int Order { get; }

    ParameterBinding? TryBind(HandlerDescriptor handler, ParameterInfo parameter, BindingContext context);
}

/// <summary>Strategy for obtaining the handler instance. Tried by <see cref="Order"/>.</summary>
public interface IHandlerTargetBinder
{
    int Order { get; }

    TargetBinding? TryBind(HandlerDescriptor handler, BindingContext context);
}

public static class BinderOrder
{
    public const int Message = 0;
    public const int Context = 100;
    public const int Default = 500;
    public const int Services = 1000;
}

public sealed class MessageParameterBinder : IParameterBinder
{
    public int Order => BinderOrder.Message;

    public ParameterBinding? TryBind(HandlerDescriptor handler, ParameterInfo parameter, BindingContext context) =>
        parameter.Position == handler.MessageParameterIndex
            ? static ctx => ValueTask.FromResult<object?>(ctx.Message)
            : null;
}

/// <summary>Context types: <see cref="IMessageContext"/>, <see cref="IMessageBus"/>, <see cref="Envelope"/>, <see cref="CancellationToken"/>, ...</summary>
public sealed class ContextParameterBinder : IParameterBinder
{
    public int Order => BinderOrder.Context;

    public ParameterBinding? TryBind(HandlerDescriptor handler, ParameterInfo parameter, BindingContext context)
    {
        var type = parameter.ParameterType;
        if (type == typeof(IMessageContext) || type == typeof(IMessageBus)) return static ctx => ValueTask.FromResult<object?>(ctx);
        if (type == typeof(Envelope)) return static ctx => ValueTask.FromResult<object?>(ctx.Envelope);
        if (type == typeof(CancellationToken)) return static ctx => ValueTask.FromResult<object?>(ctx.CancellationToken);
        if (type == typeof(IExecution)) return static ctx => ValueTask.FromResult<object?>(ctx.Execution);
        if (type == typeof(IServiceProvider)) return static ctx => ValueTask.FromResult<object?>(ctx.Services);
        if (type == typeof(HandlerDescriptor)) return static ctx => ValueTask.FromResult<object?>(ctx.Handler);
        return null;
    }
}

/// <summary>Everything else comes from DI. Optional parameters (with a default value) are resolved via <c>GetService</c>.</summary>
public sealed class ServiceParameterBinder : IParameterBinder
{
    public int Order => BinderOrder.Services;

    public ParameterBinding? TryBind(HandlerDescriptor handler, ParameterInfo parameter, BindingContext context)
    {
        var type = parameter.ParameterType;

        if (parameter.HasDefaultValue)
        {
            var fallback = parameter.DefaultValue;
            return ctx => ValueTask.FromResult(ctx.Services.GetService(type) ?? fallback);
        }

        if (!context.IsService.IsService(type))
        {
            context.Diagnostics.Error(DiagnosticCodes.UnboundParameter,
                $"Parameter '{parameter.Name}' of type '{type.FullName}' in handler {handler} cannot be bound: " +
                "it is not a registered service and no parameter binder handles it.");
            return null;
        }

        return ctx => ValueTask.FromResult<object?>(ctx.Services.GetRequiredService(type));
    }
}

/// <summary>Handler instance: from DI when registered, otherwise via <see cref="ActivatorUtilities"/> (constructor injection).</summary>
public sealed class ActivatorTargetBinder : IHandlerTargetBinder
{
    public int Order => BinderOrder.Services;

    public TargetBinding? TryBind(HandlerDescriptor handler, BindingContext context)
    {
        var type = MessengerTrimming.Preserved(handler.HandlerType);
        if (context.IsService.IsService(type))
            return ctx => ValueTask.FromResult(ctx.Services.GetRequiredService(type));

        var factory = ActivatorUtilities.CreateFactory(type, Type.EmptyTypes);
        return ctx => ValueTask.FromResult(factory(ctx.Services, null));
    }
}
