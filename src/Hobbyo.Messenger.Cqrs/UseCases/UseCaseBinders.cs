using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Invocation;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.UseCases;

/// <summary>Use case instance via <see cref="ActivatorUtilities"/> (constructor injection); stored in <see cref="IMessageContext.Items"/> for the listeners.</summary>
public sealed class UseCaseTargetBinder : IHandlerTargetBinder
{
    public const string InstanceKey = "cqrs.use-case";

    public int Order => BinderOrder.Default;

    public TargetBinding? TryBind(HandlerDescriptor handler, BindingContext context)
    {
        if (handler.Kind != CqrsHandlerKinds.UseCase) return null;

        var type = handler.HandlerType;
        var factory = ActivatorUtilities.CreateFactory(MessengerTrimming.Preserved(type), Type.EmptyTypes);
        return ctx =>
        {
            var instance = context.IsService.IsService(type) ? ctx.Services.GetRequiredService(type) : factory(ctx.Services, null);
            ctx.Items[InstanceKey] = instance;
            return ValueTask.FromResult(instance);
        };
    }
}

/// <summary>Instance for an <c>On(...)</c> listener = the running use case of the same type, the nearest in the chain of parent contexts.</summary>
public sealed class UseCaseListenerTargetBinder : IHandlerTargetBinder
{
    public int Order => BinderOrder.Default;

    public TargetBinding? TryBind(HandlerDescriptor handler, BindingContext context)
    {
        if (handler.Kind != CqrsHandlerKinds.UseCaseListener) return null;

        var type = handler.HandlerType;
        return ctx =>
        {
            for (var current = ctx.Parent; current is not null; current = current.Parent)
            {
                if (current.Handler.Kind == CqrsHandlerKinds.UseCase && current.Handler.HandlerType == type &&
                    current.Items.TryGetValue(UseCaseTargetBinder.InstanceKey, out var instance) && instance is not null)
                    return ValueTask.FromResult(instance);
            }

            throw new MessengerException($"Listener {handler} was invoked outside of a running '{type.Name}' use case.");
        };
    }
}

/// <summary>
/// Handlers with <see cref="InTransactionAttribute"/> (on the method or the class) are inline-only — the domain event dispatcher runs them
/// in the scope/transaction where the event was raised. Allowed for events only (CQRS009).
/// </summary>
public sealed class InTransactionConvention(CqrsOptions options) : IHandlerModelConvention
{
    public void Apply(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        foreach (var handler in handlers.Where(h => h.HasAttribute<InTransactionAttribute>()))
        {
            var role = options.GetRole(handler.MessageType);
            if (role is MessageRole.Command or MessageRole.Query)
            {
                diagnostics.Error(CqrsDiagnosticCodes.InvalidInTransaction,
                    $"Handler {handler} is marked [InTransaction] but '{handler.MessageType.Name}' is a {role}; only event handlers can run in the transaction of the event's origin.");
                continue;
            }

            handler.IsInlineOnly = true;
        }
    }
}
