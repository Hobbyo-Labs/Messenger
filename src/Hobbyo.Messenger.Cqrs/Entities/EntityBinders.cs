using System.Reflection;
using Hobbyo.Messenger.Invocation;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Entities;

/// <summary>A parameter with <see cref="EntityAttribute"/> is loaded via <see cref="IEntityLoader{TEntity,TId}"/>.</summary>
public sealed class EntityParameterBinder(EntityBindingFactory factory) : IParameterBinder
{
    public int Order => BinderOrder.Default;

    public ParameterBinding? TryBind(HandlerDescriptor handler, ParameterInfo parameter, BindingContext context)
    {
        var attribute = parameter.GetCustomAttribute<EntityAttribute>();
        if (attribute is null) return null;

        return factory.Create(handler, parameter.ParameterType, attribute.IdMember, attribute.Required, context);
    }
}

/// <summary>Instance for an instance <c>Handle</c> on an aggregate = the aggregate loaded by the id in the message.</summary>
public sealed class AggregateTargetBinder(EntityBindingFactory factory) : IHandlerTargetBinder
{
    internal const string LoadedAggregateKey = "cqrs.loaded-aggregate";

    public int Order => BinderOrder.Default;

    public TargetBinding? TryBind(HandlerDescriptor handler, BindingContext context)
    {
        if (handler.Kind != CqrsHandlerKinds.Aggregate) return null;

        var load = factory.Create(handler, handler.HandlerType, null, required: true, context);
        if (load is null) return null;

        return async ctx =>
        {
            var aggregate = (await load(ctx))!;
            ctx.Items[LoadedAggregateKey] = aggregate;
            return aggregate;
        };
    }
}

/// <summary>
/// A new aggregate or saga returned from a handler (static <c>Handle</c> on an aggregate, <c>Start</c> on a saga) is stored:
/// aggregates via <see cref="IEntityAccess"/> (<see cref="IEntityStore{TEntity}"/> / EF Core), sagas via their saga store.
/// </summary>
public sealed class NewAggregateReturnValueHandler(CqrsOptions options, IEntityAccess access, Sagas.SagaPersistence sagas) : IReturnValueHandler
{
    // Before the result handler — the aggregate is stored and can then still be taken by InvokeAsync<TAggregate> as the result.
    public int Order => ReturnValueOrder.Result - 100;

    public async ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        if (!options.IsAggregate(value.GetType()) && !options.IsSaga(value.GetType())) return false;

        var tracker = context.Context.Services.GetRequiredService<EntityTracker>();
        if (!tracker.IsTracked(value))
        {
            var store = options.IsSaga(value.GetType()) ? sagas : access;
            await store.AddAsync(context.Context.Services, value, context.Context.CancellationToken);
            tracker.Track(value);
        }

        return false;
    }
}
