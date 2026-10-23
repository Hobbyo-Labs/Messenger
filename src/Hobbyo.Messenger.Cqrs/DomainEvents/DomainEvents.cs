using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Invocation;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.DomainEvents;

/// <summary>
/// Gathers the domain events collected by entities during processing. The default implementation walks the entities
/// the messenger loaded/created in this scope (<see cref="EntityTracker"/>); the EF Core integration walks the ChangeTracker.
/// </summary>
public interface IDomainEventCollector
{
    IReadOnlyList<object> Collect();
}

/// <summary>What to do with the collected events. Default: <see cref="DomainEventDispatcher"/> ([InTransaction] handlers, use case listeners, publish).</summary>
public interface IDomainEventDispatcher
{
    ValueTask DispatchAsync(IMessageContext context, IReadOnlyList<object> events);
}

public sealed class TrackedEntityDomainEventCollector(EntityTracker tracker, CqrsOptions options) : IDomainEventCollector
{
    public IReadOnlyList<object> Collect()
    {
        List<object>? events = null;
        foreach (var entity in tracker.Entities)
        {
            if (entity is IHasDomainEvents source)
                (events ??= []).AddRange(source.DequeueDomainEvents());

            foreach (var custom in options.DomainEventSources.Where(s => s.EntityType.IsInstanceOfType(entity)))
                (events ??= []).AddRange(custom.Dequeue(entity));
        }

        return events ?? (IReadOnlyList<object>)[];
    }
}

/// <summary>
/// Delivers domain events in three tiers:
/// <list type="number">
/// <item>handlers with <see cref="InTransactionAttribute"/> — inline, same transaction (read models are consistent with the fact before anyone reacts to it),</item>
/// <item><c>On(...)</c> listeners of use cases currently running in the chain of parent contexts (nearest first) — inline, same transaction,</item>
/// <item><c>PublishAsync</c> — asynchronous subscribers after successful completion (through the outbox).</item>
/// </list>
/// The event is staged into the outbox first, so async subscribers receive events in the order they were raised
/// (not in the order the inline reactions finished). A failure in tier 1 or 2 fails the whole processing (rollback, the outbox is discarded).
/// </summary>
public sealed class DomainEventDispatcher(IHandlerRegistry registry, IHandlerExecutor executor) : IDomainEventDispatcher
{
    public async ValueTask DispatchAsync(IMessageContext context, IReadOnlyList<object> events)
    {
        var ct = context.CancellationToken;
        foreach (var @event in events)
        {
            await context.PublishAsync(@event, cancellationToken: ct);

            var inline = registry.GetInlineHandlers(@event.GetType());
            if (inline.Count == 0) continue;

            foreach (var handler in inline)
            {
                if (handler.Descriptor.Kind != CqrsHandlerKinds.UseCaseListener)
                    await executor.InvokeAsync(context, handler, @event, cancellationToken: ct);
            }

            HashSet<Type>? visited = null;
            for (var current = context; current is not null; current = current.Parent)
            {
                if (current.Handler.Kind != CqrsHandlerKinds.UseCase || !(visited ??= []).Add(current.Handler.HandlerType))
                    continue;

                foreach (var listener in inline)
                {
                    if (listener.Descriptor.Kind == CqrsHandlerKinds.UseCaseListener && listener.Descriptor.HandlerType == current.Handler.HandlerType)
                        await executor.InvokeAsync(context, listener, @event, cancellationToken: ct);
                }
            }
        }
    }
}

/// <summary>
/// After each handler gathers the domain events (recorded on entities, then those returned from the handler — see
/// <see cref="ReturnedEventReturnValueHandler"/>) and hands them to the dispatcher. Registered as the innermost middleware,
/// so the events are staged into the outbox while still inside the transaction. The same event instance is dispatched
/// only once per handler (e.g. an aggregate that records an event and the handler also returns it).
/// </summary>
public sealed class DomainEventsMiddleware : IMessageMiddleware
{
    internal const string ReturnedEventsKey = "cqrs.returned-events";

    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var result = await next(context);

        var events = context.Services.GetRequiredService<IDomainEventCollector>().Collect();
        if (context.Items.TryGetValue(ReturnedEventsKey, out var returned) && returned is List<object> { Count: > 0 } returnedEvents)
        {
            var seen = new HashSet<object>(events, ReferenceEqualityComparer.Instance);
            events = [.. events, .. returnedEvents.Where(seen.Add)];
        }

        if (events.Count > 0)
            await context.Services.GetRequiredService<IDomainEventDispatcher>().DispatchAsync(context, events);

        return result;
    }
}

/// <summary>
/// An event (role <see cref="MessageRole.Event"/>) returned from a handler — directly, in a tuple or in an enumerable — is a domain event:
/// it goes through <see cref="IDomainEventDispatcher"/> (all three tiers) together with the events recorded on entities,
/// instead of being only published asynchronously. <see cref="OutgoingMessages"/> and explicit <c>PublishAsync</c> stay async-only.
/// Runs before <see cref="ResultReturnValueHandler"/>: an event matching <c>InvokeAsync&lt;T&gt;</c> is dispatched <i>and</i> is the result.
/// </summary>
public sealed class ReturnedEventReturnValueHandler(CqrsOptions options) : IReturnValueHandler
{
    public int Order => ReturnValueOrder.Result - 50;

    public ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        if (options.GetRole(value.GetType()) != MessageRole.Event)
            return ValueTask.FromResult(false);

        var items = context.Context.Items;
        if (!items.TryGetValue(DomainEventsMiddleware.ReturnedEventsKey, out var list) || list is not List<object> events)
            items[DomainEventsMiddleware.ReturnedEventsKey] = events = [];

        events.Add(value);

        // same rule as ResultReturnValueHandler (consuming here keeps the event away from the async cascade)
        if (context.Context.ExpectedResultType is { } expected && !context.HasResult && expected.IsInstanceOfType(value))
            context.SetResult(value);

        return ValueTask.FromResult(true);
    }
}

/// <summary>Calls <see cref="IEntityStore{TEntity}.UpdateAsync"/> after a successful instance handler on an aggregate.</summary>
public sealed class AggregateUpdateMiddleware(IEntityAccess access) : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var result = await next(context);

        if (context.Items.TryGetValue(AggregateTargetBinder.LoadedAggregateKey, out var aggregate) && aggregate is not null)
            await access.UpdateAsync(context.Services, aggregate, context.CancellationToken);

        return result;
    }
}
