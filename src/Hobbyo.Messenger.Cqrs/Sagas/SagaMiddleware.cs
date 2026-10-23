using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Generated;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Invocation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>Loads the saga instances a message is for (none, one by id, or any number by association).</summary>
public delegate ValueTask<IReadOnlyList<object>> SagaLoader(IMessageContext context);

/// <summary>
/// Instance for an instance <c>Handle</c> on a saga = the saga loaded by <see cref="SagaMiddleware"/>.
/// At startup builds the loading and verifies it can work:
/// <list type="bullet">
/// <item>by id — the correlation member from <see cref="ISagaCorrelationResolver"/>,</item>
/// <item>by association — the member named by <see cref="AssociatedByAttribute"/>, looked up in <see cref="ISagaAssociationStore"/>.</item>
/// </list>
/// </summary>
public sealed class SagaTargetBinder(
    EntityBindingFactory factory,
    ISagaCorrelationResolver correlation,
    CqrsOptions options,
    IIdConverter idConverter,
    SagaPersistence access,
    SagaIdentities identities) : IHandlerTargetBinder
{
    internal const string LoadedSagaKey = "cqrs.loaded-saga";

    public int Order => BinderOrder.Default;

    public TargetBinding? TryBind(HandlerDescriptor handler, BindingContext context)
    {
        if (handler.Kind != CqrsHandlerKinds.Saga) return null;

        var associatedBy = handler.Method.GetCustomAttribute<AssociatedByAttribute>();
        var loader = associatedBy is null
            ? ById(handler, context)
            : ByAssociation(handler, associatedBy.MessageMember, context);
        if (loader is null) return null;

        handler.Properties[SagaHandlerProperties.Loader] = loader;

        return static ctx => ctx.Items.TryGetValue(LoadedSagaKey, out var saga) && saga is not null
            ? ValueTask.FromResult(saga)
            : throw new MessengerException($"Saga for {ctx.Handler} was not loaded — is {nameof(SagaMiddleware)} registered?");
    }

    private SagaLoader? ById(HandlerDescriptor handler, BindingContext context)
    {
        var member = correlation.Resolve(handler.MessageType, handler.HandlerType);
        var stack = options.SagaStackCorrelation ? FromStack(handler, context, reportErrors: member is null) : null;
        if (member is null)
        {
            if (stack is not null || options.SagaStackCorrelation) return stack; // stack only (errors already reported)

            context.Diagnostics.Error(SagaDiagnosticCodes.MissingCorrelation,
                $"Saga handler {handler}: message '{handler.MessageType.Name}' has no correlation member " +
                $"(tried [{nameof(SagaIdAttribute)}], '{SagaBaseName(handler.HandlerType)}Id', '{handler.HandlerType.Name}Id', 'SagaId', 'Id'). " +
                $"Add one, look the saga up by an association with [{nameof(AssociatedByAttribute)}], or enable {nameof(CqrsOptions)}.{nameof(CqrsOptions.SagaStackCorrelation)}.");
            return null;
        }

        // Required = false: a missing saga is not an error — SagaMiddleware handles it (NotFound / drop).
        var load = factory.Create(handler, handler.HandlerType, member, required: false, context, access);
        if (load is null) return null;

        var getter = MemberGetter(handler.MessageType, member);
        return async ctx =>
        {
            // a member with a value decides on its own (no match → NotFound); only a null value falls back to the stack
            if (stack is not null && getter?.Invoke(ctx.Message) is null) return await stack(ctx);
            return await load(ctx) is { } saga ? [saga] : [];
        };
    }

    /// <summary>The innermost saga of the handler's type in the causal <see cref="SagaStack"/> of the incoming message.</summary>
    private SagaLoader? FromStack(HandlerDescriptor handler, BindingContext context, bool reportErrors)
    {
        var sagaType = handler.HandlerType;
        var idType = options.EntityIdType(sagaType);
        var parseId = idType is null ? null : SagaIds.CreateParser(idConverter, idType);
        if (idType is null || parseId is null)
        {
            if (reportErrors)
                context.Diagnostics.Error(SagaDiagnosticCodes.AssociationId,
                    $"Saga handler {handler}: cannot restore the id of '{sagaType.Name}' from the saga stack " +
                    $"(id type '{idType?.Name ?? "unknown"}' must be convertible from string).");
            return null;
        }

        if (access.ValidateLoader(sagaType, idType, context.IsService) is { } loaderError)
        {
            if (reportErrors)
                context.Diagnostics.Error(CqrsDiagnosticCodes.MissingLoader, $"Saga handler {handler} needs {sagaType.Name}: {loaderError}");
            return null;
        }

        return ctx => SagaStackFixups.LoadAsync(ctx, sagaType, idType, parseId, access, identities);
    }

    private SagaLoader? ByAssociation(HandlerDescriptor handler, string memberName, BindingContext context)
    {
        var sagaType = handler.HandlerType;
        var getter = MemberGetter(handler.MessageType, memberName);
        if (getter is null)
        {
            context.Diagnostics.Error(SagaDiagnosticCodes.MissingCorrelation,
                $"Saga handler {handler}: message '{handler.MessageType.Name}' has no member '{memberName}' named in [{nameof(AssociatedByAttribute)}].");
            return null;
        }

        var idType = options.EntityIdType(sagaType);
        var parseId = idType is null ? null : SagaIds.CreateParser(idConverter, idType);
        if (idType is null || parseId is null)
        {
            context.Diagnostics.Error(SagaDiagnosticCodes.AssociationId,
                $"Saga handler {handler}: cannot restore the id of '{sagaType.Name}' from the association store " +
                $"(id type '{idType?.Name ?? "unknown"}' must be convertible from string).");
            return null;
        }

        if (access.ValidateLoader(sagaType, idType, context.IsService) is { } loaderError)
        {
            context.Diagnostics.Error(CqrsDiagnosticCodes.MissingLoader, $"Saga handler {handler} needs {sagaType.Name}: {loaderError}");
            return null;
        }

        handler.Properties[SagaHandlerProperties.AssociationKey] = memberName;
        var stack = options.SagaStackCorrelation ? FromStack(handler, context, reportErrors: false) : null;

        return async ctx =>
        {
            if (getter(ctx.Message) is not { } raw)
                return stack is null ? [] : await stack(ctx);

            var ids = await ctx.Services.GetRequiredService<ISagaAssociationStore>()
                .FindAsync(sagaType, memberName, SagaAssociation.FormatValue(raw), ctx.CancellationToken);

            var sagas = new List<object>(ids.Count);
            foreach (var id in ids)
            {
                if (await access.LoadAsync(ctx.Services, sagaType, idType, parseId(id), ctx.CancellationToken) is not { } saga)
                    continue; // stale association — the saga no longer exists

                ctx.Services.GetRequiredService<EntityTracker>().Track(saga);
                sagas.Add(saga);
            }

            return sagas;
        };
    }

    private static Func<object, object?>? MemberGetter(Type messageType, string name)
    {
        var type = MessengerTrimming.Preserved(messageType);
        return type.GetProperty(name, BindingFlags.Public | BindingFlags.Instance) is { } property ? property.GetValue
            : type.GetField(name, BindingFlags.Public | BindingFlags.Instance) is { } field ? field.GetValue
            : null;
    }

    private static string SagaBaseName(Type type) =>
        type.Name.EndsWith("Saga", StringComparison.Ordinal) && type.Name.Length > 4 ? type.Name[..^4] : type.Name;
}

/// <summary>
/// Around saga handlers, inside the transaction middleware (the saga state, its associations and the sent messages are atomic):
/// <list type="bullet">
/// <item><c>Start</c>: stages the messages the new saga recorded and persists its associations, including the implicit one — the
/// saga id under the start message's correlation member, if any handler of the saga looks the saga up by that key.</item>
/// <item><c>Handle</c>: loads the saga(s); none → the static <c>NotFound</c>, else <see cref="SagaNotFoundBehavior"/> (default: Warning and drop). Each saga gets the message;
/// afterwards its recorded messages are staged (in the recorded order) and it is updated with its association changes,
/// or — after <see cref="Saga.MarkCompleted"/> — removed with all its associations.</item>
/// </list>
/// Schedule keys recorded by a saga are scoped to the saga instance (<see cref="SagaScheduleKeys"/>).
/// The saga state goes through <see cref="SagaPersistence"/> (the configured <see cref="ISagaStore"/>, with optimistic concurrency).
/// </summary>
public sealed class SagaMiddleware(
    SagaPersistence access,
    ISagaCorrelationResolver correlation,
    IHandlerRegistry registry,
    SagaIdentities identities,
    TimeProvider time,
    CqrsOptions options,
    ILogger<SagaMiddleware> logger) : IMessageMiddleware
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        if (context.Handler.Kind == CqrsHandlerKinds.SagaStart)
            return await StartAsync(context, next);

        if (!context.Handler.Properties.TryGetValue(SagaHandlerProperties.Loader, out var loader))
            return await next(context);

        var sagas = await ((SagaLoader)loader)(context);
        if (sagas.Count == 0)
        {
            await NotFoundAsync(context);
            return null;
        }

        object? result = null;
        foreach (var saga in sagas)
        {
            context.Items[SagaTargetBinder.LoadedSagaKey] = saga;
            var outgoing = SagaStackFixups.Track(context);
            result = await next(context);

            // envelopes staged directly by the handler: a completed saga is popped from them (in-memory outbox only, see SagaStackPropagator)
            if (saga is Saga { IsCompleted: true })
                SagaStackFixups.Pop(outgoing, new SagaStackEntry(identities.Of(saga.GetType()), SagaIds.Format(saga)));

            await StageOutgoingAsync(context, saga);
            await SaveAsync(context, saga);
        }

        return result;
    }

    private async ValueTask<object?> StartAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var tracker = context.Services.GetRequiredService<EntityTracker>();
        var existing = tracker.Entities.OfType<Saga>().ToHashSet(ReferenceEqualityComparer.Instance);
        var outgoing = SagaStackFixups.Track(context);

        var result = await next(context);

        foreach (var saga in tracker.Entities.OfType<Saga>().Where(s => !existing.Contains(s)).ToArray())
        {
            // the saga did not exist while Start ran — put it on the stack of the envelopes Start staged directly
            // (in-memory outbox only); its recorded messages get it when they are staged below
            if (!saga.IsCompleted)
                SagaStackFixups.Push(context, outgoing, new SagaStackEntry(identities.Of(saga.GetType()), SagaIds.Format(saga)));

            await StageOutgoingAsync(context, saga);

            if (saga.IsCompleted)
            {
                // completed right in Start: it was already added by the return value handler — take it out again
                await access.RemoveAsync(context.Services, saga, context.CancellationToken);
                continue;
            }

            var changes = saga.DequeueAssociationChanges();
            var added = changes.Added.ToList();

            var key = correlation.Resolve(context.Message.GetType(), saga.GetType());
            if (key is not null && AssociationKeys(saga.GetType()).Contains(key))
                added.Add(new SagaAssociation(key, SagaIds.Format(saga)));

            if (added.Count > 0 || changes.Removed.Count > 0)
                await Store(context).SaveAsync(saga.GetType(), SagaIds.Format(saga), added, changes.Removed, context.CancellationToken);
        }

        return result;
    }

    /// <summary>
    /// Stages the messages the saga recorded, in the recorded order, as caused by the saga handler's context — after the handler returned,
    /// so <see cref="SagaStackPropagator"/> writes their final saga stack at stage time (the saga exists, its completion is known).
    /// </summary>
    private async ValueTask StageOutgoingAsync(IMessageContext context, object saga)
    {
        if (saga is not Saga { } recording) return;

        var outbox = recording.DequeueOutgoing();
        if (outbox.Count == 0) return;

        SagaStackFixups.BeginStaging(context, saga);
        try
        {
            await StageAsync(context, saga, outbox);
        }
        finally
        {
            SagaStackFixups.EndStaging(context);
        }
    }

    private async ValueTask StageAsync(IMessageContext context, object saga, SagaOutbox outbox)
    {

        var sagaType = saga.GetType();
        var sagaId = SagaIds.Format(saga);
        var ct = context.CancellationToken;
        foreach (var message in outbox)
        {
            switch (message)
            {
                case SagaOutgoingMessage.SendMessage send:
                    await context.SendAsync(send.Message, send.Options, ct);
                    break;
                case SagaOutgoingMessage.PublishMessage publish:
                    await context.PublishAsync(publish.Message, publish.Options, ct);
                    break;
                case SagaOutgoingMessage.ScheduleMessage schedule:
                    var dueAt = schedule.DueAt ?? time.GetUtcNow() + schedule.Delay.GetValueOrDefault();
                    var key = schedule.Key is null ? null : SagaScheduleKeys.For(identities.Of(sagaType), sagaId, schedule.Key);
                    // a saga renamed since: its timer may still wait under the old key — replace it, don't run both
                    if (schedule.Key is not null)
                        await CancelPreviousKeysAsync(context, sagaType, sagaId, schedule.Key, ct);
                    await context.ScheduleAsync(schedule.Message, dueAt, key, schedule.Options, ct);
                    break;
                case SagaOutgoingMessage.CancelSchedule cancel:
                    await context.CancelScheduledAsync(SagaScheduleKeys.For(identities.Of(sagaType), sagaId, cancel.Key), ct);
                    await CancelPreviousKeysAsync(context, sagaType, sagaId, cancel.Key, ct);
                    break;
            }
        }
    }

    private async ValueTask CancelPreviousKeysAsync(IMessageContext context, Type sagaType, string sagaId, string key, CancellationToken ct)
    {
        foreach (var previous in identities.PreviousOf(sagaType))
            await context.CancelScheduledAsync(SagaScheduleKeys.For(previous, sagaId, key), ct);
    }

    private async ValueTask SaveAsync(IMessageContext context, object saga)
    {
        if (saga is Saga { IsCompleted: true } completed)
        {
            await Store(context).RemoveAllAsync(saga.GetType(), SagaIds.Format(completed), context.CancellationToken);
            await access.RemoveAsync(context.Services, saga, context.CancellationToken);
            return;
        }

        if (saga is Saga withAssociations && withAssociations.DequeueAssociationChanges() is { IsEmpty: false } changes)
            await Store(context).SaveAsync(saga.GetType(), SagaIds.Format(saga), changes.Added, changes.Removed, context.CancellationToken);

        await access.UpdateAsync(context.Services, saga, context.CancellationToken);
    }

    /// <summary>Keys that handlers of the saga type look the saga up by (<see cref="AssociatedByAttribute"/>).</summary>
    private HashSet<string> AssociationKeys(Type sagaType) => registry.Handlers
        .Where(h => h.Descriptor.HandlerType == sagaType && h.Descriptor.Properties.ContainsKey(SagaHandlerProperties.AssociationKey))
        .Select(h => (string)h.Descriptor.Properties[SagaHandlerProperties.AssociationKey])
        .ToHashSet(StringComparer.Ordinal);

    private static ISagaAssociationStore Store(IMessageContext context) => context.Services.GetRequiredService<ISagaAssociationStore>();

    private async ValueTask NotFoundAsync(IMessageContext context)
    {
        if (!context.Handler.Properties.TryGetValue(SagaHandlerProperties.NotFound, out var method))
        {
            var behavior = context.Handler.Properties.TryGetValue(SagaHandlerProperties.NotFoundBehavior, out var configured)
                ? (SagaNotFoundBehavior)configured
                : options.SagaNotFound;
            switch (behavior)
            {
                case SagaNotFoundBehavior.Throw:
                    throw new SagaNotFoundException(context.Handler.HandlerType, context.Message.GetType());
                case SagaNotFoundBehavior.Warn:
                    logger.LogWarning("No {Saga} found for {Message}, message ignored. If this is expected, add a static NotFound method " +
                                      "or [SagaNotFound(SagaNotFoundBehavior.Ignore)]; otherwise check the correlation/association", context.Handler.HandlerType.Name, context.Envelope);
                    break;
                default:
                    logger.LogDebug("No {Saga} found for {Message}, message ignored", context.Handler.HandlerType.Name, context.Envelope);
                    break;
            }

            return;
        }

        var notFound = (MethodInfo)method;
        var arguments = notFound.GetParameters().Select((p, i) => i == 0 ? context.Message : Resolve(context, p.ParameterType)).ToArray();
        // the typed call from the source generator; reflection when the assembly has no manifest
        if (GeneratedMessengerManifests.TryGetCall(notFound, out var call))
        {
            await call(null, arguments);
            return;
        }

        object? result;
        try
        {
            result = notFound.Invoke(null, arguments);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            // as thrown by the method — like the generated call and any other handler
            ExceptionDispatchInfo.Throw(ex.InnerException);
            throw;
        }

        switch (result)
        {
            case Task task: await task; break;
            case ValueTask valueTask: await valueTask; break;
        }
    }

    private static object? Resolve(IMessageContext context, Type type) =>
        type == typeof(IMessageContext) || type == typeof(IMessageBus) ? context
        : type == typeof(CancellationToken) ? context.CancellationToken
        : context.Services.GetRequiredService(type);
}

/// <summary>
/// Schedule keys recorded by a saga (<c>Schedule(..., key: "payment")</c>) are scoped to the saga instance:
/// <c>saga:{saga identity}:{saga id}:{key}</c>. Use <see cref="SagaIdentities.ScheduleKey{TSaga}"/> to cancel such a message from outside the saga.
/// A saga identity never contains ':' (CQRS016) and the id is escaped (<c>%</c> → <c>%25</c>, <c>:</c> → <c>%3A</c>; ids without them are
/// unchanged), so the key is unambiguous even when the id or the key contains ':' (id <c>a:b</c> + key <c>c</c> ≠ id <c>a</c> + key <c>b:c</c>).
/// </summary>
public static class SagaScheduleKeys
{
    public static string For(string sagaIdentity, string sagaId, string key) => $"saga:{sagaIdentity}:{EscapeId(sagaId)}:{key}";

    private static string EscapeId(string sagaId) =>
        sagaId.AsSpan().IndexOfAny('%', ':') < 0 ? sagaId : sagaId.Replace("%", "%25", StringComparison.Ordinal).Replace(":", "%3A", StringComparison.Ordinal);
}

/// <summary>Saga ids in the normalized string form used by <see cref="ISagaAssociationStore"/>.</summary>
internal static class SagaIds
{
    private static readonly ConcurrentDictionary<Type, PropertyInfo> IdProperties = new();

    public static string Format(object saga)
    {
        var property = IdProperties.GetOrAdd(saga.GetType(), type =>
            MessengerTrimming.Preserved(type).GetProperty("Id", BindingFlags.Public | BindingFlags.Instance)
            ?? throw new MessengerException($"Saga '{type.Name}' has no public 'Id' property."));

        return SagaAssociation.FormatValue(property.GetValue(saga)
            ?? throw new MessengerException($"Saga '{saga.GetType().Name}' has no id."));
    }

    /// <summary>string → id type: directly (e.g. <c>Guid</c>), or through the inner <c>Value</c> type of a strongly typed id.</summary>
    public static Func<string, object>? CreateParser(IIdConverter converter, Type idType)
    {
        if (converter.CreateConverter(typeof(string), idType) is { } direct)
            return value => direct(value);

        var inner = MessengerTrimming.Preserved(idType).GetProperty("Value", BindingFlags.Public | BindingFlags.Instance)?.PropertyType;
        if (inner is null || inner == typeof(string)) return null;

        var toInner = converter.CreateConverter(typeof(string), inner);
        var wrap = converter.CreateConverter(inner, idType);
        return toInner is null || wrap is null ? null : value => wrap(toInner(value));
    }
}
