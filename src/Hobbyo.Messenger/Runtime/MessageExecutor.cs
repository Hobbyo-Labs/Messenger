using System.Diagnostics;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Metadata;
using Hobbyo.Messenger.Outbox;
using Hobbyo.Messenger.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Runtime;

/// <summary>
/// The heart of the runtime: runs handlers (root and nested) and stages outgoing messages in the outbox.
///
/// Root processing (no parent context in this scope):
/// pipeline → (success) flush the outbox → OnCompleted callbacks; (failure) discard the outbox.
/// Nested processing runs in the same scope and the same <see cref="IExecution"/>; the outbox is flushed only at the end of the root.
/// </summary>
internal sealed class MessageExecutor(
    IHandlerRegistry registry,
    IEnvelopeFactory envelopes,
    IMessageRouter router,
    MessengerOptions options) : IHandlerExecutor
{
    private static readonly AsyncLocal<MessageContext?> CurrentContext = new();

    /// <summary>The context currently running in the current async flow.</summary>
    public static IMessageContext? Current => CurrentContext.Value;

    public Task<object?> InvokeAsync(
        IServiceProvider services, object message, Type? expectedResultType, MessageContext? parent, DeliveryOptions? deliveryOptions, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(message);

        var handlers = registry.GetHandlers(message.GetType());
        var handler = handlers.Count switch
        {
            0 => throw new NoHandlerException(message.GetType()),
            1 => handlers[0],
            _ => throw new MultipleHandlersException(message.GetType(), handlers.Select(h => h.Descriptor)),
        };

        var envelope = envelopes.Create(message, DeliveryMode.Invoke, deliveryOptions, parent ?? CurrentContext.Value, services);
        return ExecuteAsync(services, envelope, handler, expectedResultType, parent, ct);
    }

    public Task<object?> InvokeAsync(IMessageContext parent, HandlerEntry handler, object message, Type? expectedResultType = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (parent is not MessageContext context)
            throw new ArgumentException($"Parent must be a context created by the messenger runtime, got '{parent.GetType().FullName}'.", nameof(parent));

        var envelope = envelopes.Create(message, DeliveryMode.Invoke, null, context, context.Services);
        return ExecuteAsync(context.Services, envelope, handler, expectedResultType, context,
            cancellationToken.CanBeCanceled ? cancellationToken : context.CancellationToken);
    }

    public async Task<object?> ExecuteAsync(
        IServiceProvider services, Envelope envelope, HandlerEntry handler, Type? expectedResultType, MessageContext? parent, CancellationToken ct)
    {
        using var activity = MessengerDiagnostics.StartHandlerActivity(envelope, handler.Descriptor, parent is null, options.Metadata.TraceContext);
        try
        {
            return await ExecuteCoreAsync(services, envelope, handler, expectedResultType, parent, ct);
        }
        catch (Exception ex) when (activity is not null)
        {
            activity.SetStatus(ActivityStatusCode.Error, ex.Message);
            activity.AddException(ex);
            throw;
        }
    }

    private async Task<object?> ExecuteCoreAsync(
        IServiceProvider services, Envelope envelope, HandlerEntry handler, Type? expectedResultType, MessageContext? parent, CancellationToken ct)
    {
        if (parent is not null)
        {
            if (parent.Depth + 1 > options.MaxInvokeDepth)
                throw new MessengerException($"Maximum invoke depth {options.MaxInvokeDepth} exceeded while invoking {handler.Descriptor} (cycle?).");

            var nested = new MessageContext(this, services, envelope, handler.Descriptor, parent, parent.ExecutionState, expectedResultType, ct);
            return await RunAsync(nested, handler);
        }

        var scope = services.GetRequiredService<ExecutionScope>();
        if (scope.Current is not null)
            throw new MessengerException(
                "Another message is already being processed in this service scope. Use the IMessageContext (or IMessageBus injected into the handler) " +
                "for nested invocations, or create a separate scope for concurrent work.");

        var execution = new Execution();
        var root = new MessageContext(this, services, envelope, handler.Descriptor, null, execution, expectedResultType, ct);
        execution.Root = root;

        var outbox = services.GetRequiredService<IOutbox>();
        object? result;
        scope.Current = execution;
        try
        {
            result = await RunAsync(root, handler);
        }
        catch
        {
            scope.Current = null;
            await outbox.DiscardAsync(CancellationToken.None);
            throw;
        }

        scope.Current = null;
        await outbox.FlushAsync(ct);
        await execution.RunCompletedCallbacksAsync(ct);
        return result;
    }

    public async ValueTask StageAsync(
        IServiceProvider services, object message, DeliveryMode mode, DeliveryOptions? deliveryOptions,
        DateTimeOffset? dueAt, string? scheduleKey, IMessageContext? cause, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(message);

        var envelope = envelopes.Create(message, mode, deliveryOptions, cause ?? CurrentContext.Value, services);
        envelope.DueAt = dueAt;
        envelope.ScheduleKey = scheduleKey;

        // Validate right away (inside the caller transaction), not only when sending.
        if (envelope.Destination is null)
            router.Route(envelope);

        var outbox = services.GetRequiredService<IOutbox>();
        await outbox.StageAsync(envelope, ct);

        if (services.GetRequiredService<ExecutionScope>().Current is null)
            await outbox.FlushAsync(ct);
    }

    public async ValueTask StageCancellationAsync(IServiceProvider services, string scheduleKey, CancellationToken ct)
    {
        var outbox = services.GetRequiredService<IOutbox>();
        await outbox.StageCancellationAsync(scheduleKey, ct);

        if (services.GetRequiredService<ExecutionScope>().Current is null)
            await outbox.FlushAsync(ct);
    }

    internal static TResult CastResult<TResult>(object? result, object message) => result switch
    {
        TResult typed => typed,
        null when default(TResult) is null => default!,
        _ => throw new MessengerException(
            $"Handler for '{message.GetType().FullName}' did not return a value of type '{typeof(TResult).FullName}'" +
            (result is null ? "." : $" (returned '{result.GetType().FullName}')."))
    };

    private static async Task<object?> RunAsync(MessageContext context, HandlerEntry handler)
    {
        var previous = CurrentContext.Value;
        CurrentContext.Value = context;
        try
        {
            return await handler.Pipeline(context);
        }
        finally
        {
            CurrentContext.Value = previous;
        }
    }
}
