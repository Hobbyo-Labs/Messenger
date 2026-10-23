using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Observability;
using Hobbyo.Messenger.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Transports;

/// <summary>
/// Every attempt runs in a new DI scope. An inline retry repeats immediately, a delayed retry
/// is returned to the transport (<see cref="ReceiveResult.Retry"/>) so it redelivers the message.
/// </summary>
internal sealed class EnvelopeReceiver(
    IServiceScopeFactory scopes,
    IHandlerRegistry registry,
    MessageExecutor executor,
    IErrorPolicy errorPolicy,
    IDeadLetterQueue deadLetters,
    MessengerObservers observers,
    TimeProvider time,
    IEnumerable<IContextPropagator> propagators,
    ILogger<EnvelopeReceiver> logger) : IEnvelopeReceiver
{
    private readonly IContextPropagator[] _propagators = propagators.ToArray();

    public async Task<ReceiveOutcome> ReceiveAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        observers.Received(envelope);

        var handlers = ResolveHandlers(envelope);
        if (handlers.Count == 0)
            return await DeadLetterAsync(envelope, null, new NoHandlerException(envelope.Message.GetType()), cancellationToken);

        while (true)
        {
            envelope.Attempts++;
            HandlerEntry? current = null;
            try
            {
                // Without a HandlerId (e.g. an external transport without per-handler consumers) all handlers run one after another;
                // a retry then repeats those that already succeeded too — handlers must be idempotent.
                foreach (var handler in handlers)
                {
                    current = handler;
                    await using var scope = scopes.CreateAsyncScope();
                    foreach (var propagator in _propagators)
                        propagator.Extract(envelope, scope.ServiceProvider);

                    await executor.ExecuteAsync(scope.ServiceProvider, envelope, handler, null, null, cancellationToken);
                }

                observers.Processed(envelope, ReceiveOutcome.Succeeded, null);
                return ReceiveOutcome.Succeeded;
            }
            catch (DeliveryLostException ex)
            {
                // another consumer owns the delivery now (the attempt was rolled back) — neither a retry nor a dead letter
                logger.LogInformation("Abandoning {Envelope}: {Reason}", envelope, ex.Message);
                observers.Processed(envelope, ReceiveOutcome.Abandoned, ex);
                return ReceiveOutcome.Abandoned;
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                var decision = errorPolicy.Decide(envelope, current?.Descriptor, ex);
                logger.LogWarning(ex, "Processing {Envelope} by {Handler} failed (attempt {Attempt}), decision: {Decision}",
                    envelope, current?.Descriptor, envelope.Attempts, decision);

                switch (decision)
                {
                    case ErrorDecision.RetryNowDecision:
                        continue;

                    case ErrorDecision.RetryAfterDecision retry:
                        var outcome = ReceiveOutcome.RetryAfter(retry.Delay);
                        observers.Processed(envelope, outcome, ex);
                        return outcome;

                    case ErrorDecision.DiscardDecision:
                        observers.Processed(envelope, ReceiveOutcome.Discarded, ex);
                        return ReceiveOutcome.Discarded;

                    default:
                        return await DeadLetterAsync(envelope, current?.Descriptor.Id, ex, cancellationToken);
                }
            }
        }
    }

    private IReadOnlyList<HandlerEntry> ResolveHandlers(Envelope envelope)
    {
        if (envelope.HandlerId is null)
            return registry.GetHandlers(envelope.Message.GetType());

        return registry.FindById(envelope.HandlerId) is { } handler ? [handler] : [];
    }

    private async Task<ReceiveOutcome> DeadLetterAsync(Envelope envelope, string? handlerId, Exception exception, CancellationToken cancellationToken)
    {
        logger.LogError(exception, "Moving {Envelope} to dead letter queue", envelope);
        await deadLetters.AddAsync(new DeadLetter(envelope, handlerId, exception, time.GetUtcNow()), cancellationToken);
        observers.Processed(envelope, ReceiveOutcome.DeadLettered, exception);
        return ReceiveOutcome.DeadLettered;
    }
}
