using Hobbyo.Messenger.Observability;
using Hobbyo.Messenger.Routing;
using Hobbyo.Messenger.Scheduling;
using Hobbyo.Messenger.Transports;

namespace Hobbyo.Messenger.Delivery;

/// <summary>Hands the envelope over to a transport (or to the scheduler when it is due in the future).</summary>
public interface IEnvelopeDispatcher
{
    ValueTask DispatchAsync(Envelope envelope, CancellationToken cancellationToken = default);

    ValueTask CancelScheduledAsync(string scheduleKey, CancellationToken cancellationToken = default);
}

public sealed class EnvelopeDispatcher(
    IMessageRouter router,
    IEnumerable<ITransport> transports,
    IMessageScheduler scheduler,
    MessengerObservers observers,
    TimeProvider time) : IEnvelopeDispatcher
{
    private readonly Dictionary<string, ITransport> _transports =
        transports.GroupBy(t => t.Scheme, StringComparer.OrdinalIgnoreCase).ToDictionary(g => g.Key, g => g.Last(), StringComparer.OrdinalIgnoreCase);

    public async ValueTask DispatchAsync(Envelope envelope, CancellationToken cancellationToken = default)
    {
        if (envelope.DueAt is { } dueAt && dueAt > time.GetUtcNow())
        {
            await scheduler.ScheduleAsync(envelope, cancellationToken);
            observers.Scheduled(envelope);
            return;
        }

        envelope.DueAt = null;

        if (envelope.Destination is not null)
        {
            await SendAsync(envelope, cancellationToken);
            return;
        }

        var routes = router.Route(envelope);
        foreach (var route in routes)
        {
            var target = routes.Count == 1 ? envelope : envelope.CloneForDestination(route.Destination, route.HandlerId);
            target.Destination = route.Destination;
            target.HandlerId = route.HandlerId;
            await SendAsync(target, cancellationToken);
        }
    }

    public async ValueTask CancelScheduledAsync(string scheduleKey, CancellationToken cancellationToken = default)
    {
        await scheduler.CancelAsync(scheduleKey, cancellationToken);
        observers.ScheduleCancelled(scheduleKey);
    }

    private async ValueTask SendAsync(Envelope envelope, CancellationToken cancellationToken)
    {
        var scheme = envelope.Destination!.Scheme;
        if (!_transports.TryGetValue(scheme, out var transport))
            throw new MessengerException($"No transport registered for scheme '{scheme}' (destination '{envelope.Destination}').");

        observers.Dispatched(envelope);
        await transport.SendAsync(envelope, cancellationToken);
    }
}
