using Hobbyo.Messenger.Transports;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Observability;

/// <summary>Hooks into the message lifecycle (tracing, metrics, test tracking). All methods are optional.</summary>
public interface IMessengerObserver
{
    /// <summary>The envelope was handed to a transport.</summary>
    void Dispatched(Envelope envelope) { }

    /// <summary>The envelope was handed to the scheduler (sent in the future).</summary>
    void Scheduled(Envelope envelope) { }

    void ScheduleCancelled(string scheduleKey) { }

    /// <summary>A transport handed the envelope over for processing.</summary>
    void Received(Envelope envelope) { }

    /// <summary>Processing of a received envelope finished (success, retry, dead letter, discard).</summary>
    void Processed(Envelope envelope, ReceiveOutcome outcome, Exception? exception) { }
}

/// <summary>Calls all registered observers; exceptions from observers are only logged.</summary>
public sealed class MessengerObservers(IEnumerable<IMessengerObserver> observers, ILogger<MessengerObservers> logger)
{
    private readonly IMessengerObserver[] _observers = observers.ToArray();

    public void Dispatched(Envelope envelope) => Notify(o => o.Dispatched(envelope));

    public void Scheduled(Envelope envelope) => Notify(o => o.Scheduled(envelope));

    public void ScheduleCancelled(string scheduleKey) => Notify(o => o.ScheduleCancelled(scheduleKey));

    public void Received(Envelope envelope) => Notify(o => o.Received(envelope));

    public void Processed(Envelope envelope, ReceiveOutcome outcome, Exception? exception) => Notify(o => o.Processed(envelope, outcome, exception));

    private void Notify(Action<IMessengerObserver> action)
    {
        foreach (var observer in _observers)
        {
            try
            {
                action(observer);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Messenger observer {Observer} failed", observer.GetType().Name);
            }
        }
    }
}
