namespace Hobbyo.Messenger.Runtime;

/// <summary>Creates envelopes for new messages (identity, correlation, causation, headers).</summary>
public interface IEnvelopeFactory
{
    /// <summary>Creates the envelope for <paramref name="message"/>.</summary>
    /// <param name="message">The message to wrap.</param>
    /// <param name="mode">How the message is delivered.</param>
    /// <param name="options">Per-call delivery options (headers, destination, schedule), if any.</param>
    /// <param name="cause">The message being handled that causes this one (correlation/causation and propagated headers); null at the root.</param>
    /// <param name="services">The scope of the sender (passed to <see cref="IContextPropagator.Inject"/>).</param>
    Envelope Create(object message, DeliveryMode mode, DeliveryOptions? options, IMessageContext? cause, IServiceProvider services);
}

/// <summary>
/// Builds the envelope, lets the <see cref="IContextPropagator"/>s add metadata (propagated headers, trace context, custom state)
/// and finally applies explicit <see cref="DeliveryOptions"/> headers, which win.
/// </summary>
public sealed class EnvelopeFactory(
    IMessageTypeRegistry types,
    IEnumerable<IContextPropagator> propagators,
    Ordering.IOrderingKeyResolver ordering) : IEnvelopeFactory
{
    private readonly IContextPropagator[] _propagators = propagators.ToArray();

    public Envelope Create(object message, DeliveryMode mode, DeliveryOptions? options, IMessageContext? cause, IServiceProvider services)
    {
        var identity = types.GetIdentity(message.GetType());
        var envelope = new Envelope(message)
        {
            MessageType = identity.Name,
            MessageVersion = identity.Version,
            Mode = mode,
            CausationId = cause?.Envelope.Id,
            // an invocation never leaves the process
            Destination = mode == DeliveryMode.Invoke ? null : options?.Destination,
            // ordering matters only for asynchronous deliveries
            OrderingKey = mode == DeliveryMode.Invoke ? null : ordering.GetKey(message),
        };
        envelope.CorrelationId = cause?.Envelope.CorrelationId ?? envelope.Id;

        foreach (var propagator in _propagators)
            propagator.Inject(services, envelope, cause);

        if (options is not null)
        {
            foreach (var (name, value) in options.Headers)
                envelope.Headers[name] = value;
        }

        return envelope;
    }
}
