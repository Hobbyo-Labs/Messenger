using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Routing;

/// <param name="Destination">Destination (the scheme selects the transport).</param>
/// <param name="HandlerId">The specific handler for local fan-out; null = the receiver picks the handlers itself.</param>
public readonly record struct MessageRoute(Uri Destination, string? HandlerId = null);

/// <summary>Decides where a message goes. Called when staging (validation) and when sending.</summary>
public interface IMessageRouter
{
    /// <exception cref="NoHandlerException">Send without a receiver.</exception>
    /// <exception cref="MultipleHandlersException">Send with multiple receivers.</exception>
    IReadOnlyList<MessageRoute> Route(Envelope envelope);
}

/// <summary>
/// Explicit rules from <see cref="RoutingOptions"/> take precedence; otherwise the message is delivered
/// to local handlers — one route per handler (each handler processes the message separately, with its own retries).
/// An explicit <c>local://queue</c> rule is fanned out the same way: one route per handler, all to that queue.
/// </summary>
public sealed class DefaultMessageRouter(MessengerOptions options, IHandlerRegistry registry) : IMessageRouter
{
    public IReadOnlyList<MessageRoute> Route(Envelope envelope)
    {
        var messageType = envelope.Message.GetType();

        var explicitRoutes = options.Routing.Rules
            .Where(r => r.Matches(messageType))
            .Select(r => r.Destination)
            .Distinct()
            .SelectMany(destination => IsLocal(destination) ? LocalRoutes(destination, messageType) : [new MessageRoute(destination)])
            .ToArray();

        var routes = explicitRoutes.Length > 0
            ? explicitRoutes
            : registry.GetHandlers(messageType)
                .Select(h => new MessageRoute(LocalUri(options.Local.QueueFor(h.Descriptor)), h.Descriptor.Id))
                .ToArray();

        if (envelope.Mode == DeliveryMode.Send)
        {
            if (routes.Length == 0) throw new NoHandlerException(messageType);
            if (routes.Length > 1) throw new MultipleHandlersException(messageType, registry.GetHandlers(messageType).Select(h => h.Descriptor));
        }

        return routes;
    }

    public static Uri LocalUri(string queue) => new($"local://{queue}");

    private static bool IsLocal(Uri destination) => destination.Scheme.Equals("local", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// An explicit local queue: one route per handler (like the default routing), so each handler has its own delivery, retries and dead
    /// letter — one shared delivery would be deleted (durable queue) or retried as a whole by the first handler.
    /// </summary>
    private IEnumerable<MessageRoute> LocalRoutes(Uri destination, Type messageType)
    {
        var handlers = registry.GetHandlers(messageType);
        return handlers.Count == 0 ? [new MessageRoute(destination)] : handlers.Select(h => new MessageRoute(destination, h.Descriptor.Id));
    }
}
