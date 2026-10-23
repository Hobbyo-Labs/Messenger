using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Ordering;
using Hobbyo.Messenger.Transports;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Hosting;

/// <summary>At startup builds and validates the handler model (configuration errors fail the startup) and starts the transports.</summary>
internal sealed class MessengerHostedService(
    IHandlerRegistry registry,
    IEnumerable<ITransport> transports,
    MessengerOptions options,
    IOrderingKeyResolver ordering,
    ILogger<MessengerHostedService> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        registry.EnsureBuilt();
        WarnAboutUnorderedTransports();

        foreach (var transport in transports)
            await transport.StartAsync(cancellationToken);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        foreach (var transport in transports.Reverse())
            await transport.StopAsync(cancellationToken);
    }

    /// <summary>An ordered message routed to a transport that cannot keep the order would silently lose the guarantee.</summary>
    private void WarnAboutUnorderedTransports()
    {
        var byScheme = transports.GroupBy(t => t.Scheme, StringComparer.OrdinalIgnoreCase).ToDictionary(g => g.Key, g => g.Last(), StringComparer.OrdinalIgnoreCase);
        foreach (var messageType in registry.Handlers.Select(h => h.Descriptor.MessageType).Distinct().Where(ordering.IsOrdered))
        {
            foreach (var rule in options.Routing.Rules.Where(r => r.Matches(messageType)))
            {
                if (byScheme.TryGetValue(rule.Destination.Scheme, out var transport) && !transport.Capabilities.HasFlag(TransportCapabilities.OrderedPartitions))
                    logger.LogWarning("Message {MessageType} is ordered by key, but transport '{Scheme}' does not keep the order (no OrderedPartitions capability)",
                        messageType.FullName, rule.Destination.Scheme);
            }
        }
    }
}
