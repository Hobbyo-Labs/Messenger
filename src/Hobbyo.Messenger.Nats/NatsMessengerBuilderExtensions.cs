using Hobbyo.Messenger.Transports;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Hobbyo.Messenger.Nats;

public static class NatsMessengerBuilderExtensions
{
    /// <summary>
    /// Adds the NATS JetStream transport (<c>nats://</c>). Route messages to it with
    /// <c>o.Routing.Route&lt;T&gt;(NatsUri.Default)</c>; messages published by other services are consumed via
    /// <see cref="NatsMessengerOptions.Listen{TMessage}"/> (or a route to NATS in this service too).
    /// </summary>
    public static MessengerBuilder AddNats(this MessengerBuilder builder, Action<NatsMessengerOptions>? configure = null)
    {
        var options = new NatsMessengerOptions();
        configure?.Invoke(options);

        builder.Services.TryAddSingleton(options);
        builder.Services.TryAddSingleton<NatsTransport>();
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<ITransport, NatsTransport>(sp => sp.GetRequiredService<NatsTransport>()));
        return builder;
    }
}
