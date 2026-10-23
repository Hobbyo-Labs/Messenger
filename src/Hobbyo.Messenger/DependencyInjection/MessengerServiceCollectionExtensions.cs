using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Delivery;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.GeneratedValues;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Hosting;
using Hobbyo.Messenger.Invocation;
using Hobbyo.Messenger.Metadata;
using Hobbyo.Messenger.Observability;
using Hobbyo.Messenger.Outbox;
using Hobbyo.Messenger.Pipeline;
using Hobbyo.Messenger.Routing;
using Hobbyo.Messenger.Runtime;
using Hobbyo.Messenger.Scheduling;
using Hobbyo.Messenger.Transports;
using Hobbyo.Messenger.Transports.Local;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Hobbyo.Messenger;

public static class MessengerServiceCollectionExtensions
{
    /// <summary>
    /// Registers the Messenger. All components are registered with <c>TryAdd</c> — a custom implementation
    /// can be registered before this call, or swapped in via <see cref="MessengerBuilder.Replace{TService,TImplementation}"/>.
    /// The calling assembly is always scanned, besides the assemblies added with <c>o.Discovery.IncludeAssembly(...)</c>
    /// (opt out with <see cref="HandlerDiscoveryOptions.ScanCallingAssembly"/> = false). Native AOT has no calling assembly — the entry
    /// assembly is scanned instead; add other assemblies with <c>IncludeAssembly</c>.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public static MessengerBuilder AddMessenger(this IServiceCollection services, Action<MessengerOptions>? configure = null)
    {
        var options = new MessengerOptions();
        configure?.Invoke(options);
        if (options.Discovery.ScanCallingAssembly)
        {
            Assembly? calling;
            try
            {
                calling = Assembly.GetCallingAssembly();
            }
            catch (PlatformNotSupportedException)
            {
                // Native AOT has no calling assembly — the entry assembly is the best guess (others via o.Discovery.IncludeAssembly)
                calling = Assembly.GetEntryAssembly();
            }

            if (calling is not null)
                options.Discovery.IncludeAssembly(calling);
        }

        // [Generated] members: the outermost middleware, only for messages that have such members
        options.Middleware.Use<GeneratedValuesMiddleware>()
            .When(h => GeneratedMessageModel.For(h.MessageType).HasMembers)
            .WithOrder(int.MinValue);

        // A message this deployment cannot read yet (newer version / new type from a newer deployment): wait, never dead-letter right away.
        options.ErrorHandling.Library.On<Serialization.MessageVersionTooNewException>()
            .RetryWithCooldown(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(10));
        options.ErrorHandling.Library.On<Serialization.UnknownMessageTypeException>()
            .RetryWithCooldown(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(10));
        options.ErrorHandling.Library.On<Serialization.UnsupportedContentTypeException>()
            .RetryWithCooldown(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(10));

        services.AddLogging();
        services.TryAddSingleton(options);
        services.TryAddSingleton(TimeProvider.System);

        // Handler model
        services.TryAddSingleton<IHandlerRegistry, HandlerRegistry>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerSource, ConventionHandlerSource>());
        services.TryAddSingleton<IHandlerInvokerFactory, ReflectionHandlerInvokerFactory>();
        services.TryAddSingleton<IMiddlewarePipelineFactory, MiddlewarePipelineFactory>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, GeneratedValuesValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IParameterBinder, MessageParameterBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IParameterBinder, ContextParameterBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IParameterBinder, MetadataParameterBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IParameterBinder, ServiceParameterBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerTargetBinder, ActivatorTargetBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, TupleReturnValueHandler>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, OutgoingMessagesReturnValueHandler>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, ResultReturnValueHandler>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, EnumerableReturnValueHandler>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, CascadingMessageReturnValueHandler>());

        // Messages
        services.TryAddSingleton<Identities.MessengerIdentities>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Identities.IIdentityCatalog, Identities.MessagingIdentityCatalog>());
        services.TryAddSingleton<IMessageTypeRegistry, MessageTypeRegistry>();
        services.TryAddSingleton<IMessageTypeClassifier, DefaultMessageTypeClassifier>();
        services.TryAddSingleton<IEnvelopeFactory, EnvelopeFactory>();
        services.TryAddSingleton<Ordering.IOrderingKeyResolver, Ordering.DefaultOrderingKeyResolver>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, Ordering.OrderingValidator>());
        services.TryAddSingleton<Serialization.IMessageSerializer>(sp =>
            new Serialization.SystemTextJsonMessageSerializer(sp.GetRequiredService<MessengerOptions>().Serialization.JsonOptions));
        services.TryAddSingleton<Serialization.IMessageSerializerSelector, Serialization.MessageSerializerSelector>();
        services.TryAddSingleton<Serialization.IEnvelopeSerializer, Serialization.EnvelopeSerializer>();
        services.TryAddSingleton<Upcasting.IMessageUpcasterRegistry, Upcasting.MessageUpcasterRegistry>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, Upcasting.UpcastingValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, Serialization.JsonTypeInfoValidator>());

        // Metadata: header propagation, trace context, custom propagators (in this order)
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IContextPropagator, HeaderPropagator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IContextPropagator, TraceContextPropagator>());
        foreach (var propagator in options.Metadata.PropagatorDescriptors)
            services.TryAddEnumerable(propagator);

        // Runtime
        services.TryAddSingleton<MessageExecutor>();
        services.TryAddSingleton<IHandlerExecutor>(sp => sp.GetRequiredService<MessageExecutor>());
        services.TryAddScoped<ExecutionScope>();
        services.TryAddScoped<IMessageBus, MessageBus>();
        services.TryAddScoped<IOutbox, InMemoryOutbox>();

        // Delivery
        services.TryAddSingleton<IMessageRouter, DefaultMessageRouter>();
        services.TryAddSingleton<IEnvelopeDispatcher, EnvelopeDispatcher>();
        services.TryAddSingleton<IMessageScheduler, InMemoryMessageScheduler>();
        services.TryAddSingleton<IEnvelopeReceiver, EnvelopeReceiver>();
        services.TryAddSingleton<LocalTransport>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ITransport, LocalTransport>(sp => sp.GetRequiredService<LocalTransport>()));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, LocalQueueValidator>());

        // Errors and observability
        services.TryAddSingleton<IErrorPolicy, DefaultErrorPolicy>();
        services.TryAddSingleton<IDeadLetterQueue, InMemoryDeadLetterQueue>();
        services.TryAddSingleton<MessengerObservers>();

        services.AddHostedService<MessengerHostedService>();

        return new MessengerBuilder(services, options);
    }
}

public sealed class MessengerBuilder(IServiceCollection services, MessengerOptions options)
{
    public IServiceCollection Services { get; } = services;

    public MessengerOptions Options { get; } = options;

    public MessengerBuilder Configure(Action<MessengerOptions> configure)
    {
        configure(Options);
        return this;
    }

    /// <summary>Replaces the default implementation of a component with a custom one.</summary>
    public MessengerBuilder Replace<TService, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TImplementation>(
        ServiceLifetime lifetime = ServiceLifetime.Singleton)
        where TService : class
        where TImplementation : class, TService
    {
        Services.Replace(ServiceDescriptor.Describe(typeof(TService), typeof(TImplementation), lifetime));
        return this;
    }

    /// <summary>Adds another implementation of a multi-implementation extension point (binder, return handler, observer, transport, ...).</summary>
    public MessengerBuilder Add<TService, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TImplementation>(
        ServiceLifetime lifetime = ServiceLifetime.Singleton)
        where TService : class
        where TImplementation : class, TService
    {
        Services.TryAddEnumerable(ServiceDescriptor.Describe(typeof(TService), typeof(TImplementation), lifetime));
        return this;
    }
}
