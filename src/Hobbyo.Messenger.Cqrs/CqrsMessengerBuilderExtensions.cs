using Hobbyo.Messenger.Cqrs.DomainEvents;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Cqrs.Handlers;
using Hobbyo.Messenger.Cqrs.Sagas;
using Hobbyo.Messenger.Cqrs.UseCases;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Invocation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Hobbyo.Messenger.Cqrs;

public static class CqrsMessengerBuilderExtensions
{
    /// <summary>
    /// Adds the CQRS layer: message roles and their validation, aggregate handlers, <see cref="EntityAttribute"/> loading,
    /// storing new aggregates and domain events. Everything goes through public extension points of the core — every part can be replaced.
    /// </summary>
    public static MessengerBuilder AddCqrs(this MessengerBuilder builder, Action<CqrsOptions>? configure = null)
    {
        var options = new CqrsOptions();
        configure?.Invoke(options);

        var services = builder.Services;
        services.TryAddSingleton(options);

        // commands, queries and events in a mapped namespace get their conventional identity at startup (readable before first sent)
        builder.Options.Identities.MessagesWhere(t => typeof(ICommand).IsAssignableFrom(t) || typeof(IEvent).IsAssignableFrom(t) ||
                                                      CqrsOptions.ImplementsOpenGeneric(t, typeof(IQuery<>)));
        services.TryAddSingleton<SagaIdentities>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, SagaIdentityValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Identities.IIdentityCatalog, SagaIdentityCatalog>());

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerSource, AggregateHandlerSource>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerSource, UseCaseHandlerSource>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerSource, SagaHandlerSource>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerTargetBinder, SagaTargetBinder>());
        services.TryAddSingleton<ISagaCorrelationResolver, ConventionSagaCorrelationResolver>();
        services.TryAddSingleton<InMemorySagaAssociationStore>();
        services.TryAddScoped<ISagaAssociationStore>(sp => sp.GetRequiredService<InMemorySagaAssociationStore>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IContextPropagator, SagaStackPropagator>());
        // saga state JSON goes through the messenger's chain (AddJsonContext contexts; reflection only while it is enabled)
        services.TryAddSingleton<ISagaSerializer>(sp =>
            new SystemTextJsonSagaSerializer(sp.GetRequiredService<Configuration.MessengerOptions>().Serialization.JsonTypeInfoResolver));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Serialization.IJsonTypeRequirementSource, SagaStateJsonRequirements>());
        services.TryAddSingleton<ISagaStateUpcasterRegistry, SagaStateUpcasterRegistry>();
        services.TryAddSingleton<SagaStateCodec>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, SagaStateVersioningValidator>());
        services.TryAddSingleton<InMemorySagaStateTable>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ISagaStoreFactory, InMemorySagaStoreFactory>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ISagaStoreFactory, EntitySagaStoreFactory>());
        services.TryAddSingleton<SagaStoreProvider>();
        services.TryAddSingleton<SagaPersistence>();
        services.TryAddScoped<SagaUnitOfWork>();
        services.TryAddSingleton<ISagaStorageTransaction, ImmediateSagaStorageTransaction>();
        services.TryAddSingleton<ISagaMigrator, SagaMigrator>();

        // Optimistic concurrency on sagas: retry right away a few times (a fresh scope reloads the current state), then with a cooldown.
        builder.Options.ErrorHandling.Library.On<SagaConcurrencyException>()
            .Retry(3).RetryWithCooldown(TimeSpan.FromMilliseconds(20), TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(500));
        // Saga state written by a newer deployment: wait for this one to be replaced, never dead-letter right away.
        builder.Options.ErrorHandling.Library.On<SagaStateVersionTooNewException>()
            .RetryWithCooldown(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(10));
        // SagaNotFoundBehavior.Throw: the message may have overtaken the commit of the saga's Start — retry a while, then dead-letter.
        builder.Options.ErrorHandling.Library.On<SagaNotFoundException>()
            .RetryWithCooldown(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelConvention, CqrsRoleConvention>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelConvention, InTransactionConvention>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerModelValidator, CqrsModelValidator>());

        services.TryAddSingleton<IEntityIdResolver, ConventionEntityIdResolver>();
        services.TryAddSingleton<IIdConverter, DefaultIdConverter>();
        services.TryAddSingleton<IEntityAccess, DependencyInjectionEntityAccess>();
        services.TryAddSingleton<EntityBindingFactory>();
        services.TryAddScoped<EntityTracker>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IParameterBinder, EntityParameterBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerTargetBinder, AggregateTargetBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerTargetBinder, UseCaseTargetBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHandlerTargetBinder, UseCaseListenerTargetBinder>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, NewAggregateReturnValueHandler>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, CommandCascadeReturnValueHandler>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IReturnValueHandler, ReturnedEventReturnValueHandler>());

        services.TryAddScoped<IDomainEventCollector, TrackedEntityDomainEventCollector>();
        services.TryAddScoped<IDomainEventDispatcher, DomainEventDispatcher>();

        services.TryAddScoped<CqrsBuses>();
        services.TryAddScoped<ICommandBus>(sp => sp.GetRequiredService<CqrsBuses>());
        services.TryAddScoped<IQueryBus>(sp => sp.GetRequiredService<CqrsBuses>());
        services.TryAddScoped<IEventBus>(sp => sp.GetRequiredService<CqrsBuses>());

        // Innermost: updating the aggregate and collecting events must still happen inside the transaction.
        builder.Options.Middleware.Use<AggregateUpdateMiddleware>().ForKinds(CqrsHandlerKinds.Aggregate).WithOrder(int.MaxValue - 1);
        builder.Options.Middleware.Use<SagaMiddleware>().ForKinds(CqrsHandlerKinds.Saga, CqrsHandlerKinds.SagaStart).WithOrder(int.MaxValue - 1);
        builder.Options.Middleware.Use<DomainEventsMiddleware>().WithOrder(int.MaxValue);

        return builder;
    }
}
