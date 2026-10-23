using Hobbyo.Messenger.Cqrs.DomainEvents;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Hobbyo.Messenger.EntityFrameworkCore;

public static class EfCoreMessengerBuilderExtensions
{
    /// <summary>
    /// Connects the messenger to EF Core: a unit of work (transaction + <c>SaveChanges</c>) around processing,
    /// loading/storing entities through <typeparamref name="TDbContext"/> and collecting domain events from the ChangeTracker.
    /// Components are registered with <c>Replace</c>, so the order relative to <c>AddCqrs</c> does not matter.
    /// </summary>
    public static MessengerBuilder AddEntityFrameworkCore<TDbContext>(this MessengerBuilder builder, Action<EfCoreMessengerOptions>? configure = null)
        where TDbContext : DbContext
    {
        var options = new EfCoreMessengerOptions();
        configure?.Invoke(options);

        builder.Replace<IEntityAccess, EfCoreEntityAccess<TDbContext>>();
        builder.Replace<IDomainEventCollector, ChangeTrackerDomainEventCollector<TDbContext>>(ServiceLifetime.Scoped);

        // Saga associations go to the database when the model maps them (modelBuilder.AddMessengerSagaAssociations()), otherwise in memory.
        builder.Services.TryAddSingleton<InMemorySagaAssociationStore>();
        builder.Services.Replace(ServiceDescriptor.Scoped<ISagaAssociationStore>(sp =>
        {
            var db = sp.GetRequiredService<TDbContext>();
            return db.Model.FindEntityType(typeof(SagaAssociationRow)) is not null
                ? new EfCoreSagaAssociationStore<TDbContext>(db, sp.GetRequiredService<SagaIdentities>())
                : sp.GetRequiredService<InMemorySagaAssociationStore>();
        }));

        // Saga state: JSON rows (modelBuilder.AddMessengerSagaState()) or mapped entities, in the same SaveChanges as everything else.
        builder.Services.TryAddSingleton(TimeProvider.System);
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<ISagaStoreFactory, EfJsonSagaStoreFactory<TDbContext>>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<ISagaStoreFactory, EfEntitySagaStoreFactory<TDbContext>>());
        builder.Replace<ISagaStorageTransaction, EfSagaStorageTransaction<TDbContext>>();

        // A version conflict (saga state, or any entity with a concurrency token) surfaces at SaveChanges: retry in a fresh scope.
        builder.Options.ErrorHandling.Library.On<DbUpdateConcurrencyException>()
            .Retry(3).RetryWithCooldown(TimeSpan.FromMilliseconds(20), TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(500));

        // rollback-only rethrows the nested failure wrapped: the rules decide by the real failure (the unit of work still rolls back)
        builder.Options.ErrorHandling.Library.Unwrap<UnitOfWorkRollbackOnlyException>();

        builder.Options.Middleware.Use<TransactionMiddleware<TDbContext>>()
            .When(h => options.TransactionPredicate(h))
            .WithOrder(options.TransactionMiddlewareOrder);

        if (options.Durable is { } durable)
            Durable.DurableMessagingRegistration.Register<TDbContext>(builder, options, durable);
        else
            builder.Services.AddHostedService<NonDurableOutboxCheck<TDbContext>>();

        return builder;
    }
}
