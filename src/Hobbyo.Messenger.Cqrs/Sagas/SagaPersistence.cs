using Hobbyo.Messenger.Cqrs.Entities;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>
/// Picks the <see cref="ISagaStoreFactory"/> for a store kind (highest priority wins) and builds the store of a saga type: the configured store,
/// lazily migrating from <c>MigrateFrom</c> and — for a renamed saga — from the same stores under its earlier identities
/// (<see cref="SagaStoreDescriptor.SagaName"/>; the entity store does not key by the saga type and needs no migration).
/// </summary>
public sealed class SagaStoreProvider(CqrsOptions options, IEnumerable<ISagaStoreFactory> factories, SagaIdentities identities)
{
    private readonly Dictionary<string, ISagaStoreFactory> _factories = factories
        .GroupBy(f => f.Kind, StringComparer.Ordinal)
        .ToDictionary(g => g.Key, g => g.OrderByDescending(f => f.Priority).First(), StringComparer.Ordinal);

    public ISagaStore Create(IServiceProvider scope, Type sagaType)
    {
        var (store, migrateFrom) = options.SagaStorage.Resolve(sagaType);
        var target = Create(scope, store);
        foreach (var source in RenamedSources(sagaType, store))
            target = new MigratingSagaStore(Create(scope, source), target);

        if (migrateFrom is null) return target;

        target = new MigratingSagaStore(Create(scope, migrateFrom), target);
        foreach (var source in RenamedSources(sagaType, migrateFrom))
            target = new MigratingSagaStore(Create(scope, source), target);
        return target;
    }

    /// <summary>
    /// Every move the configuration of the saga type still asks for, in the order the bulk migration and the sweep run them: the earlier
    /// identities of a renamed saga into its store and into its <c>MigrateFrom</c> store, then <c>MigrateFrom</c> into the store.
    /// </summary>
    public IReadOnlyList<(SagaStoreDescriptor From, SagaStoreDescriptor To)> PendingMigrations(Type sagaType, bool includeMigrateFrom = true)
    {
        var (store, migrateFrom) = options.SagaStorage.Resolve(sagaType);
        var moves = RenamedSources(sagaType, store).Select(source => (source, store)).ToList();
        if (migrateFrom is null) return moves;

        moves.AddRange(RenamedSources(sagaType, migrateFrom).Select(source => (source, migrateFrom)));
        if (includeMigrateFrom) moves.Add((migrateFrom, store));
        return moves;
    }

    /// <summary>The store under every earlier identity of a renamed saga (none for the entity store, which does not key by the saga type).</summary>
    public IEnumerable<SagaStoreDescriptor> RenamedSources(Type sagaType, SagaStoreDescriptor store) =>
        store.Kind == SagaStoreDescriptor.EntityKind || store.SagaName is not null
            ? []
            : identities.PreviousOf(sagaType).Select(previous => store with { SagaName = previous });

    public ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor) => Factory(descriptor).Create(scope, descriptor);

    public string? Validate(Type sagaType, Type idType, IServiceProviderIsService isService)
    {
        var (store, migrateFrom) = options.SagaStorage.Resolve(sagaType);
        return Validate(sagaType, idType, store, isService) ?? (migrateFrom is null ? null : Validate(sagaType, idType, migrateFrom, isService));
    }

    private string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService) =>
        _factories.TryGetValue(descriptor.Kind, out var factory)
            ? factory.Validate(sagaType, idType, descriptor, isService)
            : $"No saga store is registered for kind '{descriptor.Kind}' (configured store: {descriptor}).";

    private ISagaStoreFactory Factory(SagaStoreDescriptor descriptor) =>
        _factories.TryGetValue(descriptor.Kind, out var factory)
            ? factory
            : throw new MessengerException($"No saga store is registered for kind '{descriptor.Kind}'.");
}

/// <summary>
/// Scoped state of saga persistence: one store per saga type for the scope (a migrating store remembers where each saga came from)
/// and the version every loaded or inserted saga instance has, for optimistic concurrency.
/// </summary>
public sealed class SagaUnitOfWork(SagaStoreProvider provider, IServiceProvider scope)
{
    private readonly Dictionary<Type, ISagaStore> _stores = [];
    private readonly Dictionary<object, long> _versions = new(ReferenceEqualityComparer.Instance);

    public ISagaStore Store(Type sagaType)
    {
        if (!_stores.TryGetValue(sagaType, out var store))
            _stores[sagaType] = store = provider.Create(scope, sagaType);
        return store;
    }

    internal long VersionOf(object saga) => _versions.GetValueOrDefault(saga);

    internal void SetVersion(object saga, long version) => _versions[saga] = version;

    internal void Forget(object saga) => _versions.Remove(saga);
}

/// <summary>
/// Saga persistence behind the <see cref="IEntityAccess"/> shape the saga runtime uses (loading by id, adding a new saga,
/// update and removal after a handler). Routes every call to the saga type's <see cref="ISagaStore"/> and keeps versions in the
/// scope's <see cref="SagaUnitOfWork"/>: an update/delete expects the version the saga was loaded with.
/// </summary>
public sealed class SagaPersistence(SagaStoreProvider provider) : IEntityAccess
{
    public string? ValidateLoader(Type entityType, Type idType, IServiceProviderIsService isService) =>
        provider.Validate(entityType, idType, isService);

    public async ValueTask<object?> LoadAsync(IServiceProvider services, Type entityType, Type idType, object id, CancellationToken cancellationToken)
    {
        var work = Work(services);
        var loaded = await work.Store(entityType).LoadAsync(entityType, SagaAssociation.FormatValue(id), cancellationToken);
        if (loaded is null) return null;

        work.SetVersion(loaded.Saga, loaded.Version);
        return loaded.Saga;
    }

    public async ValueTask AddAsync(IServiceProvider services, object entity, CancellationToken cancellationToken)
    {
        var work = Work(services);
        await work.Store(entity.GetType()).InsertAsync(Saga(entity), SagaIds.Format(entity), 1, cancellationToken);
        work.SetVersion(entity, 1);
    }

    public async ValueTask UpdateAsync(IServiceProvider services, object entity, CancellationToken cancellationToken)
    {
        var work = Work(services);
        var version = work.VersionOf(entity);
        await work.Store(entity.GetType()).UpdateAsync(Saga(entity), SagaIds.Format(entity), version, cancellationToken);
        work.SetVersion(entity, version + 1);
    }

    public async ValueTask RemoveAsync(IServiceProvider services, object entity, CancellationToken cancellationToken)
    {
        var work = Work(services);
        await work.Store(entity.GetType()).DeleteAsync(entity.GetType(), SagaIds.Format(entity), work.VersionOf(entity), cancellationToken);
        work.Forget(entity);
    }

    private static SagaUnitOfWork Work(IServiceProvider services) => services.GetRequiredService<SagaUnitOfWork>();

    private static Saga Saga(object entity) =>
        entity as Saga ?? throw new MessengerException($"'{entity.GetType().Name}' is configured as a saga but does not derive from {nameof(Cqrs.Saga)}.");
}
