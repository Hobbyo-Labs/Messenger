namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>
/// Where saga state is stored (<see cref="CqrsOptions.SagaStorage"/>). Default: the JSON store, table <c>saga_state</c>.
/// Precedence for a saga type: <see cref="For{TSaga}"/> → <see cref="SagaStorageAttribute"/> on the saga → <see cref="When"/> rules
/// (first match) → <see cref="Default"/>.
/// <code>
/// o.SagaStorage.UseEntityStore();                                                // all sagas: own tables with columns
/// o.SagaStorage.When(t =&gt; t.Namespace!.Contains(".Billing."), s =&gt; s.JsonStore("billing.saga_state")); // by convention
/// o.SagaStorage.UseJsonStore();                                                  // all sagas: generic JSON table
/// o.SagaStorage.For&lt;OrderSaga&gt;().UseJsonStore("ordering.order_saga_state");    // own JSON table
/// o.SagaStorage.For&lt;ShipmentSaga&gt;().UseEntityStore();                         // mapped entity (DbSet&lt;T&gt;)
/// o.SagaStorage.For&lt;OrderSaga&gt;().UseEntityStore().MigrateFrom(s =&gt; s.JsonStore()); // lazy migration json → entity
/// </code>
/// </summary>
public sealed class SagaStoreOptions
{
    private readonly Dictionary<Type, SagaTypeStoreOptions> _types = [];
    private readonly List<(Func<Type, bool> Predicate, SagaStoreDescriptor Store)> _rules = [];

    public SagaStoreDescriptor Default { get; private set; } = SagaStoreDescriptor.Json();

    /// <summary>Default for all sagas: a JSON table (default <c>saga_state</c>; may be schema-qualified, e.g. <c>"bus.saga_state"</c>).</summary>
    public SagaStoreOptions UseJsonStore(string? table = null)
    {
        Default = SagaStoreDescriptor.Json(table);
        return this;
    }

    /// <summary>Default for all sagas: each saga is a mapped entity (EF Core <c>DbSet&lt;T&gt;</c> / <c>IEntityLoader</c>+<c>IEntityStore</c>).</summary>
    public SagaStoreOptions UseEntityStore()
    {
        Default = SagaStoreDescriptor.Entity();
        return this;
    }

    /// <summary>Convention: sagas matching <paramref name="predicate"/> use <paramref name="store"/> (unless configured more specifically).</summary>
    public SagaStoreOptions When(Func<Type, bool> predicate, Func<SagaStoreSelector, SagaStoreDescriptor> store)
    {
        _rules.Add((predicate, store(new SagaStoreSelector())));
        return this;
    }

    public SagaTypeStoreOptions For<TSaga>() where TSaga : Saga => For(typeof(TSaga));

    public SagaTypeStoreOptions For(Type sagaType)
    {
        if (!_types.TryGetValue(sagaType, out var options))
            _types[sagaType] = options = new SagaTypeStoreOptions();
        return options;
    }

    /// <summary>The store a saga type uses and, while it is being migrated, the store it is migrated from.</summary>
    public (SagaStoreDescriptor Store, SagaStoreDescriptor? MigrateFrom) Resolve(Type sagaType)
    {
        _types.TryGetValue(sagaType, out var options);
        var attribute = (SagaStorageAttribute?)Attribute.GetCustomAttribute(sagaType, typeof(SagaStorageAttribute), inherit: false);

        var store = options?.Store
            ?? (attribute is null ? null : Descriptor(attribute.Kind, attribute.Table))
            ?? _rules.FirstOrDefault(r => r.Predicate(sagaType)).Store
            ?? Default;

        var migrateFrom = options?.MigrateFromStore
            ?? (attribute?.MigrateFrom is { } kind ? Descriptor(kind, attribute.MigrateFromTable) : null);

        return (store, migrateFrom);
    }

    private static SagaStoreDescriptor Descriptor(string kind, string? table) =>
        kind == SagaStoreDescriptor.JsonKind ? SagaStoreDescriptor.Json(table) : new SagaStoreDescriptor(kind, table);
}

public sealed class SagaTypeStoreOptions
{
    internal SagaStoreDescriptor? Store { get; private set; }

    internal SagaStoreDescriptor? MigrateFromStore { get; private set; }

    public SagaTypeStoreOptions UseJsonStore(string? table = null) => Use(SagaStoreDescriptor.Json(table));

    public SagaTypeStoreOptions UseEntityStore() => Use(SagaStoreDescriptor.Entity());

    /// <summary>A store of a custom kind (an <see cref="ISagaStoreFactory"/> registered for <see cref="SagaStoreDescriptor.Kind"/>).</summary>
    public SagaTypeStoreOptions Use(SagaStoreDescriptor store)
    {
        Store = store;
        return this;
    }

    /// <summary>
    /// Lazy migration: read the configured store first, then this one; write only to the configured store and delete from this one
    /// in the same unit of work. Remove the call once nothing is left in the old store (see <c>ISagaMigrator</c> / the migration sweep).
    /// </summary>
    public SagaTypeStoreOptions MigrateFrom(Func<SagaStoreSelector, SagaStoreDescriptor> from)
    {
        MigrateFromStore = from(new SagaStoreSelector());
        return this;
    }
}

/// <summary>Names a store in <see cref="SagaTypeStoreOptions.MigrateFrom"/>.</summary>
public sealed class SagaStoreSelector
{
    public SagaStoreDescriptor JsonStore(string? table = null) => SagaStoreDescriptor.Json(table);

    public SagaStoreDescriptor EntityStore() => SagaStoreDescriptor.Entity();
}
