using System.Runtime.CompilerServices;
using Hobbyo.Messenger.Cqrs.Entities;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>A loaded saga and the version it was stored with (for optimistic concurrency).</summary>
public sealed record SagaEnvelope(Saga Saga, long Version);

/// <summary>
/// Storage of saga state for one store kind (JSON table, mapped entity, ...). Instances are created per DI scope by an
/// <see cref="ISagaStoreFactory"/>, so they can use scoped services (a <c>DbContext</c>) and take part in the unit of work.
/// Ids are in the normalized string form (<see cref="SagaAssociation.FormatValue"/>).
/// <para>
/// Versions: a new saga is inserted with the given version (1, or the version carried over by a migration);
/// <see cref="UpdateAsync"/> and <see cref="DeleteAsync"/> must fail with <see cref="SagaConcurrencyException"/> (or the provider's own
/// concurrency exception) when the stored version differs from <c>expectedVersion</c>. An update stores <c>expectedVersion + 1</c>.
/// </para>
/// </summary>
public interface ISagaStore
{
    ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken);

    ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken);

    ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken);

    ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken);

    /// <summary>Ids of all stored sagas of the type (diagnostics; bulk migration and the sweep page with the keyset overload).</summary>
    IAsyncEnumerable<string> ListIdsAsync(Type sagaType, CancellationToken cancellationToken);

    /// <summary>
    /// One keyset page of ids for bulk migration and the migration sweep: at most <paramref name="limit"/> ids greater than
    /// <paramref name="after"/> (null = from the start), ascending in the store's own order (for a database: its collation). The caller
    /// passes the last id of a page as <paramref name="after"/> of the next one, so a store should answer it from an index without
    /// reading the ids before <paramref name="after"/>.
    /// The default implementation scans <see cref="ListIdsAsync(Type, CancellationToken)"/> (ordinal order) — correct, but O(N) per page;
    /// override it in a store that can query a page.
    /// </summary>
    async ValueTask<IReadOnlyList<string>> ListIdsAsync(Type sagaType, string? after, int limit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var page = new SortedSet<string>(StringComparer.Ordinal);
        await foreach (var id in ListIdsAsync(sagaType, cancellationToken))
        {
            if (after is not null && StringComparer.Ordinal.Compare(id, after) <= 0) continue;
            page.Add(id);
            if (page.Count > limit) page.Remove(page.Max!);
        }

        return [.. page];
    }
}

/// <summary>Another processing changed (or removed) the saga in the meantime. Retried by the default error policy rule.</summary>
public sealed class SagaConcurrencyException(Type sagaType, string id, string reason)
    : MessengerException($"Saga {sagaType.Name} '{id}' was changed concurrently: {reason}")
{
    public Type SagaType { get; } = sagaType;

    public string SagaId { get; } = id;
}

/// <summary>Which store a saga type uses: <see cref="Kind"/> (<c>json</c>, <c>entity</c>, or a custom one) and, for JSON, the table.</summary>
/// <param name="Table">For JSON stores: the table, optionally schema-qualified (<c>"ordering.order_saga_state"</c>).</param>
public sealed record SagaStoreDescriptor(string Kind, string? Table = null)
{
    /// <summary>
    /// Read and write sagas under this saga type key instead of the saga's current identity — an earlier identity, to reach state stored
    /// before a rename (used by the rename migration; stores that do not key by the saga type, like the entity store, ignore it).
    /// </summary>
    public string? SagaName { get; init; }

    public const string JsonKind = SagaStorageKinds.Json;
    public const string EntityKind = SagaStorageKinds.Entity;
    public const string DefaultJsonTable = "saga_state";

    public static SagaStoreDescriptor Json(string? table = null) => new(JsonKind, table ?? DefaultJsonTable);

    public static SagaStoreDescriptor Entity() => new(EntityKind);

    public override string ToString() => (Table is null ? Kind : $"{Kind}:{Table}") + (SagaName is null ? "" : $" as '{SagaName}'");
}

/// <summary>
/// Creates stores of one <see cref="Kind"/>. Several factories may serve a kind (e.g. in-memory JSON from the Cqrs package and the
/// EF Core JSON store); the one with the highest <see cref="Priority"/> wins, so registration order does not matter.
/// </summary>
public interface ISagaStoreFactory
{
    string Kind { get; }

    int Priority { get; }

    ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor);

    /// <summary>Startup check that the store can hold the saga type; returns an error description or null.</summary>
    string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService);
}

/// <summary>
/// Non-durable JSON store (singleton data, per-scope views). Sagas are serialized, so every processing works on its own copy and
/// versions are checked like in a database. Not transactional: a write is applied when the saga handler finishes, so a failure later
/// in the same processing does not undo it. Use the EF Core store for real applications.
/// </summary>
public sealed class InMemorySagaStateTable(SagaIdentities identities)
{
    private readonly Dictionary<(string Table, string SagaType, string Id), (string State, long Version)> _rows = [];

    internal object Lock => _rows;

    internal Dictionary<(string Table, string SagaType, string Id), (string State, long Version)> Rows => _rows;

    /// <summary>Number of stored sagas of the type (under its current identity, or <paramref name="sagaName"/>) in the table (for tests and diagnostics).</summary>
    public int Count(Type sagaType, string table = SagaStoreDescriptor.DefaultJsonTable, string? sagaName = null)
    {
        var name = sagaName ?? identities.Of(sagaType);
        lock (_rows) return _rows.Keys.Count(k => k.Table == table && k.SagaType == name);
    }
}

/// <param name="sagaName">The saga type key: null = the saga's current identity (<see cref="SagaStoreDescriptor.SagaName"/>).</param>
public sealed class InMemorySagaStore(InMemorySagaStateTable data, SagaStateCodec serializer, string table, SagaIdentities identities, string? sagaName = null)
    : ISagaStore
{
    public ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken)
    {
        lock (data.Lock)
        {
            return ValueTask.FromResult(data.Rows.TryGetValue(Key(sagaType, id), out var row)
                ? new SagaEnvelope(serializer.Deserialize(sagaType, row.State), row.Version)
                : null);
        }
    }

    public ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken)
    {
        lock (data.Lock)
        {
            if (!data.Rows.TryAdd(Key(saga.GetType(), id), (serializer.Serialize(saga), version)))
                throw new SagaConcurrencyException(saga.GetType(), id, "it already exists.");
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        lock (data.Lock)
        {
            var key = Key(saga.GetType(), id);
            Check(saga.GetType(), id, key, expectedVersion);
            data.Rows[key] = (serializer.Serialize(saga), expectedVersion + 1);
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        lock (data.Lock)
        {
            var key = Key(sagaType, id);
            Check(sagaType, id, key, expectedVersion);
            data.Rows.Remove(key);
        }

        return ValueTask.CompletedTask;
    }

    public async IAsyncEnumerable<string> ListIdsAsync(Type sagaType, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        string[] ids;
        lock (data.Lock)
            ids = data.Rows.Keys.Where(k => k.Table == table && k.SagaType == Name(sagaType)).Select(k => k.Id).ToArray();

        foreach (var id in ids)
        {
            await Task.Yield();
            yield return id;
        }
    }

    public ValueTask<IReadOnlyList<string>> ListIdsAsync(Type sagaType, string? after, int limit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        lock (data.Lock)
        {
            var name = Name(sagaType);
            return ValueTask.FromResult<IReadOnlyList<string>>(data.Rows.Keys
                .Where(k => k.Table == table && k.SagaType == name && (after is null || StringComparer.Ordinal.Compare(k.Id, after) > 0))
                .Select(k => k.Id)
                .Order(StringComparer.Ordinal)
                .Take(limit)
                .ToArray());
        }
    }

    private void Check(Type sagaType, string id, (string, string, string) key, long expectedVersion)
    {
        if (!data.Rows.TryGetValue(key, out var row))
            throw new SagaConcurrencyException(sagaType, id, "it no longer exists.");
        if (row.Version != expectedVersion)
            throw new SagaConcurrencyException(sagaType, id, $"expected version {expectedVersion}, found {row.Version}.");
    }

    private (string, string, string) Key(Type sagaType, string id) => (table, Name(sagaType), id);

    private string Name(Type sagaType) => sagaName ?? identities.Of(sagaType);
}

public sealed class InMemorySagaStoreFactory(InMemorySagaStateTable data, SagaStateCodec serializer, SagaIdentities identities) : ISagaStoreFactory
{
    public string Kind => SagaStoreDescriptor.JsonKind;

    public int Priority => 0;

    public ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor) =>
        new InMemorySagaStore(data, serializer, descriptor.Table ?? SagaStoreDescriptor.DefaultJsonTable, identities, descriptor.SagaName);

    public string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService) => null;
}

/// <summary>
/// The saga is an ordinary entity, stored through <see cref="IEntityAccess"/> (EF Core <c>DbSet&lt;T&gt;</c>, or <c>IEntityLoader</c>/<c>IEntityStore</c> from DI).
/// No versions: concurrency is up to the underlying storage (with EF Core use <c>HasSagaVersion()</c>, which the EF entity store honours).
/// </summary>
public sealed class EntitySagaStore(IServiceProvider scope, IEntityAccess access, CqrsOptions options, IIdConverter idConverter) : ISagaStore
{
    public async ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken)
    {
        var (idType, parse) = IdOf(sagaType, idConverter, options);
        return await access.LoadAsync(scope, sagaType, idType, parse(id), cancellationToken) is Saga saga ? new SagaEnvelope(saga, 0) : null;
    }

    public ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken) =>
        access.AddAsync(scope, saga, cancellationToken);

    public ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken) =>
        access.UpdateAsync(scope, saga, cancellationToken);

    public async ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        if (await LoadAsync(sagaType, id, cancellationToken) is { } stored)
            await access.RemoveAsync(scope, stored.Saga, cancellationToken);
    }

    public IAsyncEnumerable<string> ListIdsAsync(Type sagaType, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"Listing sagas is not supported by {nameof(IEntityAccess)}; use the EF Core entity store or migrate from another store.");

    /// <summary>The id type of a saga and how to restore an id of that type from its normalized string form.</summary>
    public static (Type IdType, Func<string, object> Parse) IdOf(Type sagaType, IIdConverter converter, CqrsOptions options)
    {
        var idType = options.EntityIdType(sagaType) ?? throw new MessengerException($"Cannot determine the id type of saga '{sagaType.Name}'.");
        var parse = SagaIds.CreateParser(converter, idType)
            ?? throw new MessengerException($"The id type '{idType.Name}' of saga '{sagaType.Name}' cannot be restored from its string form.");
        return (idType, parse);
    }
}

public sealed class EntitySagaStoreFactory(IEntityAccess access, CqrsOptions options, IIdConverter idConverter) : ISagaStoreFactory
{
    public string Kind => SagaStoreDescriptor.EntityKind;

    public int Priority => 0;

    public ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor) => new EntitySagaStore(scope, access, options, idConverter);

    public string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService) =>
        access.ValidateLoader(sagaType, idType, isService);
}

/// <summary>
/// Moves sagas from an old store to a new one while the application runs: reads the new store first and falls back to the old one;
/// writes only to the new one, deleting the old row in the same unit of work (so with both stores in one database the move is atomic).
/// The version is carried over. A concurrent move of the same saga by another processing fails on the insert (duplicate key) and the
/// message is retried — the second attempt finds the saga in the new store. A new saga (<c>Start</c>) whose id still exists in the old
/// store fails like a duplicate in the new one (e.g. a redelivered <c>Start</c> after a rename) instead of creating a second instance.
/// Created per DI scope.
/// </summary>
public sealed class MigratingSagaStore(ISagaStore from, ISagaStore to) : ISagaStore
{
    private readonly Dictionary<string, long> _loadedFromOld = new(StringComparer.Ordinal);

    public async ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken)
    {
        if (await to.LoadAsync(sagaType, id, cancellationToken) is { } current) return current;

        var old = await from.LoadAsync(sagaType, id, cancellationToken);
        if (old is not null) _loadedFromOld[Key(sagaType, id)] = old.Version;
        return old;
    }

    public async ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken)
    {
        if (await from.LoadAsync(saga.GetType(), id, cancellationToken) is not null)
            throw new SagaConcurrencyException(saga.GetType(), id, "it already exists (in the store it is being migrated from).");

        await to.InsertAsync(saga, id, version, cancellationToken);
    }

    public async ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        if (_loadedFromOld.Remove(Key(saga.GetType(), id), out var oldVersion))
        {
            await to.InsertAsync(saga, id, oldVersion + 1, cancellationToken);
            await from.DeleteAsync(saga.GetType(), id, oldVersion, cancellationToken);
            return;
        }

        await to.UpdateAsync(saga, id, expectedVersion, cancellationToken);
    }

    public ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken) =>
        _loadedFromOld.Remove(Key(sagaType, id), out var oldVersion)
            ? from.DeleteAsync(sagaType, id, oldVersion, cancellationToken)
            : to.DeleteAsync(sagaType, id, expectedVersion, cancellationToken);

    /// <summary>Ids still in the old store (what is left to migrate) followed by the ids in the new one.</summary>
    public async IAsyncEnumerable<string> ListIdsAsync(Type sagaType, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        await foreach (var id in from.ListIdsAsync(sagaType, cancellationToken))
            if (seen.Add(id)) yield return id;
        await foreach (var id in to.ListIdsAsync(sagaType, cancellationToken))
            if (seen.Add(id)) yield return id;
    }

    /// <summary>A page over both stores (ordinal order); the bulk migrator and the sweep page the old and new store directly instead.</summary>
    public async ValueTask<IReadOnlyList<string>> ListIdsAsync(Type sagaType, string? after, int limit, CancellationToken cancellationToken)
    {
        var old = await from.ListIdsAsync(sagaType, after, limit, cancellationToken);
        var current = await to.ListIdsAsync(sagaType, after, limit, cancellationToken);
        return [.. old.Union(current, StringComparer.Ordinal).Order(StringComparer.Ordinal).Take(limit)];
    }

    private static string Key(Type sagaType, string id) => $"{sagaType.FullName}:{id}";
}
