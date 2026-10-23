using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.ChangeTracking;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>One saga stored as JSON by <see cref="EfJsonSagaStore{TDbContext}"/>. The same row shape serves every JSON saga table.</summary>
public sealed class SagaStateRow
{
    /// <summary>Identity of the saga type (<see cref="SagaIdentities"/>; an earlier one for state stored before a rename).</summary>
    public string SagaType { get; set; } = "";

    /// <summary>Saga id in its normalized string form.</summary>
    public string Id { get; set; } = "";

    public string State { get; set; } = "";

    /// <summary>Optimistic concurrency token: incremented on every update.</summary>
    public long Version { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    public DateTimeOffset UpdatedAt { get; set; }
}

public static class SagaStoreModelBuilderExtensions
{
    /// <summary>Name of the shadow concurrency property added by <see cref="HasSagaVersion{TSaga}"/>.</summary>
    public const string SagaVersionProperty = "SagaVersion";

    /// <summary>
    /// Maps a JSON saga table (<see cref="SagaStateRow"/> as a shared-type entity named after the table), so the EF Core JSON store
    /// can use it. Call once per table: the default one (<c>saga_state</c>) and every custom table configured with
    /// <c>UseJsonStore("...")</c>. The table may be schema-qualified (<c>"bus.saga_state"</c>).
    /// </summary>
    /// <param name="stateColumnType">Column type of the JSON state, e.g. <c>"jsonb"</c> on PostgreSQL. Default: the provider's string type.</param>
    public static ModelBuilder AddMessengerSagaState(this ModelBuilder modelBuilder, string table = SagaStoreDescriptor.DefaultJsonTable,
        string? stateColumnType = null)
    {
        var (schema, name) = SplitTable(table);
        modelBuilder.SharedTypeEntity<SagaStateRow>(EntityName(table), entity =>
        {
            entity.ToTable(name, schema);
            entity.HasKey(r => new { r.SagaType, r.Id });
            entity.Property(r => r.SagaType).HasMaxLength(512);
            entity.Property(r => r.Id).HasMaxLength(200);
            entity.Property(r => r.Version).IsConcurrencyToken();
            if (stateColumnType is not null) entity.Property(r => r.State).HasColumnType(stateColumnType);
        });
        return modelBuilder;
    }

    /// <summary>
    /// Optimistic concurrency for a saga stored as a mapped entity (<c>UseEntityStore()</c>): adds a shadow <c>long SagaVersion</c>
    /// concurrency token that the EF Core entity store increments on every update. Without it the entity store has no conflict detection.
    /// </summary>
    public static EntityTypeBuilder<TSaga> HasSagaVersion<TSaga>(this EntityTypeBuilder<TSaga> entity) where TSaga : Saga
    {
        entity.Property<long>(SagaVersionProperty).IsConcurrencyToken();
        return entity;
    }

    internal static string EntityName(string table) => $"Hobbyo.Messenger.SagaState:{table}";

    private static (string? Schema, string Name) SplitTable(string table)
    {
        var dot = table.IndexOf('.');
        return dot < 0 ? (null, table) : (table[..dot], table[(dot + 1)..]);
    }
}

/// <summary>
/// Sagas as JSON rows in a table of <typeparamref name="TDbContext"/> (see <see cref="SagaStoreModelBuilderExtensions.AddMessengerSagaState"/>).
/// Writes only go to the change tracker, so they are saved by the same <c>SaveChanges</c>/transaction as the rest of the processing;
/// a version conflict surfaces as <see cref="DbUpdateConcurrencyException"/> at <c>SaveChanges</c>.
/// Rows are keyed by the saga identity (or <paramref name="sagaName"/>, see <see cref="SagaStoreDescriptor.SagaName"/>).
/// </summary>
public sealed class EfJsonSagaStore<TDbContext>(TDbContext db, SagaStateCodec serializer, TimeProvider time, string table, SagaIdentities identities,
    string? sagaName = null) : ISagaStore
    where TDbContext : DbContext
{
    private DbSet<SagaStateRow> Rows
    {
        get
        {
            var name = SagaStoreModelBuilderExtensions.EntityName(table);
            if (db.Model.FindEntityType(name) is null)
                throw new MessengerException(
                    $"The saga table '{table}' is not mapped in {typeof(TDbContext).Name}. Call modelBuilder.AddMessengerSagaState(\"{table}\") in OnModelCreating " +
                    "(and add a migration), or store the saga as an entity with UseEntityStore().");
            return db.Set<SagaStateRow>(name);
        }
    }

    public async ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken)
    {
        var row = await FindAsync(sagaType, id, cancellationToken);
        return row is null ? null : new SagaEnvelope(serializer.Deserialize(sagaType, row.State), row.Version);
    }

    public ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken)
    {
        var now = time.GetUtcNow();
        Rows.Add(new SagaStateRow
        {
            SagaType = Name(saga.GetType()),
            Id = id,
            State = serializer.Serialize(saga),
            Version = version,
            CreatedAt = now,
            UpdatedAt = now,
        });
        return ValueTask.CompletedTask;
    }

    public async ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        var row = await FindAsync(saga.GetType(), id, cancellationToken)
                  ?? throw new SagaConcurrencyException(saga.GetType(), id, "it no longer exists.");

        Expect(db.Entry(row), expectedVersion);
        row.State = serializer.Serialize(saga);
        row.Version = expectedVersion + 1;
        row.UpdatedAt = time.GetUtcNow();
    }

    public async ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        if (await FindAsync(sagaType, id, cancellationToken) is not { } row) return;

        var entry = db.Entry(row);
        if (entry.State != EntityState.Added) Expect(entry, expectedVersion);
        Rows.Remove(row);
    }

    public async IAsyncEnumerable<string> ListIdsAsync(Type sagaType, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var type = Name(sagaType);
        var ids = await Rows.AsNoTracking().Where(r => r.SagaType == type).OrderBy(r => r.Id).Select(r => r.Id).ToListAsync(cancellationToken);
        foreach (var id in ids) yield return id;
    }

    /// <summary>Keyset page on the primary key (SagaType, Id), in the database's collation.</summary>
    public async ValueTask<IReadOnlyList<string>> ListIdsAsync(Type sagaType, string? after, int limit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var type = Name(sagaType);
        var query = Rows.AsNoTracking().Where(r => r.SagaType == type);
        if (after is not null) query = query.Where(r => string.Compare(r.Id, after) > 0);
        return await query.OrderBy(r => r.Id).Select(r => r.Id).Take(limit).ToListAsync(cancellationToken);
    }

    // tracked rows (loaded earlier in this unit of work) are returned without a query
    private ValueTask<SagaStateRow?> FindAsync(Type sagaType, string id, CancellationToken cancellationToken) =>
        Rows.FindAsync([Name(sagaType), id], cancellationToken);

    private string Name(Type sagaType) => sagaName ?? identities.Of(sagaType);

    /// <summary>Makes <c>SaveChanges</c> check the version this processing saw, not just the one it happened to load.</summary>
    private static void Expect(EntityEntry<SagaStateRow> entry, long expectedVersion) =>
        entry.Property(r => r.Version).OriginalValue = expectedVersion;
}

public sealed class EfJsonSagaStoreFactory<TDbContext>(SagaStateCodec serializer, TimeProvider time, SagaIdentities identities) : ISagaStoreFactory
    where TDbContext : DbContext
{
    public string Kind => SagaStoreDescriptor.JsonKind;

    public int Priority => 100;

    public ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor) =>
        new EfJsonSagaStore<TDbContext>(scope.GetRequiredService<TDbContext>(), serializer, time, descriptor.Table ?? SagaStoreDescriptor.DefaultJsonTable,
            identities, descriptor.SagaName);

    // The model is not available at startup without a scope; a missing table mapping fails on first use with a clear message.
    public string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService) => null;
}

/// <summary>
/// The saga as an entity of <typeparamref name="TDbContext"/> (a <c>DbSet&lt;TSaga&gt;</c>). With <see cref="SagaStoreModelBuilderExtensions.HasSagaVersion{TSaga}"/>
/// the shadow <c>SagaVersion</c> is the optimistic concurrency token; without it there is no conflict detection.
/// Other types (no <c>DbSet</c>) fall back to <see cref="EntitySagaStore"/> over the regular entity access.
/// </summary>
public sealed class EfEntitySagaStore<TDbContext>(TDbContext db, EntitySagaStore fallback, CqrsOptions options, IIdConverter idConverter) : ISagaStore
    where TDbContext : DbContext
{
    public async ValueTask<SagaEnvelope?> LoadAsync(Type sagaType, string id, CancellationToken cancellationToken)
    {
        if (!EfCoreEntityAccess<TDbContext>.IsEntity(sagaType)) return await fallback.LoadAsync(sagaType, id, cancellationToken);

        var (_, parse) = IdOf(sagaType);
        if (await db.FindAsync(sagaType, [parse(id)], cancellationToken) is not Saga saga) return null;

        var version = Version(db.Entry(saga)) is { } property ? (long)property.CurrentValue! : 0;
        return new SagaEnvelope(saga, version);
    }

    public ValueTask InsertAsync(Saga saga, string id, long version, CancellationToken cancellationToken)
    {
        if (!EfCoreEntityAccess<TDbContext>.IsEntity(saga.GetType())) return fallback.InsertAsync(saga, id, version, cancellationToken);

        var entry = db.Add((object)saga);
        if (Version(entry) is { } property) property.CurrentValue = version;
        return ValueTask.CompletedTask;
    }

    public ValueTask UpdateAsync(Saga saga, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        if (!EfCoreEntityAccess<TDbContext>.IsEntity(saga.GetType())) return fallback.UpdateAsync(saga, id, expectedVersion, cancellationToken);

        if (Version(db.Entry((object)saga)) is { } property)
        {
            property.OriginalValue = expectedVersion;
            property.CurrentValue = expectedVersion + 1;
        }

        return ValueTask.CompletedTask;
    }

    public async ValueTask DeleteAsync(Type sagaType, string id, long expectedVersion, CancellationToken cancellationToken)
    {
        if (!EfCoreEntityAccess<TDbContext>.IsEntity(sagaType))
        {
            await fallback.DeleteAsync(sagaType, id, expectedVersion, cancellationToken);
            return;
        }

        var (_, parse) = IdOf(sagaType);
        if (await db.FindAsync(sagaType, [parse(id)], cancellationToken) is not { } saga) return;

        var entry = db.Entry(saga);
        if (entry.State != EntityState.Added && Version(entry) is { } property) property.OriginalValue = expectedVersion;
        db.Remove(saga);
    }

    public async IAsyncEnumerable<string> ListIdsAsync(Type sagaType, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        if (!EfCoreEntityAccess<TDbContext>.IsEntity(sagaType))
            throw new NotSupportedException($"Listing sagas of '{sagaType.Name}' needs a DbSet<{sagaType.Name}> on {typeof(TDbContext).Name}.");

        var sagas = (IAsyncEnumerable<object>)typeof(EfEntitySagaStore<TDbContext>)
            .GetMethod(nameof(Query), System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!
            .MakeGenericMethod(sagaType)
            .Invoke(null, [db])!;

        var ids = new List<string>();
        await foreach (var saga in sagas.WithCancellation(cancellationToken))
            ids.Add(SagaAssociation.FormatValue(saga.GetType().GetProperty("Id")!.GetValue(saga)!));

        foreach (var id in ids.Order(StringComparer.Ordinal)) yield return id;
    }

    private static IAsyncEnumerable<object> Query<TSaga>(TDbContext db) where TSaga : class => db.Set<TSaga>().AsNoTracking().AsAsyncEnumerable();

    /// <summary>Keyset page on the saga's primary key (ids only), in the database's order of the key column.</summary>
    public async ValueTask<IReadOnlyList<string>> ListIdsAsync(Type sagaType, string? after, int limit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        if (!EfCoreEntityAccess<TDbContext>.IsEntity(sagaType))
            throw new NotSupportedException($"Listing sagas of '{sagaType.Name}' needs a DbSet<{sagaType.Name}> on {typeof(TDbContext).Name}.");

        var key = db.Model.FindEntityType(sagaType)!.FindPrimaryKey()!.Properties.Single();
        var (_, parse) = IdOf(sagaType);
        var page = (Task<List<string>>)typeof(EfEntitySagaStore<TDbContext>)
            .GetMethod(nameof(PageAsync), System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!
            .MakeGenericMethod(sagaType, key.ClrType)
            .Invoke(null, [db, key.Name, after is null ? null : parse(after), limit, cancellationToken])!;
        return await page;
    }

    private static async Task<List<string>> PageAsync<TSaga, TKey>(TDbContext db, string keyName, object? after, int limit, CancellationToken cancellationToken)
        where TSaga : class
    {
        var saga = Expression.Parameter(typeof(TSaga), "s");
        var keyOf = Expression.Lambda<Func<TSaga, TKey>>(
            Expression.Call(typeof(EF), nameof(EF.Property), [typeof(TKey)], saga, Expression.Constant(keyName)), saga);

        var query = db.Set<TSaga>().AsNoTracking();
        if (after is not null)
        {
            // key.CompareTo(@after) > 0 — translated to "key > @after" in the column's own order (a parameter, not a constant)
            var cursor = new StrongBox<TKey>((TKey)after);
            var compare = Expression.Call(keyOf.Body, typeof(TKey).GetMethod(nameof(IComparable<int>.CompareTo), [typeof(TKey)])!,
                Expression.Field(Expression.Constant(cursor), nameof(StrongBox<TKey>.Value)));
            query = query.Where(Expression.Lambda<Func<TSaga, bool>>(Expression.GreaterThan(compare, Expression.Constant(0)), saga));
        }

        var keys = await query.OrderBy(keyOf).Select(keyOf).Take(limit).ToListAsync(cancellationToken);
        return keys.Select(k => SagaAssociation.FormatValue(k!)).ToList();
    }

    private (Type IdType, Func<string, object> Parse) IdOf(Type sagaType) => EntitySagaStore.IdOf(sagaType, idConverter, options);

    private static PropertyEntry? Version(EntityEntry entry)
    {
        SagaConcurrencyCheck.Require(entry.Metadata, entry.Context.GetType()); // EF002 on first use too, in case the startup check could not run
        return entry.Metadata.FindProperty(SagaStoreModelBuilderExtensions.SagaVersionProperty) is null
            ? null
            : entry.Property(SagaStoreModelBuilderExtensions.SagaVersionProperty);
    }
}

public sealed class EfEntitySagaStoreFactory<TDbContext>(IEntityAccess access, CqrsOptions options, IIdConverter idConverter, IServiceScopeFactory scopes)
    : ISagaStoreFactory
    where TDbContext : DbContext
{
    public string Kind => SagaStoreDescriptor.EntityKind;

    public int Priority => 100;

    public ISagaStore Create(IServiceProvider scope, SagaStoreDescriptor descriptor) =>
        new EfEntitySagaStore<TDbContext>(scope.GetRequiredService<TDbContext>(), new EntitySagaStore(scope, access, options, idConverter), options, idConverter);

    public string? Validate(Type sagaType, Type idType, SagaStoreDescriptor descriptor, IServiceProviderIsService isService) =>
        access.ValidateLoader(sagaType, idType, isService) ?? SagaConcurrencyCheck.Validate<TDbContext>(scopes, sagaType);
}

/// <summary>Bulk migration and the sweep run their batches in a transaction with one <c>SaveChanges</c>.</summary>
public sealed class EfSagaStorageTransaction<TDbContext> : ISagaStorageTransaction where TDbContext : DbContext
{
    public async Task ExecuteAsync(IServiceProvider scope, Func<CancellationToken, Task> work, CancellationToken cancellationToken)
    {
        var db = scope.GetRequiredService<TDbContext>();
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        await work(cancellationToken);
        await db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }
}
