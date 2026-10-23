using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>
/// Runs a piece of saga storage work as one unit outside message processing (bulk migration, sweep).
/// Default: just runs it (in-memory stores apply writes immediately). EF Core: transaction + <c>SaveChanges</c> + commit.
/// </summary>
public interface ISagaStorageTransaction
{
    Task ExecuteAsync(IServiceProvider scope, Func<CancellationToken, Task> work, CancellationToken cancellationToken);
}

public sealed class ImmediateSagaStorageTransaction : ISagaStorageTransaction
{
    public Task ExecuteAsync(IServiceProvider scope, Func<CancellationToken, Task> work, CancellationToken cancellationToken) => work(cancellationToken);
}

/// <summary>
/// Moves stored sagas of a type from one store to another in batches, each batch in its own scope and storage transaction.
/// The conversion goes through the saga CLR type (old store deserializes, new store stores it its own way), so JSON → entity,
/// JSON → another JSON table and entity → JSON all work the same. Versions are carried over. Both stores must be in the same database
/// for a batch to be atomic. Safe to run while the application runs: a saga that was meanwhile moved or removed is skipped. A batch that
/// fails (a saga whose state no longer deserializes, a concurrent move by another instance) is retried one saga at a time, each in its own
/// scope and transaction: the failing saga is logged and stays in the source, the others move.
/// The source is read in keyset pages (<see cref="ISagaStore.ListIdsAsync(Type, string?, int, CancellationToken)"/>): each batch continues
/// after the last id of the previous one, so a run reads every id once.
/// </summary>
public interface ISagaMigrator
{
    /// <returns>Number of sagas moved.</returns>
    Task<int> MigrateAsync(Type sagaType, SagaStoreDescriptor from, SagaStoreDescriptor to, int batchSize = 100, CancellationToken cancellationToken = default);

    /// <summary>Number of sagas of the type still in <paramref name="store"/> (pages through all ids — for diagnostics, not for polling).</summary>
    Task<int> CountAsync(Type sagaType, SagaStoreDescriptor store, CancellationToken cancellationToken = default);

    /// <summary>
    /// Bulk counterpart of the lazy rename migration: moves the sagas stored under the earlier identities of a renamed saga
    /// (<c>o.Identities.Renamed</c>, <c>[RenamedFrom]</c>) to its current identity, in its configured store (and its <c>MigrateFrom</c> store).
    /// </summary>
    /// <returns>Number of sagas moved.</returns>
    Task<int> MigrateRenamedAsync(Type sagaType, int batchSize = 100, CancellationToken cancellationToken = default) => Task.FromResult(0);

    /// <summary>
    /// Runs every move the configuration still asks for (<see cref="SagaStoreProvider.PendingMigrations"/>): earlier identities of a
    /// renamed saga, then <c>MigrateFrom</c> → the configured store. What the migration sweep runs on each pass.
    /// </summary>
    /// <returns>Number of sagas moved.</returns>
    Task<int> MigratePendingAsync(Type sagaType, int batchSize = 100, CancellationToken cancellationToken = default);

    /// <summary>Whether any source of <see cref="MigratePendingAsync"/> still holds a saga (one single-id page query per source).</summary>
    Task<bool> HasPendingAsync(Type sagaType, CancellationToken cancellationToken = default);
}

public static class SagaMigratorExtensions
{
    public static Task<int> MigrateAsync<TSaga>(this ISagaMigrator migrator, SagaStoreDescriptor from, SagaStoreDescriptor to, int batchSize = 100,
        CancellationToken cancellationToken = default) where TSaga : Saga =>
        migrator.MigrateAsync(typeof(TSaga), from, to, batchSize, cancellationToken);

    public static Task<int> MigrateRenamedAsync<TSaga>(this ISagaMigrator migrator, int batchSize = 100, CancellationToken cancellationToken = default)
        where TSaga : Saga =>
        migrator.MigrateRenamedAsync(typeof(TSaga), batchSize, cancellationToken);

    public static Task<int> MigratePendingAsync<TSaga>(this ISagaMigrator migrator, int batchSize = 100, CancellationToken cancellationToken = default)
        where TSaga : Saga =>
        migrator.MigratePendingAsync(typeof(TSaga), batchSize, cancellationToken);
}

public sealed class SagaMigrator(
    IServiceScopeFactory scopes,
    SagaStoreProvider stores,
    ISagaStorageTransaction transaction,
    ILogger<SagaMigrator> logger) : ISagaMigrator
{
    private const int CountPageSize = 1000;

    public async Task<int> MigrateRenamedAsync(Type sagaType, int batchSize = 100, CancellationToken cancellationToken = default)
    {
        var moved = 0;
        foreach (var (from, to) in stores.PendingMigrations(sagaType, includeMigrateFrom: false))
            moved += await MigrateAsync(sagaType, from, to, batchSize, cancellationToken);
        return moved;
    }

    public async Task<int> MigratePendingAsync(Type sagaType, int batchSize = 100, CancellationToken cancellationToken = default)
    {
        var moved = 0;
        foreach (var (from, to) in stores.PendingMigrations(sagaType))
            moved += await MigrateAsync(sagaType, from, to, batchSize, cancellationToken);
        return moved;
    }

    public async Task<bool> HasPendingAsync(Type sagaType, CancellationToken cancellationToken = default)
    {
        await using var scope = scopes.CreateAsyncScope();
        foreach (var (from, _) in stores.PendingMigrations(sagaType))
        {
            if ((await stores.Create(scope.ServiceProvider, from).ListIdsAsync(sagaType, null, 1, cancellationToken)).Count > 0)
                return true;
        }

        return false;
    }

    public async Task<int> MigrateAsync(Type sagaType, SagaStoreDescriptor from, SagaStoreDescriptor to, int batchSize = 100, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        if (from == to) throw new ArgumentException("The source and target store are the same.", nameof(to));

        var moved = 0;
        string? after = null; // keyset cursor: skipped ids (removed meanwhile, present in both stores) stay behind it
        while (true)
        {
            await using var scope = scopes.CreateAsyncScope();
            var source = stores.Create(scope.ServiceProvider, from);
            var target = stores.Create(scope.ServiceProvider, to);

            var batch = await source.ListIdsAsync(sagaType, after, batchSize, cancellationToken);
            if (batch.Count == 0) break;

            var movedInBatch = new HashSet<string>(StringComparer.Ordinal);
            try
            {
                await transaction.ExecuteAsync(scope.ServiceProvider, async ct =>
                {
                    movedInBatch.Clear();
                    foreach (var id in batch)
                    {
                        if (await MoveAsync(source, target, sagaType, id, from, to, ct) == MoveResult.Moved)
                            movedInBatch.Add(id);
                    }
                }, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                // one saga (state that no longer deserializes, a concurrent move by another instance) rolls back the whole batch — move the
                // batch one saga at a time, so only the failing ones stay behind instead of the batch failing on every pass
                logger.LogWarning(ex, "Saga migration {Saga} {From} → {To}: a batch failed; moving its sagas one by one", sagaType.Name, from, to);
                movedInBatch = await MoveOneByOneAsync(sagaType, batch, from, to, movedInBatch, cancellationToken);
            }

            after = batch[^1];
            moved += movedInBatch.Count;
            logger.LogInformation("Saga migration {Saga} {From} → {To}: moved {Moved} so far", sagaType.Name, from, to, moved);
            if (batch.Count < batchSize) break;
        }

        return moved;
    }

    /// <param name="movedBeforeFailure">Moved by the failed batch — still moved when its storage transaction is not atomic (in-memory).</param>
    private async Task<HashSet<string>> MoveOneByOneAsync(Type sagaType, IReadOnlyList<string> batch, SagaStoreDescriptor from, SagaStoreDescriptor to,
        HashSet<string> movedBeforeFailure, CancellationToken cancellationToken)
    {
        var moved = new HashSet<string>(StringComparer.Ordinal);
        foreach (var id in batch)
        {
            await using var scope = scopes.CreateAsyncScope();
            var source = stores.Create(scope.ServiceProvider, from);
            var target = stores.Create(scope.ServiceProvider, to);
            try
            {
                var result = MoveResult.Missing;
                await transaction.ExecuteAsync(scope.ServiceProvider,
                    async ct => result = await MoveAsync(source, target, sagaType, id, from, to, ct), cancellationToken);
                if (result == MoveResult.Moved || (result == MoveResult.Missing && movedBeforeFailure.Contains(id))) moved.Add(id);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                logger.LogError(ex, "Saga migration {Saga} '{Id}' {From} → {To} failed; it stays in {From} (fix it, or it moves when a message " +
                                    "reaches it)", sagaType.Name, id, from, to, from);
            }
        }

        return moved;
    }

    private async Task<MoveResult> MoveAsync(ISagaStore source, ISagaStore target, Type sagaType, string id, SagaStoreDescriptor from,
        SagaStoreDescriptor to, CancellationToken cancellationToken)
    {
        if (await source.LoadAsync(sagaType, id, cancellationToken) is not { } old)
            return MoveResult.Missing; // removed (or moved by another processing) meanwhile

        if (await target.LoadAsync(sagaType, id, cancellationToken) is not null)
        {
            // already moved (e.g. lazily) — leave the leftover for an operator to inspect
            logger.LogWarning("Saga {Saga} '{Id}' exists in both {From} and {To}; skipped", sagaType.Name, id, from, to);
            return MoveResult.InBoth;
        }

        await target.InsertAsync(old.Saga, id, old.Version, cancellationToken);
        await source.DeleteAsync(sagaType, id, old.Version, cancellationToken);
        return MoveResult.Moved;
    }

    private enum MoveResult
    {
        Moved,
        Missing,
        InBoth,
    }

    public async Task<int> CountAsync(Type sagaType, SagaStoreDescriptor store, CancellationToken cancellationToken = default)
    {
        await using var scope = scopes.CreateAsyncScope();
        var source = stores.Create(scope.ServiceProvider, store);
        var count = 0;
        string? after = null;
        while (await source.ListIdsAsync(sagaType, after, CountPageSize, cancellationToken) is { Count: > 0 } page)
        {
            count += page.Count;
            if (page.Count < CountPageSize) break;
            after = page[^1];
        }

        return count;
    }
}

/// <summary>
/// Background sweep for a lazy migration (<see cref="SagaTypeStoreOptions.MigrateFrom"/>, renamed saga identities): every
/// <c>interval</c> runs <see cref="ISagaMigrator.MigratePendingAsync"/> for the sagas no message touched (idle sagas).
/// <list type="bullet">
/// <item>Once nothing is left it logs that the migration is complete (once) and then only probes each source with a single-id page
/// query per interval — it keeps probing because an instance of the previous deployment may still write to the old store during a
/// rolling deploy. Remove <c>MigrateFrom</c> / the rename mapping and the sweep after the completion message.</item>
/// <item>Several instances: safe — a batch that conflicts on the duplicate insert rolls back and is retried one saga at a time, skipping
/// what the other instance moved. To avoid the duplicate work, register the sweep on one instance only (e.g. a worker or a configuration
/// flag). A failing pass (e.g. the database is down) backs off for a jittered interval.</item>
/// <item>Each pass starts from the beginning of every source: what is left there is only what could not be moved (a saga in both stores,
/// state that no longer deserializes), logged on every pass until an operator fixes it — the probe then keeps reporting the migration as
/// pending.</item>
/// </list>
/// </summary>
public sealed class SagaMigrationSweep(
    Type sagaType,
    int batchSize,
    TimeSpan interval,
    ISagaMigrator migrator,
    SagaStoreProvider stores,
    TimeProvider time,
    ILogger<SagaMigrationSweep> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (stores.PendingMigrations(sagaType).Count == 0)
        {
            logger.LogWarning("Saga migration sweep for {Saga}: no MigrateFrom or renamed identity configured, nothing to do", sagaType.Name);
            return;
        }

        var completed = false;
        while (!stoppingToken.IsCancellationRequested)
        {
            var delay = interval;
            try
            {
                var moved = await migrator.MigratePendingAsync(sagaType, batchSize, stoppingToken);
                if (await migrator.HasPendingAsync(sagaType, stoppingToken))
                {
                    completed = false;
                    logger.LogInformation("Saga migration sweep for {Saga}: moved {Moved}, some sagas are still left (see warnings)", sagaType.Name, moved);
                }
                else if (!completed || moved > 0)
                {
                    completed = true;
                    logger.LogInformation("Saga migration sweep for {Saga}: complete (moved {Moved} in the last pass) — remove MigrateFrom / the rename " +
                                          "mapping and the sweep once every instance runs this version", sagaType.Name, moved);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                // e.g. the database is unavailable: back off a jittered interval
                delay = interval + interval * Random.Shared.NextDouble();
                logger.LogWarning(ex, "Saga migration sweep for {Saga} failed, will retry in {Delay}", sagaType.Name, delay);
            }

            await Task.Delay(delay, time, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }
}

public static class SagaMigrationServiceCollectionExtensions
{
    /// <summary>Adds a <see cref="SagaMigrationSweep"/> for a saga type configured with <c>MigrateFrom</c> or renamed (default interval 1 minute).</summary>
    public static IServiceCollection AddSagaMigrationSweep<TSaga>(this IServiceCollection services, int batchSize = 100, TimeSpan? interval = null)
        where TSaga : Saga
    {
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<IHostedService>(sp => ActivatorUtilities.CreateInstance<SagaMigrationSweep>(sp,
            typeof(TSaga), batchSize, interval ?? TimeSpan.FromMinutes(1)));
        return services;
    }
}
