using System.Collections.Concurrent;
using Hobbyo.Messenger.Cqrs;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>
/// EF002: a saga stored as a mapped entity (<c>UseEntityStore()</c>) needs a concurrency token — <see cref="SagaStoreModelBuilderExtensions.HasSagaVersion{TSaga}"/>
/// or one of its own (<c>IsConcurrencyToken()</c> / <c>IsRowVersion()</c>). Without one, two messages of the same saga processed in parallel
/// (fan-in, several instances) both commit and the last writer silently wins. Checked at startup (the model is built in a scope of its own)
/// and again when the store is first used.
/// </summary>
internal static class SagaConcurrencyCheck
{
    private static readonly ConcurrentDictionary<(IReadOnlyModel Model, Type SagaType), string?> Checked = new();

    /// <summary>Startup check; null when the saga type is not mapped (it falls back to the regular entity access) or has a token.</summary>
    public static string? Validate<TDbContext>(IServiceScopeFactory scopes, Type sagaType) where TDbContext : DbContext
    {
        IReadOnlyModel model;
        try
        {
            using var scope = scopes.CreateScope();
            model = scope.ServiceProvider.GetRequiredService<TDbContext>().Model;
        }
        catch (Exception)
        {
            return null; // the DbContext cannot be created outside a request here — checked on first use instead
        }

        return Check(model, sagaType, typeof(TDbContext));
    }

    /// <summary>On first use of the saga's entity type.</summary>
    public static void Require(IReadOnlyEntityType entityType, Type contextType)
    {
        if (Check(entityType.Model, entityType.ClrType, contextType) is { } error)
            throw new MessengerException(error);
    }

    private static string? Check(IReadOnlyModel model, Type sagaType, Type contextType) =>
        Checked.GetOrAdd((model, sagaType), key =>
        {
            if (key.Model.FindEntityType(key.SagaType) is not { } entityType) return null;
            if (entityType.GetProperties().Any(p => p.IsConcurrencyToken)) return null;
            return $"{EfDiagnosticCodes.MissingSagaConcurrencyToken}: saga '{key.SagaType.FullName}' is stored as an entity of {contextType.Name} without a " +
                   $"concurrency token, so parallel messages of one saga would silently overwrite each other. Add modelBuilder.Entity<{key.SagaType.Name}>()" +
                   ".HasSagaVersion() (and a migration), or map a concurrency token of your own.";
        });
}
