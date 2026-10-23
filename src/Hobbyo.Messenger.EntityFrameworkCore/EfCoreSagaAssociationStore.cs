using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.EntityFrameworkCore;

namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>One saga association stored by <see cref="EfCoreSagaAssociationStore{TDbContext}"/>.</summary>
public sealed class SagaAssociationRow
{
    /// <summary>Identity of the saga type (<see cref="SagaIdentities"/>).</summary>
    public string SagaType { get; set; } = "";

    public string Key { get; set; } = "";

    public string Value { get; set; } = "";

    public string SagaId { get; set; } = "";
}

public static class SagaAssociationModelBuilderExtensions
{
    /// <summary>
    /// Maps the saga association table. With it in the model, <c>AddEntityFrameworkCore&lt;TDbContext&gt;()</c> stores associations
    /// in the database, in the same <c>SaveChanges</c> as the saga itself.
    /// </summary>
    public static ModelBuilder AddMessengerSagaAssociations(this ModelBuilder modelBuilder, string table = "saga_associations", string? schema = null)
    {
        modelBuilder.Entity<SagaAssociationRow>(entity =>
        {
            entity.ToTable(table, schema);
            entity.HasKey(r => new { r.SagaType, r.Key, r.Value, r.SagaId });
            entity.HasIndex(r => new { r.SagaType, r.SagaId });
            entity.Property(r => r.SagaType).HasMaxLength(512);
            entity.Property(r => r.Key).HasMaxLength(200);
            entity.Property(r => r.Value).HasMaxLength(400);
            entity.Property(r => r.SagaId).HasMaxLength(200);
        });
        return modelBuilder;
    }
}

/// <summary>
/// Associations as rows of <typeparamref name="TDbContext"/> (see <see cref="SagaAssociationModelBuilderExtensions.AddMessengerSagaAssociations"/>).
/// Changes are only added to the change tracker — the transaction middleware saves them together with the saga.
/// Rows are keyed by the saga identity; rows under an earlier identity of a renamed saga are still found and removed (new rows use the current one).
/// </summary>
public sealed class EfCoreSagaAssociationStore<TDbContext>(TDbContext db, SagaIdentities identities) : ISagaAssociationStore where TDbContext : DbContext
{
    private DbSet<SagaAssociationRow> Rows => db.Set<SagaAssociationRow>();

    public async ValueTask<IReadOnlyList<string>> FindAsync(Type sagaType, string key, string value, CancellationToken cancellationToken)
    {
        var types = identities.AllOf(sagaType);
        var stored = await Rows
            .Where(r => types.Contains(r.SagaType) && r.Key == key && r.Value == value)
            .Select(r => new { r.SagaType, r.SagaId })
            .ToListAsync(cancellationToken);

        // include changes of the current unit of work that are not saved yet
        var deleted = db.ChangeTracker.Entries<SagaAssociationRow>()
            .Where(e => e.State == EntityState.Deleted && Matches(e.Entity, types, key, value))
            .Select(e => new { e.Entity.SagaType, e.Entity.SagaId })
            .ToHashSet();
        var added = Rows.Local.Where(r => Matches(r, types, key, value)).Select(r => r.SagaId);

        return stored.Where(r => !deleted.Contains(r)).Select(r => r.SagaId).Union(added).ToArray();
    }

    public async ValueTask SaveAsync(Type sagaType, string sagaId, IReadOnlyCollection<SagaAssociation> added, IReadOnlyCollection<SagaAssociation> removed,
        CancellationToken cancellationToken)
    {
        var type = identities.Of(sagaType);

        foreach (var association in removed)
        {
            foreach (var name in identities.AllOf(sagaType))
            {
                if (await Rows.FindAsync([name, association.Key, association.Value, sagaId], cancellationToken) is { } row)
                    Rows.Remove(row);
            }
        }

        foreach (var association in added)
        {
            var row = await Rows.FindAsync([type, association.Key, association.Value, sagaId], cancellationToken);
            if (row is null)
                Rows.Add(new SagaAssociationRow { SagaType = type, Key = association.Key, Value = association.Value, SagaId = sagaId });
            else if (db.Entry(row).State == EntityState.Deleted)
                db.Entry(row).State = EntityState.Unchanged;
        }
    }

    public async ValueTask RemoveAllAsync(Type sagaType, string sagaId, CancellationToken cancellationToken)
    {
        var types = identities.AllOf(sagaType);
        var rows = await Rows.Where(r => types.Contains(r.SagaType) && r.SagaId == sagaId).ToListAsync(cancellationToken);
        rows.AddRange(Rows.Local.Where(r => types.Contains(r.SagaType) && r.SagaId == sagaId && !rows.Contains(r)));
        Rows.RemoveRange(rows);
    }

    private static bool Matches(SagaAssociationRow row, IReadOnlyList<string> types, string key, string value) =>
        types.Contains(row.SagaType) && row.Key == key && row.Value == value;
}
