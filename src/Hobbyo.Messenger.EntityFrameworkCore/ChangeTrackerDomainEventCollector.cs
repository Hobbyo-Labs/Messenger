using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Cqrs.DomainEvents;
using Hobbyo.Messenger.Cqrs.Entities;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>
/// Collects domain events from all entities in the ChangeTracker of <typeparamref name="TDbContext"/> (including those the handler
/// loaded/created itself through the DbContext) and from entities loaded by the messenger (<see cref="EntityTracker"/>).
/// </summary>
public sealed class ChangeTrackerDomainEventCollector<TDbContext>(IServiceProvider services, EntityTracker tracker, CqrsOptions options)
    : IDomainEventCollector where TDbContext : DbContext
{
    public IReadOnlyList<object> Collect()
    {
        var db = services.GetRequiredService<TDbContext>();
        var entities = new HashSet<object>(ReferenceEqualityComparer.Instance);
        foreach (var entry in db.ChangeTracker.Entries())
            entities.Add(entry.Entity);
        entities.UnionWith(tracker.Entities);

        List<object>? events = null;
        foreach (var entity in entities)
        {
            if (entity is IHasDomainEvents source)
                (events ??= []).AddRange(source.DequeueDomainEvents());

            foreach (var custom in options.DomainEventSources.Where(s => s.EntityType.IsInstanceOfType(entity)))
                (events ??= []).AddRange(custom.Dequeue(entity));
        }

        return events ?? (IReadOnlyList<object>)[];
    }
}
