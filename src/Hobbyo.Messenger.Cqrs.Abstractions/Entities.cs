namespace Hobbyo.Messenger.Cqrs;

/// <summary>
/// Handler parameter loaded via <see cref="IEntityLoader{TEntity,TId}"/> by the id in the message.
/// The id is looked up in this order: explicit <see cref="IdMember"/> → property with <see cref="AggregateIdAttribute"/>
/// → <c>{EntityName}Id</c> → <c>Id</c>.
/// </summary>
[AttributeUsage(AttributeTargets.Parameter)]
public sealed class EntityAttribute(string? idMember = null) : Attribute
{
    public string? IdMember { get; } = idMember;

    /// <summary>When the entity does not exist: true = <see cref="EntityNotFoundException"/>, false = null is passed.</summary>
    public bool Required { get; init; } = true;
}

/// <summary>Marks the message property that carries the id of the target aggregate.</summary>
[AttributeUsage(AttributeTargets.Property | AttributeTargets.Field)]
public sealed class AggregateIdAttribute : Attribute;

/// <summary>Loads an entity/aggregate by id. Typically an adapter over the application's repository.</summary>
public interface IEntityLoader<TEntity, in TId> where TEntity : class
{
    ValueTask<TEntity?> FindAsync(TId id, CancellationToken cancellationToken);
}

/// <summary>Stores a new entity and (optionally) gets notified about changes of an existing one.</summary>
public interface IEntityStore<in TEntity> where TEntity : class
{
    ValueTask AddAsync(TEntity entity, CancellationToken cancellationToken);

    /// <summary>Called after a successful aggregate handler. Nothing to do with change tracking (EF Core).</summary>
    ValueTask UpdateAsync(TEntity entity, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    /// <summary>Removes the entity (e.g. a completed saga).</summary>
    ValueTask RemoveAsync(TEntity entity, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"{GetType().Name} does not support removing entities.");
}

/// <summary>Entity that collects domain events. Alternatively configure a custom extraction in <c>CqrsOptions.DomainEvents</c>.</summary>
public interface IHasDomainEvents
{
    /// <summary>Returns and clears the collected events.</summary>
    IReadOnlyCollection<object> DequeueDomainEvents();
}

public sealed class EntityNotFoundException(Type entityType, object? id)
    : MessengerException($"{entityType.Name} '{id}' was not found.")
{
    public Type EntityType { get; } = entityType;

    public object? Id { get; } = id;
}
