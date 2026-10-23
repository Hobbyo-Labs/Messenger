namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>
/// Storage of saga associations (<see cref="Saga.AssociateWith"/>). Changes are written in the same unit of work as the saga
/// (the EF Core implementation adds rows to the same <c>DbContext</c>, so they are saved by the same <c>SaveChanges</c>).
/// </summary>
public interface ISagaAssociationStore
{
    /// <returns>Ids (normalized string form) of sagas of <paramref name="sagaType"/> associated with the key/value.</returns>
    ValueTask<IReadOnlyList<string>> FindAsync(Type sagaType, string key, string value, CancellationToken cancellationToken);

    ValueTask SaveAsync(Type sagaType, string sagaId, IReadOnlyCollection<SagaAssociation> added, IReadOnlyCollection<SagaAssociation> removed,
        CancellationToken cancellationToken);

    ValueTask RemoveAllAsync(Type sagaType, string sagaId, CancellationToken cancellationToken);
}

/// <summary>
/// Non-durable store (singleton). Not transactional: changes are applied right after the saga handler succeeds, so a failure
/// later in the same processing does not undo them. Use the EF Core store for real applications.
/// </summary>
public sealed class InMemorySagaAssociationStore : ISagaAssociationStore
{
    private readonly object _lock = new();
    private readonly Dictionary<(Type, string Key, string Value), HashSet<string>> _byValue = [];
    private readonly Dictionary<(Type, string SagaId), HashSet<SagaAssociation>> _bySaga = [];

    public ValueTask<IReadOnlyList<string>> FindAsync(Type sagaType, string key, string value, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            IReadOnlyList<string> ids = _byValue.TryGetValue((sagaType, key, value), out var found) ? found.ToArray() : [];
            return ValueTask.FromResult(ids);
        }
    }

    public ValueTask SaveAsync(Type sagaType, string sagaId, IReadOnlyCollection<SagaAssociation> added, IReadOnlyCollection<SagaAssociation> removed,
        CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            foreach (var association in removed)
                Remove(sagaType, sagaId, association);

            foreach (var association in added)
            {
                Get(_byValue, (sagaType, association.Key, association.Value)).Add(sagaId);
                Get(_bySaga, (sagaType, sagaId)).Add(association);
            }
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask RemoveAllAsync(Type sagaType, string sagaId, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (_bySaga.TryGetValue((sagaType, sagaId), out var associations))
            {
                foreach (var association in associations.ToArray())
                    Remove(sagaType, sagaId, association);
            }
        }

        return ValueTask.CompletedTask;
    }

    private void Remove(Type sagaType, string sagaId, SagaAssociation association)
    {
        if (_byValue.TryGetValue((sagaType, association.Key, association.Value), out var ids) && ids.Remove(sagaId) && ids.Count == 0)
            _byValue.Remove((sagaType, association.Key, association.Value));

        if (_bySaga.TryGetValue((sagaType, sagaId), out var associations) && associations.Remove(association) && associations.Count == 0)
            _bySaga.Remove((sagaType, sagaId));
    }

    private static HashSet<TValue> Get<TKey, TValue>(Dictionary<TKey, HashSet<TValue>> map, TKey key) where TKey : notnull
    {
        if (!map.TryGetValue(key, out var set))
            map[key] = set = [];
        return set;
    }
}
