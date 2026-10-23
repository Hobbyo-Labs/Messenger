using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Serialization;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>
/// MSG015 input: the state of every saga with handlers that a JSON store keeps (its store, or the store it is migrated from) is serialized
/// through the messenger's JSON chain — without reflection-based JSON its type must be in an <c>AddJsonContext</c> context.
/// </summary>
public sealed class SagaStateJsonRequirements(CqrsOptions options) : IJsonTypeRequirementSource
{
    public IEnumerable<JsonTypeRequirement> GetRequiredTypes(IReadOnlyList<HandlerDescriptor> handlers)
    {
        foreach (var sagaType in SagaIdentityValidator.SagaTypes(handlers))
        {
            var (store, migrateFrom) = options.SagaStorage.Resolve(sagaType);
            if (store.Kind == SagaStoreDescriptor.JsonKind || migrateFrom?.Kind == SagaStoreDescriptor.JsonKind)
                yield return new JsonTypeRequirement(sagaType, "saga state (JSON saga store)");
        }
    }
}
