using System.Reflection;
using System.Text.Json.Nodes;

namespace Hobbyo.Messenger.Cqrs;

/// <summary>
/// Version of the stored shape of a saga's state (default 1). Raise it when the saga's properties change in a way old stored state
/// cannot be read, and add an <see cref="ISagaStateUpcaster"/> from the previous version. Applies to JSON saga stores; sagas stored as
/// entities evolve with EF Core migrations instead.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class SagaVersionAttribute(int version) : Attribute
{
    public int Version { get; } = version >= 1 ? version : throw new ArgumentOutOfRangeException(nameof(version), "Saga versions start at 1.");

    /// <summary>Declared version of <paramref name="sagaType"/> (1 without the attribute).</summary>
    public static int Of(Type sagaType) => sagaType.GetCustomAttribute<SagaVersionAttribute>(false)?.Version ?? 1;
}

/// <summary>
/// Converts stored saga state (JSON) from <see cref="FromVersion"/> to <c>FromVersion + 1</c> when the saga is loaded.
/// Discovered in the scanned assemblies and taken from DI. Must be a pure function.
/// </summary>
public interface ISagaStateUpcaster
{
    Type SagaType { get; }

    int FromVersion { get; }

    JsonNode Upcast(JsonNode state);
}

/// <summary>Convenience base for <see cref="ISagaStateUpcaster"/>.</summary>
public abstract class SagaStateUpcaster<TSaga> : ISagaStateUpcaster where TSaga : Saga
{
    public Type SagaType => typeof(TSaga);

    public abstract int FromVersion { get; }

    public abstract JsonNode Upcast(JsonNode state);
}
