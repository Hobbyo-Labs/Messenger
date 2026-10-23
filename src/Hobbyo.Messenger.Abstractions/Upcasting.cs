using System.Text.Json.Nodes;

namespace Hobbyo.Messenger;

/// <summary>
/// Converts a message from one version to the next (<typeparamref name="TFrom"/> v<c>n</c> → <typeparamref name="TTo"/> v<c>n+1</c>).
/// Both types carry the same <see cref="MessageIdentityAttribute.Name"/>; the old type stays in the code as long as old messages may exist.
/// Steps are chained, so v1 → v3 runs v1 → v2 → v3. Must be a pure function.
/// </summary>
public interface IUpcaster<in TFrom, out TTo>
{
    TTo Upcast(TFrom message);
}

/// <summary>
/// Converts the JSON payload of a message from <see cref="FromVersion"/> to <see cref="ToVersion"/> without a CLR type for the old version —
/// use it once the old type is deleted. Can be mixed with <see cref="IUpcaster{TFrom,TTo}"/> steps in one chain.
/// </summary>
public interface IJsonUpcaster
{
    /// <summary>Message identity name (<see cref="MessageIdentityAttribute.Name"/>), e.g. <c>order.order-placed</c>.</summary>
    string MessageType { get; }

    int FromVersion { get; }

    int ToVersion => FromVersion + 1;

    /// <summary>Returns the payload in the shape of <see cref="ToVersion"/> (may modify and return <paramref name="payload"/>).</summary>
    JsonNode Upcast(JsonNode payload);
}
