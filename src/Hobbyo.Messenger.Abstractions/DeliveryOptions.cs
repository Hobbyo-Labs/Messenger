using System.Diagnostics.CodeAnalysis;

namespace Hobbyo.Messenger;

public sealed class DeliveryOptions
{
    public Dictionary<string, string> Headers { get; } = new(StringComparer.Ordinal);

    /// <summary>Explicit destination — bypasses routing.</summary>
    public Uri? Destination { get; set; }

    /// <summary>Sets a typed header (see <see cref="MetadataKey{T}"/>).</summary>
    public DeliveryOptions WithMetadata<[DynamicallyAccessedMembers(MetadataSerializer.ValueMembers)] T>(MetadataKey<T> key, T value)
    {
        if (value is null) Headers.Remove(key.Name);
        else Headers[key.Name] = MetadataSerializer.Serialize(value);
        return this;
    }

    public DeliveryOptions WithHeader(string name, string value)
    {
        Headers[name] = value;
        return this;
    }

    public DeliveryOptions To(Uri destination)
    {
        Destination = destination;
        return this;
    }
}
