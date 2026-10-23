using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text.Json;

namespace Hobbyo.Messenger;

/// <summary>
/// Typed key of an envelope header (metadata). Values are stored as strings in <see cref="Envelope.Headers"/>
/// and converted by <see cref="MetadataSerializer"/>.
/// </summary>
/// <example><c>public static readonly MetadataKey&lt;Guid&gt; UserId = new("user-id");</c></example>
public sealed class MetadataKey<T>
{
    public MetadataKey(string name)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("Metadata key name must not be empty.", nameof(name));
        Name = name;
    }

    public string Name { get; }

    public override string ToString() => Name;
}

public static class EnvelopeMetadataExtensions
{
    /// <summary>Sets (or with a null value removes) a typed header.</summary>
    public static void SetMetadata<T>(this Envelope envelope, MetadataKey<T> key, T value)
    {
        if (value is null) envelope.Headers.Remove(key.Name);
        else envelope.Headers[key.Name] = MetadataSerializer.Serialize(value);
    }

    public static bool TryGetMetadata<T>(this Envelope envelope, MetadataKey<T> key, out T value)
    {
        if (envelope.Headers.TryGetValue(key.Name, out var text))
        {
            value = (T)MetadataSerializer.Deserialize(text, typeof(T))!;
            return true;
        }

        value = default!;
        return false;
    }

    /// <summary>Typed header value, or <c>default</c> when the header is missing.</summary>
    public static T? GetMetadata<T>(this Envelope envelope, MetadataKey<T> key) =>
        envelope.TryGetMetadata(key, out var value) ? value : default;
}

/// <summary>
/// Converts metadata values to and from header strings: <c>string</c> as is, enums by name,
/// <see cref="IParsable{TSelf}"/> types (Guid, numbers, dates, ...) with the invariant culture, everything else as JSON.
/// </summary>
public static class MetadataSerializer
{
    private static readonly ConcurrentDictionary<Type, Func<string, object>?> Parsers = new();

    public static string Serialize(object value) => value switch
    {
        string text => text,
        Enum => value.ToString()!,
        DateTime dateTime => dateTime.ToString("O", CultureInfo.InvariantCulture),
        DateTimeOffset dateTimeOffset => dateTimeOffset.ToString("O", CultureInfo.InvariantCulture),
        IFormattable formattable when Parser(value.GetType()) is not null => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => JsonSerializer.Serialize(value, value.GetType()),
    };

    public static object? Deserialize(string text, Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        try
        {
            if (type == typeof(string)) return text;
            if (type.IsEnum) return Enum.Parse(type, text);
            if (Parser(type) is { } parse) return parse(text);
            return JsonSerializer.Deserialize(text, type);
        }
        catch (Exception ex) when (ex is FormatException or ArgumentException or JsonException or OverflowException)
        {
            throw new MessengerException($"Metadata value '{text}' cannot be converted to '{type.FullName}'.", ex);
        }
    }

    /// <summary>Whether a header can be converted to the type (for startup validation).</summary>
    public static bool CanDeserialize(Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        return type == typeof(string) || type.IsEnum || Parser(type) is not null ||
               (type != typeof(object) && !type.IsInterface && !type.IsAbstract && !type.IsGenericTypeDefinition &&
                !typeof(Delegate).IsAssignableFrom(type) && !type.IsPointer && !type.IsByRef);
    }

    private static Func<string, object>? Parser(Type type) => Parsers.GetOrAdd(type, static t =>
    {
        var parsable = t.GetInterfaces().FirstOrDefault(i =>
            i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IParsable<>) && i.GetGenericArguments()[0] == t);
        if (parsable is null) return null;

        var parseMethod = parsable.GetMethod(nameof(IParsable<int>.Parse))!;
        var map = t.GetInterfaceMap(parsable);
        var implementation = map.TargetMethods[Array.IndexOf(map.InterfaceMethods, parseMethod)];
        return text => implementation.Invoke(null, [text, CultureInfo.InvariantCulture])!;
    });
}

/// <summary>
/// Carries ambient state across an asynchronous hop: <see cref="Inject"/> captures it from the sender's scope into
/// the outgoing envelope, <see cref="Extract"/> restores it into the receiver's (new) scope before the handler runs.
/// Typical uses: current user, tenant, culture. Register via <c>o.Metadata.AddPropagator&lt;T&gt;()</c>.
/// </summary>
public interface IContextPropagator
{
    /// <summary>
    /// Called for every new envelope (invoke, send, publish, schedule) in the sender's scope.
    /// <paramref name="cause"/> is the context whose processing creates the envelope (null outside a handler).
    /// Explicit <see cref="DeliveryOptions"/> headers are applied afterwards and win.
    /// </summary>
    void Inject(IServiceProvider scope, Envelope outgoing, IMessageContext? cause) { }

    /// <summary>
    /// Called for an envelope received from a transport, in the new DI scope of the receiver, before the root pipeline.
    /// Not called for a root <c>InvokeAsync</c> (the caller's scope already holds the ambient state) nor for nested invocations.
    /// </summary>
    void Extract(Envelope incoming, IServiceProvider scope) { }
}
