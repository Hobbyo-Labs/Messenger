using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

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
    public static void SetMetadata<[DynamicallyAccessedMembers(MetadataSerializer.ValueMembers)] T>(this Envelope envelope, MetadataKey<T> key, T value)
    {
        if (value is null) envelope.Headers.Remove(key.Name);
        else envelope.Headers[key.Name] = MetadataSerializer.Serialize(value);
    }

    public static bool TryGetMetadata<[DynamicallyAccessedMembers(MetadataSerializer.ValueMembers)] T>(this Envelope envelope, MetadataKey<T> key, out T value)
    {
        if (envelope.Headers.TryGetValue(key.Name, out var text))
        {
            value = MetadataSerializer.Deserialize<T>(text);
            return true;
        }

        value = default!;
        return false;
    }

    /// <summary>Typed header value, or <c>default</c> when the header is missing.</summary>
    public static T? GetMetadata<[DynamicallyAccessedMembers(MetadataSerializer.ValueMembers)] T>(this Envelope envelope, MetadataKey<T> key) =>
        envelope.TryGetMetadata(key, out var value) ? value : default;
}

/// <summary>
/// Converts metadata values to and from header strings: <c>string</c> as is, enums by name,
/// <see cref="IParsable{TSelf}"/> types (Guid, numbers, dates, ...) with the invariant culture, everything else as JSON.
/// <para>
/// Trimming / Native AOT: the BCL parsable types are built in; a custom <see cref="IParsable{TSelf}"/> type is found by its public static
/// <c>Parse(string, IFormatProvider)</c> (or registered with <see cref="AddParsable{T}"/>); JSON values resolve through the contexts added
/// with <see cref="AddJsonTypeInfoResolver"/> (<c>o.Serialization.AddJsonContext(...)</c> adds them here too), and through reflection only
/// when <see cref="JsonSerializer.IsReflectionEnabledByDefault"/>.
/// </para>
/// </summary>
public static class MetadataSerializer
{
    /// <summary>What the conversion of a value type needs to keep: its interfaces (<see cref="IParsable{TSelf}"/>) and the static <c>Parse</c>.</summary>
    public const DynamicallyAccessedMemberTypes ValueMembers = DynamicallyAccessedMemberTypes.Interfaces | DynamicallyAccessedMemberTypes.PublicMethods;

    private static readonly ConcurrentDictionary<Type, Func<string, object>?> Parsers = new(BuiltInParsers());
    private static readonly Lock JsonLock = new();
    private static IJsonTypeInfoResolver[] _jsonResolvers = [];
    private static volatile JsonSerializerOptions _json = CreateJsonOptions([]);

    /// <summary>Header text of a value; the format is chosen by <typeparamref name="T"/> (or the value's type when it is a subtype).</summary>
    public static string Serialize<[DynamicallyAccessedMembers(ValueMembers)] T>(T value)
    {
        ArgumentNullException.ThrowIfNull(value);
        var type = Nullable.GetUnderlyingType(typeof(T)) ?? typeof(T);
        return Format(value, value.GetType() == type ? Parser(type) : Parsers.GetValueOrDefault(value.GetType()));
    }

    /// <summary>Header text of a value by its runtime type. Prefer <see cref="Serialize{T}"/> — it does not need reflection.</summary>
    [RequiresUnreferencedCode("A custom IParsable type is detected through the value's runtime type. Use Serialize<T>(T).")]
    public static string Serialize(object value) => Format(value, Parser(value.GetType()));

    public static T Deserialize<[DynamicallyAccessedMembers(ValueMembers)] T>(string text) => (T)Deserialize(text, typeof(T))!;

    public static object? Deserialize(string text, [DynamicallyAccessedMembers(ValueMembers)] Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        try
        {
            if (type == typeof(string)) return text;
            if (type.IsEnum) return Enum.Parse(type, text);
            if (Parser(type) is { } parse) return parse(text);
            return JsonSerializer.Deserialize(text, _json.GetTypeInfo(type));
        }
        catch (Exception ex) when (ex is FormatException or ArgumentException or JsonException or OverflowException)
        {
            throw new MessengerException($"Metadata value '{text}' cannot be converted to '{type.FullName}'.", ex);
        }
        catch (NotSupportedException ex)
        {
            throw new MessengerException($"Metadata of type '{type.FullName}' has no JSON metadata: add [JsonSerializable(typeof({type.Name}))] " +
                                         "to your JsonSerializerContext and register it with o.Serialization.AddJsonContext(...).", ex);
        }
    }

    /// <summary>Whether a header can be converted to the type (for startup validation).</summary>
    public static bool CanDeserialize([DynamicallyAccessedMembers(ValueMembers)] Type type)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        if (type == typeof(string) || type.IsEnum || Parser(type) is not null) return true;
        if (type == typeof(object) || type.IsInterface || type.IsAbstract || type.IsGenericTypeDefinition ||
            typeof(Delegate).IsAssignableFrom(type) || type.IsPointer || type.IsByRef)
            return false;

        return JsonSerializer.IsReflectionEnabledByDefault || _json.TryGetTypeInfo(type, out _);
    }

    /// <summary>
    /// Registers a custom <see cref="IParsable{TSelf}"/> type without reflection — needed under Native AOT only when the type implements
    /// <c>Parse(string, IFormatProvider)</c> explicitly (a public static <c>Parse</c> is found on its own).
    /// </summary>
    public static void AddParsable<T>() where T : IParsable<T> => Parsers[typeof(T)] = ParseWith<T>;

    /// <summary>Adds JSON type metadata (typically a source-generated <c>JsonSerializerContext</c>) for metadata values serialized as JSON.</summary>
    public static void AddJsonTypeInfoResolver(IJsonTypeInfoResolver resolver)
    {
        ArgumentNullException.ThrowIfNull(resolver);
        lock (JsonLock)
        {
            if (_jsonResolvers.Contains(resolver)) return;
            _jsonResolvers = [.. _jsonResolvers, resolver];
            _json = CreateJsonOptions(_jsonResolvers);
        }
    }

    private static string Format(object value, Func<string, object>? parser) => value switch
    {
        string text => text,
        Enum => value.ToString()!,
        DateTime dateTime => dateTime.ToString("O", CultureInfo.InvariantCulture),
        DateTimeOffset dateTimeOffset => dateTimeOffset.ToString("O", CultureInfo.InvariantCulture),
        IFormattable formattable when parser is not null => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => JsonSerializer.Serialize(value, _json.GetTypeInfo(value.GetType())),
    };

    private static Func<string, object>? Parser([DynamicallyAccessedMembers(ValueMembers)] Type type)
    {
        if (Parsers.TryGetValue(type, out var parser)) return parser;
        return Parsers.GetOrAdd(type, FindParser(type));
    }

    private static Func<string, object>? FindParser([DynamicallyAccessedMembers(ValueMembers)] Type type)
    {
        if (!type.GetInterfaces().Any(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IParsable<>) && i.GenericTypeArguments[0] == type))
            return null;

        if (type.GetMethod(nameof(IParsable<int>.Parse), BindingFlags.Public | BindingFlags.Static, [typeof(string), typeof(IFormatProvider)]) is { } parse)
            return text => parse.Invoke(null, [text, CultureInfo.InvariantCulture])!;

        // an explicit interface implementation: through the generic helper (needs dynamic code for a value type under Native AOT)
        if (RuntimeFeature.IsDynamicCodeSupported)
            return typeof(MetadataSerializer).GetMethod(nameof(ParserOf), BindingFlags.NonPublic | BindingFlags.Static)!
                .MakeGenericMethod(type).CreateDelegate<Func<Func<string, object>>>()();

        throw new MessengerException($"'{type.FullName}' implements IParsable<T> explicitly; register it with {nameof(MetadataSerializer)}.{nameof(AddParsable)}<{type.Name}>().");
    }

    private static Func<string, object> ParserOf<T>() where T : IParsable<T> => ParseWith<T>;

    private static object ParseWith<T>(string text) where T : IParsable<T> => T.Parse(text, CultureInfo.InvariantCulture);

    private static IEnumerable<KeyValuePair<Type, Func<string, object>?>> BuiltInParsers()
    {
        return
        [
            Entry<string>(), Entry<Guid>(), Entry<bool>(), Entry<char>(), Entry<byte>(), Entry<sbyte>(), Entry<short>(), Entry<ushort>(), Entry<int>(),
            Entry<uint>(), Entry<long>(), Entry<ulong>(), Entry<Int128>(), Entry<UInt128>(), Entry<nint>(), Entry<nuint>(), Entry<Half>(),
            Entry<float>(), Entry<double>(), Entry<decimal>(), Entry<DateTime>(), Entry<DateTimeOffset>(), Entry<DateOnly>(), Entry<TimeOnly>(),
            Entry<TimeSpan>(),
        ];

        static KeyValuePair<Type, Func<string, object>?> Entry<T>() where T : IParsable<T> => new(typeof(T), ParseWith<T>);
    }

    private static JsonSerializerOptions CreateJsonOptions(IJsonTypeInfoResolver[] resolvers)
    {
        // same settings as JsonSerializerOptions.Default (the header format must not change), metadata from the registered contexts
        IJsonTypeInfoResolver resolver = JsonSerializer.IsReflectionEnabledByDefault
            ? JsonTypeInfoResolver.Combine([.. resolvers, ReflectionResolver()])
            : JsonTypeInfoResolver.Combine(resolvers);
        return new JsonSerializerOptions { TypeInfoResolver = resolver };
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026",
        Justification = "Only called when JsonSerializer.IsReflectionEnabledByDefault — a feature switch the SDK turns off for trimmed and " +
                        "Native AOT apps (JsonSerializerIsReflectionEnabledByDefault), which removes this call; same pattern as JsonSerializerOptions.Default.")]
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "See IL2026.")]
    private static DefaultJsonTypeInfoResolver ReflectionResolver() => new();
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
