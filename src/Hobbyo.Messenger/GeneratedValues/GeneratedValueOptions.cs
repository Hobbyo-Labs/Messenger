namespace Hobbyo.Messenger.Configuration;

public enum GeneratedValueMode
{
    /// <summary>Always overwrite the value (default — the caller cannot forge it).</summary>
    Overwrite,

    /// <summary>Generate only when the member has its default value (e.g. <c>Guid.Empty</c>).</summary>
    WhenDefault,
}

/// <summary>Settings for message members marked <see cref="GeneratedAttribute"/>.</summary>
public sealed class GeneratedValueOptions
{
    private readonly Dictionary<Type, Func<object>> _generators = new()
    {
        [typeof(Guid)] = static () => Guid.CreateVersion7(),
    };

    // default(T) of the value types with a generator — for WhenDefault without creating instances through reflection
    private readonly Dictionary<Type, object> _defaults = new() { [typeof(Guid)] = Guid.Empty };

    public GeneratedValueMode Mode { get; set; } = GeneratedValueMode.Overwrite;

    /// <summary>When values are generated. Default: only at the entry point — the root <c>InvokeAsync</c> (the trust boundary).
    /// Messages from a transport (Send/Publish) and nested invocations are left unchanged.</summary>
    public Func<IMessageContext, bool> ShouldApply { get; private set; } =
        static ctx => ctx.IsRoot && ctx.Envelope.Mode == DeliveryMode.Invoke;

    /// <summary>Generator for the given member type (Guid is built in: <see cref="Guid.CreateVersion7()"/>).</summary>
    public GeneratedValueOptions For<T>(Func<T> generator) where T : notnull
    {
        _generators[typeof(T)] = () => generator();
        if (typeof(T).IsValueType) _defaults[typeof(T)] = default(T)!;
        return this;
    }

    public GeneratedValueOptions ApplyWhen(Func<IMessageContext, bool> predicate)
    {
        ShouldApply = predicate;
        return this;
    }

    public Func<object>? GetGenerator(Type type) =>
        _generators.GetValueOrDefault(Nullable.GetUnderlyingType(type) ?? type);

    /// <summary>Whether a member value is <c>default</c> (null, or the default of a value type that has a generator).</summary>
    internal bool IsDefault(object? value, Type type) =>
        value is null || (_defaults.TryGetValue(type, out var defaultValue) && value.Equals(defaultValue));
}
