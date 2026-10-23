using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Ordering;

/// <summary>
/// Ordering by key (opt-in). Messages of an ordered type with the same key are processed in send order (per handler);
/// different keys in parallel. Head-of-line blocking: a message waiting for a retry holds back later messages with the same key
/// until it succeeds or is dead-lettered.
/// <code>
/// [OrderedBy(nameof(OrderPaid.OrderId))] public record OrderPaid(Guid OrderId, ...);
/// o.Ordering.For&lt;OrderPaid&gt;(m =&gt; m.OrderId);
/// o.Ordering.Partitions = 16;   // broker partitions (e.g. NATS subjects/consumers); local queues partition by their MaxParallelism
/// </code>
/// </summary>
public sealed class OrderingOptions
{
    private readonly List<(Type MessageType, Func<object, object?> Key)> _rules = [];

    /// <summary>
    /// Number of partitions on brokers that support <see cref="Transports.TransportCapabilities.OrderedPartitions"/> (e.g. NATS: one subject and one
    /// consumer per partition and handler). Every service exchanging an ordered message must use the same value.
    /// </summary>
    public int Partitions { get; set; } = 16;

    internal IReadOnlyList<(Type MessageType, Func<object, object?> Key)> Rules => _rules;

    /// <summary>Orders messages of <typeparamref name="TMessage"/> (and its subtypes) by the given key.</summary>
    public OrderingOptions For<TMessage>(Func<TMessage, object?> key)
    {
        _rules.Add((typeof(TMessage), m => key((TMessage)m)));
        return this;
    }
}

/// <summary>Resolves the ordering key of a message (null = not ordered).</summary>
public interface IOrderingKeyResolver
{
    bool IsOrdered(Type messageType);

    string? GetKey(object message);
}

/// <summary>Configured rules first, then <see cref="OrderedByAttribute"/>. Keys are formatted with the invariant culture.</summary>
public sealed class DefaultOrderingKeyResolver(MessengerOptions options) : IOrderingKeyResolver
{
    private readonly ConcurrentDictionary<Type, Func<object, object?>?> _keys = new();

    public bool IsOrdered(Type messageType) => Accessor(messageType) is not null;

    public string? GetKey(object message) => Accessor(message.GetType()) is { } key ? Format(key(message)) : null;

    private Func<object, object?>? Accessor(Type type) => _keys.GetOrAdd(type, t =>
    {
        foreach (var (messageType, key) in options.Ordering.Rules)
        {
            if (messageType.IsAssignableFrom(t)) return key;
        }

        return t.GetCustomAttribute<OrderedByAttribute>(false) is { } attribute ? OrderingMembers.Find(t, attribute.Member) : null;
    });

    internal static string? Format(object? value) => value switch
    {
        null => null,
        string text => text,
        IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString(),
    };
}

internal static class OrderingMembers
{
    private const BindingFlags Flags = BindingFlags.Public | BindingFlags.Instance;

    /// <summary>The getter of a public property or field (plain reflection — no runtime code generation).</summary>
    public static Func<object, object?>? Find(Type messageType, string member)
    {
        var type = MessengerTrimming.Preserved(messageType);
        return type.GetProperty(member, Flags) is { } property ? property.GetValue
            : type.GetField(member, Flags) is { } field ? field.GetValue
            : null;
    }
}

/// <summary>Stable partition of a key (FNV-1a over UTF-8) — the same in every process, unlike <see cref="string.GetHashCode()"/>.</summary>
public static class OrderingPartitioner
{
    public static int Partition(string key, int partitions)
    {
        if (partitions <= 1) return 0;

        var hash = 2166136261u;
        foreach (var b in Encoding.UTF8.GetBytes(key))
        {
            hash ^= b;
            hash *= 16777619u;
        }

        return (int)(hash % (uint)partitions);
    }
}

/// <summary>Startup check: an <see cref="OrderedByAttribute"/> must name an existing property or field (MSG011).</summary>
public sealed class OrderingValidator(MessengerOptions options) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        if (options.Ordering.Partitions < 1)
            diagnostics.Error(DiagnosticCodes.InvalidOrdering, $"Ordering.Partitions must be at least 1, got {options.Ordering.Partitions}.");

        var types = options.Discovery.ScannedAssemblies.SelectMany(TypeScanning.GetLoadableTypes)
            .Concat(handlers.Select(h => h.MessageType))
            .Distinct();

        foreach (var type in types)
        {
            if (type.GetCustomAttribute<OrderedByAttribute>(false) is { } attribute && OrderingMembers.Find(type, attribute.Member) is null)
                diagnostics.Error(DiagnosticCodes.InvalidOrdering,
                    $"[OrderedBy(\"{attribute.Member}\")] on '{type.FullName}': no public property or field '{attribute.Member}'.");
        }
    }
}
