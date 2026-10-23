using System.Reflection;
using System.Text;
using Hobbyo.Messenger.Configuration;

namespace Hobbyo.Messenger.Identities;

/// <summary>Where an identity comes from.</summary>
public enum IdentityOrigin
{
    /// <summary>An attribute on the type (<see cref="MessageIdentityAttribute"/>, <see cref="HandlerIdentityAttribute"/>, <c>[SagaIdentity]</c>).</summary>
    Explicit,

    /// <summary>The namespace mapping and naming convention of <see cref="IdentityOptions"/>.</summary>
    Convention,

    /// <summary>The CLR full name — changes with every rename/namespace move.</summary>
    Fallback,
}

public readonly record struct TypeIdentity(string Name, IdentityOrigin Origin)
{
    public bool IsStable => Origin != IdentityOrigin.Fallback;

    public override string ToString() => Name;
}

/// <summary>
/// Resolves identities of message, handler and saga types (<see cref="IdentityOptions"/>): explicit attribute → convention → CLR full name,
/// and follows renames (<see cref="IdentityOptions.Renamed"/>, <see cref="RenamedFromAttribute"/>).
/// </summary>
public sealed class MessengerIdentities(MessengerOptions options)
{
    private IdentityOptions Identities => options.Identities;

    /// <summary>Name part of a message identity (the version is separate, see <see cref="IMessageTypeRegistry"/>).</summary>
    public TypeIdentity Message(Type messageType) =>
        messageType.GetCustomAttribute<MessageIdentityAttribute>(false) is { } attribute
            ? new TypeIdentity(attribute.Name, IdentityOrigin.Explicit)
            : ForType(messageType, null, Identities.MessageSuffixes);

    /// <summary>Identity of a handler class (<see cref="HandlerIdentityAttribute"/> on the class → convention → CLR name).</summary>
    public TypeIdentity HandlerType(Type handlerType) =>
        ForType(handlerType, handlerType.GetCustomAttribute<HandlerIdentityAttribute>(false)?.Name, Identities.HandlerSuffixes);

    /// <summary>Generic resolution for extensions (e.g. sagas): <paramref name="explicitName"/> → convention with <paramref name="suffixes"/> → CLR name.</summary>
    public TypeIdentity ForType(Type type, string? explicitName, IReadOnlyList<string> suffixes)
    {
        if (!string.IsNullOrWhiteSpace(explicitName)) return new TypeIdentity(explicitName, IdentityOrigin.Explicit);

        return Identities.PrefixOf(type) is { } prefix
            ? new TypeIdentity(IdentityConvention.Compose(prefix, IdentityConvention.Name(type, suffixes)), IdentityOrigin.Convention)
            : new TypeIdentity(Fallback(type), IdentityOrigin.Fallback);
    }

    /// <summary>The current identity of a possibly renamed one (follows <see cref="IdentityOptions.Renamed"/> chains).</summary>
    public string Current(string name)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        while (Identities.Renames.TryGetValue(name, out var next) && seen.Add(name))
            name = next;
        return name;
    }

    /// <summary>
    /// All earlier identities of <paramref name="current"/>: configured renames (transitively) and <see cref="RenamedFromAttribute"/>s on
    /// <paramref name="type"/>. Without the current identity itself.
    /// </summary>
    public IReadOnlyList<string> Previous(string current, Type? type = null)
    {
        var result = new List<string>();
        var queue = new Queue<string>([current]);
        if (type is not null)
        {
            foreach (var attribute in type.GetCustomAttributes<RenamedFromAttribute>(false))
                queue.Enqueue(attribute.PreviousName);
        }

        var seen = new HashSet<string>(StringComparer.Ordinal) { current };
        while (queue.TryDequeue(out var name))
        {
            if (name != current && seen.Add(name)) result.Add(name);
            foreach (var (previous, next) in Identities.Renames)
            {
                if (next == name && !seen.Contains(previous)) queue.Enqueue(previous);
            }
        }

        return result;
    }

    /// <summary>The fallback identity of a type: its CLR full name.</summary>
    public static string Fallback(Type type) => type.FullName ?? type.Name;
}

/// <summary>The naming convention: kebab-case class names without a suffix, prefixed by the module of the namespace.</summary>
public static class IdentityConvention
{
    /// <summary><c>{prefix}.{name}</c>, or just <c>{name}</c> for an empty prefix.</summary>
    public static string Compose(string prefix, string name) => prefix.Length == 0 ? name : $"{prefix}.{name}";

    /// <summary>The class name (generic arity removed) without the first matching suffix, in kebab-case.</summary>
    public static string Name(Type type, IReadOnlyList<string> suffixes)
    {
        var name = type.Name;
        var tick = name.IndexOf('`');
        if (tick > 0) name = name[..tick];

        foreach (var suffix in suffixes.OrderByDescending(s => s.Length))
        {
            if (suffix.Length > 0 && name.Length > suffix.Length && name.EndsWith(suffix, StringComparison.Ordinal))
            {
                name = name[..^suffix.Length];
                break;
            }
        }

        return KebabCase(name);
    }

    /// <summary><c>CreateOrder</c> → <c>create-order</c>, <c>HTTPRequestSent</c> → <c>http-request-sent</c>, <c>OrderV2</c> → <c>order-v2</c>.</summary>
    public static string KebabCase(string name)
    {
        var builder = new StringBuilder(name.Length + 8);
        for (var i = 0; i < name.Length; i++)
        {
            var c = name[i];
            if (c is '_' or '-' or ' ')
            {
                if (builder.Length > 0 && builder[^1] != '-') builder.Append('-');
                continue;
            }

            if (char.IsUpper(c))
            {
                var previous = i > 0 ? name[i - 1] : '\0';
                var next = i + 1 < name.Length ? name[i + 1] : '\0';
                var boundary = i > 0 && (char.IsLower(previous) || char.IsDigit(previous) || (char.IsUpper(previous) && char.IsLower(next)));
                if (boundary && builder.Length > 0 && builder[^1] != '-') builder.Append('-');
                builder.Append(char.ToLowerInvariant(c));
                continue;
            }

            builder.Append(c);
        }

        return builder.ToString().Trim('-');
    }
}
