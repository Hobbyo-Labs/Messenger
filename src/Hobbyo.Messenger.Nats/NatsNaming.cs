using System.Security.Cryptography;
using System.Text;

namespace Hobbyo.Messenger.Nats;

/// <summary>Subjects, stream lookup and consumer names.</summary>
public static class NatsNaming
{
    /// <summary>Subject of a message: explicit (<c>nats://some.subject</c>) or derived from the identity: <c>{prefix}.{identity}</c>.</summary>
    /// <exception cref="MessengerException">The message has no stable identity (explicit or by convention) and the subject is derived.</exception>
    public static string Subject(Type messageType, Uri? destination, string prefix, IMessageTypeRegistry types)
    {
        if (destination is not null && !NatsUri.IsDefault(destination))
            return destination.Host;

        if (!types.HasStableIdentity(messageType))
            throw new MessengerException(
                $"Message '{messageType.FullName}' goes through NATS but has no stable identity ([MessageIdentity] or a namespace mapping in " +
                "o.Identities.Namespace(...)): the subject is derived from the identity, and the .NET type name is not a stable contract.");

        return Subject(types.GetIdentity(messageType).Name, prefix);
    }

    /// <summary><c>{prefix}.{identity}</c> (just the identity without a prefix).</summary>
    public static string Subject(string identity, string prefix) => string.IsNullOrEmpty(prefix) ? identity : $"{prefix}.{identity}";

    /// <summary>Subject of one partition of an ordered message: <c>{subject}.p{n}</c> (still captured by a <c>{module}.&gt;</c> stream).</summary>
    public static string PartitionSubject(string subject, int partition) => $"{subject}.p{partition}";

    /// <summary>Validates a subject: non-empty tokens without whitespace or wildcards. Returns an error description or null.</summary>
    public static string? ValidateSubject(string subject)
    {
        if (string.IsNullOrWhiteSpace(subject)) return "the subject is empty";

        foreach (var token in subject.Split('.'))
        {
            if (token.Length == 0) return $"subject '{subject}' has an empty token";
            if (token.Any(c => char.IsWhiteSpace(c) || c is '*' or '>')) return $"subject '{subject}' contains whitespace or a wildcard";
        }

        return null;
    }

    /// <summary>NATS wildcard match: <c>*</c> = one token, <c>&gt;</c> = one or more trailing tokens.</summary>
    public static bool Matches(string pattern, string subject)
    {
        var patternTokens = pattern.Split('.');
        var subjectTokens = subject.Split('.');

        for (var i = 0; i < patternTokens.Length; i++)
        {
            if (patternTokens[i] == ">") return subjectTokens.Length > i;
            if (i >= subjectTokens.Length) return false;
            if (patternTokens[i] != "*" && !string.Equals(patternTokens[i], subjectTokens[i], StringComparison.Ordinal)) return false;
        }

        return patternTokens.Length == subjectTokens.Length;
    }

    /// <summary>
    /// Durable consumer name of a handler: <c>{service}-{handler identity}-{hash}</c> (e.g. <c>ordering-ordering_order-saga_payment_payment-completed-1a2b3c4d</c>).
    /// Derived from the stable handler identity (<see cref="HandlerDescriptor.Id"/>), so a refactoring of the CLR names does not change it;
    /// readable, stable across restarts (the hash is SHA-256 of the identity, not <see cref="string.GetHashCode()"/>) and limited to <c>[A-Za-z0-9_-]</c>.
    /// </summary>
    public static string ConsumerName(string serviceName, HandlerDescriptor handler) => ConsumerName(serviceName, handler.Id);

    /// <inheritdoc cref="ConsumerName(string, HandlerDescriptor)"/>
    public static string ConsumerName(string serviceName, string handlerId)
    {
        var hash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(handlerId)))[..8];
        var name = $"{Sanitize(serviceName)}-{Sanitize(handlerId)}";
        if (name.Length > 100) name = name[..100];
        return $"{name}-{hash}";
    }

    private static string Sanitize(string value)
    {
        var builder = new StringBuilder(value.Length);
        foreach (var c in value)
            builder.Append(char.IsAsciiLetterOrDigit(c) || c is '_' or '-' ? c : '_');
        return builder.ToString();
    }
}
