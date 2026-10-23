using System.Reflection;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Identities;

/// <summary>
/// Assigns <see cref="HandlerDescriptor.Id"/> (<c>{handler type identity}:{message identity}</c>, or a method's
/// <see cref="HandlerIdentityAttribute"/>) and <see cref="HandlerDescriptor.PreviousIds"/> (every combination of earlier handler type and
/// message identities) after discovery. Collisions are errors (MSG012); handlers whose type identity is the CLR name get one warning.
/// </summary>
internal static class HandlerIdentities
{
    public static void Assign(IReadOnlyList<HandlerDescriptor> handlers, MessengerIdentities names, IMessageTypeRegistry types, DiagnosticBag diagnostics)
    {
        var fallbacks = new List<string>();
        foreach (var handler in handlers)
        {
            var messageName = types.GetIdentity(handler.MessageType).Name;
            if (handler.Method.GetCustomAttribute<HandlerIdentityAttribute>(false) is { } methodIdentity)
            {
                handler.TypeIdentity ??= names.HandlerType(handler.HandlerType).Name;
                handler.Id = methodIdentity.Name;
                handler.PreviousIds = names.Previous(methodIdentity.Name);
                continue;
            }

            if (handler.TypeIdentity is null)
            {
                var typeIdentity = names.HandlerType(handler.HandlerType);
                handler.TypeIdentity = typeIdentity.Name;
                if (!typeIdentity.IsStable && !handler.IsInlineOnly) fallbacks.Add(handler.HandlerType.FullName ?? handler.HandlerType.Name);
            }

            handler.Id = Compose(handler.TypeIdentity, messageName);
            var typeNames = new[] { handler.TypeIdentity }.Concat(names.Previous(handler.TypeIdentity, handler.HandlerType)).ToArray();
            var messageNames = new[] { messageName }.Concat(types.PreviousNames(messageName)).ToArray();
            handler.PreviousIds = typeNames.SelectMany(t => messageNames.Select(m => Compose(t, m)))
                .Where(id => id != handler.Id)
                .Distinct(StringComparer.Ordinal)
                .ToArray();
        }

        foreach (var invalid in handlers.Where(h => string.IsNullOrWhiteSpace(h.Id) || h.Id.Any(char.IsWhiteSpace)))
            diagnostics.Error(DiagnosticCodes.HandlerIdentity, $"Handler {invalid.ClrName} has an invalid identity '{invalid.Id}' (empty or with whitespace).");

        foreach (var group in handlers.GroupBy(h => h.Id, StringComparer.Ordinal).Where(g => g.Count() > 1))
            diagnostics.Error(DiagnosticCodes.HandlerIdentity,
                $"Handler identity '{group.Key}' is used by more than one handler: {string.Join(", ", group.Select(h => h.ClrName))}. " +
                "Give the handler classes distinct [HandlerIdentity(\"module.name\")] (or a method-level one), or adjust the namespace mapping in o.Identities.");

        var current = handlers.Select(h => h.Id).ToHashSet(StringComparer.Ordinal);
        foreach (var handler in handlers)
        {
            foreach (var previous in handler.PreviousIds.Where(current.Contains))
                diagnostics.Error(DiagnosticCodes.HandlerIdentity,
                    $"Handler {handler.ClrName} was renamed from '{previous}', but that is the identity of another handler — the rename would take over its data.");
        }

        // an earlier identity keys inbox entries, durable rows and a NATS consumer — only one handler can take them over
        foreach (var group in handlers.SelectMany(h => h.PreviousIds.Select(previous => (Previous: previous, Handler: h)))
                     .Where(p => !current.Contains(p.Previous))
                     .GroupBy(p => p.Previous, StringComparer.Ordinal)
                     .Where(g => g.Select(p => p.Handler).Distinct().Count() > 1))
            diagnostics.Error(DiagnosticCodes.HandlerIdentity,
                $"Handlers {string.Join(", ", group.Select(p => p.Handler.ClrName).Distinct())} were all renamed from '{group.Key}' — only one of " +
                "them can take over its inbox entries, durable rows and NATS consumer. Declare the rename (o.Identities.Renamed / [RenamedFrom]) " +
                "for one handler only, or give the others a method-level [HandlerIdentity].");

        if (fallbacks.Count > 0)
            diagnostics.Warning(DiagnosticCodes.HandlerIdentity,
                "These handler classes have no stable identity — their CLR name is used for NATS consumers, the inbox and durable rows, so renaming " +
                "or moving them loses that data: " + string.Join(", ", fallbacks.Distinct().Order(StringComparer.Ordinal)) +
                ". Map their namespace with o.Identities.Namespace(...) or add [HandlerIdentity(\"module.name\")].");
    }

    public static string Compose(string handlerType, string message) => $"{handlerType}:{message}";
}
