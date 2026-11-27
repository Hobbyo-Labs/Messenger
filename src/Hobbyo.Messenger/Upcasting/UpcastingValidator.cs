using System.Reflection;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Upcasting;

/// <summary>
/// Startup checks of message versioning:
/// <list type="bullet">
/// <item>MSG009 — invalid upcasters, JSON upcasters for a message written in a non-JSON format, and for every message with more than one version (or any upcaster) a complete chain from the lowest
/// known version to the latest CLR type: one step per version, no gaps, no duplicates;</item>
/// <item>MSG010 — handled messages routed to a non-local transport need a stable identity (<see cref="MessageIdentityAttribute"/> or a convention)
/// (unless <see cref="Serialization.SerializationOptions.RequireStableIdentity"/> is off).</item>
/// </list>
/// </summary>
public sealed class UpcastingValidator(
    MessengerOptions options,
    IMessageTypeRegistry types,
    IMessageUpcasterRegistry upcasters,
    Serialization.IMessageSerializerSelector serializers) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        foreach (var error in upcasters.Errors)
            diagnostics.Error(DiagnosticCodes.InvalidUpcasting, error.StartsWith(DiagnosticCodes.InvalidUpcasting + ": ", StringComparison.Ordinal)
                ? error[(DiagnosticCodes.InvalidUpcasting.Length + 2)..]
                : error);

        var names = upcasters.Steps.Select(s => s.MessageType)
            .Concat(types.GetAll().GroupBy(i => i.Name).Where(g => g.Count() > 1).Select(g => g.Key))
            .Distinct(StringComparer.Ordinal);
        foreach (var name in names)
            ValidateChain(name, diagnostics);

        if (!options.Serialization.RequireStableIdentity) return;

        foreach (var messageType in handlers.Where(h => !h.IsInlineOnly).Select(h => h.MessageType).Distinct())
        {
            if (messageType.IsInterface || messageType.IsAbstract || types.HasStableIdentity(messageType)) continue;

            var remote = options.Routing.Rules.FirstOrDefault(r => r.Destination.Scheme != "local" && r.Matches(messageType));
            if (remote is not null)
                diagnostics.Error(DiagnosticCodes.MissingMessageIdentity,
                    $"Message '{messageType.FullName}' is routed to '{remote.Destination}' and needs a stable identity: [MessageIdentity(\"module.message-name\")] " +
                    "or a namespace mapping in o.Identities.Namespace(...) — the CLR type name is not a stable contract.");
        }
    }

    private void ValidateChain(string name, DiagnosticBag diagnostics)
    {
        var clrVersions = types.GetVersions(name).Select(v => v.Identity.Version).ToHashSet();
        var steps = upcasters.Steps.Where(s => s.MessageType == name).ToArray();

        if (clrVersions.Count == 0)
        {
            diagnostics.Error(DiagnosticCodes.InvalidUpcasting, $"Upcasters exist for '{name}', but no message type with that identity is known.");
            return;
        }

        var latest = clrVersions.Max();
        var lowest = clrVersions.Concat(steps.Select(s => s.FromVersion)).Min();

        // best effort: envelope rules (e.g. by route) cannot be checked without an envelope
        if (steps.OfType<UpcastStep.Json>().Any() && types.TryResolve(new MessageTypeIdentity(name, latest), out var latestType) &&
            serializers.ForMessageType(latestType) is { } writer && !Serialization.ContentTypes.IsJson(writer.ContentType))
            diagnostics.Error(DiagnosticCodes.InvalidUpcasting,
                $"Message '{name}' has IJsonUpcaster steps but is written as '{writer.ContentType}'. JSON upcasters only work with JSON payloads — use IUpcaster<,> steps.");

        foreach (var step in steps.Where(s => s.FromVersion >= latest))
            diagnostics.Error(DiagnosticCodes.InvalidUpcasting,
                $"Upcaster '{step.Source.GetType().FullName}' converts '{name}' v{step.FromVersion} → v{step.ToVersion}, but the latest message type is v{latest}.");

        for (var version = lowest; version < latest; version++)
        {
            var from = steps.Where(s => s.FromVersion == version).ToArray();
            if (from.Length == 0)
                diagnostics.Error(DiagnosticCodes.InvalidUpcasting,
                    $"Message '{name}' has versions v{lowest}..v{latest}, but nothing upcasts v{version} → v{version + 1}. " +
                    $"Add an IUpcaster<,> (both versions as types) or an IJsonUpcaster (the old type deleted).");
            else if (from.Length > 1)
                diagnostics.Error(DiagnosticCodes.InvalidUpcasting,
                    $"Message '{name}' v{version} is upcast by more than one step: {string.Join(", ", from.Select(s => s.Source.GetType().Name))}.");
        }
    }
}
