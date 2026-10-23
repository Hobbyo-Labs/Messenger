using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Upcasting;

namespace Hobbyo.Messenger.Identities;

public static class IdentityKinds
{
    public const string Message = "message";
    public const string Handler = "handler";
    public const string Saga = "saga";
}

/// <summary>One durable identity of the application.</summary>
/// <param name="Kind">See <see cref="IdentityKinds"/> (extensions may add their own).</param>
/// <param name="Identity">The identity (messages: <c>{name}@v{version}</c>).</param>
/// <param name="Target">What it identifies, in CLR terms (for people reading a snapshot and for rename suggestions).</param>
/// <param name="PreviousIdentities">Earlier identities that are still taken over (renames), in the same form as <see cref="Identity"/>.</param>
public sealed record IdentityEntry(string Kind, string Identity, string Target, IReadOnlyList<string> PreviousIdentities);

/// <summary>Lists the identities everything durable keys on (for snapshots, see <c>IdentitySnapshot</c> in Hobbyo.Messenger.Testing).</summary>
public interface IIdentityCatalog
{
    IEnumerable<IdentityEntry> GetIdentities();
}

/// <summary>
/// Messages with a stable identity (CLR-named messages are never stored or transported) and handlers that are not inline-only (with their
/// stable or CLR-name identity — both end up in the inbox, durable rows and NATS consumer names). A message version whose CLR type is gone
/// but which an <see cref="IJsonUpcaster"/> still reads is listed too (target: <c>{current type} (upcast from v{n})</c>) — stored messages of
/// it are still readable.
/// </summary>
public sealed class MessagingIdentityCatalog(IHandlerRegistry handlers, IMessageTypeRegistry types, IMessageUpcasterRegistry upcasters) : IIdentityCatalog
{
    public IEnumerable<IdentityEntry> GetIdentities()
    {
        var entries = handlers.Handlers
            .Where(h => !h.Descriptor.IsInlineOnly)
            .Select(h => new IdentityEntry(IdentityKinds.Handler, h.Descriptor.Id, h.Descriptor.ClrName, h.Descriptor.PreviousIds))
            .ToList();

        foreach (var identity in types.GetAll())
        {
            if (!types.TryResolve(identity, out var type) || type.IsInterface || type.IsAbstract || !types.HasStableIdentity(type)) continue;

            entries.Add(new IdentityEntry(IdentityKinds.Message, identity.ToString(), type.FullName ?? type.Name, Previous(identity)));
        }

        // versions without a CLR type that a JSON upcaster still reads
        foreach (var step in upcasters.Steps.OfType<UpcastStep.Json>())
        {
            var identity = new MessageTypeIdentity(types.CurrentName(step.MessageType), step.FromVersion);
            if (types.TryResolve(identity, out _)) continue; // listed above (or a CLR-named message)

            var versions = types.GetVersions(identity.Name);
            if (versions.Count == 0 || !types.HasStableIdentity(versions[^1].Type)) continue;

            var latest = versions[^1].Type;
            entries.Add(new IdentityEntry(IdentityKinds.Message, identity.ToString(), $"{latest.FullName ?? latest.Name} (upcast from v{identity.Version})",
                Previous(identity)));
        }

        return entries;

        string[] Previous(MessageTypeIdentity identity) =>
            types.PreviousNames(identity.Name).Select(n => new MessageTypeIdentity(n, identity.Version).ToString()).ToArray();
    }
}
