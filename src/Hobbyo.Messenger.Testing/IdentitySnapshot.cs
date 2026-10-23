using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Identities;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Testing;

/// <summary>
/// Snapshot of the application's durable identities (messages, handlers, sagas — everything stored data, NATS consumers and inbox entries
/// key on) in an <c>identities.json</c> kept in source control. A test calls <see cref="Verify"/>: it fails when an identity from the snapshot
/// is gone and no rename (<c>o.Identities.Renamed(old, new)</c> / <c>[RenamedFrom]</c>) takes it over — the refactoring would orphan stored
/// sagas, replay a NATS stream into a "new" consumer or bypass the inbox. New identities and covered renames just update the file.
/// <code>
/// [Fact]
/// public void Identities_are_stable() =&gt; IdentitySnapshot.Verify(host.Services);   // identities.json next to the test file
/// </code>
/// Accept intentional removals (a deleted handler or message) by setting the environment variable <see cref="AcceptVariable"/>=1 for one run,
/// or by editing the file.
/// <para>
/// A missing snapshot fails too (a CI run must never pass because it compared against nothing — a forgotten file, or a path that does not
/// resolve): create it once with <see cref="AcceptVariable"/>=1 (or <c>createIfMissing: true</c>) and commit it. The file is looked up next to
/// the calling source file (<see cref="CallerFilePathAttribute"/>); when that directory does not exist — a deterministic / path-mapped build
/// (<c>/_/tests/...</c>) — the directory is searched for by the trailing segments of that path from the test's output directory upwards.
/// An absolute <c>fileName</c> or <see cref="VerifyFile"/> skips the lookup.
/// </para>
/// </summary>
public static class IdentitySnapshot
{
    /// <summary>Environment variable that makes <see cref="Verify"/> rewrite the snapshot instead of failing.</summary>
    public const string AcceptVariable = "HOBBYO_ACCEPT_IDENTITIES";

    private static readonly JsonSerializerOptions Json = new() { WriteIndented = true };

    /// <summary>Verifies (and updates) the snapshot at <paramref name="fileName"/>, relative to the calling source file's directory.</summary>
    /// <param name="createIfMissing">Create a missing snapshot instead of failing (as with <see cref="AcceptVariable"/>=1).</param>
    /// <exception cref="IdentitySnapshotException">An identity disappeared without a rename covering it, the snapshot is missing, or its
    /// directory cannot be found.</exception>
    public static IdentitySnapshotResult Verify(IServiceProvider services, string fileName = "identities.json", bool createIfMissing = false,
        [CallerFilePath] string callerFilePath = "") =>
        VerifyFile(services, ResolvePath(fileName, callerFilePath, AppContext.BaseDirectory), createIfMissing);

    /// <summary>Verifies (and updates) the snapshot at the given path.</summary>
    /// <param name="createIfMissing">Create a missing snapshot instead of failing (as with <see cref="AcceptVariable"/>=1).</param>
    /// <exception cref="IdentitySnapshotException">An identity disappeared without a rename covering it, or the snapshot is missing.</exception>
    public static IdentitySnapshotResult VerifyFile(IServiceProvider services, string path, bool createIfMissing = false)
    {
        var current = Collect(services);
        var accept = Environment.GetEnvironmentVariable(AcceptVariable) is "1" or "true";

        if (!File.Exists(path))
        {
            if (!accept && !createIfMissing)
                throw new IdentitySnapshotException(
                    $"There is no identity snapshot at {path}. Create it once with {AcceptVariable}=1 (or createIfMissing: true) and commit it — " +
                    "a test that compares against nothing would let an identity change through. If the file exists elsewhere (a path-mapped build " +
                    "moves the caller's source path), pass its absolute path.");

            Write(path, current);
            return new IdentitySnapshotResult(path, Created: true, Added: current.Select(e => $"{e.Kind} {e.Identity}").ToArray(), Renamed: []);
        }

        var previous = Read(path);
        var currentByKind = current.ToLookup(e => e.Kind);
        var problems = new List<string>();
        var renamed = new List<string>();

        foreach (var (kind, entries) in previous)
        {
            var now = currentByKind[kind].ToArray();
            foreach (var (identity, target) in entries)
            {
                if (now.Any(e => e.Identity == identity)) continue;

                var takenOver = now.FirstOrDefault(e => e.PreviousIdentities.Contains(identity));
                if (takenOver is not null)
                {
                    renamed.Add($"{kind} {identity} → {takenOver.Identity}");
                    continue;
                }

                problems.Add(Describe(kind, identity, target, now));
            }
        }

        if (problems.Count > 0 && !accept)
            throw new IdentitySnapshotException(
                $"Durable identities changed without a rename ({path}):{Environment.NewLine}" +
                string.Join(Environment.NewLine, problems.Select(p => "  - " + p)) + Environment.NewLine +
                "Stored sagas, inbox entries, durable outbox rows and NATS consumers keyed by the old identity would be orphaned (or a NATS stream " +
                "replayed into a new consumer). Keep the old identity (explicit attribute) or declare the rename; if the removal is intentional, " +
                $"run once with {AcceptVariable}=1 or edit the snapshot.");

        var added = current.Where(e => !previous.TryGetValue(e.Kind, out var known) || !known.ContainsKey(e.Identity))
            .Select(e => $"{e.Kind} {e.Identity}").ToArray();
        Write(path, current);
        return new IdentitySnapshotResult(path, Created: false, added, renamed);
    }

    /// <summary>
    /// <paramref name="fileName"/> next to the caller's source file. When that directory does not exist (a path-mapped build reports
    /// <c>/_/tests/App.Tests/X.cs</c>), the source directory is searched for from <paramref name="baseDirectory"/> (the test's output
    /// directory) upwards: in each ancestor the longest existing trailing part of the caller's directory wins (<c>tests/App.Tests</c>).
    /// </summary>
    internal static string ResolvePath(string fileName, string callerFilePath, string baseDirectory)
    {
        if (Path.IsPathRooted(fileName)) return fileName;

        var callerDirectory = Path.GetDirectoryName(callerFilePath) ?? "";
        if (callerDirectory.Length > 0 && Directory.Exists(callerDirectory)) return Path.Combine(callerDirectory, fileName);

        var segments = callerDirectory.Split(['/', '\\'], StringSplitOptions.RemoveEmptyEntries);
        for (var directory = new DirectoryInfo(baseDirectory); directory is not null; directory = directory.Parent)
        {
            for (var skip = 0; skip < segments.Length; skip++)
            {
                var candidate = Path.Combine([directory.FullName, .. segments[skip..]]);
                if (Directory.Exists(candidate)) return Path.Combine(candidate, fileName);
            }
        }

        throw new IdentitySnapshotException(
            $"Cannot find the directory of the calling source file '{callerFilePath}' (a deterministic / path-mapped build?) from {baseDirectory}. " +
            "Pass an absolute path (e.g. built from the project directory) or use VerifyFile.");
    }

    /// <summary>All identities from the registered <see cref="IIdentityCatalog"/>s (builds the handler model first).</summary>
    public static IReadOnlyList<IdentityEntry> Collect(IServiceProvider services)
    {
        services.GetRequiredService<IHandlerRegistry>().EnsureBuilt();
        return services.GetServices<IIdentityCatalog>()
            .SelectMany(c => c.GetIdentities())
            .DistinctBy(e => (e.Kind, e.Identity))
            .OrderBy(e => e.Kind, StringComparer.Ordinal).ThenBy(e => e.Identity, StringComparer.Ordinal)
            .ToArray();
    }

    private static string Describe(string kind, string identity, string target, IReadOnlyList<IdentityEntry> now)
    {
        var text = $"{kind} '{identity}' ({target}) no longer exists";
        if (now.FirstOrDefault(e => e.Target == target) is not { } successor)
            return text + " — removed, or renamed together with its CLR type.";

        if (kind == IdentityKinds.Message && StripVersion(identity) == StripVersion(successor.Identity))
            return text + $"; its CLR type is now '{successor.Identity}', so stored or in-flight messages of the old version can no longer be read. " +
                   "Keep a CLR type for the old version with an IUpcaster<,>, or register an IJsonUpcaster from it (or accept the removal).";

        return text + $"; it is now '{successor.Identity}'. Add o.Identities.{Suggestion(kind, identity, successor.Identity)} " +
               "(or keep the old identity with an explicit attribute).";
    }

    /// <summary>The smallest rename explaining the change: the handler type or message part of a handler id, the name of a message.</summary>
    private static string Suggestion(string kind, string old, string current)
    {
        if (kind == IdentityKinds.Message)
            return $"Renamed(\"{StripVersion(old)}\", \"{StripVersion(current)}\")";

        if (kind == IdentityKinds.Handler && Split(old) is var (oldType, oldMessage) && Split(current) is var (newType, newMessage))
        {
            var parts = new List<string>();
            if (oldType != newType) parts.Add($"Renamed(\"{oldType}\", \"{newType}\")");
            if (oldMessage != newMessage) parts.Add($"Renamed(\"{oldMessage}\", \"{newMessage}\")");
            if (parts.Count > 0) return string.Join(" and ", parts);
        }

        return $"Renamed(\"{old}\", \"{current}\")";
    }

    private static (string Type, string Message)? Split(string handlerId)
    {
        var separator = handlerId.LastIndexOf(':');
        return separator <= 0 ? null : (handlerId[..separator], handlerId[(separator + 1)..]);
    }

    private static string StripVersion(string identity)
    {
        var at = identity.LastIndexOf("@v", StringComparison.Ordinal);
        return at < 0 ? identity : identity[..at];
    }

    private static Dictionary<string, Dictionary<string, string>> Read(string path)
    {
        var sections = JsonSerializer.Deserialize<Dictionary<string, Dictionary<string, string>>>(File.ReadAllText(path)) ?? [];
        return sections.ToDictionary(s => KindOf(s.Key), s => s.Value, StringComparer.Ordinal);
    }

    private static void Write(string path, IReadOnlyList<IdentityEntry> entries)
    {
        var sections = entries.GroupBy(e => e.Kind)
            .OrderBy(g => g.Key, StringComparer.Ordinal)
            .ToDictionary(g => SectionOf(g.Key), g => g.ToDictionary(e => e.Identity, e => e.Target, StringComparer.Ordinal));
        var text = JsonSerializer.Serialize(sections, Json).ReplaceLineEndings("\n") + "\n";
        if (File.Exists(path) && File.ReadAllText(path) == text) return;

        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        File.WriteAllText(path, text, new UTF8Encoding(false));
    }

    private static string SectionOf(string kind) => kind + "s";

    private static string KindOf(string section) => section.EndsWith('s') ? section[..^1] : section;
}

/// <param name="Added">Identities not in the snapshot before (<c>"{kind} {identity}"</c>).</param>
/// <param name="Renamed">Identities replaced by a declared rename (<c>"{kind} {old} → {new}"</c>).</param>
public sealed record IdentitySnapshotResult(string Path, bool Created, IReadOnlyList<string> Added, IReadOnlyList<string> Renamed);

public sealed class IdentitySnapshotException(string message) : Exception(message);
