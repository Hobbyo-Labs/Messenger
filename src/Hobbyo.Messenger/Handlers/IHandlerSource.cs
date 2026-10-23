using System.Reflection;
using Hobbyo.Messenger.Configuration;

namespace Hobbyo.Messenger.Handlers;

/// <summary>
/// Source of handlers. The core has a convention-based source (<see cref="ConventionHandlerSource"/>);
/// extensions (CQRS — aggregates, use cases, sagas) add their own.
/// </summary>
public interface IHandlerSource
{
    IEnumerable<HandlerDescriptor> Discover(HandlerDiscoveryContext context);
}

/// <summary>
/// Adjusts discovered handlers before validation (e.g. setting <see cref="HandlerDescriptor.Kind"/>
/// or metadata in <see cref="HandlerDescriptor.Properties"/> based on the message type).
/// </summary>
public interface IHandlerModelConvention
{
    void Apply(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics);
}

/// <summary>Validates the whole handler model at startup (extension rules, e.g. "a command has exactly one handler").</summary>
public interface IHandlerModelValidator
{
    void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics);
}

public sealed class HandlerDiscoveryContext(MessengerOptions options, IReadOnlyList<Type> types, DiagnosticBag diagnostics)
{
    public MessengerOptions Options { get; } = options;

    /// <summary>All types from the scanned assemblies.</summary>
    public IReadOnlyList<Type> Types { get; } = types;

    public DiagnosticBag Diagnostics { get; } = diagnostics;
}

public sealed class DiagnosticBag
{
    private readonly List<string> _errors = [];
    private readonly List<string> _warnings = [];

    public IReadOnlyList<string> Errors => _errors;

    public IReadOnlyList<string> Warnings => _warnings;

    public void Error(string code, string message) => _errors.Add($"{code}: {message}");

    public void Warning(string code, string message) => _warnings.Add($"{code}: {message}");

    public void Report(DiagnosticSeverity severity, string code, string message)
    {
        switch (severity)
        {
            case DiagnosticSeverity.Error: Error(code, message); break;
            case DiagnosticSeverity.Warning: Warning(code, message); break;
        }
    }
}

public static class DiagnosticCodes
{
    /// <summary>A public method looks like a handler but does not match the convention.</summary>
    public const string SuspiciousMethod = "MSG001";

    /// <summary>A handler parameter cannot be bound.</summary>
    public const string UnboundParameter = "MSG002";

    /// <summary>A handler method has no message parameter.</summary>
    public const string MissingMessageParameter = "MSG003";

    /// <summary>Duplicate handler.</summary>
    public const string DuplicateHandler = "MSG004";

    /// <summary>Duplicate message identity.</summary>
    public const string DuplicateMessageIdentity = "MSG005";

    /// <summary>Invalid middleware configuration.</summary>
    public const string InvalidMiddleware = "MSG006";

    /// <summary>A <c>[Generated]</c> member is not writable or there is no generator for its type.</summary>
    public const string InvalidGeneratedMember = "MSG007";

    /// <summary>A <c>[FromMetadata]</c> parameter has an empty header name or a type a header cannot be converted to.</summary>
    public const string InvalidMetadataParameter = "MSG008";

    /// <summary>Invalid upcaster or an incomplete/ambiguous upcasting chain of a message.</summary>
    public const string InvalidUpcasting = "MSG009";

    /// <summary>A message that is stored or leaves the process has no stable identity (explicit <see cref="MessageIdentityAttribute"/> or convention).</summary>
    public const string MissingMessageIdentity = "MSG010";

    /// <summary>Invalid ordering configuration (<see cref="OrderedByAttribute"/> member missing).</summary>
    public const string InvalidOrdering = "MSG011";

    /// <summary>Handler identity collision or invalid identity (error), or a handler without a stable identity (warning).</summary>
    public const string HandlerIdentity = "MSG012";

    /// <summary>A handler is assigned to a local queue whose name is not a valid queue name (<see cref="Configuration.LocalTransportOptions"/>).</summary>
    public const string InvalidQueueName = "MSG013";

    /// <summary>
    /// The process cannot generate code (Native AOT) and a handler method has no call from the source generator, so it is invoked through
    /// reflection (slower, may break when trimmed). Turn the generator on (<c>HobbyoMessengerSourceGenerator</c>) in the handler's project.
    /// </summary>
    public const string MissingGeneratedCall = "MSG014";

    /// <summary>
    /// Reflection-based JSON is off (trimmed / Native AOT app, or <c>o.Serialization.JsonReflectionFallback = false</c>) and a message or saga-state
    /// type that is serialized has no JSON metadata in the chain — add it to a <c>JsonSerializerContext</c> registered with <c>o.Serialization.AddJsonContext(...)</c>.
    /// </summary>
    public const string MissingJsonTypeInfo = "MSG015";
}

internal static class TypeScanning
{
    /// <summary>The generated manifest's types when the assembly has one, otherwise <see cref="Assembly.GetTypes"/>.</summary>
    public static IEnumerable<Type> GetLoadableTypes(Assembly assembly) => Generated.GeneratedMessengerManifests.GetLoadableTypes(assembly);

    /// <summary>
    /// MSG014 for scanned assemblies without a generated manifest in a process without dynamic code (Native AOT): their types come from
    /// <see cref="Assembly.GetTypes"/> and the trimmer may have removed handler methods, constructors and members nothing else references.
    /// </summary>
    public static void ReportMissingManifests(IEnumerable<Assembly> assemblies, DiagnosticBag diagnostics, bool isDynamicCodeSupported)
    {
        if (isDynamicCodeSupported) return;

        foreach (var assembly in assemblies.Distinct().Where(a => !Generated.GeneratedMessengerManifests.HasManifest(a)))
            diagnostics.Warning(DiagnosticCodes.MissingGeneratedCall,
                $"Assembly '{assembly.GetName().Name}' has no generated manifest (source generator off) and the app is trimmed/Native AOT — " +
                "handlers, messages and their members nothing else references may have been removed. Turn HobbyoMessengerSourceGenerator on in that project.");
    }

    public static bool IsConcreteOrStatic(Type type) =>
        type.IsClass && !type.IsGenericTypeDefinition && !type.ContainsGenericParameters &&
        (!type.IsAbstract || type.IsSealed); // abstract+sealed = static class
}
