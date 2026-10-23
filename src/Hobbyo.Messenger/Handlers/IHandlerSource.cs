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
}

internal static class TypeScanning
{
    public static IEnumerable<Type> GetLoadableTypes(Assembly assembly)
    {
        try
        {
            return assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            return ex.Types.Where(t => t is not null)!;
        }
    }

    public static bool IsConcreteOrStatic(Type type) =>
        type.IsClass && !type.IsGenericTypeDefinition && !type.ContainsGenericParameters &&
        (!type.IsAbstract || type.IsSealed); // abstract+sealed = static class
}
