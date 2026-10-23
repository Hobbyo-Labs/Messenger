using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Hobbyo.Messenger.SourceGenerator;

/// <summary>
/// IDE/build-time versions of startup checks, with the same IDs — only for cases decided by the code alone (no runtime options), so they never
/// report something startup would accept with the default options. The startup checks stay authoritative. Off with the generator
/// (<c>HobbyoMessengerSourceGenerator=false</c>).
/// <list type="bullet">
/// <item>MSG001 — a public method on a <c>[Handler]</c> class looks like a handler (prefix <c>Handle</c>/<c>Consume</c>/<c>On</c>, or a
/// <c>[MessageIdentity]</c> first parameter) but its name is not a handler method name, so it is never called;</item>
/// <item>MSG003 — a handler method of a <c>[Handler]</c> class has no parameters;</item>
/// <item>MSG010 — <c>[MessageIdentity]</c> with an empty name (the message has no stable identity).</item>
/// </list>
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class MessengerAnalyzer : DiagnosticAnalyzer
{
    private const string Category = "Hobbyo.Messenger";

    public static readonly DiagnosticDescriptor SuspiciousMethod = new(
        "MSG001",
        "Public method looks like a message handler but is never called",
        "Public method '{0}.{1}' looks like a message handler but its name is not one of [{2}], so it will never be called; rename it or mark it [NotHandler]",
        Category, DiagnosticSeverity.Warning, isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor MissingMessageParameter = new(
        "MSG003",
        "Handler method has no message parameter",
        "Handler method '{0}.{1}' has no message parameter",
        Category, DiagnosticSeverity.Warning, isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor MissingMessageIdentity = new(
        "MSG010",
        "Message identity is empty",
        "[MessageIdentity] on '{0}' has an empty name, so the message has no stable identity",
        Category, DiagnosticSeverity.Warning, isEnabledByDefault: true);

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } =
        [SuspiciousMethod, MissingMessageParameter, MissingMessageIdentity];

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();

        context.RegisterCompilationStartAction(start =>
        {
            var options = start.Options.AnalyzerConfigOptionsProvider.GlobalOptions;
            var enabled = Known.IsEnabled(options);
            var handler = start.Compilation.GetTypeByMetadataName(Known.HandlerAttribute);
            var notHandler = start.Compilation.GetTypeByMetadataName(Known.NotHandlerAttribute);
            var messageIdentity = start.Compilation.GetTypeByMetadataName(Known.MessageIdentityAttribute);
            var names = new HashSet<string>(Known.CoreMethodNames.Concat(Known.ExtraMethodNames(options)), StringComparer.Ordinal);
            var list = string.Join(", ", Known.CoreMethodNames.Concat(Known.ExtraMethodNames(options)).Distinct());

            start.RegisterSymbolAction(symbolContext =>
            {
                if (!enabled)
                    return;

                var type = (INamedTypeSymbol)symbolContext.Symbol;
                if (messageIdentity is not null && Attribute(type, messageIdentity) is { } identity &&
                    identity.ConstructorArguments.Length == 1 && string.IsNullOrWhiteSpace(identity.ConstructorArguments[0].Value as string))
                {
                    symbolContext.ReportDiagnostic(Diagnostic.Create(MissingMessageIdentity, Location(identity, type), type.Name));
                }

                if (handler is null || type.TypeKind != TypeKind.Class || type.IsGenericType || (type.IsAbstract && !type.IsStatic) ||
                    Attribute(type, handler) is null || (notHandler is not null && Attribute(type, notHandler) is not null))
                    return;

                foreach (var method in type.GetMembers().OfType<IMethodSymbol>())
                {
                    if (method.MethodKind != MethodKind.Ordinary || method.DeclaredAccessibility != Accessibility.Public ||
                        (notHandler is not null && Attribute(method, notHandler) is not null))
                        continue;

                    if (names.Contains(method.Name))
                    {
                        if (method.Parameters.Length == 0)
                            symbolContext.ReportDiagnostic(Diagnostic.Create(MissingMessageParameter, method.Locations.FirstOrDefault(), type.Name, method.Name));
                    }
                    else if (Known.SuspiciousPrefixes.Any(p => method.Name.StartsWith(p, StringComparison.Ordinal)) ||
                             (messageIdentity is not null && method.Parameters.FirstOrDefault()?.Type is INamedTypeSymbol first &&
                              Attribute(first, messageIdentity) is not null))
                    {
                        symbolContext.ReportDiagnostic(Diagnostic.Create(SuspiciousMethod, method.Locations.FirstOrDefault(), type.Name, method.Name, list));
                    }
                }
            }, SymbolKind.NamedType);
        });
    }

    private static AttributeData? Attribute(ISymbol symbol, INamedTypeSymbol attribute) =>
        symbol.GetAttributes().FirstOrDefault(a => SymbolEqualityComparer.Default.Equals(a.AttributeClass, attribute));

    private static Location? Location(AttributeData attribute, ISymbol fallback) =>
        attribute.ApplicationSyntaxReference?.GetSyntax().GetLocation() ?? fallback.Locations.FirstOrDefault();
}
