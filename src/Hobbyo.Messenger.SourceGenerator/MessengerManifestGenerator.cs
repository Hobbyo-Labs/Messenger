using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Text;

namespace Hobbyo.Messenger.SourceGenerator;

/// <summary>
/// Emits the assembly's messenger manifest: its candidate types and a typed call for every public method named like a handler
/// (core + CQRS names + <c>HobbyoMessengerHandlerMethodNames</c>), registered by a module initializer with
/// <c>Hobbyo.Messenger.Generated.GeneratedMessengerManifests</c>. It does not decide what a handler is — runtime discovery does; this only
/// replaces <c>Assembly.GetTypes()</c> and the reflection/compiled calls. Methods it cannot call (generic, by-ref, ref struct, pointers,
/// non-accessible types, [Experimental]/[Requires*]) are left to the runtime's reflection fallback.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class MessengerManifestGenerator : IIncrementalGenerator
{
    public const string HintName = "HobbyoMessengerManifest.g.cs";

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var settings = context.AnalyzerConfigOptionsProvider.Select(static (provider, _) =>
        {
            var options = provider.GlobalOptions;
            var names = Known.CoreMethodNames.Concat(Known.CqrsMethodNames).Concat(Known.ExtraMethodNames(options))
                .Distinct().OrderBy(n => n, System.StringComparer.Ordinal);
            return new Settings(Known.IsEnabled(options), names.ToEquatableArray());
        });

        var target = context.CompilationProvider.Select(static (compilation, _) => new Target(
            compilation.GetTypeByMetadataName(Known.ManifestsType) is not null &&
            compilation.GetTypeByMetadataName(Known.ManifestType) is not null &&
            compilation is CSharpCompilation { LanguageVersion: >= LanguageVersion.CSharp11 },
            compilation.AssemblyName ?? ""));

        var types = context.SyntaxProvider.CreateSyntaxProvider(
                static (node, _) => node is ClassDeclarationSyntax or StructDeclarationSyntax or RecordDeclarationSyntax or InterfaceDeclarationSyntax,
                static (syntax, cancellationToken) => Model(syntax, cancellationToken))
            .Where(static m => m is not null)
            .Select(static (m, _) => m!)
            .Collect();

        context.RegisterSourceOutput(types.Combine(settings).Combine(target), static (output, input) =>
        {
            var ((models, settings), target) = input;
            if (!settings.Enabled || !target.CanGenerate)
                return;

            output.AddSource(HintName, SourceText.From(Emit(models, settings), Encoding.UTF8));
        });
    }

    private static TypeModel? Model(GeneratorSyntaxContext syntax, CancellationToken cancellationToken)
    {
        if (syntax.SemanticModel.GetDeclaredSymbol(syntax.Node, cancellationToken) is not INamedTypeSymbol type)
            return null;

        var compilation = syntax.SemanticModel.Compilation;
        if (!IsListable(type))
            return null;

        var expression = TypeExpression(type, compilation);
        if (expression is null)
            return null;

        // only classes and structs have callable handler methods; a non-accessible type's methods are not callable from generated code
        var methods = ImmutableArray<MethodModel>.Empty;
        if (type.TypeKind is TypeKind.Class or TypeKind.Struct && IsAccessible(type, compilation) && !IsExcluded(type, Requirements))
        {
            var typeName = TypeNames.Format(type)!;
            methods = type.GetMembers().OfType<IMethodSymbol>()
                .Select(m => CreateMethod(m, typeName, compilation))
                .Where(m => m is not null)
                .Select(m => m!)
                .ToImmutableArray();
        }

        return new TypeModel(type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat), expression, PreservationOf(type),
            new EquatableArray<MethodModel>(methods));
    }

    /// <summary>What <c>Assembly.GetTypes()</c> would return for discovery: non-generic types, not nested in a generic type, not file-local.</summary>
    private static bool IsListable(INamedTypeSymbol type)
    {
        for (var current = type; current is not null; current = current.ContainingType)
        {
            if (current.IsGenericType || current.IsFileLocal || current.IsImplicitlyDeclared)
                return false;
        }

        return true;
    }

    /// <summary><c>typeof(T)</c>, or the nearest accessible container + <c>GetNestedType</c> for private/protected nested types.</summary>
    private static string? TypeExpression(INamedTypeSymbol type, Compilation compilation)
    {
        if (IsExcluded(type, ["ExperimentalAttribute"]))
            return null;

        if (IsAccessible(type, compilation))
            return $"typeof({TypeNames.Format(type)})";

        if (type.ContainingType is null)
            return null;

        var container = TypeExpression(type.ContainingType, compilation);
        return container is null
            ? null
            : $"{container}.GetNestedType(\"{type.MetadataName}\", global::System.Reflection.BindingFlags.Public | global::System.Reflection.BindingFlags.NonPublic)!";
    }

    private static MethodModel? CreateMethod(IMethodSymbol method, string typeName, Compilation compilation)
    {
        if (method.MethodKind != MethodKind.Ordinary || method.DeclaredAccessibility != Accessibility.Public || method.IsGenericMethod ||
            method.ReturnsByRef || method.ReturnsByRefReadonly || IsExcluded(method, Requirements))
            return null;

        var parameterTypes = new List<string>(method.Parameters.Length);
        foreach (var parameter in method.Parameters)
        {
            if (parameter.RefKind != RefKind.None || parameter.Type.IsRefLikeType || !IsAccessible(parameter.Type, compilation) ||
                TypeNames.Format(parameter.Type) is not { } name)
                return null;

            parameterTypes.Add(name);
        }

        var returnKind = ReturnKindOf(method, compilation);
        if (returnKind is null)
            return null;

        var preserved = new Dictionary<string, Preservation>(System.StringComparer.Ordinal);
        foreach (var parameter in method.Parameters)
            CollectPreserved(parameter.Type, compilation, preserved);
        if (!method.ReturnsVoid)
            CollectPreserved(method.ReturnType, compilation, preserved);

        return new MethodModel(typeName, method.Name, method.IsStatic, parameterTypes.ToEquatableArray(), returnKind.Value,
            preserved.OrderBy(p => p.Key, System.StringComparer.Ordinal).Select(p => new PreservedType(p.Key, p.Value)).ToEquatableArray());
    }

    /// <summary>
    /// Types the runtime reflects over (message, <c>[FromMetadata]</c> and result types) that the manifest does not list — they come from
    /// another assembly or are constructed generics. Framework assemblies and the messenger's own are skipped (annotated there).
    /// </summary>
    private static void CollectPreserved(ITypeSymbol type, Compilation compilation, IDictionary<string, Preservation> preserved)
    {
        switch (type)
        {
            case IArrayTypeSymbol array:
                CollectPreserved(array.ElementType, compilation, preserved);
                return;

            case INamedTypeSymbol named:
                foreach (var argument in named.TypeArguments)
                    CollectPreserved(argument, compilation, preserved);

                var listed = SymbolEqualityComparer.Default.Equals(named.ContainingAssembly, compilation.Assembly) && IsListable(named);
                if (!listed && !named.IsTupleType && named.ContainingAssembly is { } assembly && !IsFrameworkAssembly(assembly.Name) &&
                    IsAccessible(named, compilation) && !IsExcluded(named, ["ExperimentalAttribute"]) && TypeNames.Format(named) is { } name &&
                    PreservationOf(named) is var preservation and not Preservation.None)
                    preserved[name] = preservation;
                return;
        }
    }

    private static bool IsFrameworkAssembly(string name) =>
        name.StartsWith("System", System.StringComparison.Ordinal) || name.StartsWith("Microsoft.", System.StringComparison.Ordinal) ||
        name is "mscorlib" or "netstandard" or "Hobbyo.Messenger" or "Hobbyo.Messenger.Abstractions" or "Hobbyo.Messenger.Cqrs"
            or "Hobbyo.Messenger.Cqrs.Abstractions";

    private static ReturnKind? ReturnKindOf(IMethodSymbol method, Compilation compilation)
    {
        if (method.ReturnsVoid)
            return ReturnKind.Void;

        var type = method.ReturnType;
        if (type.IsRefLikeType || !IsAccessible(type, compilation) || TypeNames.Format(type) is null)
            return null;

        // only the exact task types are awaited (as at runtime) — a derived Task is returned as a value
        var definition = type.OriginalDefinition;
        if (Is(definition, "System.Threading.Tasks.Task")) return ReturnKind.Task;
        if (Is(definition, "System.Threading.Tasks.ValueTask")) return ReturnKind.ValueTask;
        if (Is(definition, "System.Threading.Tasks.Task`1")) return ReturnKind.TaskOfT;
        if (Is(definition, "System.Threading.Tasks.ValueTask`1")) return ReturnKind.ValueTaskOfT;
        return ReturnKind.Value;

        bool Is(ITypeSymbol symbol, string metadataName) =>
            SymbolEqualityComparer.Default.Equals(symbol, compilation.GetTypeByMetadataName(metadataName));
    }

    private static bool IsAccessible(ITypeSymbol type, Compilation compilation) => compilation.IsSymbolAccessibleWithin(type, compilation.Assembly);

    private static readonly string[] Requirements =
        ["ExperimentalAttribute", "RequiresUnreferencedCodeAttribute", "RequiresDynamicCodeAttribute", "RequiresAssemblyFilesAttribute"];

    /// <summary>
    /// Symbols the generated code must not reference: calling them would raise a diagnostic in the consumer (<c>[Experimental]</c> is an
    /// error by default, <c>[Requires*]</c> trim/AOT warnings). Checked on the symbol and its containing types.
    /// </summary>
    private static bool IsExcluded(ISymbol symbol, string[] attributes)
    {
        for (var current = symbol; current is not null and not INamespaceSymbol; current = current.ContainingSymbol)
        {
            if (HasCodeAnalysisAttribute(current, attributes))
                return true;
        }

        return false;
    }

    private static bool HasCodeAnalysisAttribute(ISymbol symbol, string[] attributes) =>
        symbol.GetAttributes().Any(a => a.AttributeClass is { ContainingNamespace: { } ns } attributeClass &&
                                        attributes.Contains(attributeClass.Name) && ns.ToDisplayString() == "System.Diagnostics.CodeAnalysis");

    private static readonly string[] TrimSensitive =
        ["RequiresUnreferencedCodeAttribute", "RequiresDynamicCodeAttribute", "RequiresAssemblyFilesAttribute", "DynamicallyAccessedMembersAttribute"];

    /// <summary>
    /// What <c>ModelMembers</c> would keep — public constructors of the type, public methods/properties/fields of the type and its bases — must
    /// not include a member the trimmer warns about when kept through reflection (<c>[Requires*]</c>, <c>[DynamicallyAccessedMembers]</c> on
    /// the member, a parameter or the return value).
    /// </summary>
    private static Preservation PreservationOf(INamedTypeSymbol type)
    {
        if (type.GetMembers().OfType<IMethodSymbol>().Any(m => m.MethodKind == MethodKind.Constructor && m.DeclaredAccessibility == Accessibility.Public && IsTrimSensitive(m)))
            return Preservation.None;

        for (var current = type; current is not null; current = current.BaseType)
        {
            foreach (var member in current.GetMembers())
            {
                if (member.DeclaredAccessibility != Accessibility.Public) continue;

                var sensitive = member switch
                {
                    IMethodSymbol { MethodKind: MethodKind.Ordinary } method => IsTrimSensitive(method),
                    IPropertySymbol property => HasCodeAnalysisAttribute(property, TrimSensitive) ||
                                                (property.GetMethod is { } get && IsTrimSensitive(get)) ||
                                                (property.SetMethod is { } set && IsTrimSensitive(set)),
                    IFieldSymbol field => HasCodeAnalysisAttribute(field, TrimSensitive),
                    _ => false,
                };

                if (sensitive)
                    return Preservation.Constructors;
            }
        }

        return Preservation.Members;
    }

    private static bool IsTrimSensitive(IMethodSymbol method) =>
        HasCodeAnalysisAttribute(method, TrimSensitive) || HasCodeAnalysisAttribute(method.ContainingType, Requirements) ||
        method.GetReturnTypeAttributes().Any(a => a.AttributeClass?.Name == "DynamicallyAccessedMembersAttribute") ||
        method.Parameters.Any(p => HasCodeAnalysisAttribute(p, TrimSensitive));

    internal static string Emit(ImmutableArray<TypeModel> models, Settings settings)
    {
        var names = new HashSet<string>(settings.MethodNames, System.StringComparer.Ordinal);
        var types = models
            .GroupBy(m => m.MetadataName, System.StringComparer.Ordinal)
            .Select(g => g.First())
            .OrderBy(m => m.MetadataName, System.StringComparer.Ordinal)
            .ToList();

        var source = new StringBuilder();
        source.AppendLine("// <auto-generated/>");
        source.AppendLine("// Hobbyo.Messenger source generator (MSBuild: HobbyoMessengerSourceGenerator=false turns it off).");
        source.AppendLine("#nullable enable");
        source.AppendLine("#pragma warning disable CS0612, CS0618, CS0672, CA2255");
        source.AppendLine();
        source.AppendLine("file static class HobbyoMessengerManifest");
        source.AppendLine("{");
        source.AppendLine("    [global::System.Runtime.CompilerServices.ModuleInitializer]");
        source.AppendLine("    internal static void Register()");
        source.AppendLine("    {");
        source.AppendLine("        var manifest = new global::Hobbyo.Messenger.Generated.GeneratedManifest();");

        foreach (var type in types)
        {
            source.Append(type.Preservation switch
            {
                Preservation.Members => "        manifest.AddType(",
                Preservation.Constructors => "        manifest.AddTypeKeepingConstructors(",
                _ => "        manifest.AddTypeKeepingNothing(",
            }).Append(type.TypeExpression).AppendLine(");");
        }

        var methods = types.SelectMany(t => t.Methods).Where(m => names.Contains(m.Name)).ToList();
        foreach (var preserved in methods.SelectMany(m => m.PreservedTypes).Distinct().OrderBy(t => t.Name, System.StringComparer.Ordinal))
        {
            source.Append(preserved.Preservation == Preservation.Members ? "        manifest.Preserve(typeof(" : "        manifest.PreserveConstructors(typeof(")
                .Append(preserved.Name).AppendLine("));");
        }

        foreach (var method in methods)
        {
            source.Append("        manifest.AddCall(typeof(").Append(method.TypeName).Append("), \"").Append(method.Name).Append("\", ");
            source.Append(method.ParameterTypes.Length == 0
                ? "global::System.Type.EmptyTypes"
                : "new global::System.Type[] { " + string.Join(", ", method.ParameterTypes.Select(p => $"typeof({p})")) + " }");
            source.Append(", static (instance, arguments) => ").Append(Call(method)).AppendLine(");");
        }

        source.AppendLine("        global::Hobbyo.Messenger.Generated.GeneratedMessengerManifests.Register(typeof(HobbyoMessengerManifest).Assembly, manifest);");
        source.AppendLine("    }");
        source.AppendLine("}");
        return source.ToString();
    }

    private static string Call(MethodModel method)
    {
        var target = method.IsStatic ? method.TypeName : $"(({method.TypeName})instance!)";
        var arguments = string.Join(", ", method.ParameterTypes.Select((p, i) => $"({p})arguments[{i}]!"));
        var call = $"{target}.{TypeNames.Escape(method.Name)}({arguments})";

        return method.Return switch
        {
            ReturnKind.Void => $"{{ {call}; return global::Hobbyo.Messenger.Generated.GeneratedCalls.Completed; }}",
            ReturnKind.Value => $"global::Hobbyo.Messenger.Generated.GeneratedCalls.Value((object?){call})",
            _ => $"global::Hobbyo.Messenger.Generated.GeneratedCalls.Await({call})",
        };
    }
}
