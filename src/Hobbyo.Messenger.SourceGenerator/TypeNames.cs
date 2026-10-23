using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Hobbyo.Messenger.SourceGenerator;

/// <summary>
/// Fully qualified C# names usable in both <c>typeof(...)</c> and casts: no nullable reference annotations, tuples as <c>ValueTuple&lt;...&gt;</c>,
/// <c>dynamic</c> as <c>object</c> (same runtime type, and a cast never turns the call into a dynamic one).
/// </summary>
internal static class TypeNames
{
    /// <returns>Null for types generated code cannot name (pointers, function pointers, type parameters, error types).</returns>
    public static string? Format(ITypeSymbol type)
    {
        switch (type)
        {
            case IDynamicTypeSymbol:
                return "global::System.Object";

            case IArrayTypeSymbol array:
            {
                // int[][,] = array of int[,]: the element type first, then the ranks from the outermost array inwards
                var ranks = "";
                ITypeSymbol element = array;
                while (element is IArrayTypeSymbol current)
                {
                    ranks += "[" + new string(',', current.Rank - 1) + "]";
                    element = current.ElementType;
                }

                return Format(element) is { } name ? name + ranks : null;
            }

            case INamedTypeSymbol { IsTupleType: true, TupleUnderlyingType: { } underlying } when !SymbolEqualityComparer.Default.Equals(underlying, type):
                return Format(underlying);

            case INamedTypeSymbol { TypeKind: not TypeKind.Error } named:
            {
                string prefix;
                if (named.ContainingType is { } container)
                {
                    if (Format(container) is not { } containerName) return null;
                    prefix = containerName + ".";
                }
                else
                {
                    prefix = named.ContainingNamespace is { IsGlobalNamespace: false } ns
                        ? ns.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat) + "."
                        : "global::";
                }

                var name = prefix + Escape(named.Name);
                if (named.TypeArguments.Length == 0)
                    return name;

                var arguments = named.TypeArguments.Select(Format).ToArray();
                return arguments.Any(a => a is null) ? null : name + "<" + string.Join(", ", arguments) + ">";
            }

            default:
                return null;
        }
    }

    public static string Escape(string identifier) => SyntaxFacts.GetKeywordKind(identifier) != SyntaxKind.None ? "@" + identifier : identifier;
}
