using System;
using System.Collections;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;

namespace Hobbyo.Messenger.SourceGenerator;

/// <summary>Generator settings from MSBuild (<c>HobbyoMessengerSourceGenerator</c>, <c>HobbyoMessengerHandlerMethodNames</c>).</summary>
internal sealed record Settings(bool Enabled, EquatableArray<string> MethodNames);

/// <summary>What the compilation offers: the runtime registry is referenced and the language supports file-local types + module initializers.</summary>
internal sealed record Target(bool CanGenerate, string AssemblyName);

/// <summary>One candidate type of the assembly (partial declarations produce equal models, de-duplicated by <see cref="MetadataName"/>).</summary>
/// <param name="MetadataName">Unique key, also the sort order of the output.</param>
/// <param name="TypeExpression">C# expression of the <see cref="Type"/>: <c>typeof(...)</c>, or <c>GetNestedType</c> for a non-accessible nested type.</param>
/// <param name="Methods">Public methods with a shape the generator can call (empty for non-accessible types).</param>
/// <param name="Preservation">Which members the trimmer may keep without warnings (see <see cref="Preservation"/>).</param>
internal sealed record TypeModel(string MetadataName, string TypeExpression, Preservation Preservation, EquatableArray<MethodModel> Methods);

/// <summary>
/// How a type is rooted for trimming. Keeping a member marked <c>[RequiresUnreferencedCode]</c>/<c>[RequiresDynamicCode]</c> or one with
/// <c>[DynamicallyAccessedMembers]</c> parameters through reflection is itself a trim warning (e.g. <c>Exception.TargetSite</c> of every
/// exception type), so such types keep less.
/// </summary>
internal enum Preservation
{
    /// <summary>All model members (<c>MessengerTrimming.ModelMembers</c>).</summary>
    Members,

    /// <summary>Public constructors and interfaces only — some public method/property/field is not safe to keep.</summary>
    Constructors,

    /// <summary>Listed, nothing kept — a public constructor is not safe to keep.</summary>
    None,
}

internal sealed record PreservedType(string Name, Preservation Preservation);

internal enum ReturnKind
{
    Void,
    Task,
    ValueTask,
    TaskOfT,
    ValueTaskOfT,
    Value,
}

/// <param name="TypeName">Fully qualified (<c>global::</c>) name of the declaring type.</param>
/// <param name="ParameterTypes">Fully qualified parameter types, usable both in <c>typeof</c> and in casts.</param>
/// <param name="PreservedTypes">Parameter/return types (and their type arguments) from other non-framework assemblies — rooted for trimming.</param>
internal sealed record MethodModel(
    string TypeName, string Name, bool IsStatic, EquatableArray<string> ParameterTypes, ReturnKind Return, EquatableArray<PreservedType> PreservedTypes);

/// <summary>Immutable array with value equality (keeps the incremental pipeline cacheable).</summary>
internal readonly struct EquatableArray<T>(ImmutableArray<T> items) : IEquatable<EquatableArray<T>>, IEnumerable<T>
    where T : IEquatable<T>
{
    public static readonly EquatableArray<T> Empty = new(ImmutableArray<T>.Empty);

    private readonly ImmutableArray<T> _items = items;

    public ImmutableArray<T> Items => _items.IsDefault ? ImmutableArray<T>.Empty : _items;

    public int Length => Items.Length;

    public bool Equals(EquatableArray<T> other) => Items.SequenceEqual(other.Items);

    public override bool Equals(object? obj) => obj is EquatableArray<T> other && Equals(other);

    public override int GetHashCode()
    {
        var hash = 17;
        foreach (var item in Items)
            hash = unchecked(hash * 31 + (item?.GetHashCode() ?? 0));
        return hash;
    }

    public IEnumerator<T> GetEnumerator() => ((IEnumerable<T>)Items).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}

internal static class EquatableArray
{
    public static EquatableArray<T> ToEquatableArray<T>(this IEnumerable<T> items) where T : IEquatable<T> => new(items.ToImmutableArray());
}
