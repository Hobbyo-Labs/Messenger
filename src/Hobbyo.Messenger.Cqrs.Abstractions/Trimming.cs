using System.Diagnostics.CodeAnalysis;

namespace Hobbyo.Messenger.Cqrs;

/// <summary>
/// Members the CQRS runtime reads by reflection that the source generator manifest (<c>MessengerTrimming.ModelMembers</c> on the types of
/// an assembly) does not keep:
/// <list type="bullet">
/// <item><see cref="Saga"/> — on the type: non-public constructors of saga states (JSON store). The trimmer applies a type's annotation to
/// every type deriving from it once a <see cref="Saga"/>-typed <c>GetType()</c> flows into an annotated location (the saga serializer does).</item>
/// <item><see cref="Id"/> — on <c>TId</c> of <see cref="Entity{TId}"/>: conversions of id types, including generic ones (<c>Id&lt;Order&gt;</c>)
/// and ids from other assemblies, which no manifest lists.</item>
/// </list>
/// </summary>
internal static class CqrsMembers
{
    public const DynamicallyAccessedMemberTypes Saga =
        DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.NonPublicConstructors |
        DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.PublicProperties;

    /// <summary>Conversions (operators, <c>From</c>/<c>Create</c>/<c>Of</c>/<c>Parse</c>, constructor) and the inner <c>Value</c>.</summary>
    public const DynamicallyAccessedMemberTypes Id =
        DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.PublicProperties;
}
