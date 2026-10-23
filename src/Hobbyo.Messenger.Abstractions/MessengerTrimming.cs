using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;

namespace Hobbyo.Messenger;

/// <summary>
/// Trimming contract of the handler model. Types the messenger reflects over (handler classes, message types, handler parameter types,
/// upcasters) enter the model either through a generated manifest — which roots every candidate type with <see cref="ModelMembers"/> — or
/// through a registration API whose <see cref="Type"/> / generic parameter carries the same <see cref="DynamicallyAccessedMembersAttribute"/>.
/// Inside the messenger the types travel in plain collections and descriptors; <see cref="Preserved"/> restores the annotation where they are
/// reflected over, so the justification for that lives in one place.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class MessengerTrimming
{
    /// <summary>The members kept for every type of the handler model.</summary>
    public const DynamicallyAccessedMemberTypes ModelMembers =
        DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods |
        DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicFields |
        DynamicallyAccessedMemberTypes.Interfaces;

    /// <summary>
    /// Marks a type taken from the handler model (a <see cref="HandlerDescriptor"/>, a discovered or registered type, a handler parameter)
    /// as having its <see cref="ModelMembers"/> preserved.
    /// </summary>
    [UnconditionalSuppressMessage("Trimming", "IL2068",
        Justification = "Model types are rooted with ModelMembers: the generated manifest registers every candidate type and every parameter " +
                        "and return type of a candidate handler method through a [DynamicallyAccessedMembers(ModelMembers)] parameter, and the " +
                        "public APIs that add types (upcasters, ...) carry the same annotation. (A type whose members would raise trim warnings " +
                        "themselves is rooted with the subset that does not; the messenger then sees only those members.) " +
                        "Without the generator a trimmed app has no manifest: " +
                        "discovery sees only what the trimmer kept, and without dynamic code every such handler is reported at startup (MSG014).")]
    [return: DynamicallyAccessedMembers(ModelMembers)]
    public static Type Preserved(Type type) => type;
}
