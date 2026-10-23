using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Hobbyo.Messenger.Generated;

/// <summary>
/// Typed call of a handler method: invokes it with the arguments in declaration order, awaits the result and boxes it
/// (<c>void</c>/<c>Task</c>/<c>ValueTask</c> → null).
/// </summary>
public delegate ValueTask<object?> GeneratedHandlerCall(object? instance, object?[] arguments);

/// <summary>
/// AOT-safe material produced by the Hobbyo.Messenger source generator (MSBuild <c>HobbyoMessengerSourceGenerator</c>, default true) for one
/// assembly: its candidate types and typed calls of the public methods named like handlers. The generator does not decide what a handler is —
/// runtime discovery stays the single source of truth; this only replaces <see cref="Assembly.GetTypes"/> and reflection/compiled calls.
/// Assemblies without a manifest (generator off, an older build) fall back to reflection.
/// </summary>
public static class GeneratedMessengerManifests
{
    /// <summary>Members kept on every manifest type when trimming (what discovery, activation and validation read).</summary>
    public const DynamicallyAccessedMemberTypes PreservedMembers = MessengerTrimming.ModelMembers;

    private static readonly ConcurrentDictionary<Assembly, GeneratedManifest> Manifests = new();
    private static readonly ConcurrentDictionary<Assembly, byte> Initialized = new();

    /// <summary>Called from the generated module initializer of an assembly. A second registration for the same assembly is merged into the first.</summary>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public static void Register(Assembly assembly, GeneratedManifest manifest)
    {
        ArgumentNullException.ThrowIfNull(assembly);
        ArgumentNullException.ThrowIfNull(manifest);

        var registered = Manifests.GetOrAdd(assembly, manifest);
        if (!ReferenceEquals(registered, manifest))
            registered.Merge(manifest);
    }

    /// <summary>True when the assembly was compiled with the source generator on (its manifest lists types).</summary>
    public static bool HasManifest(Assembly assembly) => TryGetTypes(assembly, out _);

    /// <summary>
    /// The assembly's non-generic classes (abstract and static included), structs, records and interfaces, nested ones too — what
    /// <see cref="Assembly.GetTypes"/> would return for discovery, but kept by the trimmer with <see cref="PreservedMembers"/>.
    /// </summary>
    /// <remarks>A manifest without types (only calls registered by hand) does not replace <see cref="Assembly.GetTypes"/>.</remarks>
    public static bool TryGetTypes(Assembly assembly, [NotNullWhen(true)] out IReadOnlyList<Type>? types)
    {
        types = Find(assembly)?.Types;
        if (types is { Count: > 0 }) return true;

        types = null;
        return false;
    }

    /// <summary>Manifest types when the assembly has a manifest, otherwise <see cref="Assembly.GetTypes"/> (types that fail to load are skipped).</summary>
    public static IReadOnlyList<Type> GetLoadableTypes(Assembly assembly) =>
        TryGetTypes(assembly, out var types) ? types : GetTypesByReflection(assembly);

    /// <summary>The generated call of a method (declaring type + name + parameter types), if the generator covered it.</summary>
    public static bool TryGetCall(MethodInfo method, [NotNullWhen(true)] out GeneratedHandlerCall? call)
    {
        ArgumentNullException.ThrowIfNull(method);
        call = null;
        return method.DeclaringType is { } declaringType &&
               Find(declaringType.Assembly) is { } manifest &&
               manifest.TryGetCall(declaringType, method.Name, method.GetParameters(), out call);
    }

    private static GeneratedManifest? Find(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);

        // The module initializer runs before the first method of the assembly executes — an assembly referenced only through
        // typeof(...).Assembly may not have run any code yet.
        if (Initialized.TryAdd(assembly, 0))
        {
            try
            {
                RuntimeHelpers.RunModuleConstructor(assembly.ManifestModule.ModuleHandle);
            }
            catch (Exception ex) when (ex is NotSupportedException or PlatformNotSupportedException or ArgumentException)
            {
                // dynamic/reflection-only modules; Native AOT runs module initializers at startup
            }
        }

        return Manifests.GetValueOrDefault(assembly);
    }

    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode",
        Justification = "Fallback for assemblies without a manifest. Trimmed/AOT apps get the manifest from the source generator (on by default); " +
                        "without it, types removed by the trimmer are simply not discovered.")]
    private static Type[] GetTypesByReflection(Assembly assembly)
    {
        try
        {
            return assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            return ex.Types.Where(t => t is not null).ToArray()!;
        }
    }
}

/// <summary>The manifest of one assembly (filled by generated code, see <see cref="GeneratedMessengerManifests"/>).</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class GeneratedManifest
{
    private readonly Lock _lock = new();
    private readonly List<Type> _types = [];
    private readonly HashSet<Type> _typeSet = [];
    private readonly Dictionary<(Type Type, string Name), List<(Type[] Parameters, GeneratedHandlerCall Call)>> _calls = [];

    internal IReadOnlyList<Type> Types
    {
        get
        {
            lock (_lock) return _types.ToArray();
        }
    }

    /// <summary>Lists a type of the assembly and keeps its <see cref="GeneratedMessengerManifests.PreservedMembers"/>.</summary>
    public GeneratedManifest AddType([DynamicallyAccessedMembers(GeneratedMessengerManifests.PreservedMembers)] Type type) => Add(type);

    /// <summary>
    /// Lists a type whose public methods/properties/fields cannot all be kept without trim warnings (e.g. an exception type —
    /// <c>Exception.TargetSite</c> is <c>[RequiresUnreferencedCode]</c>); keeps its public constructors and interfaces only.
    /// </summary>
    public GeneratedManifest AddTypeKeepingConstructors(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.Interfaces)] Type type) => Add(type);

    /// <summary>Lists a type whose public constructors cannot be kept without trim warnings; keeps nothing.</summary>
    public GeneratedManifest AddTypeKeepingNothing(Type type) => Add(type);

    /// <summary>
    /// Keeps <see cref="GeneratedMessengerManifests.PreservedMembers"/> of a type the model reflects over that is not one of the assembly's own
    /// types (a handler parameter type from another assembly) — the generator calls it only for that effect.
    /// </summary>
    public GeneratedManifest Preserve([DynamicallyAccessedMembers(GeneratedMessengerManifests.PreservedMembers)] Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return this;
    }

    /// <summary>Like <see cref="Preserve"/> for a type whose other public members cannot be kept without trim warnings.</summary>
    public GeneratedManifest PreserveConstructors(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.Interfaces)] Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return this;
    }

    private GeneratedManifest Add(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        lock (_lock)
        {
            if (_typeSet.Add(type)) _types.Add(type);
        }

        return this;
    }

    public GeneratedManifest AddCall(Type declaringType, string name, Type[] parameterTypes, GeneratedHandlerCall call)
    {
        ArgumentNullException.ThrowIfNull(declaringType);
        ArgumentNullException.ThrowIfNull(name);
        ArgumentNullException.ThrowIfNull(parameterTypes);
        ArgumentNullException.ThrowIfNull(call);

        lock (_lock)
        {
            if (!_calls.TryGetValue((declaringType, name), out var overloads))
                _calls[(declaringType, name)] = overloads = [];

            var index = overloads.FindIndex(o => o.Parameters.AsSpan().SequenceEqual(parameterTypes));
            if (index >= 0) overloads[index] = (parameterTypes, call);
            else overloads.Add((parameterTypes, call));
        }

        return this;
    }

    internal bool TryGetCall(Type declaringType, string name, ParameterInfo[] parameters, [NotNullWhen(true)] out GeneratedHandlerCall? call)
    {
        lock (_lock)
        {
            if (_calls.TryGetValue((declaringType, name), out var overloads))
            {
                foreach (var (types, candidate) in overloads)
                {
                    if (Matches(types, parameters))
                    {
                        call = candidate;
                        return true;
                    }
                }
            }
        }

        call = null;
        return false;
    }

    internal void Merge(GeneratedManifest other)
    {
        Type[] types;
        KeyValuePair<(Type Type, string Name), List<(Type[] Parameters, GeneratedHandlerCall Call)>>[] calls;
        lock (other._lock)
        {
            types = other._types.ToArray();
            calls = other._calls.Select(c => KeyValuePair.Create(c.Key, c.Value.ToList())).ToArray();
        }

        lock (_lock)
        {
            foreach (var type in types)
            {
                if (_typeSet.Add(type)) _types.Add(type);
            }
        }

        foreach (var ((type, name), overloads) in calls)
        {
            foreach (var (parameters, call) in overloads)
                AddCall(type, name, parameters, call);
        }
    }

    private static bool Matches(Type[] types, ParameterInfo[] parameters)
    {
        if (types.Length != parameters.Length) return false;
        for (var i = 0; i < types.Length; i++)
        {
            if (types[i] != parameters[i].ParameterType) return false;
        }

        return true;
    }
}

/// <summary>Helpers the generated calls use to await and box a handler's return value without reflection.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public static class GeneratedCalls
{
    private static readonly ValueTask<object?> Null = new((object?)null);

    public static ValueTask<object?> Completed => Null;

    public static ValueTask<object?> Value(object? value) => new(value);

    public static ValueTask<object?> Await(Task task)
    {
        if (task.IsCompletedSuccessfully) return Null;
        return AwaitSlow(task);

        static async ValueTask<object?> AwaitSlow(Task task)
        {
            await task;
            return null;
        }
    }

    public static ValueTask<object?> Await<T>(Task<T> task)
    {
        if (task.IsCompletedSuccessfully) return new ValueTask<object?>(task.Result);
        return AwaitSlow(task);

        static async ValueTask<object?> AwaitSlow(Task<T> task) => await task;
    }

    public static ValueTask<object?> Await(ValueTask task)
    {
        if (task.IsCompletedSuccessfully)
        {
            task.GetAwaiter().GetResult(); // completes the ValueTask (returns a pooled source)
            return Null;
        }

        return AwaitSlow(task);

        static async ValueTask<object?> AwaitSlow(ValueTask task)
        {
            await task;
            return null;
        }
    }

    public static ValueTask<object?> Await<T>(ValueTask<T> task)
    {
        if (task.IsCompletedSuccessfully) return new ValueTask<object?>(task.Result);
        return AwaitSlow(task);

        static async ValueTask<object?> AwaitSlow(ValueTask<T> task) => await task;
    }
}
