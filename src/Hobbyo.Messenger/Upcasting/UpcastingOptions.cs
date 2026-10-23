using System.Diagnostics.CodeAnalysis;
using System.Reflection;

namespace Hobbyo.Messenger.Upcasting;

/// <summary>
/// Message upcasters (<see cref="IUpcaster{TFrom,TTo}"/>, <see cref="IJsonUpcaster"/>). Besides the types added here, upcasters are
/// discovered in the scanned assemblies (<see cref="DiscoverInScannedAssemblies"/>) and taken from DI (<see cref="IJsonUpcaster"/> registrations).
/// </summary>
public sealed class UpcastingOptions
{
    private readonly List<Type> _types = [];
    private readonly List<Assembly> _assemblies = [];

    /// <summary>Discover concrete upcaster classes in the assemblies scanned for handlers. Default: true.</summary>
    public bool DiscoverInScannedAssemblies { get; set; } = true;

    public IReadOnlyList<Type> Types => _types;

    public IReadOnlyList<Assembly> Assemblies => _assemblies;

    public UpcastingOptions Add<[DynamicallyAccessedMembers(MessengerTrimming.ModelMembers)] TUpcaster>() where TUpcaster : class => Add(typeof(TUpcaster));

    public UpcastingOptions Add([DynamicallyAccessedMembers(MessengerTrimming.ModelMembers)] Type upcasterType)
    {
        if (!MessageUpcasterRegistry.IsUpcasterType(upcasterType))
            throw new ArgumentException($"'{upcasterType.FullName}' implements neither IUpcaster<,> nor IJsonUpcaster.", nameof(upcasterType));
        if (!_types.Contains(upcasterType)) _types.Add(upcasterType);
        return this;
    }

    public UpcastingOptions AddFromAssembly(Assembly assembly)
    {
        if (!_assemblies.Contains(assembly)) _assemblies.Add(assembly);
        return this;
    }

    public UpcastingOptions AddFromAssemblyOf<T>() => AddFromAssembly(typeof(T).Assembly);
}
