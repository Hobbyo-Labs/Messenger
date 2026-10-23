using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Configuration;

/// <summary>
/// Envelope metadata (headers): which headers flow from a message to the messages its processing causes,
/// trace context and custom <see cref="IContextPropagator"/>s.
/// </summary>
public sealed class MetadataOptions
{
    private readonly HashSet<string> _propagatedHeaders = new(StringComparer.Ordinal);
    private readonly List<Type> _propagators = [];
    private readonly List<ServiceDescriptor> _propagatorDescriptors = [];

    /// <summary>Headers copied from the causing envelope to every child envelope (send, publish, schedule).
    /// Nested <c>InvokeAsync</c> always inherits all headers — it is the same logical request.</summary>
    public IReadOnlyCollection<string> PropagatedHeaders => _propagatedHeaders;

    public bool PropagatesAllHeaders { get; private set; }

    /// <summary>W3C trace context: writes <c>traceparent</c>/<c>tracestate</c> from <c>Activity.Current</c> and continues
    /// the trace when a received envelope is processed. Default true.</summary>
    public bool TraceContext { get; set; } = true;

    public IReadOnlyList<Type> Propagators => _propagators;

    /// <summary>The <see cref="Propagators"/> as singleton registrations (built from the generic type — trimming-safe).</summary>
    internal IReadOnlyList<ServiceDescriptor> PropagatorDescriptors => _propagatorDescriptors;

    public MetadataOptions PropagateHeaders(params string[] names)
    {
        foreach (var name in names) _propagatedHeaders.Add(name);
        return this;
    }

    public MetadataOptions PropagateAllHeaders()
    {
        PropagatesAllHeaders = true;
        return this;
    }

    /// <summary>
    /// Adds a custom propagator (registered as a singleton; it gets the scope's services in its methods).
    /// Must be called inside <c>AddMessenger(o => ...)</c>; later, use <c>builder.Add&lt;IContextPropagator, T&gt;()</c>.
    /// </summary>
    public MetadataOptions AddPropagator<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TPropagator>()
        where TPropagator : class, IContextPropagator
    {
        if (_propagators.Contains(typeof(TPropagator))) return this;

        _propagators.Add(typeof(TPropagator));
        _propagatorDescriptors.Add(ServiceDescriptor.Singleton<IContextPropagator, TPropagator>());
        return this;
    }

    internal bool ShouldPropagate(string header, DeliveryMode mode) =>
        mode == DeliveryMode.Invoke || PropagatesAllHeaders || _propagatedHeaders.Contains(header);
}
