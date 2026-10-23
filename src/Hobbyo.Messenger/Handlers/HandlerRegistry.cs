using System.Collections.Concurrent;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Identities;
using Hobbyo.Messenger.Invocation;
using Hobbyo.Messenger.Pipeline;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Hobbyo.Messenger.Handlers;

/// <summary>Handler + its built pipeline (middleware + invoker).</summary>
public sealed record HandlerEntry(HandlerDescriptor Descriptor, MessageHandlerDelegate Pipeline);

public interface IHandlerRegistry
{
    IReadOnlyList<HandlerEntry> Handlers { get; }

    /// <summary>Handlers for the given runtime message type (including handlers of base types and interfaces). Without inline-only handlers.</summary>
    IReadOnlyList<HandlerEntry> GetHandlers(Type messageType);

    /// <summary>Inline-only handlers (<see cref="HandlerDescriptor.IsInlineOnly"/>) for the given runtime message type.</summary>
    IReadOnlyList<HandlerEntry> GetInlineHandlers(Type messageType);

    /// <summary>The handler with the identity, or with an earlier identity of it (<see cref="HandlerDescriptor.PreviousIds"/>).</summary>
    HandlerEntry? FindById(string handlerId);

    /// <summary>Builds and validates the model; throws <see cref="MessengerConfigurationException"/> on errors.</summary>
    void EnsureBuilt();
}

public sealed class HandlerRegistry : IHandlerRegistry
{
    private readonly Lazy<Model> _model;
    private readonly ConcurrentDictionary<Type, IReadOnlyList<HandlerEntry>> _byMessageType = new();
    private readonly ConcurrentDictionary<Type, IReadOnlyList<HandlerEntry>> _inlineByMessageType = new();

    public HandlerRegistry(
        MessengerOptions options,
        IEnumerable<IHandlerSource> sources,
        IEnumerable<IHandlerModelConvention> conventions,
        IEnumerable<IHandlerModelValidator> validators,
        IHandlerInvokerFactory invokerFactory,
        IMiddlewarePipelineFactory pipelineFactory,
        IServiceProviderIsService isService,
        MessengerIdentities identities,
        IMessageTypeRegistry types,
        ILogger<HandlerRegistry> logger)
    {
        _model = new Lazy<Model>(() => Build(options, sources, conventions, validators, invokerFactory, pipelineFactory, isService, identities, types, logger));
    }

    public IReadOnlyList<HandlerEntry> Handlers => _model.Value.Entries;

    public IReadOnlyList<HandlerEntry> GetHandlers(Type messageType) => _byMessageType.GetOrAdd(messageType, type =>
        _model.Value.Entries.Where(e => !e.Descriptor.IsInlineOnly && e.Descriptor.MessageType.IsAssignableFrom(type)).ToArray());

    public IReadOnlyList<HandlerEntry> GetInlineHandlers(Type messageType) => _inlineByMessageType.GetOrAdd(messageType, type =>
        _model.Value.Entries.Where(e => e.Descriptor.IsInlineOnly && e.Descriptor.MessageType.IsAssignableFrom(type)).ToArray());

    public HandlerEntry? FindById(string handlerId) => _model.Value.ById.GetValueOrDefault(handlerId);

    public void EnsureBuilt() => _ = _model.Value;

    private static Model Build(
        MessengerOptions options,
        IEnumerable<IHandlerSource> sources,
        IEnumerable<IHandlerModelConvention> conventions,
        IEnumerable<IHandlerModelValidator> validators,
        IHandlerInvokerFactory invokerFactory,
        IMiddlewarePipelineFactory pipelineFactory,
        IServiceProviderIsService isService,
        MessengerIdentities identities,
        IMessageTypeRegistry messageTypes,
        ILogger logger)
    {
        var diagnostics = new DiagnosticBag();
        var types = options.Discovery.ScannedAssemblies.SelectMany(TypeScanning.GetLoadableTypes).Distinct().ToArray();
        TypeScanning.ReportMissingManifests(options.Discovery.ScannedAssemblies, diagnostics, System.Runtime.CompilerServices.RuntimeFeature.IsDynamicCodeSupported);
        var discovery = new HandlerDiscoveryContext(options, types, diagnostics);

        var descriptors = new List<HandlerDescriptor>();
        foreach (var descriptor in sources.SelectMany(s => s.Discover(discovery)))
        {
            if (descriptors.Any(d => d.ClrName == descriptor.ClrName))
            {
                diagnostics.Error(DiagnosticCodes.DuplicateHandler, $"Handler {descriptor} was discovered more than once (source '{descriptor.Source}').");
                continue;
            }

            descriptors.Add(descriptor);
        }

        HandlerIdentities.Assign(descriptors, identities, messageTypes, diagnostics);
        foreach (var conflict in messageTypes.Conflicts)
            diagnostics.Error(DiagnosticCodes.DuplicateMessageIdentity, conflict.StartsWith(DiagnosticCodes.DuplicateMessageIdentity + ": ", StringComparison.Ordinal)
                ? conflict[(DiagnosticCodes.DuplicateMessageIdentity.Length + 2)..]
                : conflict);

        foreach (var convention in conventions)
            convention.Apply(descriptors, diagnostics);

        foreach (var validator in validators)
            validator.Validate(descriptors, diagnostics);

        var binding = new BindingContext(isService, diagnostics);
        var entries = new List<HandlerEntry>();
        foreach (var descriptor in descriptors)
        {
            var invoker = invokerFactory.Create(descriptor, binding);
            if (invoker is null) continue;

            entries.Add(new HandlerEntry(descriptor, pipelineFactory.Build(descriptor, invoker, diagnostics)));
        }

        foreach (var warning in diagnostics.Warnings)
            logger.LogWarning("Messenger: {Warning}", warning);

        if (diagnostics.Errors.Count > 0)
            throw new MessengerConfigurationException(diagnostics.Errors);

        logger.LogDebug("Messenger: {Count} handlers registered", entries.Count);
        var byId = entries.ToDictionary(e => e.Descriptor.Id, StringComparer.Ordinal);
        foreach (var entry in entries)
        {
            foreach (var previous in entry.Descriptor.PreviousIds)
                byId.TryAdd(previous, entry);
        }

        return new Model(entries, byId);
    }

    private sealed record Model(IReadOnlyList<HandlerEntry> Entries, IReadOnlyDictionary<string, HandlerEntry> ById);
}
