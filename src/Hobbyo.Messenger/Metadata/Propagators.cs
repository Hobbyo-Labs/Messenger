using System.Diagnostics;
using Hobbyo.Messenger.Configuration;

namespace Hobbyo.Messenger.Metadata;

/// <summary>Copies headers of the causing envelope to the new one according to <see cref="MetadataOptions"/>.</summary>
public sealed class HeaderPropagator(MessengerOptions options) : IContextPropagator
{
    public void Inject(IServiceProvider scope, Envelope outgoing, IMessageContext? cause)
    {
        if (cause is null) return;

        foreach (var (name, value) in cause.Envelope.Headers)
        {
            if (options.Metadata.ShouldPropagate(name, outgoing.Mode))
                outgoing.Headers[name] = value;
        }
    }
}

/// <summary>W3C trace context (<c>traceparent</c>, <c>tracestate</c>) from <see cref="Activity.Current"/>.</summary>
public sealed class TraceContextPropagator(MessengerOptions options) : IContextPropagator
{
    public const string TraceParentHeader = "traceparent";
    public const string TraceStateHeader = "tracestate";

    public void Inject(IServiceProvider scope, Envelope outgoing, IMessageContext? cause)
    {
        if (!options.Metadata.TraceContext || Activity.Current is not { IdFormat: ActivityIdFormat.W3C } activity) return;

        outgoing.Headers[TraceParentHeader] = activity.Id!;
        if (activity.TraceStateString is { } state)
            outgoing.Headers[TraceStateHeader] = state;
        else
            outgoing.Headers.Remove(TraceStateHeader);
    }

    /// <summary>Parent trace context carried by a received envelope.</summary>
    public static bool TryExtract(Envelope envelope, out ActivityContext context)
    {
        context = default;
        return envelope.Headers.TryGetValue(TraceParentHeader, out var parent) &&
               ActivityContext.TryParse(parent, envelope.Headers.GetValueOrDefault(TraceStateHeader), isRemote: true, out context);
    }
}

/// <summary>Diagnostics of the messenger: an <see cref="ActivitySource"/> with an activity around every handler execution.</summary>
public static class MessengerDiagnostics
{
    public const string ActivitySourceName = "Hobbyo.Messenger";

    public static readonly ActivitySource ActivitySource = new(ActivitySourceName);

    internal static Activity? StartHandlerActivity(Envelope envelope, HandlerDescriptor handler, bool isRoot, bool continueTrace)
    {
        if (!ActivitySource.HasListeners()) return null;

        var kind = ActivityKind.Internal;
        ActivityContext parent = default;
        if (isRoot && envelope.Mode != DeliveryMode.Invoke)
        {
            // received from a transport — continue the sender's trace
            kind = ActivityKind.Consumer;
            if (!continueTrace || !TraceContextPropagator.TryExtract(envelope, out parent))
                Activity.Current = null; // no carried context → a new trace, not whatever the transport thread happens to have
        }

        var activity = ActivitySource.StartActivity($"{handler} process", kind, parent);
        if (activity is { IsAllDataRequested: true })
        {
            activity.SetTag("messaging.system", "hobbyo");
            activity.SetTag("messaging.operation.type", "process");
            activity.SetTag("messaging.message.id", envelope.Id.ToString());
            activity.SetTag("messaging.message.conversation_id", envelope.CorrelationId.ToString());
            activity.SetTag("hobbyo.message.type", envelope.MessageType);
            activity.SetTag("hobbyo.delivery_mode", envelope.Mode.ToString());
            activity.SetTag("hobbyo.handler", handler.Id);
            activity.SetTag("hobbyo.attempt", envelope.Attempts);
        }

        return activity;
    }
}
