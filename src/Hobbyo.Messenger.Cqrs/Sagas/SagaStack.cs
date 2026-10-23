using System.Text.Json;
using System.Text.Json.Serialization;
using Hobbyo.Messenger.Cqrs.Entities;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Sagas;

/// <summary>One entry of the causal saga stack: the saga type (its identity, see <see cref="SagaIdentities"/>) and its id (normalized string form).</summary>
public readonly record struct SagaStackEntry(string SagaType, string SagaId)
{

    public override string ToString() => $"{SagaType}:{SagaId}";

    public static SagaStackEntry Parse(string text)
    {
        var separator = text.IndexOf(':');
        if (separator <= 0) throw new FormatException($"Invalid saga stack entry '{text}'.");
        return new SagaStackEntry(text[..separator], text[(separator + 1)..]);
    }
}

/// <summary>
/// The causal saga stack carried in the <see cref="HeaderName"/> header: which sagas (outermost first) the message was caused by.
/// It links a nested child saga back to its parent even when neither knows the other's id — e.g. the child is started by
/// a command from the parent and later publishes a generic message without ids.
/// </summary>
public static class SagaStack
{
    public const string HeaderName = "saga-stack";

    public static IReadOnlyList<SagaStackEntry> Read(Envelope envelope) =>
        envelope.Headers.TryGetValue(HeaderName, out var text) && !string.IsNullOrEmpty(text)
            ? JsonSerializer.Deserialize(text, SagaStackJson.Default.StringArray)!.Select(SagaStackEntry.Parse).ToArray()
            : [];

    public static void Write(Envelope envelope, IReadOnlyList<SagaStackEntry> stack)
    {
        if (stack.Count == 0) envelope.Headers.Remove(HeaderName);
        else envelope.Headers[HeaderName] = JsonSerializer.Serialize(stack.Select(e => e.ToString()).ToArray(), SagaStackJson.Default.StringArray);
    }

    /// <summary>The innermost entry of the given saga type (under its current or an earlier identity), if any.</summary>
    public static SagaStackEntry? Nearest(Envelope envelope, Type sagaType, SagaIdentities identities)
    {
        var stack = Read(envelope);
        for (var i = stack.Count - 1; i >= 0; i--)
        {
            if (identities.Matches(sagaType, stack[i].SagaType)) return stack[i];
        }

        return null;
    }
}

/// <summary>The header value is a JSON array of strings — source-generated, so it needs no reflection (Native AOT).</summary>
[JsonSerializable(typeof(string[]))]
internal sealed partial class SagaStackJson : JsonSerializerContext;

/// <summary>
/// Maintains the <see cref="SagaStack"/> header (when <see cref="CqrsOptions.SagaStackCorrelation"/> is on): every new envelope
/// inherits the stack of its cause; an envelope caused while a saga handler runs gets that saga pushed on top.
/// <para>
/// The messages a saga recorded (<c>Send</c>, <c>Publish</c>, <c>Schedule</c>)
/// are staged by <see cref="SagaMiddleware"/> only after the handler returned, with the saga as the cause — so their stack is final when
/// they are staged: a saga created by <c>Start</c> is pushed (it exists by then) and a saga that called <see cref="Saga.MarkCompleted"/>
/// is popped (its last step continues with the enclosing saga). This works with any outbox, including one that serializes the headers
/// at stage time (the EF Core durable outbox).
/// </para>
/// <para>
/// Envelopes sent directly through <see cref="IMessageContext"/>/<see cref="IMessageBus"/> while the saga handler runs are staged before
/// that is known; they are remembered and fixed up afterwards (<see cref="SagaStackFixups"/>), which only reaches an outbox that keeps
/// the envelope until the flush (the in-memory outbox). Prefer the recorded API in saga handlers.
/// </para>
/// </summary>
public sealed class SagaStackPropagator(CqrsOptions options, SagaIdentities identities) : IContextPropagator
{
    /// <summary><c>List&lt;Envelope&gt;</c> in the saga handler's <see cref="IMessageContext.Items"/>; <c>null</c> while the recorded messages are staged.</summary>
    internal const string OutgoingKey = "cqrs.saga.outgoing";

    /// <summary>Set in the saga handler's <see cref="IMessageContext.Items"/> while <see cref="SagaMiddleware"/> stages the recorded messages.</summary>
    internal const string StagingKey = "cqrs.saga.staging";

    public void Inject(IServiceProvider scope, Envelope outgoing, IMessageContext? cause)
    {
        if (!options.SagaStackCorrelation || cause is null) return;

        var stack = SagaStack.Read(cause.Envelope).ToList();
        if (cause.Handler.Kind is CqrsHandlerKinds.Saga or CqrsHandlerKinds.SagaStart
            && cause.Items.TryGetValue(SagaTargetBinder.LoadedSagaKey, out var saga) && saga is not null)
        {
            var entry = new SagaStackEntry(identities.Of(saga.GetType()), SagaIds.Format(saga));
            var onTop = stack.Count > 0 && stack[^1] == entry;
            if (saga is Saga { IsCompleted: true } && cause.Items.ContainsKey(StagingKey))
            {
                if (onTop) stack.RemoveAt(stack.Count - 1);
            }
            else if (!onTop)
            {
                stack.Add(entry);
            }
        }

        SagaStack.Write(outgoing, stack);

        for (var context = cause; context is not null; context = context.Parent)
        {
            if (!context.Items.TryGetValue(OutgoingKey, out var list)) continue;
            if (list is List<Envelope> envelopes) envelopes.Add(outgoing);
            break;
        }
    }

    public void Extract(Envelope incoming, IServiceProvider scope) { }
}

internal static class SagaStackFixups
{
    /// <summary>Starts remembering the envelopes staged directly while the saga handler runs.</summary>
    public static List<Envelope> Track(IMessageContext context)
    {
        var envelopes = new List<Envelope>();
        context.Items[SagaStackPropagator.OutgoingKey] = envelopes;
        return envelopes;
    }

    /// <summary>
    /// Stops remembering (the recorded messages staged next get their final stack in <see cref="SagaStackPropagator.Inject"/>) and marks
    /// the context as staging the recorded messages of <paramref name="saga"/>.
    /// </summary>
    public static void BeginStaging(IMessageContext context, object saga)
    {
        context.Items[SagaStackPropagator.OutgoingKey] = null;
        context.Items[SagaTargetBinder.LoadedSagaKey] = saga;
        context.Items[SagaStackPropagator.StagingKey] = true;
    }

    public static void EndStaging(IMessageContext context)
    {
        context.Items.Remove(SagaStackPropagator.OutgoingKey);
        context.Items.Remove(SagaStackPropagator.StagingKey);
        if (context.Handler.Kind == CqrsHandlerKinds.SagaStart) context.Items.Remove(SagaTargetBinder.LoadedSagaKey);
    }

    /// <summary>A saga created by <c>Start</c>: insert it right above the stack of the start message.</summary>
    public static void Push(IMessageContext context, IEnumerable<Envelope> envelopes, SagaStackEntry entry)
    {
        var depth = SagaStack.Read(context.Envelope).Count;
        foreach (var envelope in envelopes)
        {
            var stack = SagaStack.Read(envelope).ToList();
            if (stack.Count > depth && stack[depth] == entry) continue;
            stack.Insert(Math.Min(depth, stack.Count), entry);
            SagaStack.Write(envelope, stack);
        }
    }

    /// <summary>A completed saga: messages sent in its last step continue with the enclosing saga.</summary>
    public static void Pop(IEnumerable<Envelope> envelopes, SagaStackEntry entry)
    {
        foreach (var envelope in envelopes)
        {
            var stack = SagaStack.Read(envelope).ToList();
            var index = stack.LastIndexOf(entry);
            if (index < 0) continue;
            stack.RemoveAt(index);
            SagaStack.Write(envelope, stack);
        }
    }

    /// <summary>Loads the innermost saga of <paramref name="sagaType"/> from the stack of the incoming envelope.</summary>
    public static async ValueTask<IReadOnlyList<object>> LoadAsync(
        IMessageContext context, Type sagaType, Type idType, Func<string, object> parseId, SagaPersistence access, SagaIdentities identities)
    {
        if (SagaStack.Nearest(context.Envelope, sagaType, identities) is not { } entry) return [];

        var saga = await access.LoadAsync(context.Services, sagaType, idType, parseId(entry.SagaId), context.CancellationToken);
        if (saga is null) return [];

        context.Services.GetRequiredService<EntityTracker>().Track(saga);
        return [saga];
    }
}
