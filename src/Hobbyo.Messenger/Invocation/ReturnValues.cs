using System.Collections;
using System.Runtime.CompilerServices;

namespace Hobbyo.Messenger.Invocation;

/// <summary>
/// Processing of a handler return value. There are several handlers, tried by <see cref="Order"/>;
/// the first one that returns true has "consumed" the value. Unconsumed values are ignored.
/// </summary>
public interface IReturnValueHandler
{
    int Order { get; }

    ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context);
}

public static class ReturnValueOrder
{
    /// <summary>The result for <c>InvokeAsync&lt;T&gt;</c> takes precedence — even a tuple can be the result.</summary>
    public const int Result = -100;
    public const int Tuple = 0;
    public const int OutgoingMessages = 100;
    public const int Default = 300;
    public const int Enumerable = 600;
    public const int Cascade = 700;
}

public sealed class ReturnValueContext
{
    private readonly IReadOnlyList<IReturnValueHandler> _handlers;

    internal ReturnValueContext(IMessageContext context, IReadOnlyList<IReturnValueHandler> handlers)
    {
        Context = context;
        _handlers = handlers;
    }

    public IMessageContext Context { get; }

    public bool HasResult { get; private set; }

    public object? Result { get; private set; }

    public void SetResult(object? value)
    {
        Result = value;
        HasResult = true;
    }

    /// <summary>Processes a (nested) value with all handlers — e.g. tuple items.</summary>
    public async ValueTask ProcessAsync(object? value)
    {
        if (value is null) return;

        foreach (var handler in _handlers)
        {
            if (await handler.TryHandleAsync(value, this))
                return;
        }
    }
}

/// <summary>Unpacks a <c>ValueTuple</c>/<c>Tuple</c> and processes each item separately.</summary>
public sealed class TupleReturnValueHandler : IReturnValueHandler
{
    public int Order => ReturnValueOrder.Tuple;

    public async ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        if (value is not ITuple tuple || !IsTupleType(value.GetType()))
            return false;

        for (var i = 0; i < tuple.Length; i++)
            await context.ProcessAsync(tuple[i]);

        return true;
    }

    private static bool IsTupleType(Type type) =>
        type.IsGenericType && type.FullName!.StartsWith("System.ValueTuple`", StringComparison.Ordinal) ||
        type.IsGenericType && type.FullName!.StartsWith("System.Tuple`", StringComparison.Ordinal);
}

public sealed class OutgoingMessagesReturnValueHandler : IReturnValueHandler
{
    public int Order => ReturnValueOrder.OutgoingMessages;

    public async ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        switch (value)
        {
            case OutgoingMessages messages:
                foreach (var message in messages) await SendAsync(message, context.Context);
                return true;
            case OutgoingMessage message:
                await SendAsync(message, context.Context);
                return true;
            default:
                return false;
        }
    }

    private static ValueTask SendAsync(OutgoingMessage message, IMessageContext context)
    {
        var ct = context.CancellationToken;
        if (message.DueAt is { } dueAt)
            return context.ScheduleAsync(message.Message, dueAt, message.ScheduleKey, message.Options, ct);

        return message.Mode == DeliveryMode.Send
            ? context.SendAsync(message.Message, message.Options, ct)
            : context.PublishAsync(message.Message, message.Options, ct);
    }
}

/// <summary>A value matching the type expected by <c>InvokeAsync&lt;T&gt;</c> is the result.</summary>
public sealed class ResultReturnValueHandler : IReturnValueHandler
{
    public int Order => ReturnValueOrder.Result;

    public ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        var expected = context.Context.ExpectedResultType;
        if (expected is null || context.HasResult || !expected.IsInstanceOfType(value))
            return ValueTask.FromResult(false);

        context.SetResult(value);
        return ValueTask.FromResult(true);
    }
}

/// <summary>A collection (e.g. an <c>IEnumerable&lt;object&gt;</c> of events) — processes each item.</summary>
public sealed class EnumerableReturnValueHandler : IReturnValueHandler
{
    public int Order => ReturnValueOrder.Enumerable;

    public async ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        if (value is string or IDictionary || value is not IEnumerable enumerable)
            return false;

        foreach (var item in enumerable)
            await context.ProcessAsync(item);

        return true;
    }
}

/// <summary>A message returned from a handler is published (after the processing completes successfully, through the outbox).</summary>
public sealed class CascadingMessageReturnValueHandler(IMessageTypeClassifier classifier) : IReturnValueHandler
{
    public int Order => ReturnValueOrder.Cascade;

    public async ValueTask<bool> TryHandleAsync(object value, ReturnValueContext context)
    {
        if (!classifier.IsMessage(value.GetType()))
            return false;

        await context.Context.PublishAsync(value, cancellationToken: context.Context.CancellationToken);
        return true;
    }
}
