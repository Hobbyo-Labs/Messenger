namespace Hobbyo.Messenger;

/// <summary>
/// Context of processing one message by one handler. It can be injected into a handler
/// (as a parameter) and used to send further messages — a nested <c>InvokeAsync</c> runs inline
/// in the same scope and the same <see cref="IExecution"/>.
/// </summary>
public interface IMessageContext : IMessageBus
{
    Envelope Envelope { get; }

    object Message { get; }

    HandlerDescriptor Handler { get; }

    /// <summary>DI scope the processing runs in.</summary>
    IServiceProvider Services { get; }

    /// <summary>Parent context of a nested <c>InvokeAsync</c>; null for root processing.</summary>
    IMessageContext? Parent { get; }

    bool IsRoot => Parent is null;

    /// <summary>Nesting depth (0 = root).</summary>
    int Depth { get; }

    /// <summary>Result type the caller expects (<c>InvokeAsync&lt;T&gt;</c>), otherwise null.</summary>
    Type? ExpectedResultType { get; }

    /// <summary>Data shared between the middleware and the handler of this processing.</summary>
    IDictionary<string, object?> Items { get; }

    /// <summary>The whole root processing, including nested invocations.</summary>
    IExecution Execution { get; }

    CancellationToken CancellationToken { get; }
}

/// <summary>
/// One root processing (e.g. an HTTP request → InvokeAsync, or one message received from a transport)
/// including all nested inline invocations. The outbox is flushed at its end.
/// </summary>
public interface IExecution
{
    Guid Id { get; }

    IMessageContext Root { get; }

    /// <summary>Data shared across the whole processing (e.g. an ambient transaction).</summary>
    IDictionary<string, object?> Items { get; }

    /// <summary>Registers a callback that runs after successful completion and the outbox flush.</summary>
    void OnCompleted(Func<CancellationToken, ValueTask> callback);
}
