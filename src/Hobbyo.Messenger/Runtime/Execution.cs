namespace Hobbyo.Messenger.Runtime;

internal sealed class Execution : IExecution
{
    private List<Func<CancellationToken, ValueTask>>? _completed;

    public Guid Id { get; } = Guid.CreateVersion7();

    public IMessageContext Root { get; set; } = null!;

    public IDictionary<string, object?> Items { get; } = new Dictionary<string, object?>(StringComparer.Ordinal);

    public void OnCompleted(Func<CancellationToken, ValueTask> callback) => (_completed ??= []).Add(callback);

    public async ValueTask RunCompletedCallbacksAsync(CancellationToken cancellationToken)
    {
        if (_completed is null) return;

        foreach (var callback in _completed)
            await callback(cancellationToken);
    }
}

/// <summary>Scoped state: which root <see cref="IExecution"/> is currently running in this DI scope.</summary>
public sealed class ExecutionScope
{
    public IExecution? Current { get; internal set; }
}

internal sealed class MessageContext(
    MessageExecutor executor,
    IServiceProvider services,
    Envelope envelope,
    HandlerDescriptor handler,
    MessageContext? parent,
    Execution execution,
    Type? expectedResultType,
    CancellationToken cancellationToken) : IMessageContext
{
    private Dictionary<string, object?>? _items;

    public Envelope Envelope { get; } = envelope;

    public object Message => Envelope.Message;

    public HandlerDescriptor Handler { get; } = handler;

    public IServiceProvider Services { get; } = services;

    public IMessageContext? Parent { get; } = parent;

    public int Depth { get; } = parent is null ? 0 : parent.Depth + 1;

    public Type? ExpectedResultType { get; } = expectedResultType;

    public IDictionary<string, object?> Items => _items ??= new Dictionary<string, object?>(StringComparer.Ordinal);

    public IExecution Execution => execution;

    internal Execution ExecutionState => execution;

    public CancellationToken CancellationToken { get; } = cancellationToken;

    public async Task InvokeAsync(object message, CancellationToken ct = default) =>
        await executor.InvokeAsync(Services, message, null, this, null, Effective(ct));

    public async Task<TResult> InvokeAsync<TResult>(object message, CancellationToken ct = default) =>
        MessageExecutor.CastResult<TResult>(await executor.InvokeAsync(Services, message, typeof(TResult), this, null, Effective(ct)), message);

    public async Task InvokeAsync(object message, DeliveryOptions options, CancellationToken ct = default) =>
        await executor.InvokeAsync(Services, message, null, this, options, Effective(ct));

    public async Task<TResult> InvokeAsync<TResult>(object message, DeliveryOptions options, CancellationToken ct = default) =>
        MessageExecutor.CastResult<TResult>(await executor.InvokeAsync(Services, message, typeof(TResult), this, options, Effective(ct)), message);

    public ValueTask SendAsync(object message, DeliveryOptions? options = null, CancellationToken ct = default) =>
        executor.StageAsync(Services, message, DeliveryMode.Send, options, null, null, this, Effective(ct));

    public ValueTask PublishAsync(object message, DeliveryOptions? options = null, CancellationToken ct = default) =>
        executor.StageAsync(Services, message, DeliveryMode.Publish, options, null, null, this, Effective(ct));

    public ValueTask ScheduleAsync(object message, DateTimeOffset dueAt, string? key = null, DeliveryOptions? options = null, CancellationToken ct = default) =>
        executor.StageAsync(Services, message, DeliveryMode.Send, options, dueAt, key, this, Effective(ct));

    public ValueTask CancelScheduledAsync(string key, CancellationToken ct = default) =>
        executor.StageCancellationAsync(Services, key, Effective(ct));

    private CancellationToken Effective(CancellationToken ct) => ct.CanBeCanceled ? ct : CancellationToken;

    public override string ToString() => $"{Handler} [{Envelope}]";
}
