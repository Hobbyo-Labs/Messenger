namespace Hobbyo.Messenger.Cqrs;

/// <summary>
/// Use case — orchestrates several steps (<c>context.InvokeAsync</c>) in one scope and one transaction.
/// Reacts inline to domain events raised by the steps through public <c>On(TEvent, ...)</c> methods
/// on the same instance (fields are shared). Any failure = everything is rolled back, no compensations.
/// </summary>
public abstract class UseCase<TInput>
{
    public abstract Task ExecuteAsync(TInput input, IMessageContext context, CancellationToken cancellationToken);
}

/// <summary>Use case with a result (e.g. the id of a created resource) — see <see cref="UseCase{TInput}"/>.</summary>
public abstract class UseCase<TInput, TResult>
{
    public abstract Task<TResult> ExecuteAsync(TInput input, IMessageContext context, CancellationToken cancellationToken);
}

/// <summary>
/// Event handler (a method or a whole class) that runs inline in the scope and transaction where the event was raised —
/// right after the handler that raised it. Failure = rollback. Suited for consistent read models / projections.
/// </summary>
[AttributeUsage(AttributeTargets.Method | AttributeTargets.Class, Inherited = false)]
public sealed class InTransactionAttribute : Attribute;
