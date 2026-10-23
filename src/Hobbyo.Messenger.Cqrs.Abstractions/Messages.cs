namespace Hobbyo.Messenger.Cqrs;

/// <summary>Command — changes state, exactly one handler. The marker is optional (the role can also be set by a convention in <c>CqrsOptions</c>).</summary>
public interface ICommand;

/// <summary>Command with a result (e.g. the id of the created entity).</summary>
public interface ICommand<TResult> : ICommand;

/// <summary>Query — read only, exactly one handler, returns <typeparamref name="TResult"/>.</summary>
public interface IQuery<TResult>;

/// <summary>Event — a fact that happened; 0..n subscribers.</summary>
public interface IEvent;

public enum MessageRole
{
    Unknown,
    Command,
    Query,
    Event,
}
