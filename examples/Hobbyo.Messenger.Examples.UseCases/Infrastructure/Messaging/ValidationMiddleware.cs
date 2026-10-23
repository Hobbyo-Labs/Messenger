using Hobbyo.Messenger;

namespace Shop.Infrastructure.Messaging;

public interface IValidator
{
    IReadOnlyList<string> Validate(object message);
}

public abstract class Validator<T> : IValidator
{
    public IReadOnlyList<string> Validate(object message) => message is T typed ? Validate(typed).ToArray() : [];

    protected abstract IEnumerable<string> Validate(T message);
}

public sealed class ValidationException(IReadOnlyList<string> errors) : Exception(string.Join(" ", errors));

/// <summary>Runs every registered <see cref="IValidator"/> — before the transaction middleware.</summary>
public sealed class ValidationMiddleware(IEnumerable<IValidator> validators) : IMessageMiddleware
{
    public ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var errors = validators.SelectMany(v => v.Validate(context.Message)).ToArray();
        return errors.Length > 0 ? throw new ValidationException(errors) : next(context);
    }
}
