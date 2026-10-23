namespace Hobbyo.Messenger;

public class MessengerException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>Invalid configuration detected at startup (discovery, handler validation, routing).</summary>
public sealed class MessengerConfigurationException(IReadOnlyList<string> errors)
    : MessengerException("Messenger configuration is invalid:" + Environment.NewLine + string.Join(Environment.NewLine, errors.Select(e => " - " + e)))
{
    public IReadOnlyList<string> Errors { get; } = errors;
}

public sealed class NoHandlerException(Type messageType)
    : MessengerException($"No handler registered for message '{messageType.FullName}'.")
{
    public Type MessageType { get; } = messageType;
}

public sealed class MultipleHandlersException(Type messageType, IEnumerable<HandlerDescriptor> handlers)
    : MessengerException($"Message '{messageType.FullName}' has multiple handlers, InvokeAsync requires exactly one: {string.Join(", ", handlers)}.")
{
    public Type MessageType { get; } = messageType;
}
