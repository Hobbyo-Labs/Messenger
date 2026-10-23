using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Cqrs.Handlers;

/// <summary>Tags handlers with the role of their message (command / query / event).</summary>
public sealed class CqrsRoleConvention(CqrsOptions options) : IHandlerModelConvention
{
    public void Apply(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        foreach (var handler in handlers)
            handler.Properties[CqrsHandlerProperties.Role] = options.GetRole(handler.MessageType);
    }
}

/// <summary>
/// CQRS rules: commands and queries have exactly one handler (CQRS002),
/// a query handler returns a type compatible with <c>IQuery&lt;TResult&gt;</c> (CQRS003).
/// </summary>
public sealed class CqrsModelValidator(CqrsOptions options) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        foreach (var group in handlers.Where(h => h.IsCommand() || h.IsQuery()).GroupBy(h => h.MessageType))
        {
            // handlers of base types/interfaces of the message (e.g. audit) don't count — exact type match only
            var exact = group.ToArray();
            if (exact.Length > 1)
                diagnostics.Report(options.SingleHandlerRuleSeverity, CqrsDiagnosticCodes.SingleHandler,
                    $"{exact[0].GetRole()} '{group.Key.Name}' must have exactly one handler, found {exact.Length}: {string.Join(", ", exact.Select(h => h.ToString()))}.");
        }

        foreach (var handler in handlers.Where(h => h.IsQuery()))
        {
            var expected = CqrsOptions.GetQueryResultType(handler.MessageType);
            var actual = UnwrapTask(handler.Method.ReturnType);
            if (expected is not null && actual is not null && actual != typeof(object) && !expected.IsAssignableFrom(actual))
                diagnostics.Error(CqrsDiagnosticCodes.QueryResult,
                    $"Query handler {handler} returns '{actual.Name}' but '{handler.MessageType.Name}' is IQuery<{expected.Name}>.");
        }
    }

    private static Type? UnwrapTask(Type type)
    {
        if (type == typeof(void) || type == typeof(Task) || type == typeof(ValueTask)) return null;
        if (type.IsGenericType && (type.GetGenericTypeDefinition() == typeof(Task<>) || type.GetGenericTypeDefinition() == typeof(ValueTask<>)))
            return type.GetGenericArguments()[0];
        return type;
    }
}
