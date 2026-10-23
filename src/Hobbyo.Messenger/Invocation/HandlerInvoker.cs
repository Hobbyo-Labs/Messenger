using System.Linq.Expressions;
using System.Reflection;

namespace Hobbyo.Messenger.Invocation;

/// <summary>Calls a handler method: binds the instance and parameters, calls it, awaits the result and processes the return value.</summary>
public interface IHandlerInvoker
{
    /// <returns>The result for <c>InvokeAsync&lt;T&gt;</c> (or null).</returns>
    ValueTask<object?> InvokeAsync(IMessageContext context);
}

/// <summary>
/// Creates invokers for handlers. The default implementation uses reflection + compiled expression trees;
/// a source generator will replace it in the future.
/// </summary>
public interface IHandlerInvokerFactory
{
    IHandlerInvoker? Create(HandlerDescriptor handler, BindingContext context);
}

public sealed class ReflectionHandlerInvokerFactory(
    IEnumerable<IParameterBinder> parameterBinders,
    IEnumerable<IHandlerTargetBinder> targetBinders,
    IEnumerable<IReturnValueHandler> returnValueHandlers) : IHandlerInvokerFactory
{
    private readonly IReadOnlyList<IParameterBinder> _parameterBinders = parameterBinders.OrderBy(b => b.Order).ToArray();
    private readonly IReadOnlyList<IHandlerTargetBinder> _targetBinders = targetBinders.OrderBy(b => b.Order).ToArray();
    private readonly IReadOnlyList<IReturnValueHandler> _returnValueHandlers = returnValueHandlers.OrderBy(h => h.Order).ToArray();

    public IHandlerInvoker? Create(HandlerDescriptor handler, BindingContext context)
    {
        var errorsBefore = context.Diagnostics.Errors.Count;

        TargetBinding? target = null;
        if (!handler.IsStatic)
        {
            target = _targetBinders.Select(b => b.TryBind(handler, context)).FirstOrDefault(b => b is not null);
            if (target is null)
                context.Diagnostics.Error(Handlers.DiagnosticCodes.UnboundParameter, $"No target binder can create an instance for handler {handler}.");
        }

        var parameters = handler.Method.GetParameters();
        var bindings = new ParameterBinding[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            var errorsBeforeParameter = context.Diagnostics.Errors.Count;
            ParameterBinding? binding = null;
            foreach (var binder in _parameterBinders)
            {
                binding = binder.TryBind(handler, parameters[i], context);
                // the binder claimed the parameter but reported an error — do not try further binders
                if (binding is not null || context.Diagnostics.Errors.Count != errorsBeforeParameter) break;
            }

            if (binding is null)
            {
                if (context.Diagnostics.Errors.Count == errorsBeforeParameter)
                    context.Diagnostics.Error(Handlers.DiagnosticCodes.UnboundParameter,
                        $"Parameter '{parameters[i].Name}' of handler {handler} cannot be bound.");
                continue;
            }

            bindings[i] = binding;
        }

        if (context.Diagnostics.Errors.Count != errorsBefore)
            return null;

        return new ReflectionHandlerInvoker(
            target,
            bindings,
            MethodCompiler.CompileCall(handler.Method),
            MethodCompiler.CompileUnwrap(handler.Method.ReturnType),
            _returnValueHandlers);
    }
}

internal sealed class ReflectionHandlerInvoker(
    TargetBinding? target,
    ParameterBinding[] parameters,
    Func<object?, object?[], object?> call,
    Func<object?, ValueTask<object?>> unwrap,
    IReadOnlyList<IReturnValueHandler> returnValueHandlers) : IHandlerInvoker
{
    public async ValueTask<object?> InvokeAsync(IMessageContext context)
    {
        var instance = target is null ? null : await target(context);

        var arguments = new object?[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
            arguments[i] = await parameters[i](context);

        var value = await unwrap(call(instance, arguments));

        var returnContext = new ReturnValueContext(context, returnValueHandlers);
        if (value is null && context.ExpectedResultType is not null)
            returnContext.SetResult(null); // the handler legitimately returned null (e.g. not found)

        await returnContext.ProcessAsync(value);

        if (context.ExpectedResultType is not null && !returnContext.HasResult)
            throw new MessengerException(
                $"Handler {context.Handler} returned '{value!.GetType().FullName}', which is not the expected result type '{context.ExpectedResultType.FullName}'.");

        return returnContext.Result;
    }
}

internal static class MethodCompiler
{
    public static Func<object?, object?[], object?> CompileCall(MethodInfo method)
    {
        var instance = Expression.Parameter(typeof(object), "instance");
        var args = Expression.Parameter(typeof(object?[]), "args");

        var arguments = method.GetParameters().Select((p, i) =>
        {
            var type = p.ParameterType.IsByRef ? p.ParameterType.GetElementType()! : p.ParameterType;
            return (Expression)Expression.Convert(Expression.ArrayIndex(args, Expression.Constant(i)), type);
        });

        var target = method.IsStatic ? null : Expression.Convert(instance, method.DeclaringType!);
        Expression body = Expression.Call(target, method, arguments);

        body = method.ReturnType == typeof(void)
            ? Expression.Block(body, Expression.Constant(null, typeof(object)))
            : Expression.Convert(body, typeof(object));

        return Expression.Lambda<Func<object?, object?[], object?>>(body, instance, args).Compile();
    }

    public static Func<object?, ValueTask<object?>> CompileUnwrap(Type returnType)
    {
        if (returnType == typeof(Task)) return AwaitTask;
        if (returnType == typeof(ValueTask)) return AwaitValueTask;

        if (returnType.IsGenericType)
        {
            var definition = returnType.GetGenericTypeDefinition();
            var name = definition == typeof(Task<>) ? nameof(AwaitTaskOf)
                : definition == typeof(ValueTask<>) ? nameof(AwaitValueTaskOf)
                : null;

            if (name is not null)
            {
                return typeof(MethodCompiler)
                    .GetMethod(name, BindingFlags.NonPublic | BindingFlags.Static)!
                    .MakeGenericMethod(returnType.GetGenericArguments()[0])
                    .CreateDelegate<Func<object?, ValueTask<object?>>>();
            }
        }

        return static value => ValueTask.FromResult(value);
    }

    private static async ValueTask<object?> AwaitTask(object? value)
    {
        await (Task)value!;
        return null;
    }

    private static async ValueTask<object?> AwaitValueTask(object? value)
    {
        await (ValueTask)value!;
        return null;
    }

    private static async ValueTask<object?> AwaitTaskOf<T>(object? value) => await (Task<T>)value!;

    private static async ValueTask<object?> AwaitValueTaskOf<T>(object? value) => await (ValueTask<T>)value!;
}
