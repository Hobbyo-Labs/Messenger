using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using Hobbyo.Messenger.Generated;

namespace Hobbyo.Messenger.Invocation;

/// <summary>Calls a handler method: binds the instance and parameters, calls it, awaits the result and processes the return value.</summary>
public interface IHandlerInvoker
{
    /// <returns>The result for <c>InvokeAsync&lt;T&gt;</c> (or null).</returns>
    ValueTask<object?> InvokeAsync(IMessageContext context);
}

/// <summary>
/// Creates invokers for handlers. The default implementation calls the method through the source generator's typed call
/// (<see cref="GeneratedMessengerManifests"/>) and falls back to compiled expression trees (or plain reflection without dynamic code).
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

        return new ReflectionHandlerInvoker(target, bindings, CreateCall(handler, context.Diagnostics), _returnValueHandlers);
    }

    /// <summary>Whether the process can generate code; tests override it to exercise the Native AOT path (MSG014).</summary>
    internal bool IsDynamicCodeSupported { get; init; } = RuntimeFeature.IsDynamicCodeSupported;

    private GeneratedHandlerCall CreateCall(HandlerDescriptor handler, Handlers.DiagnosticBag diagnostics)
    {
        if (GeneratedMessengerManifests.TryGetCall(handler.Method, out var generated))
            return generated;

        if (IsDynamicCodeSupported && RuntimeFeature.IsDynamicCodeSupported)
        {
            var call = MethodCompiler.CompileCall(handler.Method);
            var unwrap = MethodCompiler.CompileUnwrap(handler.Method.ReturnType);
            return (instance, arguments) => unwrap(call(instance, arguments));
        }

        diagnostics.Warning(Handlers.DiagnosticCodes.MissingGeneratedCall,
            $"Handler {handler} has no generated call (source generator off in '{handler.Method.DeclaringType?.Assembly.GetName().Name}', " +
            "or a method shape it skips: generic, by-ref/ref struct parameters, a non-public nested type) and the process cannot generate code — " +
            "it is invoked through reflection.");
        return MethodCompiler.CreateReflectionCall(handler.Method);
    }
}

internal sealed class ReflectionHandlerInvoker(
    TargetBinding? target,
    ParameterBinding[] parameters,
    GeneratedHandlerCall call,
    IReadOnlyList<IReturnValueHandler> returnValueHandlers) : IHandlerInvoker
{
    /// <summary>The call used (generated, compiled or reflection) — for tests.</summary>
    internal GeneratedHandlerCall Call => call;

    public async ValueTask<object?> InvokeAsync(IMessageContext context)
    {
        var instance = target is null ? null : await target(context);

        var arguments = new object?[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
            arguments[i] = await parameters[i](context);

        var value = await call(instance, arguments);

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
    [RequiresDynamicCode("Compiles an expression tree.")]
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

    [RequiresDynamicCode("Instantiates a generic method for the awaited result type.")]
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

    /// <summary>Without dynamic code (Native AOT, no generated call): <see cref="MethodBase.Invoke(object?, object?[])"/> and the result read by reflection.</summary>
    public static GeneratedHandlerCall CreateReflectionCall(MethodInfo method)
    {
        var returnType = method.ReturnType;
        var isGeneric = returnType.IsGenericType;
        var definition = isGeneric ? returnType.GetGenericTypeDefinition() : null;

        return async (instance, arguments) =>
        {
            object? value;
            try
            {
                value = method.Invoke(instance, arguments);
            }
            catch (TargetInvocationException ex) when (ex.InnerException is not null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(ex.InnerException);
                throw;
            }

            if (returnType == typeof(Task)) { await (Task)value!; return null; }
            if (returnType == typeof(ValueTask)) { await (ValueTask)value!; return null; }
            if (definition == typeof(ValueTask<>)) value = AsTask(value!);
            else if (definition != typeof(Task<>)) return value;

            var task = (Task)value!;
            await task;
            return ResultOf(task);
        };
    }

    [UnconditionalSuppressMessage("Trimming", "IL2075:UnrecognizedReflectionPattern",
        Justification = "Fallback without dynamic code and without a generated call (reported as MSG014); best effort.")]
    private static object AsTask(object valueTask) =>
        valueTask.GetType().GetMethod(nameof(ValueTask<object>.AsTask), Type.EmptyTypes)!.Invoke(valueTask, null)!;

    [UnconditionalSuppressMessage("Trimming", "IL2075:UnrecognizedReflectionPattern",
        Justification = "Fallback without dynamic code and without a generated call (reported as MSG014); best effort.")]
    private static object? ResultOf(Task task) =>
        task.GetType().GetProperty(nameof(Task<object>.Result))!.GetValue(task);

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
