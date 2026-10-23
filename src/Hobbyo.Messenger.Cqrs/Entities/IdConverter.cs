using System.Linq.Expressions;
using System.Reflection;

namespace Hobbyo.Messenger.Cqrs.Entities;

/// <summary>Converts the id value from a message to the entity id type (e.g. <c>Guid</c> → <c>Id&lt;Event&gt;</c>).</summary>
public interface IIdConverter
{
    /// <returns>Null if there is no conversion between the types.</returns>
    Func<object, object>? CreateConverter(Type sourceType, Type targetType);
}

/// <summary>
/// Tries in order: assignability, implicit/explicit operator, static <c>From</c>/<c>Create</c>/<c>Of</c>(source),
/// constructor(source), and <c>Parse(string)</c> for strings.
/// </summary>
public sealed class DefaultIdConverter : IIdConverter
{
    private static readonly string[] FactoryNames = ["From", "Create", "Of"];

    public Func<object, object>? CreateConverter(Type sourceType, Type targetType)
    {
        sourceType = Nullable.GetUnderlyingType(sourceType) ?? sourceType;
        var target = Nullable.GetUnderlyingType(targetType) ?? targetType;

        if (target.IsAssignableFrom(sourceType))
            return static value => value;

        var input = Expression.Parameter(typeof(object), "value");
        var typedInput = Expression.Convert(input, sourceType);

        var body = FindConversion(sourceType, target, typedInput);
        if (body is null) return null;

        return Expression.Lambda<Func<object, object>>(Expression.Convert(body, typeof(object)), input).Compile();
    }

    private static Expression? FindConversion(Type source, Type target, Expression value)
    {
        var @operator = FindOperator(target, source, target) ?? FindOperator(source, source, target);
        if (@operator is not null)
            return Expression.Call(@operator, value);

        var factory = target.GetMethods(BindingFlags.Public | BindingFlags.Static)
            .FirstOrDefault(m => FactoryNames.Contains(m.Name) && target.IsAssignableFrom(m.ReturnType) && HasSingleParameter(m, source));
        if (factory is not null)
            return Expression.Call(factory, value);

        var constructor = target.GetConstructor([source]);
        if (constructor is not null)
            return Expression.New(constructor, value);

        if (source == typeof(string))
        {
            var parse = target.GetMethod("Parse", BindingFlags.Public | BindingFlags.Static, [typeof(string)]);
            if (parse is not null && target.IsAssignableFrom(parse.ReturnType))
                return Expression.Call(parse, value);
        }

        return null;
    }

    private static MethodInfo? FindOperator(Type declaring, Type source, Type target) =>
        declaring.GetMethods(BindingFlags.Public | BindingFlags.Static)
            .FirstOrDefault(m => m.Name is "op_Implicit" or "op_Explicit" && m.ReturnType == target && HasSingleParameter(m, source));

    private static bool HasSingleParameter(MethodInfo method, Type type)
    {
        var parameters = method.GetParameters();
        return parameters.Length == 1 && parameters[0].ParameterType == type;
    }
}
