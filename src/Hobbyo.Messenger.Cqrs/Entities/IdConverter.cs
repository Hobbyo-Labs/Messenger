using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Reflection;

namespace Hobbyo.Messenger.Cqrs.Entities;

/// <summary>Converts the id value from a message to the entity id type (e.g. <c>Guid</c> → <c>Id&lt;Event&gt;</c>).</summary>
public interface IIdConverter
{
    /// <returns>Null if there is no conversion between the types.</returns>
    Func<object, object>? CreateConverter(Type sourceType, Type targetType);
}

/// <summary>
/// Tries in order: assignability, for strings the built-in primitives (<c>Guid</c>, integers, <c>decimal</c> — invariant culture),
/// implicit/explicit operator, static <c>From</c>/<c>Create</c>/<c>Of</c>(source), constructor(source), and <c>Parse(string)</c> for strings.
/// The conversion is a reflection invoker (no runtime code generation), so it works under Native AOT; id types keep the members it looks for
/// through <see cref="Entity{TId}"/>'s annotation or the source generator manifest.
/// </summary>
public sealed class DefaultIdConverter : IIdConverter
{
    private static readonly string[] FactoryNames = ["From", "Create", "Of"];

    // Not looked up by reflection: the metadata of BCL methods is not kept under Native AOT, and the saga id round trip
    // (SagaAssociation.FormatValue writes invariant text) needs exactly these.
    private static readonly Dictionary<Type, Func<object, object>> StringParsers = new()
    {
        [typeof(Guid)] = static value => Guid.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(int)] = static value => int.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(long)] = static value => long.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(short)] = static value => short.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(byte)] = static value => byte.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(uint)] = static value => uint.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(ulong)] = static value => ulong.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(ushort)] = static value => ushort.Parse((string)value, CultureInfo.InvariantCulture),
        [typeof(decimal)] = static value => decimal.Parse((string)value, CultureInfo.InvariantCulture),
    };

    public Func<object, object>? CreateConverter(Type sourceType, Type targetType)
    {
        var source = MessengerTrimming.Preserved(Nullable.GetUnderlyingType(sourceType) ?? sourceType);
        var target = MessengerTrimming.Preserved(Nullable.GetUnderlyingType(targetType) ?? targetType);

        if (target.IsAssignableFrom(source))
            return static value => value;

        if (source == typeof(string) && StringParsers.TryGetValue(target, out var parse))
            return parse;

        var @operator = FindOperator(target, source, target) ?? FindOperator(source, source, target);
        if (@operator is not null)
            return Call(@operator);

        var factory = target.GetMethods(BindingFlags.Public | BindingFlags.Static)
            .FirstOrDefault(m => FactoryNames.Contains(m.Name) && target.IsAssignableFrom(m.ReturnType) && HasSingleParameter(m, source));
        if (factory is not null)
            return Call(factory);

        var constructor = target.GetConstructor([source]);
        if (constructor is not null)
        {
            var invoker = ConstructorInvoker.Create(constructor);
            return value => invoker.Invoke(value);
        }

        if (source == typeof(string))
        {
            var parseMethod = target.GetMethod("Parse", BindingFlags.Public | BindingFlags.Static, [typeof(string)]);
            if (parseMethod is not null && target.IsAssignableFrom(parseMethod.ReturnType))
                return Call(parseMethod);
        }

        return null;
    }

    private static Func<object, object> Call(MethodInfo method)
    {
        // MethodInvoker does not wrap exceptions of the method (an id that fails validation throws its own exception, as a direct call would)
        var invoker = MethodInvoker.Create(method);
        return value => invoker.Invoke(null, value)!;
    }

    private static MethodInfo? FindOperator([DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods)] Type declaring, Type source, Type target) =>
        declaring.GetMethods(BindingFlags.Public | BindingFlags.Static)
            .FirstOrDefault(m => m.Name is "op_Implicit" or "op_Explicit" && m.ReturnType == target && HasSingleParameter(m, source));

    private static bool HasSingleParameter(MethodInfo method, Type type)
    {
        var parameters = method.GetParameters();
        return parameters.Length == 1 && parameters[0].ParameterType == type;
    }
}
