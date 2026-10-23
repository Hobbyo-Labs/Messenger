using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.GeneratedValues;

/// <summary>A message member marked <see cref="GeneratedAttribute"/>.</summary>
/// <param name="Set">Null when the member is not writable (reported by validation as MSG007).</param>
public sealed record GeneratedMember(string Name, Type Type, Func<object, object?> Get, Action<object, object?>? Set);

/// <summary>The <c>[Generated]</c> members of one message type (cached, with compiled getters/setters).</summary>
public sealed class GeneratedMessageModel
{
    private const BindingFlags Flags = BindingFlags.Public | BindingFlags.Instance;

    private static readonly ConcurrentDictionary<Type, GeneratedMessageModel> Cache = new();

    private static readonly Func<object, object> ShallowCopy =
        typeof(object).GetMethod("MemberwiseClone", BindingFlags.NonPublic | BindingFlags.Instance)!
            .CreateDelegate<Func<object, object>>();

    private GeneratedMessageModel(IReadOnlyList<GeneratedMember> members) => Members = members;

    public IReadOnlyList<GeneratedMember> Members { get; }

    public bool HasMembers => Members.Count > 0;

    public static GeneratedMessageModel For(Type messageType) => Cache.GetOrAdd(messageType, Build);

    /// <summary>Returns a copy of the message with generated values (the original is not modified).</summary>
    public object Apply(object message, GeneratedValueOptions options)
    {
        var copy = ShallowCopy(message);
        foreach (var member in Members)
        {
            if (options.Mode == GeneratedValueMode.WhenDefault && !IsDefault(member.Get(copy), member.Type))
                continue;

            var generator = options.GetGenerator(member.Type)
                ?? throw new MessengerException($"No generator for [Generated] member '{message.GetType().Name}.{member.Name}' of type '{member.Type.Name}'.");
            var set = member.Set
                ?? throw new MessengerException($"[Generated] member '{message.GetType().Name}.{member.Name}' is not writable.");
            set(copy, generator());
        }

        return copy;
    }

    private static bool IsDefault(object? value, Type type) =>
        value is null || (type.IsValueType && value.Equals(Activator.CreateInstance(type)));

    private static GeneratedMessageModel Build(Type type)
    {
        // [Generated] on a constructor parameter (positional record) → the property with the same name
        var parameterNames = type.GetConstructors(Flags)
            .SelectMany(c => c.GetParameters())
            .Where(p => p.IsDefined(typeof(GeneratedAttribute), true) && p.Name is not null)
            .Select(p => p.Name!)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        var members = new List<GeneratedMember>();
        foreach (var property in type.GetProperties(Flags))
        {
            if (property.GetIndexParameters().Length > 0) continue;
            if (!property.IsDefined(typeof(GeneratedAttribute), true) && !parameterNames.Contains(property.Name)) continue;

            members.Add(new GeneratedMember(property.Name, property.PropertyType, CompileGetter(type, property), CompileSetter(type, property)));
        }

        foreach (var field in type.GetFields(Flags))
        {
            if (!field.IsDefined(typeof(GeneratedAttribute), true)) continue;

            members.Add(new GeneratedMember(field.Name, field.FieldType, CompileGetter(type, field), field.IsInitOnly ? null : CompileSetter(type, field)));
        }

        return new GeneratedMessageModel(members);
    }

    private static Func<object, object?> CompileGetter(Type type, MemberInfo member)
    {
        var instance = Expression.Parameter(typeof(object), "instance");
        var access = Expression.MakeMemberAccess(Expression.Convert(instance, type), member);
        return Expression.Lambda<Func<object, object?>>(Expression.Convert(access, typeof(object)), instance).Compile();
    }

    private static Action<object, object?>? CompileSetter(Type type, PropertyInfo property)
    {
        var setter = property.GetSetMethod(nonPublic: true);
        if (setter is null) return null;

        // For structs the message is boxed — an expression would modify a copy, reflection modifies the box.
        if (type.IsValueType) return property.SetValue;

        return CompileSetter(type, (MemberInfo)property);
    }

    private static Action<object, object?> CompileSetter(Type type, MemberInfo member)
    {
        if (type.IsValueType && member is FieldInfo field) return field.SetValue;

        var instance = Expression.Parameter(typeof(object), "instance");
        var value = Expression.Parameter(typeof(object), "value");
        var memberType = member is PropertyInfo p ? p.PropertyType : ((FieldInfo)member).FieldType;
        var assign = Expression.Assign(
            Expression.MakeMemberAccess(Expression.Convert(instance, type), member),
            Expression.Convert(value, memberType));
        return Expression.Lambda<Action<object, object?>>(assign, instance, value).Compile();
    }
}

/// <summary>
/// At the entry point (see <see cref="GeneratedValueOptions.ShouldApply"/>) replaces the message with a copy holding generated values
/// of its <c>[Generated]</c> members. Registered as the outermost middleware, only for handlers whose message has such members.
/// </summary>
public sealed class GeneratedValuesMiddleware(MessengerOptions options) : IMessageMiddleware
{
    public ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
    {
        var generated = options.GeneratedValues;
        if (generated.ShouldApply(context))
        {
            var model = GeneratedMessageModel.For(context.Message.GetType());
            if (model.HasMembers)
                context.Envelope.Message = model.Apply(context.Message, generated);
        }

        return next(context);
    }
}

/// <summary>MSG007: a <c>[Generated]</c> member must be writable and a generator must exist for its type.</summary>
public sealed class GeneratedValuesValidator(MessengerOptions options) : IHandlerModelValidator
{
    public void Validate(IReadOnlyList<HandlerDescriptor> handlers, DiagnosticBag diagnostics)
    {
        foreach (var messageType in handlers.Select(h => h.MessageType).Distinct())
        {
            foreach (var member in GeneratedMessageModel.For(messageType).Members)
            {
                if (member.Set is null)
                    diagnostics.Error(DiagnosticCodes.InvalidGeneratedMember,
                        $"[Generated] member '{messageType.Name}.{member.Name}' is not writable (add a setter or init accessor).");

                if (options.GeneratedValues.GetGenerator(member.Type) is null)
                    diagnostics.Error(DiagnosticCodes.InvalidGeneratedMember,
                        $"[Generated] member '{messageType.Name}.{member.Name}' has type '{member.Type.Name}' with no generator " +
                        $"(register one via {nameof(MessengerOptions.GeneratedValues)}.{nameof(GeneratedValueOptions.For)}<{member.Type.Name}>()).");
            }
        }
    }
}
