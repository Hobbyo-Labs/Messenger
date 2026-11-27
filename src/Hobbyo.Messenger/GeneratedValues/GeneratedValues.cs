using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.GeneratedValues;

/// <summary>A message member marked <see cref="GeneratedAttribute"/>.</summary>
/// <param name="Name">Name of the member.</param>
/// <param name="Type">Type of the member.</param>
/// <param name="Get">Reads the member from a message instance.</param>
/// <param name="Set">Null when the member is not writable (reported by validation as MSG007).</param>
public sealed record GeneratedMember(string Name, Type Type, Func<object, object?> Get, Action<object, object?>? Set);

/// <summary>
/// The <c>[Generated]</c> members of one message type (cached). Members are read and written through reflection — values are generated
/// once per entry-point message, and plain reflection needs no runtime code generation (Native AOT).
/// </summary>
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

    public static GeneratedMessageModel For(Type messageType) =>
        Cache.TryGetValue(messageType, out var model) ? model : Cache.GetOrAdd(messageType, Build(MessengerTrimming.Preserved(messageType)));

    /// <summary>Returns a copy of the message with generated values (the original is not modified).</summary>
    public object Apply(object message, GeneratedValueOptions options)
    {
        var copy = ShallowCopy(message);
        foreach (var member in Members)
        {
            if (options.Mode == GeneratedValueMode.WhenDefault && !options.IsDefault(member.Get(copy), member.Type))
                continue;

            var generator = options.GetGenerator(member.Type)
                ?? throw new MessengerException($"No generator for [Generated] member '{message.GetType().Name}.{member.Name}' of type '{member.Type.Name}'.");
            var set = member.Set
                ?? throw new MessengerException($"[Generated] member '{message.GetType().Name}.{member.Name}' is not writable.");
            set(copy, generator());
        }

        return copy;
    }

    private static GeneratedMessageModel Build(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicProperties |
                                    DynamicallyAccessedMemberTypes.PublicFields)] Type type)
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

            // an init accessor too; for a struct the message is boxed and reflection modifies the box
            members.Add(new GeneratedMember(property.Name, property.PropertyType, property.GetValue,
                property.SetMethod is null ? null : property.SetValue));
        }

        foreach (var field in type.GetFields(Flags))
        {
            if (!field.IsDefined(typeof(GeneratedAttribute), true)) continue;

            members.Add(new GeneratedMember(field.Name, field.FieldType, field.GetValue, field.IsInitOnly ? null : field.SetValue));
        }

        return new GeneratedMessageModel(members);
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
