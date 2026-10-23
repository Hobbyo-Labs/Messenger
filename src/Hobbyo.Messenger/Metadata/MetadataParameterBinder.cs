using System.Reflection;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Invocation;

namespace Hobbyo.Messenger.Metadata;

/// <summary>Parameters marked <see cref="FromMetadataAttribute"/> are bound from envelope headers.</summary>
public sealed class MetadataParameterBinder : IParameterBinder
{
    public int Order => BinderOrder.Context + 10;

    public ParameterBinding? TryBind(HandlerDescriptor handler, ParameterInfo parameter, BindingContext context)
    {
        var attribute = parameter.GetCustomAttribute<FromMetadataAttribute>();
        if (attribute is null) return null;

        var type = parameter.ParameterType;
        if (string.IsNullOrWhiteSpace(attribute.Name))
        {
            context.Diagnostics.Error(DiagnosticCodes.InvalidMetadataParameter,
                $"Parameter '{parameter.Name}' of handler {handler} has [FromMetadata] with an empty header name.");
            return null;
        }

        if (!MetadataSerializer.CanDeserialize(type))
        {
            context.Diagnostics.Error(DiagnosticCodes.InvalidMetadataParameter,
                $"Parameter '{parameter.Name}' of handler {handler}: a header cannot be converted to '{type.FullName}' " +
                "(use string, an enum, an IParsable type or a concrete JSON-serializable type).");
            return null;
        }

        var name = attribute.Name;
        var optional = parameter.HasDefaultValue || !type.IsValueType && IsNullableReference(parameter) || Nullable.GetUnderlyingType(type) is not null;
        var fallback = parameter.HasDefaultValue && parameter.DefaultValue is not null
            ? parameter.DefaultValue
            : type.IsValueType && Nullable.GetUnderlyingType(type) is null ? Activator.CreateInstance(type) : null;

        return ctx =>
        {
            if (ctx.Envelope.Headers.TryGetValue(name, out var text))
                return ValueTask.FromResult(MetadataSerializer.Deserialize(text, type));

            return optional
                ? ValueTask.FromResult(fallback)
                : throw new MessengerException($"Handler {handler} requires header '{name}', but envelope {ctx.Envelope} does not carry it.");
        };
    }

    private static bool IsNullableReference(ParameterInfo parameter) =>
        new NullabilityInfoContext().Create(parameter).ReadState == NullabilityState.Nullable;
}
