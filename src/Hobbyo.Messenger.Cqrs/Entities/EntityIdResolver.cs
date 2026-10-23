using System.Diagnostics.CodeAnalysis;
using System.Reflection;

namespace Hobbyo.Messenger.Cqrs.Entities;

/// <summary>How to get the entity id out of a message.</summary>
/// <param name="Description">For error messages, e.g. <c>CancelEvent.EventId</c>.</param>
public sealed record EntityIdAccessor(Type IdType, Func<object, object?> GetId, string Description);

/// <summary>Finds the message member carrying the id of an entity of the given type.</summary>
public interface IEntityIdResolver
{
    /// <returns>Null if the id cannot be found (the caller reports the error).</returns>
    EntityIdAccessor? Resolve(Type messageType, Type entityType, string? explicitMember);
}

/// <summary>Order: explicit member → <see cref="AggregateIdAttribute"/> → <c>{Entity}Id</c> → <c>Id</c>.</summary>
public sealed class ConventionEntityIdResolver : IEntityIdResolver
{
    private const BindingFlags Flags = BindingFlags.Public | BindingFlags.Instance;

    public EntityIdAccessor? Resolve(Type messageType, Type entityType, string? explicitMember)
    {
        var type = MessengerTrimming.Preserved(messageType);
        var member = explicitMember is not null
            ? Find(type, explicitMember)
            : type.GetProperties(Flags).Concat<MemberInfo>(type.GetFields(Flags)).FirstOrDefault(m => m.IsDefined(typeof(AggregateIdAttribute), true))
              ?? Find(type, entityType.Name + "Id")
              ?? Find(type, "Id");

        return member switch
        {
            PropertyInfo property => new EntityIdAccessor(property.PropertyType, property.GetValue, $"{messageType.Name}.{property.Name}"),
            FieldInfo field => new EntityIdAccessor(field.FieldType, field.GetValue, $"{messageType.Name}.{field.Name}"),
            _ => null,
        };
    }

    private static MemberInfo? Find(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicFields)] Type type, string name) =>
        (MemberInfo?)type.GetProperty(name, Flags) ?? type.GetField(name, Flags);
}
