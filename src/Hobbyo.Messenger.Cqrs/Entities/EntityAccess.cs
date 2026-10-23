using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Invocation;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Cqrs.Entities;

/// <summary>
/// Non-generic gateway to <see cref="IEntityLoader{TEntity,TId}"/> and <see cref="IEntityStore{TEntity}"/>.
/// Replace it to load entities differently than through DI (e.g. directly through a DbContext).
/// </summary>
public interface IEntityAccess
{
    /// <summary>Verifies at startup that a loader exists for the entity; otherwise returns an error description.</summary>
    string? ValidateLoader(Type entityType, Type idType, IServiceProviderIsService isService);

    ValueTask<object?> LoadAsync(IServiceProvider services, Type entityType, Type idType, object id, CancellationToken cancellationToken);

    ValueTask AddAsync(IServiceProvider services, object entity, CancellationToken cancellationToken);

    ValueTask UpdateAsync(IServiceProvider services, object entity, CancellationToken cancellationToken);

    ValueTask RemoveAsync(IServiceProvider services, object entity, CancellationToken cancellationToken);
}

/// <summary>
/// <see cref="IEntityLoader{TEntity,TId}"/> / <see cref="IEntityStore{TEntity}"/> from DI. Entities declared with
/// <see cref="CqrsOptions.Entity{TEntity,TId}"/> go through a typed accessor; others through one made for the runtime types — which needs
/// dynamic code, so under Native AOT every loaded or stored entity must be declared (the startup check names the missing declaration).
/// </summary>
public sealed class DependencyInjectionEntityAccess : IEntityAccess
{
    private readonly IReadOnlyDictionary<Type, EntityAccessor> _declared;
    private readonly bool _dynamicCode;
    private readonly ConcurrentDictionary<(Type, Type?), EntityAccessor?> _accessors = new();

    /// <summary>Without declared entities (every entity through an accessor made at runtime; JIT only).</summary>
    public DependencyInjectionEntityAccess() : this(null, RuntimeFeature.IsDynamicCodeSupported) { }

    public DependencyInjectionEntityAccess(CqrsOptions options) : this(options, RuntimeFeature.IsDynamicCodeSupported) { }

    /// <param name="dynamicCode">False simulates Native AOT (tests): only declared entities are accessible.</param>
    internal DependencyInjectionEntityAccess(CqrsOptions? options, bool dynamicCode)
    {
        _declared = options?.EntityAccessors ?? new Dictionary<Type, EntityAccessor>();
        _dynamicCode = dynamicCode;
    }

    public string? ValidateLoader(Type entityType, Type idType, IServiceProviderIsService isService)
    {
        if (Accessor(entityType, idType) is not { } accessor)
            return $"{entityType.Name} is not declared — without dynamic code (Native AOT) add o.Entity<{entityType.Name}, {Format(idType)}>() to AddCqrs.";

        return isService.IsService(accessor.LoaderType!) ? null : $"No {Format(accessor.LoaderType!)} is registered.";
    }

    public ValueTask<object?> LoadAsync(IServiceProvider services, Type entityType, Type idType, object id, CancellationToken cancellationToken) =>
        Required(entityType, idType).LoadAsync(services, id, cancellationToken);

    public ValueTask AddAsync(IServiceProvider services, object entity, CancellationToken cancellationToken) =>
        Required(entity.GetType(), null).AddAsync(services, entity, cancellationToken);

    public ValueTask UpdateAsync(IServiceProvider services, object entity, CancellationToken cancellationToken) =>
        Required(entity.GetType(), null).UpdateAsync(services, entity, cancellationToken);

    public ValueTask RemoveAsync(IServiceProvider services, object entity, CancellationToken cancellationToken) =>
        Required(entity.GetType(), null).RemoveAsync(services, entity, cancellationToken);

    private EntityAccessor Required(Type entityType, Type? idType) => Accessor(entityType, idType)
        ?? throw new MessengerException($"{entityType.Name} is not declared — without dynamic code (Native AOT) add " +
                                        $"o.Entity<{entityType.Name}, {(idType is null ? "TId" : Format(idType))}>() to AddCqrs.");

    /// <param name="idType">Null = only storing is needed (any declared id type will do).</param>
    private EntityAccessor? Accessor(Type entityType, Type? idType)
    {
        if (_declared.TryGetValue(entityType, out var declared) && (idType is null || declared.IdType == idType))
            return declared;

        return _accessors.GetOrAdd((entityType, idType), key =>
        {
            if (!RuntimeFeature.IsDynamicCodeSupported || !_dynamicCode)
                return null;

            var type = key.Item2 is null
                ? typeof(EntityAccessor<>).MakeGenericType(key.Item1)
                : typeof(EntityAccessor<,>).MakeGenericType(key.Item1, key.Item2);
            return (EntityAccessor)Activator.CreateInstance(type)!;
        });
    }

    internal static string Format(Type type) => type.IsGenericType
        ? $"{type.Name[..type.Name.IndexOf('`')]}<{string.Join(", ", type.GetGenericArguments().Select(Format))}>"
        : type.Name;
}

/// <summary>Typed access to an entity's <see cref="IEntityStore{TEntity}"/> (and <see cref="IEntityLoader{TEntity,TId}"/>) in DI.</summary>
internal class EntityAccessor<TEntity> : EntityAccessor where TEntity : class
{
    public override Type? IdType => null;

    public override Type? LoaderType => null;

    public override ValueTask<object?> LoadAsync(IServiceProvider services, object id, CancellationToken ct) =>
        throw new InvalidOperationException($"No id type known for {typeof(TEntity).Name}.");

    public override ValueTask AddAsync(IServiceProvider services, object entity, CancellationToken ct) =>
        services.GetService<IEntityStore<TEntity>>() is { } store
            ? store.AddAsync((TEntity)entity, ct)
            : throw new MessengerException($"Handler returned a new {typeof(TEntity).Name}, but no " +
                                           $"{DependencyInjectionEntityAccess.Format(typeof(IEntityStore<TEntity>))} is registered.");

    public override ValueTask UpdateAsync(IServiceProvider services, object entity, CancellationToken ct) =>
        services.GetService<IEntityStore<TEntity>>()?.UpdateAsync((TEntity)entity, ct) ?? ValueTask.CompletedTask;

    public override ValueTask RemoveAsync(IServiceProvider services, object entity, CancellationToken ct) =>
        services.GetService<IEntityStore<TEntity>>() is { } store
            ? store.RemoveAsync((TEntity)entity, ct)
            : throw new MessengerException($"Cannot remove {typeof(TEntity).Name}: no " +
                                           $"{DependencyInjectionEntityAccess.Format(typeof(IEntityStore<TEntity>))} is registered.");
}

internal sealed class EntityAccessor<TEntity, TId> : EntityAccessor<TEntity> where TEntity : class
{
    public override Type IdType => typeof(TId);

    public override Type LoaderType => typeof(IEntityLoader<TEntity, TId>);

    public override async ValueTask<object?> LoadAsync(IServiceProvider services, object id, CancellationToken ct) =>
        await services.GetRequiredService<IEntityLoader<TEntity, TId>>().FindAsync((TId)id, ct);
}

/// <summary>Non-generic face of <see cref="EntityAccessor{TEntity,TId}"/>.</summary>
internal abstract class EntityAccessor
{
    public abstract Type? IdType { get; }

    public abstract Type? LoaderType { get; }

    public abstract ValueTask<object?> LoadAsync(IServiceProvider services, object id, CancellationToken ct);

    public abstract ValueTask AddAsync(IServiceProvider services, object entity, CancellationToken ct);

    public abstract ValueTask UpdateAsync(IServiceProvider services, object entity, CancellationToken ct);

    public abstract ValueTask RemoveAsync(IServiceProvider services, object entity, CancellationToken ct);
}

/// <summary>Scoped record of entities the messenger loaded or created in this scope (for collecting domain events).</summary>
public sealed class EntityTracker
{
    private readonly HashSet<object> _entities = new(ReferenceEqualityComparer.Instance);

    public IReadOnlyCollection<object> Entities => _entities;

    public void Track(object entity) => _entities.Add(entity);

    public bool IsTracked(object entity) => _entities.Contains(entity);
}

/// <summary>Builds a binding that loads an entity by the id in the message. Shared by <c>[Entity]</c> parameters and aggregate handlers.</summary>
public sealed class EntityBindingFactory(CqrsOptions options, IEntityIdResolver idResolver, IIdConverter idConverter, IEntityAccess access)
{
    public ParameterBinding? Create(HandlerDescriptor handler, Type entityType, string? explicitIdMember, bool required, BindingContext context) =>
        Create(handler, entityType, explicitIdMember, required, context, access);

    /// <param name="entityAccess">Where the entity is loaded from (sagas use their own persistence).</param>
    public ParameterBinding? Create(HandlerDescriptor handler, Type entityType, string? explicitIdMember, bool required, BindingContext context,
        IEntityAccess entityAccess)
    {
        var accessor = idResolver.Resolve(handler.MessageType, entityType, explicitIdMember);
        if (accessor is null)
        {
            var tried = explicitIdMember is not null
                ? $"'{explicitIdMember}'"
                : $"[{nameof(AggregateIdAttribute)}], '{entityType.Name}Id', 'Id'";
            context.Diagnostics.Error(CqrsDiagnosticCodes.MissingEntityId,
                $"Handler {handler} needs {entityType.Name} but message '{handler.MessageType.Name}' has no id member (tried {tried}).");
            return null;
        }

        var idType = options.EntityIdType(entityType);
        if (idType is null)
        {
            context.Diagnostics.Error(CqrsDiagnosticCodes.MissingEntityId,
                $"Cannot determine id type of entity '{entityType.Name}' (configure {nameof(CqrsOptions)}.{nameof(CqrsOptions.EntityIdType)}).");
            return null;
        }

        var convert = idConverter.CreateConverter(accessor.IdType, idType);
        if (convert is null)
        {
            context.Diagnostics.Error(CqrsDiagnosticCodes.IdConversion,
                $"Handler {handler}: cannot convert {accessor.Description} ({accessor.IdType.Name}) to {entityType.Name} id type '{idType.Name}'.");
            return null;
        }

        if (entityAccess.ValidateLoader(entityType, idType, context.IsService) is { } loaderError)
        {
            context.Diagnostics.Error(CqrsDiagnosticCodes.MissingLoader, $"Handler {handler} needs {entityType.Name}: {loaderError}");
            return null;
        }

        return async ctx =>
        {
            var rawId = accessor.GetId(ctx.Message);
            if (rawId is null)
            {
                if (required) throw new EntityNotFoundException(entityType, null);
                return null;
            }

            var entity = await entityAccess.LoadAsync(ctx.Services, entityType, idType, convert(rawId), ctx.CancellationToken);
            if (entity is null)
            {
                if (required) throw new EntityNotFoundException(entityType, rawId);
                return null;
            }

            ctx.Services.GetRequiredService<EntityTracker>().Track(entity);
            return entity;
        };
    }
}

public static class CqrsDiagnosticCodes
{
    /// <summary>A method on an aggregate looks like a handler but does not follow the convention.</summary>
    public const string SuspiciousAggregateMethod = "CQRS001";

    /// <summary>A command/query does not have exactly one handler.</summary>
    public const string SingleHandler = "CQRS002";

    /// <summary>The return type of a query handler does not match <c>IQuery&lt;TResult&gt;</c>.</summary>
    public const string QueryResult = "CQRS003";

    /// <summary>The message has no member with the entity id.</summary>
    public const string MissingEntityId = "CQRS004";

    /// <summary>The id in the message cannot be converted to the entity id type.</summary>
    public const string IdConversion = "CQRS005";

    /// <summary><see cref="IEntityLoader{TEntity,TId}"/> is missing.</summary>
    public const string MissingLoader = "CQRS006";

    /// <summary>A method on a use case looks like a listener (<c>On…</c>) but does not follow the convention.</summary>
    public const string SuspiciousUseCaseMethod = "CQRS007";

    /// <summary>Invalid use case class (e.g. an open generic type).</summary>
    public const string InvalidUseCase = "CQRS008";

    /// <summary><c>[InTransaction]</c> on a handler that does not handle an event.</summary>
    public const string InvalidInTransaction = "CQRS009";
}
