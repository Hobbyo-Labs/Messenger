using System.Collections.Concurrent;
using System.Reflection;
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

public sealed class DependencyInjectionEntityAccess : IEntityAccess
{
    private delegate ValueTask<object?> LoadDelegate(IServiceProvider services, object id, CancellationToken cancellationToken);
    private delegate ValueTask StoreDelegate(IServiceProvider services, object entity, CancellationToken cancellationToken);

    private readonly ConcurrentDictionary<(Type, Type), LoadDelegate> _loaders = new();
    private readonly ConcurrentDictionary<Type, (StoreDelegate Add, StoreDelegate Update, StoreDelegate Remove)> _stores = new();

    public string? ValidateLoader(Type entityType, Type idType, IServiceProviderIsService isService)
    {
        var loader = typeof(IEntityLoader<,>).MakeGenericType(entityType, idType);
        return isService.IsService(loader) ? null : $"No {Format(loader)} is registered.";
    }

    public ValueTask<object?> LoadAsync(IServiceProvider services, Type entityType, Type idType, object id, CancellationToken cancellationToken) =>
        _loaders.GetOrAdd((entityType, idType), key => Generic<LoadDelegate>(nameof(Load), key.Item1, key.Item2))(services, id, cancellationToken);

    public ValueTask AddAsync(IServiceProvider services, object entity, CancellationToken cancellationToken) =>
        Store(entity.GetType()).Add(services, entity, cancellationToken);

    public ValueTask UpdateAsync(IServiceProvider services, object entity, CancellationToken cancellationToken) =>
        Store(entity.GetType()).Update(services, entity, cancellationToken);

    public ValueTask RemoveAsync(IServiceProvider services, object entity, CancellationToken cancellationToken) =>
        Store(entity.GetType()).Remove(services, entity, cancellationToken);

    private (StoreDelegate Add, StoreDelegate Update, StoreDelegate Remove) Store(Type entityType) => _stores.GetOrAdd(entityType, type =>
        (Generic<StoreDelegate>(nameof(Add), type), Generic<StoreDelegate>(nameof(Update), type), Generic<StoreDelegate>(nameof(Remove), type)));

    private static async ValueTask<object?> Load<TEntity, TId>(IServiceProvider services, object id, CancellationToken ct) where TEntity : class =>
        await services.GetRequiredService<IEntityLoader<TEntity, TId>>().FindAsync((TId)id, ct);

    private static ValueTask Add<TEntity>(IServiceProvider services, object entity, CancellationToken ct) where TEntity : class =>
        services.GetService<IEntityStore<TEntity>>() is { } store
            ? store.AddAsync((TEntity)entity, ct)
            : throw new MessengerException($"Handler returned a new {typeof(TEntity).Name}, but no {Format(typeof(IEntityStore<TEntity>))} is registered.");

    private static ValueTask Update<TEntity>(IServiceProvider services, object entity, CancellationToken ct) where TEntity : class =>
        services.GetService<IEntityStore<TEntity>>()?.UpdateAsync((TEntity)entity, ct) ?? ValueTask.CompletedTask;

    private static ValueTask Remove<TEntity>(IServiceProvider services, object entity, CancellationToken ct) where TEntity : class =>
        services.GetService<IEntityStore<TEntity>>() is { } store
            ? store.RemoveAsync((TEntity)entity, ct)
            : throw new MessengerException($"Cannot remove {typeof(TEntity).Name}: no {Format(typeof(IEntityStore<TEntity>))} is registered.");

    private static TDelegate Generic<TDelegate>(string method, params Type[] typeArguments) where TDelegate : Delegate =>
        typeof(DependencyInjectionEntityAccess).GetMethod(method, BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(typeArguments)
            .CreateDelegate<TDelegate>();

    internal static string Format(Type type) => type.IsGenericType
        ? $"{type.Name[..type.Name.IndexOf('`')]}<{string.Join(", ", type.GetGenericArguments().Select(Format))}>"
        : type.Name;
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
