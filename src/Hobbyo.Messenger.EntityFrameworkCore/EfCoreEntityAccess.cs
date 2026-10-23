using System.Reflection;
using Hobbyo.Messenger.Cqrs.Entities;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore;

/// <summary>
/// Entities exposed by <typeparamref name="TDbContext"/> as a <c>DbSet&lt;T&gt;</c> are loaded via <c>FindAsync</c>,
/// added via <c>Add</c> and removed via <c>Remove</c>; update is a no-op (change tracking, saved by <see cref="TransactionMiddleware{TDbContext}"/>).
/// Other types are delegated to <see cref="DependencyInjectionEntityAccess"/> (<c>IEntityLoader</c>/<c>IEntityStore</c> from DI).
/// </summary>
public sealed class EfCoreEntityAccess<TDbContext> : IEntityAccess where TDbContext : DbContext
{
    private static readonly HashSet<Type> EntityTypes = typeof(TDbContext)
        .GetProperties(BindingFlags.Public | BindingFlags.Instance)
        .Where(p => p.PropertyType.IsGenericType && p.PropertyType.GetGenericTypeDefinition() == typeof(DbSet<>))
        .Select(p => p.PropertyType.GetGenericArguments()[0])
        .ToHashSet();

    private readonly DependencyInjectionEntityAccess _fallback = new();

    public static bool IsEntity(Type type) => EntityTypes.Contains(type);

    public string? ValidateLoader(Type entityType, Type idType, IServiceProviderIsService isService) =>
        IsEntity(entityType) ? null : _fallback.ValidateLoader(entityType, idType, isService);

    public async ValueTask<object?> LoadAsync(IServiceProvider services, Type entityType, Type idType, object id, CancellationToken cancellationToken) =>
        IsEntity(entityType)
            ? await Db(services).FindAsync(entityType, [id], cancellationToken)
            : await _fallback.LoadAsync(services, entityType, idType, id, cancellationToken);

    public ValueTask AddAsync(IServiceProvider services, object entity, CancellationToken cancellationToken)
    {
        if (!IsEntity(entity.GetType())) return _fallback.AddAsync(services, entity, cancellationToken);

        Db(services).Add(entity);
        return ValueTask.CompletedTask;
    }

    public ValueTask UpdateAsync(IServiceProvider services, object entity, CancellationToken cancellationToken) =>
        IsEntity(entity.GetType()) ? ValueTask.CompletedTask : _fallback.UpdateAsync(services, entity, cancellationToken);

    public ValueTask RemoveAsync(IServiceProvider services, object entity, CancellationToken cancellationToken)
    {
        if (!IsEntity(entity.GetType())) return _fallback.RemoveAsync(services, entity, cancellationToken);

        Db(services).Remove(entity);
        return ValueTask.CompletedTask;
    }

    private static TDbContext Db(IServiceProvider services) => services.GetRequiredService<TDbContext>();
}
