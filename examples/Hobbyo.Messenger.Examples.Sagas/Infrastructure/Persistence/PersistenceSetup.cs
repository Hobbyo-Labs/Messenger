using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Shop.Modules.Inventory.Domain;
using Shop.Modules.Payments.Domain;

namespace Shop.Infrastructure.Persistence;

/// <summary>
/// SQLite in-memory: real transactions (the EF InMemory provider ignores them).
/// The database lives as long as the "keeper" connection stays open.
/// </summary>
public sealed class InMemoryDatabase(SqliteConnection keeper) : IAsyncDisposable
{
    public string ConnectionString => keeper.ConnectionString;

    public static async Task<InMemoryDatabase> OpenAsync(string name)
    {
        var keeper = new SqliteConnection($"Data Source={name};Mode=Memory;Cache=Shared");
        await keeper.OpenAsync();
        return new InMemoryDatabase(keeper);
    }

    public ValueTask DisposeAsync() => keeper.DisposeAsync();
}

public static class PersistenceSetup
{
    public static IServiceCollection AddShopPersistence(this IServiceCollection services, string connectionString) =>
        services.AddDbContext<ShopDbContext>(o => o.UseSqlite(connectionString));
}

public static class SeedData
{
    public static readonly Guid Alice = Guid.Parse("0199aaaa-0000-7000-8000-000000000001");
    public static readonly Guid Bob = Guid.Parse("0199aaaa-0000-7000-8000-000000000002");
    public static readonly Guid Carol = Guid.Parse("0199aaaa-0000-7000-8000-000000000003");
    public static readonly Guid Catan = Guid.Parse("0199aaaa-0000-7000-8000-0000000000c1");
    public static readonly Guid Carcassonne = Guid.Parse("0199aaaa-0000-7000-8000-0000000000c2");
    public static readonly Guid Dixit = Guid.Parse("0199aaaa-0000-7000-8000-0000000000c3");

    public static async Task InitializeAsync(IServiceProvider services)
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        await db.Database.EnsureCreatedAsync();

        // Seeding bypasses the messenger, so the creation events are simply dropped.
        db.Products.AddRange(
            Product.List(Catan, "Catan", price: 900, stock: 5),
            Product.List(Carcassonne, "Carcassonne", price: 700, stock: 4),
            Product.List(Dixit, "Dixit", price: 800, stock: 2));
        db.Wallets.AddRange(Wallet.Open(Alice, "Alice", 5000), Wallet.Open(Bob, "Bob", 100), Wallet.Open(Carol, "Carol", 5000));
        await db.SaveChangesAsync();
    }
}
