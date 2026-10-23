using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Shop.Modules.Customers.Application.Projections;
using Shop.Modules.Customers.Contracts;
using Shop.Modules.Customers.Domain;
using Shop.Modules.Inventory.Domain;
using Shop.Modules.Payments.Domain;

namespace Shop.Infrastructure.Persistence;

/// <summary>
/// SQLite in-memory: real transactions (the EF InMemory provider ignores them, so the rollback would be fake).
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

/// <summary>The same starting data as in the Sagas example.</summary>
public static class SeedData
{
    public static readonly Guid Alice = Guid.Parse("0199aaaa-0000-7000-8000-000000000001");
    public static readonly Guid Bob = Guid.Parse("0199aaaa-0000-7000-8000-000000000002");
    public static readonly Guid Catan = Guid.Parse("0199aaaa-0000-7000-8000-0000000000c1");

    public static async Task InitializeAsync(IServiceProvider services)
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        await db.Database.EnsureCreatedAsync();

        // Seeding bypasses the messenger, so the creation events are simply dropped — and the e-mail index is filled by hand.
        db.Products.Add(Product.List(Catan, "Catan", price: 900, stock: 5));
        db.Wallets.AddRange(Wallet.Open(Alice, "Alice", 5000), Wallet.Open(Bob, "Bob", 100));
        db.Customers.AddRange(
            Customer.Handle(new RegisterCustomer(Alice, "Alice", "alice@shop.test")),
            Customer.Handle(new RegisterCustomer(Bob, "Bob", "bob@shop.test")));
        db.CustomerEmails.AddRange(
            new CustomerEmail { Email = "alice@shop.test", CustomerId = Alice },
            new CustomerEmail { Email = "bob@shop.test", CustomerId = Bob });
        await db.SaveChangesAsync();
    }
}
