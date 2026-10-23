using Microsoft.EntityFrameworkCore;
using Shop.Modules.Customers.Application.Projections;
using Shop.Modules.Customers.Domain;
using Shop.Modules.Inventory.Domain;
using Shop.Modules.Ordering.Application.Projections;
using Shop.Modules.Ordering.Domain;
using Shop.Modules.Payments.Domain;

namespace Shop.Infrastructure.Persistence;

public sealed class ShopDbContext(DbContextOptions<ShopDbContext> options) : DbContext(options)
{
    // Entities must be public DbSet<T> properties — that is how the EF integration knows what to load from the DB.
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<Product> Products => Set<Product>();
    public DbSet<Wallet> Wallets => Set<Wallet>();
    public DbSet<Customer> Customers => Set<Customer>();

    // Read models maintained by [InTransaction] projections. No saga table — there is no saga.
    public DbSet<MyOrderRow> MyOrders => Set<MyOrderRow>();
    public DbSet<CustomerEmail> CustomerEmails => Set<CustomerEmail>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.ApplyConfigurationsFromAssembly(typeof(ShopDbContext).Assembly);
}
