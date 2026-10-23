using Hobbyo.Messenger.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Shop.Modules.Inventory.Domain;
using Shop.Modules.Ordering.Application.Sagas;
using Shop.Modules.Ordering.Domain;
using Shop.Modules.Payments.Domain;

namespace Shop.Infrastructure.Persistence;

public sealed class ShopDbContext(DbContextOptions<ShopDbContext> options) : DbContext(options)
{
    // Entities must be public DbSet<T> properties — that is how the EF integration knows what to load from the DB.
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<Product> Products => Set<Product>();
    public DbSet<Wallet> Wallets => Set<Wallet>();

    /// <summary>
    /// Sagas live in the generic JSON table by default (mapped below). This table with its own columns is the target of the
    /// storage-migration scenario (the "next deployment" moves <see cref="OrderSaga"/> here).
    /// </summary>
    public DbSet<OrderSaga> OrderSagas => Set<OrderSaga>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddMessengerSagaState(); // the generic JSON saga table "saga_state" (pass "bus.saga_state", stateColumnType: "jsonb" on Postgres)
        modelBuilder.ApplyConfigurationsFromAssembly(typeof(ShopDbContext).Assembly);
    }
}
