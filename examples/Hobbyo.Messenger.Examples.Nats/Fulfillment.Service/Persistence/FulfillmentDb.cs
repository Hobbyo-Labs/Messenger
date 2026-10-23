using Microsoft.EntityFrameworkCore;
using Shop.Contracts;
using Shop.Fulfillment.Inventory;
using Shop.Fulfillment.Payments;
using Shop.Fulfillment.Shipping;
using Shop.Platform;

namespace Shop.Fulfillment.Persistence;

public sealed class FulfillmentDb(DbContextOptions<FulfillmentDb> options) : DbContext(options)
{
    public DbSet<Product> Products => Set<Product>();
    public DbSet<Wallet> Wallets => Set<Wallet>();
    public DbSet<Shipment> Shipments => Set<Shipment>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Product>().ToTable("products");
        modelBuilder.Entity<Wallet>().ToTable("wallets");
        modelBuilder.Entity<Shipment>(shipment =>
        {
            shipment.ToTable("shipments");
            shipment.HasKey(s => s.OrderId);
            shipment.Ignore(s => s.InOrder);
        });
        modelBuilder.AddShopMessagingTables();
    }

    /// <summary>Demo data on the first start (directly through EF — the seeding events are not published).</summary>
    public async Task SeedAsync()
    {
        if (await Products.AnyAsync()) return;

        Products.Add(Product.List(DemoData.Catan, "Catan", 900, stock: 100));
        Wallets.AddRange(
            Wallet.Open(DemoData.Alice, "Alice", 100_000),
            Wallet.Open(DemoData.Bob, "Bob", 100),
            Wallet.Open(DemoData.Carol, "Carol", 100_000, Wallet.LegacyProvider));
        await SaveChangesAsync();
    }
}
