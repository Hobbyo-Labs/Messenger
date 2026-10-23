using Microsoft.EntityFrameworkCore;
using Shop.Ordering.Domain;
using Shop.Platform;

namespace Shop.Ordering.Persistence;

public sealed class OrderingDb(DbContextOptions<OrderingDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(order =>
        {
            order.ToTable("orders");
            order.Property(o => o.Status).HasConversion<string>();
        });
        modelBuilder.AddShopMessagingTables();
    }
}
