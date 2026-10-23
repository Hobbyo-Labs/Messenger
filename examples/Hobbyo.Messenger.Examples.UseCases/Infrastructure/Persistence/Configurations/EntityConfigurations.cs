using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Shop.Modules.Customers.Application.Projections;
using Shop.Modules.Customers.Domain;
using Shop.Modules.Inventory.Domain;
using Shop.Modules.Ordering.Application.Projections;
using Shop.Modules.Ordering.Domain;
using Shop.Modules.Payments.Domain;

namespace Shop.Infrastructure.Persistence.Configurations;

internal sealed class OrderConfiguration : IEntityTypeConfiguration<Order>
{
    public void Configure(EntityTypeBuilder<Order> builder)
    {
        builder.ToTable("Orders");
        builder.Property(o => o.Status).HasConversion<string>();
    }
}

internal sealed class ProductConfiguration : IEntityTypeConfiguration<Product>
{
    public void Configure(EntityTypeBuilder<Product> builder)
    {
        builder.ToTable("Products");
        builder.Property(p => p.Name).HasMaxLength(200);
    }
}

internal sealed class WalletConfiguration : IEntityTypeConfiguration<Wallet>
{
    public void Configure(EntityTypeBuilder<Wallet> builder) => builder.ToTable("Wallets");
}

internal sealed class CustomerConfiguration : IEntityTypeConfiguration<Customer>
{
    public void Configure(EntityTypeBuilder<Customer> builder) => builder.ToTable("Customers");
}

internal sealed class MyOrderConfiguration : IEntityTypeConfiguration<MyOrderRow>
{
    public void Configure(EntityTypeBuilder<MyOrderRow> builder)
    {
        builder.ToTable("my_orders");
        builder.HasKey(r => r.OrderId);
        builder.HasIndex(r => r.CustomerId);
    }
}

internal sealed class CustomerEmailConfiguration : IEntityTypeConfiguration<CustomerEmail>
{
    public void Configure(EntityTypeBuilder<CustomerEmail> builder)
    {
        builder.ToTable("customer_emails");
        builder.HasKey(e => e.Email); // primary key = unique constraint
    }
}
