using Hobbyo.Messenger.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Shop.Modules.Inventory.Domain;
using Shop.Modules.Ordering.Application.Sagas;
using Shop.Modules.Ordering.Domain;
using Shop.Modules.Payments.Domain;

namespace Shop.Infrastructure.Persistence.Configurations;

internal sealed class OrderConfiguration : IEntityTypeConfiguration<Order>
{
    public void Configure(EntityTypeBuilder<Order> builder)
    {
        builder.ToTable("Orders");
        builder.Property(o => o.Status).HasConversion<string>();
        builder.OwnsMany(o => o.Lines, lines => lines.ToJson());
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

internal sealed class OrderSagaConfiguration : IEntityTypeConfiguration<OrderSaga>
{
    public void Configure(EntityTypeBuilder<OrderSaga> builder)
    {
        builder.ToTable("OrderSagas");
        builder.OwnsMany(s => s.Lines, lines => lines.ToJson());
        builder.HasSagaVersion(); // optimistic concurrency for the entity store (the JSON store has it built in)
    }
}
