using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Application.UseCases;

namespace Shop.Scenarios;

public sealed class InvalidInput : Scenario
{
    public override string Title => "Validation — invalid input stops before the transaction";

    public override string Description => "No product, zero pieces.";

    public override Task RunAsync(ShopClient shop) =>
        shop.RequestAsync(SeedData.Alice, bus => bus.InvokeAsync<Guid>(new PlaceOrder(Guid.Empty, Guid.Empty, Quantity: 0)));
}
