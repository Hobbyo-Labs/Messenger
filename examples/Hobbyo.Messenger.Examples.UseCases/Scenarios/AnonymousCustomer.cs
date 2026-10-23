using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Application.UseCases;

namespace Shop.Scenarios;

public sealed class AnonymousCustomer : Scenario
{
    public override string Title => "Authorization at the entry point only (ctx.IsRoot)";

    public override string Description => "Nobody is signed in.";

    public override async Task RunAsync(ShopClient shop)
    {
        await shop.RequestAsync(null, bus => bus.InvokeAsync<Guid>(new PlaceOrder(Guid.Empty, SeedData.Catan, Quantity: 1)));
        Narrator.Say("(in the happy path the nested ChargePayment — also IRequiresLogin — was not authorized again)");
    }
}
