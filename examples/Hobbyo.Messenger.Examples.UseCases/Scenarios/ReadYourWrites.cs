using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Application.Projections;
using Shop.Modules.Ordering.Application.Queries;

namespace Shop.Scenarios;

public sealed class ReadYourWrites : Scenario
{
    public override string Title => "Read-your-writes — the [InTransaction] \"my orders\" list is up to date immediately";

    public override string Description => "Alice orders one more and the very next request loads her order list page.";

    public override async Task RunAsync(ShopClient shop)
    {
        await shop.PlaceOrderAsync(SeedData.Alice, quantity: 1);
        var orders = await shop.RequestAsync(SeedData.Alice, bus => bus.InvokeAsync<IReadOnlyList<MyOrderRow>>(new GetMyOrders()));

        foreach (var row in orders ?? [])
            Narrator.Result($"my orders: {Narrator.Short(row.OrderId)}  {row.Quantity}× {row.Product}  {row.Amount:0.##}  {row.Status}");
        Narrator.Contrast("with an async projection the page right after \"Place order\" could still miss the new order " +
                          "(or show it as Placed) until the queue catches up.");
    }
}
