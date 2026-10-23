using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;

namespace Shop.Scenarios;

public sealed class HappyPath : Scenario
{
    public override string Title => "Happy path";

    public override string Description => "Alice buys 2× Catan: reserve stock → payment → confirmation, all inside ONE call and ONE transaction.";

    public override async Task RunAsync(ShopClient shop)
    {
        var clientId = Guid.Parse("11111111-1111-1111-1111-111111111111");
        var orderId = await shop.PlaceOrderAsync(SeedData.Alice, quantity: 2, clientOrderId: clientId);
        shop.LastConfirmedOrder = orderId;

        Narrator.Say($"client sent OrderId {Narrator.Short(clientId)}, [Generated] replaced it with {Narrator.Short(orderId)}");
        await shop.ShowStateAsync(orderId, SeedData.Alice);
        Narrator.Contrast("async saga: the caller gets back an order that is only Placed; Confirmed comes later, after 4 asynchronous " +
                          "hops (each its own transaction) — plus a scheduled payment timeout that has to be cancelled.");
    }
}
