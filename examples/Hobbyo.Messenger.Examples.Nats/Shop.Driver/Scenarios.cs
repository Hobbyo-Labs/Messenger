using Shop.Contracts;

namespace Shop.Driver;

/// <summary>The demo scenarios. Each prints what happened and checks the expected outcome (the exit code reports failures).</summary>
public static class Scenarios
{
    private static bool _ok = true;

    public static async Task<bool> RunAsync(ShopApi api, TimeSpan timeout)
    {
        Header("1. Happy path across services: Ordering → (NATS) → Fulfillment → (NATS) → Ordering");
        var stockBefore = (await api.GetStockAsync(DemoData.Catan))!;
        var happy = await api.PlaceOrderAsync(DemoData.Alice, DemoData.Catan, 2);
        Line($"placed order {Short(happy)} (2× Catan for Alice) — the HTTP call returned right after Ordering's commit");
        var confirmed = await api.WaitForOutcomeAsync(happy, timeout);
        var stock = (await api.GetStockAsync(DemoData.Catan))!;
        Line($"order: {confirmed.Status}, payment {confirmed.PaymentReference} | Catan available {stockBefore.Available} → {stock.Available}");
        Expect(confirmed.Status == "Confirmed" && stock.Available == stockBefore.Available - 2, "order confirmed and stock reserved");

        Header("2. Payment declined → compensation in the other service");
        stockBefore = stock;
        var declined = await api.PlaceOrderAsync(DemoData.Bob, DemoData.Catan, 1);
        var cancelled = await api.WaitForOutcomeAsync(declined, timeout);
        stock = await WaitForStockAsync(api, stockBefore.Available, timeout); // ReleaseStock is processed after the cancel
        Line($"order {Short(declined)}: {cancelled.Status} ({cancelled.CancelReason})");
        Line($"Catan available {stockBefore.Available} → {stock.Available}: the saga sent ReleaseStock to Fulfillment (no shared transaction to roll back)");
        Expect(cancelled.Status == "Cancelled" && stock.Available == stockBefore.Available, "order cancelled and the reservation released");

        Header("3. Upcasting: a producer still publishes PaymentCompleted v1, Ordering only knows v2");
        var legacy = await api.PlaceOrderAsync(DemoData.Carol, DemoData.Catan, 1);
        var upcast = await api.WaitForOutcomeAsync(legacy, timeout);
        Line($"Carol pays through '{(await api.GetWalletAsync(DemoData.Carol))!.Provider}', whose adapter still emits v1 (no PaymentReference)");
        Line($"order {Short(legacy)}: {upcast.Status}, payment reference filled in by the v1 → v2 JSON upcaster: {upcast.PaymentReference}");
        Expect(upcast.Status == "Confirmed" && upcast.PaymentReference?.StartsWith("legacy-") == true, "v1 message upcast and processed");

        Header("4. Ordering by key: 10 address changes of one order, processed in order on the other side");
        for (var revision = 1; revision <= 10; revision++)
            await api.ChangeAddressAsync(happy, $"Main Street {revision}");
        var shipment = await WaitForShipmentAsync(api, happy, 10, timeout);
        Line($"Fulfillment received revisions [{string.Join(", ", shipment.ReceivedRevisions)}] → final address '{shipment.Address}'");
        Line("each handler waits a random 0–40 ms and the consumer runs in parallel — [OrderedBy(OrderId)] keeps one order's changes in sequence");
        Expect(shipment.InOrder && shipment.Address == "Main Street 10", "changes processed in order, the latest address wins");

        Console.WriteLine();
        Console.WriteLine(_ok ? "All scenarios passed." : "Some scenarios FAILED.");
        Console.WriteLine("Flow per order across both services: docker compose logs ordering fulfillment | grep 'corr <id>'");
        return _ok;
    }

    private static async Task<StockView> WaitForStockAsync(ShopApi api, int available, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            var stock = (await api.GetStockAsync(DemoData.Catan))!;
            if (stock.Available == available || DateTime.UtcNow > deadline) return stock;
            await Task.Delay(200);
        }
    }

    private static async Task<ShipmentView> WaitForShipmentAsync(ShopApi api, Guid orderId, int revisions, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            var shipment = await api.GetShipmentAsync(orderId);
            if (shipment?.ReceivedRevisions.Count >= revisions) return shipment;
            if (DateTime.UtcNow > deadline) throw new TimeoutException($"Shipment of {orderId} received {shipment?.ReceivedRevisions.Count ?? 0} changes.");
            await Task.Delay(200);
        }
    }

    private static void Header(string text) => Console.WriteLine($"\n━━ {text}");

    private static void Line(string text) => Console.WriteLine($"   {text}");

    private static void Expect(bool condition, string what)
    {
        Console.WriteLine(condition ? $"   ✔ {what}" : $"   ✖ expected: {what}");
        _ok &= condition;
    }

    private static string Short(Guid id) => id.ToString()[^6..];
}
