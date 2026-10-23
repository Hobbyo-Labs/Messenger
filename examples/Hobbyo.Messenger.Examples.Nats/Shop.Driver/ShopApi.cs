using System.Net.Http.Json;

namespace Shop.Driver;

public record OrderView(Guid Id, string Status, string? CancelReason, string? PaymentReference, string? DeliveryAddress, int AddressRevision);

public record StockView(string Name, int Available, int Reserved);

public record WalletView(string Owner, decimal Balance, string Provider);

public record ShipmentView(string Address, List<int> ReceivedRevisions, bool InOrder);

/// <summary>HTTP client of both services — the driver never touches NATS or the databases.</summary>
public sealed class ShopApi(HttpClient ordering, HttpClient fulfillment)
{
    public static ShopApi FromEnvironment() => new(
        new HttpClient { BaseAddress = new Uri(Environment.GetEnvironmentVariable("ORDERING_URL") ?? "http://localhost:5101") },
        new HttpClient { BaseAddress = new Uri(Environment.GetEnvironmentVariable("FULFILLMENT_URL") ?? "http://localhost:5102") });

    public async Task WaitUntilUpAsync(TimeSpan timeout, bool orderingOnly = false)
    {
        var deadline = DateTime.UtcNow + timeout;
        foreach (var client in orderingOnly ? [ordering] : new[] { ordering, fulfillment })
        {
            while (true)
            {
                try
                {
                    if ((await client.GetAsync("/health")).IsSuccessStatusCode) break;
                }
                catch (HttpRequestException) { }

                if (DateTime.UtcNow > deadline) throw new TimeoutException($"{client.BaseAddress} did not start in time.");
                await Task.Delay(500);
            }
        }
    }

    public async Task<Guid> PlaceOrderAsync(Guid customerId, Guid productId, int quantity)
    {
        var response = await ordering.PostAsJsonAsync("/orders", new { customerId, productId, quantity });
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<PlacedOrder>())!.OrderId;
    }

    public Task<OrderView?> GetOrderAsync(Guid id) => ordering.GetFromJsonAsync<OrderView>($"/orders/{id}");

    public async Task ChangeAddressAsync(Guid id, string address) =>
        (await ordering.PostAsJsonAsync($"/orders/{id}/address", new { address })).EnsureSuccessStatusCode();

    public async Task<int> PendingOutboxAsync() => (await ordering.GetFromJsonAsync<PendingRows>("/diagnostics/outbox"))!.Pending;

    public Task<StockView?> GetStockAsync(Guid productId) => fulfillment.GetFromJsonAsync<StockView>($"/stock/{productId}");

    public Task<WalletView?> GetWalletAsync(Guid customerId) => fulfillment.GetFromJsonAsync<WalletView>($"/wallets/{customerId}");

    public async Task<ShipmentView?> GetShipmentAsync(Guid orderId)
    {
        var response = await fulfillment.GetAsync($"/shipments/{orderId}");
        return response.IsSuccessStatusCode ? await response.Content.ReadFromJsonAsync<ShipmentView>() : null;
    }

    /// <summary>Polls until the order leaves <c>Placed</c> — the saga runs asynchronously across both services.</summary>
    public async Task<OrderView> WaitForOutcomeAsync(Guid id, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            var order = await GetOrderAsync(id);
            if (order is { Status: not "Placed" }) return order;
            if (DateTime.UtcNow > deadline) throw new TimeoutException($"Order {id} is still {order?.Status} after {timeout}.");
            await Task.Delay(200);
        }
    }

    private sealed record PlacedOrder(Guid OrderId);

    private sealed record PendingRows(int Pending);
}
