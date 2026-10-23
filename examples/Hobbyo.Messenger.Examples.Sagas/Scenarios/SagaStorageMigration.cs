using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Ordering.Application.Sagas;
using Shop.Modules.Ordering.Contracts;

namespace Shop.Scenarios;

/// <summary>
/// A deployment changes where <see cref="OrderSaga"/> is stored: from the generic JSON table to its own table with columns.
/// Running sagas move lazily ("read the old store too, write only the new one, delete from the old one" — in one transaction)
/// and the rest in bulk. Two hosts over the same database stand for the two deployments.
/// </summary>
public static class SagaStorageMigration
{
    public const string Title = "Deployment: saga storage JSON table → own table (lazy + bulk migration)";

    public const string Description =
        "Two payments get stuck in the JSON store. The next deployment stores OrderSaga in its own table and migrates from the JSON one.";

    /// <summary>
    /// The next deployment's configuration. On the saga itself the same reads
    /// <c>[EntitySagaStorage(MigrateFrom = SagaStorageKinds.Json)]</c> — here it is configuration, because both "deployments" share one codebase.
    /// </summary>
    public static void NextDeploymentStorage(SagaStoreOptions storage) =>
        storage.For<OrderSaga>().UseEntityStore().MigrateFrom(s => s.JsonStore());

    public static async Task RunAsync(IHost current, Func<IHost> nextDeployment)
    {
        // Deployment 1: the gateway is down, two orders end with their saga waiting for the payment (JSON store).
        var shop = new ShopClient(current.Services);
        shop.Gateway.IsDown = true;
        var first = await shop.PlaceOrderAsync(SeedData.Carol, (SeedData.Carcassonne, 1));
        var second = await shop.PlaceOrderAsync(SeedData.Carol, (SeedData.Catan, 1));
        await ShowStoresAsync(shop, "deployment 1");
        await ShowJsonRowAsync(shop);

        await current.StopAsync(); // the old deployment goes away before the payment timeouts fire
        current.Dispose();

        // Deployment 2: OrderSaga lives in its own table, the JSON table is only read from (and cleaned up).
        using var next = nextDeployment();
        await next.StartAsync();
        shop = new ShopClient(next.Services);
        shop.Gateway.IsDown = true;
        await ShowStoresAsync(shop, "deployment 2 started");

        Narrator.Trace("… support retries the first payment (gateway still down): the saga is read from JSON, saved to its table");
        await shop.SendAsync(new RetryPayment(first));
        await ShowStoresAsync(shop, "after the lazy move");
        await shop.ShowStateAsync(first);

        var moved = await next.Services.GetRequiredService<ISagaMigrator>()
            .MigrateAsync<OrderSaga>(SagaStoreDescriptor.Json(), SagaStoreDescriptor.Entity());
        Narrator.Trace($"… bulk migration moved {moved} saga(s)");
        await ShowStoresAsync(shop, "after the bulk migration");

        Narrator.Trace("… the gateway is back, support retries both payments");
        shop.Gateway.IsDown = false;
        await shop.SendAsync(new RetryPayment(first));
        await shop.SendAsync(new RetryPayment(second));
        await shop.ShowStateAsync(second);
        await ShowStoresAsync(shop, "done");

        await next.StopAsync();
    }

    private static async Task ShowStoresAsync(ShopClient shop, string when)
    {
        var migrator = shop.Services.GetRequiredService<ISagaMigrator>();
        var json = await migrator.CountAsync(typeof(OrderSaga), SagaStoreDescriptor.Json());
        var entity = await migrator.CountAsync(typeof(OrderSaga), SagaStoreDescriptor.Entity());
        Narrator.Result($"{when}: running OrderSagas — JSON table saga_state: {json}, table OrderSagas: {entity}");
    }

    private static async Task ShowJsonRowAsync(ShopClient shop)
    {
        await using var scope = shop.Services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<ShopDbContext>();
        // SagaType is the saga's stable identity ("ordering.order-saga", by the convention in MessagingSetup), not its CLR name
        var row = await db.Database.SqlQueryRaw<string>("SELECT \"SagaType\" || ' ' || \"State\" AS \"Value\" FROM \"saga_state\"").FirstAsync();
        Narrator.Trace($"saga_state row: {(row.Length > 110 ? row[..110] + "…" : row)}");
    }
}
