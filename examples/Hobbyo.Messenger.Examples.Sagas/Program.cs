using System.Globalization;
using Microsoft.Extensions.Hosting;
using Shop.Infrastructure;
using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Scenarios;

// Order → saga (stock → payment) with compensations; every step is asynchronous and has its own transaction.
CultureInfo.DefaultThreadCurrentCulture = CultureInfo.InvariantCulture;

await using var database = await InMemoryDatabase.OpenAsync("sagas-example");

var host = ShopHost.Build(database.ConnectionString);
await SeedData.InitializeAsync(host.Services);
await host.StartAsync();

var shop = new ShopClient(host.Services);
Scenario[] scenarios = [new HappyPath(), new OutOfStock(), new PaymentDeclined(), new GatewayOutage(), new FanIn(), new FanInPartialFailure()];
foreach (var scenario in scenarios)
{
    Narrator.Scenario(scenario.Title, scenario.Description);
    await scenario.RunAsync(shop);
}

// The last scenario replaces the host with the "next deployment" (same database, different saga storage).
Narrator.Scenario(SagaStorageMigration.Title, SagaStorageMigration.Description);
await SagaStorageMigration.RunAsync(host, () => ShopHost.Build(database.ConnectionString, SagaStorageMigration.NextDeploymentStorage));
