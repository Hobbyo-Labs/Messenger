using System.Globalization;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Shop.Infrastructure.Messaging;
using Shop.Infrastructure.Output;
using Shop.Infrastructure.Persistence;
using Shop.Scenarios;

// The same shop as the Sagas example — but PlaceOrder is a use case: every step runs synchronously in ONE transaction.
// An exception anywhere rolls everything back, so there are no compensations.
CultureInfo.DefaultThreadCurrentCulture = CultureInfo.InvariantCulture;

await using var database = await InMemoryDatabase.OpenAsync("usecases-example");

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.ClearProviders(); // the output comes from middleware and handlers via Narrator
builder.Services
    .AddShopPersistence(database.ConnectionString)
    .AddShopMessaging();

using var host = builder.Build();
await SeedData.InitializeAsync(host.Services);
await host.StartAsync();

var shop = new ShopClient(host.Services);
Scenario[] scenarios =
[
    // the same four scenarios as in the Sagas example…
    new HappyPath(), new OutOfStock(), new PaymentDeclined(), new GatewayOutage(),
    // …and what a single transaction gives you on top
    new ReadYourWrites(), new DuplicateEmail(), new QueryWithEntity(), new InvalidInput(), new AnonymousCustomer(),
];
foreach (var scenario in scenarios)
{
    Narrator.Scenario(scenario.Title, scenario.Description);
    await scenario.RunAsync(shop);
}

await host.StopAsync();
