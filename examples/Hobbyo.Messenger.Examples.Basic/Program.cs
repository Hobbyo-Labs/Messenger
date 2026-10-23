using System.Globalization;
using CoffeeShop.Infrastructure.Messaging;
using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Scenarios;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

// The Hobbyo.Messenger core on its own (no CQRS): a coffee shop.
// Handlers are classes with [Handler] and Handle/HandleAsync methods; the configuration lives in MessagingSetup.

CultureInfo.DefaultThreadCurrentCulture = CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.ClearProviders(); // handlers and middleware write the output via Narrator
builder.Services.AddCoffeeShop();

using var host = builder.Build();
await host.StartAsync();

var shop = new ShopClient(host.Services);
Scenario[] scenarios =
[
    new PlaceOrderScenario(),
    new MetadataScenario(),
    new RootOnlyMiddlewareScenario(),
    new NothingSentOnFailureScenario(),
    new ErrorPolicyScenario(),
    new SchedulingScenario(),
    new StartupValidationScenario(),
];

foreach (var scenario in scenarios)
{
    Narrator.Step(scenario.Title, scenario.Description);
    await scenario.RunAsync(shop);
}

await host.StopAsync();
Console.WriteLine();
