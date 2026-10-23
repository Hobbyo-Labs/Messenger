using CoffeeShop.Diagnostics;
using CoffeeShop.Infrastructure.Output;
using Hobbyo.Messenger;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace CoffeeShop.Scenarios;

public sealed class StartupValidationScenario : Scenario
{
    public override string Title => "Startup validation";

    public override string Description =>
        "A second host with the BrokenHandlers class: a typo in a handler name, an unregistered dependency, " +
        "a read-only [Generated] id and an unconvertible [FromMetadata] parameter.";

    public override async Task RunAsync(ShopClient shop)
    {
        var broken = Host.CreateApplicationBuilder();
        broken.Logging.ClearProviders();
        broken.Services.AddMessenger(o => o.Discovery.ClearConventions().AddHandler(typeof(BrokenHandlers)));

        using var host = broken.Build();
        try
        {
            await host.StartAsync();
        }
        catch (MessengerConfigurationException ex)
        {
            foreach (var error in ex.Errors)
                Narrator.Problem(error);
        }
    }
}
