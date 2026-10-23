using CoffeeShop.Infrastructure.Output;
using CoffeeShop.Maintenance;
using Hobbyo.Messenger.ErrorHandling;
using Microsoft.Extensions.DependencyInjection;

namespace CoffeeShop.Scenarios;

public sealed class ErrorPolicyScenario : Scenario
{
    public override string Title => "Error policy: retry and dead letter";

    public override string Description =>
        "DescaleMachine: On<MachineBusyException>().Retry(3) — fails twice, succeeds the third time. RepairGrinder: Retry(2).ThenDeadLetter().";

    public override async Task RunAsync(ShopClient shop)
    {
        await shop.Tracker.TrackAsync(() => shop.AsAsync("maintenance", true, async bus =>
        {
            await bus.SendAsync(new DescaleMachine());
            await bus.SendAsync(new RepairGrinder());
        }));

        var deadLetters = (InMemoryDeadLetterQueue)shop.Services.GetRequiredService<IDeadLetterQueue>();
        foreach (var dead in deadLetters.Items)
            Narrator.Result($"dead letter: {dead.Envelope.Message.GetType().Name} after {dead.Envelope.Attempts} attempts — {dead.Exception.Message}");
    }
}
