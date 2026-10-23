using CoffeeShop.Barista;
using CoffeeShop.Infrastructure.Security;
using CoffeeShop.Loyalty;
using CoffeeShop.Maintenance;
using CoffeeShop.Ordering;
using Hobbyo.Messenger;
using Hobbyo.Messenger.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace CoffeeShop.Infrastructure.Messaging;

public static class MessagingSetup
{
    /// <summary>The whole messenger configuration of the shop. Handlers are found by convention ([Handler] + Handle methods).</summary>
    public static IServiceCollection AddCoffeeShop(this IServiceCollection services)
    {
        services.AddSingleton<OrderBook>();
        services.AddSingleton<LoyaltyCard>();
        services.AddSingleton<MachineState>();
        services.AddScoped<CurrentUser>();

        services
            .AddMessenger(o =>
            {
                // Stable identities by convention (namespace → prefix, class name in kebab-case without Command/Query/Event/Handler):
                // CoffeeShop.Ordering.PlaceOrder → "coffee-shop.place-order", handler OrderDesk → "coffee-shop.order-desk:coffee-shop.place-order".
                // Nothing here is stored or leaves the process, but this is what a durable outbox / NATS would key on.
                o.Identities.Namespace("CoffeeShop", "coffee-shop").StripMessageSuffixes("Command", "Query");

                // Middleware: global (every handler) and targeted by message type.
                o.Middleware.Use<LoggingMiddleware>();
                o.Middleware.Use<StaffOnlyMiddleware>().For<IStaffOnly>();

                // Error policy by exception type (anything else: the default retry with cooldown → dead letter).
                o.ErrorHandling.On<MachineBusyException>().Retry(3);
                o.ErrorHandling.On<GrinderJammedException>().Retry(2).ThenDeadLetter();

                // Metadata: the branch header flows to every follow-up message; the signed-in user via a custom propagator.
                o.Metadata.PropagateHeaders(ShopMetadata.BranchHeader);
                o.Metadata.AddPropagator<CurrentUserPropagator>();

                // One message at a time, so the console output stays readable (default = number of CPUs).
                o.Local.Queue("default", q => q.MaxParallelism = 1);
            })
            .AddTracking(); // MessageTracker — can wait until the async cascade finishes

        return services;
    }
}
