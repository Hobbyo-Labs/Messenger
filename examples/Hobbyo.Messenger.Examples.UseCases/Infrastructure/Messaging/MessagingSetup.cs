using Hobbyo.Messenger;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.EntityFrameworkCore;
using Hobbyo.Messenger.Testing;
using Microsoft.Extensions.DependencyInjection;
using Shop.Infrastructure.Persistence;
using Shop.Infrastructure.Security;
using Shop.Modules.Ordering.Application.UseCases;
using Shop.Modules.Payments.Infrastructure;

namespace Shop.Infrastructure.Messaging;

public static class MessagingSetup
{
    /// <summary>
    /// "Use case in one transaction": the entry point (PlaceOrder) runs every step inline in the caller's scope and ONE
    /// DB transaction; only the notifications after the commit are asynchronous.
    /// </summary>
    public static IServiceCollection AddShopMessaging(this IServiceCollection services)
    {
        services.AddSingleton<PaymentGateway>();
        services.AddScoped<CurrentUser>();
        services.AddSingleton<IValidator, PlaceOrderValidator>();

        services
            .AddMessenger(o =>
            {
                // Stable identities by convention — one prefix per module: Shop.Modules.Ordering.Contracts.PlaceOrder → "ordering.place-order"
                o.Identities
                    .Namespace("Shop.Modules.Customers", "customers")
                    .Namespace("Shop.Modules.Inventory", "inventory")
                    .Namespace("Shop.Modules.Ordering", "ordering")
                    .Namespace("Shop.Modules.Payments", "payments").StripMessageSuffixes("Command", "Query");

                // Outside → in: [Generated] → call tree → authorization → validation → transaction (EF) → CQRS (aggregates, events)
                o.Middleware.Use<CallTreeMiddleware>();
                o.Middleware.Use<AuthorizationMiddleware>().For<IRequiresLogin>();
                o.Middleware.Use<ValidationMiddleware>();
                o.Local.Queue(LocalTransportOptions.DefaultQueue, q => q.MaxParallelism = 1);
            })
            .AddCqrs()                                                                   // aggregates = subclasses of Aggregate<,>
            .AddEntityFrameworkCore<ShopDbContext>(o => o.TransactionsFor(h => !h.IsQuery())) // queries run without a transaction
            .AddTracking();                                                              // only so the demo can wait for async subscribers

        return services;
    }
}
