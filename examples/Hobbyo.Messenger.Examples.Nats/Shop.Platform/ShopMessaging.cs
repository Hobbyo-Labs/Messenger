using System.Reflection;
using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.EntityFrameworkCore;
using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Hobbyo.Messenger.Nats;
using Microsoft.AspNetCore.Builder;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Shop.Contracts;

namespace Shop.Platform;

public sealed record ShopService(string Name);

public static class ShopMessaging
{
    /// <summary>
    /// The setup every shop service shares:
    /// <list type="bullet">
    /// <item>Postgres database of the service (<c>ConnectionStrings:Shop</c>),</item>
    /// <item>CQRS + EF Core with <b>durable messaging</b> — outbox rows in the same transaction as the domain changes, inbox dedupe,
    /// durable local queues, scheduler and dead letters in the database,</item>
    /// <item>NATS JetStream for <see cref="IIntegrationMessage"/>s — one stream per owning module; everything else stays local.</item>
    /// </list>
    /// </summary>
    public static WebApplicationBuilder AddShopService<TDbContext>(this WebApplicationBuilder builder, string serviceName, Assembly serviceAssembly)
        where TDbContext : DbContext
    {
        builder.Logging.AddFilter("Microsoft", LogLevel.Warning).AddFilter("System", LogLevel.Warning);
        builder.Services.AddSingleton(new ShopService(serviceName));
        builder.Services.AddDbContext<TDbContext>(db => db.UseNpgsql(builder.Configuration.GetConnectionString("Shop")));

        builder.Services
            .AddMessenger(o =>
            {
                o.Discovery.ScanCallingAssembly = false; // this shared platform assembly calls AddMessenger, but has no handlers
                o.Discovery.IncludeAssembly(serviceAssembly).IncludeAssemblyOf<IIntegrationMessage>(); // contracts: identities + upcasters
                o.Middleware.Use<FlowLoggingMiddleware>();
                o.Routing.Route<IIntegrationMessage>(NatsUri.Default); // subject = hobbyo.{identity}

                // Cross-service contracts keep explicit [MessageIdentity] (a published contract, chosen on purpose). Handlers and sagas get
                // stable identities by convention — they name the durable NATS consumers, inbox entries and saga_state rows:
                // OrderSaga → "ordering.order-saga", ChargePaymentHandler → "fulfillment.charge-payment".
                o.Identities.Namespace("Shop.Ordering", "ordering").Namespace("Shop.Fulfillment", "fulfillment").StripMessageSuffixes("Command", "Query");
            })
            .AddCqrs(o => o.SagaStorage.UseJsonStore("bus.saga_state")) // saga state as JSON (jsonb) in the service DB
            .AddEntityFrameworkCore<TDbContext>(ef => ef.UseDurableMessaging(d => d.PollingInterval = TimeSpan.FromMilliseconds(500)))
            .AddNats(n =>
            {
                n.Url = builder.Configuration["Nats:Url"] ?? "nats://localhost:14222";
                n.ServiceName = serviceName; // consumer names; instances of one service share them (work queue)
                n.SubjectPrefix = "hobbyo";

                // One stream per module, owned by the module that owns the messages. Every service declares all of them
                // (create-or-update is idempotent), so the start order of the services does not matter.
                n.Stream("ORDERING", "hobbyo.order.>", s => s.MaxAge = TimeSpan.FromDays(7));
                n.Stream("INVENTORY", "hobbyo.inventory.>", s => s.MaxAge = TimeSpan.FromDays(7));
                n.Stream("PAYMENTS", "hobbyo.payment.>", s => s.MaxAge = TimeSpan.FromDays(30));
            });

        return builder;
    }

    /// <summary>Outbox, inbox, dead letters and saga state live in the service's own database, schema <c>bus</c>.</summary>
    public static ModelBuilder AddShopMessagingTables(this ModelBuilder modelBuilder) =>
        modelBuilder.AddMessengerDurableMessaging(schema: "bus").AddMessengerSagaState("bus.saga_state", stateColumnType: "jsonb");

    /// <summary>Demo shortcut instead of migrations: creates the tables on the first start (the database itself comes from compose).</summary>
    public static async Task EnsureDatabaseAsync<TDbContext>(this WebApplication app) where TDbContext : DbContext
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var scope = app.Services.CreateAsyncScope();
                await scope.ServiceProvider.GetRequiredService<TDbContext>().Database.EnsureCreatedAsync();
                return;
            }
            catch (Exception) when (attempt < 30)
            {
                await Task.Delay(TimeSpan.FromSeconds(1)); // Postgres still starting
            }
        }
    }
}
