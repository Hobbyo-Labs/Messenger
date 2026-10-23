using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.EntityFrameworkCore;
using Hobbyo.Messenger.Testing;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Shop.Infrastructure.Persistence;
using Shop.Modules.Payments.Infrastructure;

namespace Shop.Infrastructure.Messaging;

public static class MessagingSetup
{
    /// <summary>
    /// Classic asynchronous CQRS: every step runs in its own scope and DB transaction;
    /// messages between steps go through the outbox only after commit.
    /// </summary>
    /// <param name="sagaStorage">Overrides where sagas are stored (the storage-migration scenario uses it); default: the generic JSON table.</param>
    public static IServiceCollection AddShopMessaging(this IServiceCollection services, Action<SagaStoreOptions>? sagaStorage = null)
    {
        services.AddSingleton<PaymentGateway>();

        services
            .AddMessenger(o =>
            {
                // Stable identities by convention — one prefix per module. They key everything durable: OrderSaga → "ordering.order-saga"
                // is the SagaType of its rows in saga_state (not the CLR name, so moving the class does not orphan running sagas),
                // ChargePaymentHandler → handler id "payments.charge-payment:payments.charge-payment" (outbox rows, inbox, NATS consumers).
                o.Identities
                    .Namespace("Shop.Modules.Inventory", "inventory")
                    .Namespace("Shop.Modules.Ordering", "ordering")
                    .Namespace("Shop.Modules.Payments", "payments").StripMessageSuffixes("Command", "Query");

                o.Middleware.Use<FlowLoggingMiddleware>();

                // Gateway outage: retry 3× with a growing pause, then dead letter (the saga notices via its timeout).
                o.ErrorHandling.On<PaymentGatewayUnavailableException>()
                    .RetryWithCooldown(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(400))
                    .ThenDeadLetter();

                // Sagas get their own queue. Saga state is versioned, so parallel replies for one saga would be safe (a conflict is
                // retried by the library's default error rule); one at a time keeps this demo's output in a stable order.
                o.Local.AssignQueue(h => h.Kind is CqrsHandlerKinds.Saga or CqrsHandlerKinds.SagaStart ? "sagas" : null);
                o.Local.Queue("sagas", q => q.MaxParallelism = 1);
                o.Local.Queue("default", q => q.MaxParallelism = 1);
            })
            .AddCqrs(o => sagaStorage?.Invoke(o.SagaStorage)) // aggregates = subclasses of Aggregate<,>, sagas = subclasses of Saga (stored as JSON)
            .AddEntityFrameworkCore<ShopDbContext>()    // transaction around handlers, entities from the DbContext, events from the ChangeTracker
            .AddTracking();                             // only so the demo can wait for the async cascade to finish

        return services;
    }
}
