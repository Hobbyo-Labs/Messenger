using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Outbox;
using Hobbyo.Messenger.Scheduling;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable;

internal static class DurableMessagingRegistration
{
    public static void Register<TDbContext>(MessengerBuilder builder, EfCoreMessengerOptions efOptions, DurableMessagingOptions options)
        where TDbContext : DbContext
    {
        var services = builder.Services;
        services.TryAddSingleton(options);
        services.TryAddSingleton<DurableMessagingSignal>();
        services.TryAddSingleton<DurableDeliveries>();
        services.TryAddSingleton<OutboxRowFactory>();

        // the agent claims rows staged by every deployment: a handler a newer one added is waited for — through a slow rollout (~2 h)
        builder.Options.ErrorHandling.Library.On<HandlerUnavailableException>()
            .RetryWithCooldown([TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(2), .. Enumerable.Repeat(TimeSpan.FromMinutes(10), 12)]);

        // a row whose previous run never finished (the instance crashed or stalled): its own rule, not the handler's — a catch-all rule of
        // yours (e.g. On<Exception>().DeadLetterImmediately()) must not dead-letter a message because a pod was killed
        foreach (var rules in new[] { builder.Options.ErrorHandling, options.TransportErrorHandling })
            rules.Library.On<DeliveryInterruptedException>().Retry(1).RetryWithCooldown(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30));

        builder.Replace<IOutbox, EfCoreOutbox<TDbContext>>(ServiceLifetime.Scoped);
        builder.Replace<IMessageScheduler, DurableMessageScheduler<TDbContext>>();
        builder.Replace<IDeadLetterQueue, EfDeadLetterQueue<TDbContext>>();
        services.TryAddScoped<IDeadLetterStore, EfDeadLetterStore<TDbContext>>();

        if (options.RunAgent)
        {
            services.TryAddSingleton<DurableMessagingAgent<TDbContext>>();
            services.AddHostedService(sp => sp.GetRequiredService<DurableMessagingAgent<TDbContext>>());
        }

        // inside the transaction middleware: the row delete / inbox entry are part of the handler's transaction
        builder.Options.Middleware.Use<DurableReceiveMiddleware<TDbContext>>()
            .When(h => efOptions.TransactionPredicate(h))
            .WithOrder(efOptions.TransactionMiddlewareOrder + 1);
    }
}
