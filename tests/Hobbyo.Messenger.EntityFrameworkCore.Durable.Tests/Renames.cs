using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.EntityFrameworkCore.Durable;
using Hobbyo.Messenger.Handlers;
using Hobbyo.Messenger.Transports;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests;

/// <summary>
/// The second "deployment" adopts the identity conventions: its handlers get new identities, the old ones (CLR names) are declared renamed.
/// Inbox entries and durable rows written under the old handler ids must still be honoured.
/// </summary>
public abstract partial class DurableMessagingTests
{
    private const string TestNamespace = "Hobbyo.Messenger.EntityFrameworkCore.Durable.Tests";

    private static void AdoptConventions(MessengerOptions o)
    {
        o.Identities.Namespace(TestNamespace, "durable");
        o.Identities.Renamed(typeof(ShippingSubscriber).FullName!, "durable.shipping-subscriber");
        o.Identities.Renamed(typeof(BillingSubscriber).FullName!, "durable.billing-subscriber");
    }

    private static HandlerEntry Shipping(DurableTestHost host) => host.Services.GetRequiredService<IHandlerRegistry>().GetHandlers(typeof(OrderPlaced))
        .Single(h => h.Descriptor.HandlerType == typeof(ShippingSubscriber));

    [Fact]
    public async Task Renamed_handler_skips_an_envelope_its_old_identity_already_processed()
    {
        var database = await NewDatabaseAsync();
        var messageId = Guid.NewGuid();
        var orderId = Guid.NewGuid();

        Envelope Delivery(string handlerId) => new(new OrderPlaced(orderId))
        {
            Id = messageId,
            MessageType = "durable-tests.order-placed",
            Mode = DeliveryMode.Publish,
            CorrelationId = messageId,
            HandlerId = handlerId,
            Destination = new Uri("test://broker"),
        };

        await using (var before = await DurableTestHost.StartAsync(database, parallelism: Parallelism))
        {
            var handler = Shipping(before);
            Assert.Equal($"{typeof(ShippingSubscriber).FullName}:durable-tests.order-placed", handler.Descriptor.Id);
            await before.Services.GetRequiredService<IEnvelopeReceiver>().ReceiveAsync(Delivery(handler.Descriptor.Id), default);
        }

        await using var after = await DurableTestHost.StartAsync(database, parallelism: Parallelism, messenger: AdoptConventions);
        var renamed = Shipping(after);
        Assert.Equal("durable.shipping-subscriber:durable-tests.order-placed", renamed.Descriptor.Id);

        // redelivered by the broker to the renamed consumer
        var outcome = await after.Services.GetRequiredService<IEnvelopeReceiver>().ReceiveAsync(Delivery(renamed.Descriptor.Id), default);

        Assert.Equal(ReceiveResult.Succeeded, outcome.Result);
        Assert.Equal(0, after.Journal.Count($"shipping:{orderId}"));
        Assert.Equal(1, await after.DbAsync(db => db.Processed.CountAsync()));
    }

    [Fact]
    public async Task Rows_staged_with_the_old_handler_ids_are_delivered_to_the_renamed_handlers()
    {
        var database = await NewDatabaseAsync();
        var id = Guid.NewGuid();

        await using (var before = await DurableTestHost.StartAsync(database, runAgent: false, Parallelism))
        {
            await before.InScopeAsync(sp => sp.GetRequiredService<IMessageBus>().InvokeAsync(new PlaceOrder(id)));
            var handlerIds = await before.DbAsync(db => db.Set<OutboxMessageRow>().Select(r => r.HandlerId).ToListAsync());
            Assert.Contains($"{typeof(ShippingSubscriber).FullName}:durable-tests.order-placed", handlerIds);
        }

        await using var after = await DurableTestHost.StartAsync(database, runAgent: true, Parallelism, messenger: AdoptConventions);

        await Eventually.TrueAsync(async () => await after.DbAsync(db => db.Processed.CountAsync()) == 2);
        await Eventually.TrueAsync(async () => await OutboxCountAsync(after) == 0);
        Assert.Equal(1, after.Journal.Count($"shipping:{id}"));
        Assert.Equal(1, after.Journal.Count($"billing:{id}"));
    }
}
