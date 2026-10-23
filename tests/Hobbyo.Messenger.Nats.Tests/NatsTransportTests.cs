using System.Diagnostics;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Metadata;
using Hobbyo.Messenger.Serialization;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.JetStream;

namespace Hobbyo.Messenger.Nats.Tests;

[Collection(NatsCollection.Name)]
public class NatsTransportTests(NatsFixture nats)
{
    [Fact]
    public async Task Sent_command_is_received_with_its_metadata()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
        });

        await host.SendAsync(new Ping("hello"), new DeliveryOptions().WithHeader("tenant-id", "acme"));

        var journal = host.Get<Journal>();
        await journal.WaitForAsync(j => j.For(nameof(PingHandler)).Any());
        var received = Assert.Single(journal.For(nameof(PingHandler)));
        Assert.Equal(new Ping("hello"), received.Message);
        Assert.Equal("test.ping", received.MessageType);
        Assert.Equal(DeliveryMode.Send, received.Mode);
        Assert.Equal("acme", received.Headers["tenant-id"]);
        Assert.Equal(received.Id, received.CorrelationId); // the root of the flow
    }

    [Fact]
    public async Task Published_event_reaches_every_handler_once()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(ShippingOnOrderPlaced)).AddHandler(typeof(LoyaltyOnOrderPlaced));
            o.Routing.Route<OrderPlaced>(NatsUri.Default);
        });
        var orderId = Guid.NewGuid();

        await host.PublishAsync(new OrderPlaced(orderId));

        var journal = host.Get<Journal>();
        await journal.WaitForAsync(j => j.For(nameof(ShippingOnOrderPlaced)).Any() && j.For(nameof(LoyaltyOnOrderPlaced)).Any());
        await Task.Delay(300); // nothing else may arrive
        Assert.Single(journal.For(nameof(ShippingOnOrderPlaced)));
        Assert.Single(journal.For(nameof(LoyaltyOnOrderPlaced)));
        Assert.Equal(2, host.Get<NatsTransport>().Bindings.Select(b => b.ConsumerName).Distinct().Count());
    }

    [Fact]
    public async Task Failed_message_is_redelivered_after_the_policy_delay()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(FlakyHandler));
            o.Routing.Route<Flaky>(NatsUri.Default);
            o.ErrorHandling.On<InvalidOperationException>().RetryWithCooldown(TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(100));
        }, services: s => s.AddSingleton<FlakyState>());
        var id = Guid.NewGuid();

        await host.SendAsync(new Flaky(id, FailTimes: 2));

        var journal = host.Get<Journal>();
        await journal.WaitForAsync(j => j.For(nameof(FlakyHandler)).Any());
        Assert.Equal(3, host.Get<FlakyState>().Calls[id]);
        Assert.Equal(3, Assert.Single(journal.For(nameof(FlakyHandler))).Attempts);
    }

    [Fact]
    public async Task Dead_lettered_message_is_terminated_and_not_redelivered()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PoisonHandler));
            o.Routing.Route<Poison>(NatsUri.Default);
            o.ErrorHandling.On<InvalidOperationException>().Retry(1).ThenDeadLetter();
        }, services: s => s.AddSingleton<FlakyState>());
        var id = Guid.NewGuid();

        await host.SendAsync(new Poison(id));

        var deadLetters = (InMemoryDeadLetterQueue)host.Get<IDeadLetterQueue>();
        await WaitAsync(() => deadLetters.Items.Count == 1);
        await Task.Delay(500);
        Assert.Equal(2, host.Get<FlakyState>().Calls[id]); // first try + one immediate retry, then Term — no redelivery

        var binding = Assert.Single(host.Get<NatsTransport>().Bindings);
        var (connection, js) = await nats.ConnectAsync();
        await using var _ = connection;
        var consumer = await js.GetConsumerAsync(binding.Stream, binding.ConsumerName);
        Assert.Equal(0, consumer.Info.NumAckPending);
        Assert.Equal(0ul, consumer.Info.NumPending);
    }

    [Fact]
    public async Task Repeated_publish_of_the_same_envelope_is_dropped_by_JetStream()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
        });
        var envelope = new Envelope(new Ping("once"))
        {
            MessageType = "test.ping", Mode = DeliveryMode.Send, Destination = NatsUri.Default,
        };
        envelope.CorrelationId = envelope.Id;

        // e.g. the outbox retrying after a lost PubAck
        var transport = host.Get<NatsTransport>();
        await transport.SendAsync(envelope, default);
        await transport.SendAsync(envelope, default);

        var journal = host.Get<Journal>();
        await journal.WaitForAsync(j => j.For(nameof(PingHandler)).Any());
        await Task.Delay(500);
        Assert.Single(journal.For(nameof(PingHandler)));
    }

    [Fact]
    public async Task Trace_continues_across_the_NATS_hop()
    {
        using var source = new ActivitySource("nats-tests");
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name is "nats-tests" or MessengerDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);

        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
        });

        string traceId;
        using (var activity = source.StartActivity("http request"))
        {
            traceId = activity!.TraceId.ToString();
            await host.SendAsync(new Ping("traced"));
        }

        var journal = host.Get<Journal>();
        await journal.WaitForAsync(j => j.For(nameof(PingHandler)).Any());
        var received = Assert.Single(journal.For(nameof(PingHandler)));
        Assert.Equal(traceId, received.Headers["seen-trace-id"]);
    }

    [Fact]
    public async Task Two_services_each_get_their_own_copy_and_instances_of_one_service_share_the_work()
    {
        var scope = TestScope.Create();
        // ordering owns the stream and publishes; it also reacts itself (shipping)
        await using var ordering = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(ShippingOnOrderPlaced));
            o.Routing.Route<OrderPlaced>(NatsUri.Default);
        }, service: "ordering");
        // two instances of billing listen to the event published by ordering
        await using var billing1 = await NatsTestHost.StartAsync(nats, scope, o => o.Discovery.AddHandler(typeof(BillingOnOrderPlaced)),
            n => n.Listen<OrderPlaced>(), service: "billing", ownsStream: false);
        await using var billing2 = await NatsTestHost.StartAsync(nats, scope, o => o.Discovery.AddHandler(typeof(BillingOnOrderPlaced)),
            n => n.Listen<OrderPlaced>(), service: "billing", ownsStream: false);

        const int count = 10;
        for (var i = 0; i < count; i++)
            await ordering.PublishAsync(new OrderPlaced(Guid.NewGuid()));

        int Billed() => billing1.Get<Journal>().For(nameof(BillingOnOrderPlaced)).Count() + billing2.Get<Journal>().For(nameof(BillingOnOrderPlaced)).Count();
        await ordering.Get<Journal>().WaitForAsync(j => j.For(nameof(ShippingOnOrderPlaced)).Count() == count);
        await WaitAsync(() => Billed() == count);
        await Task.Delay(500);

        Assert.Equal(count, ordering.Get<Journal>().For(nameof(ShippingOnOrderPlaced)).Count());
        Assert.Equal(count, Billed()); // each order billed exactly once across both instances
        Assert.Equal(
            billing1.Get<NatsTransport>().Bindings.Single().ConsumerName,
            billing2.Get<NatsTransport>().Bindings.Single().ConsumerName);
    }

    [Fact]
    public async Task Streams_per_module_are_created_with_their_subjects()
    {
        var scope = TestScope.Create();
        var ordering = $"{scope.Stream}_ORDERING";
        var payments = $"{scope.Stream}_PAYMENTS";
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(ShippingOnOrderPlaced)).AddHandler(typeof(PaymentRequestedHandler));
            o.Routing.Route<OrderPlaced>(NatsUri.Default).Route<PaymentRequested>(NatsUri.Default);
        }, n =>
        {
            n.Stream(ordering, $"{scope.Prefix}.order.>", s => { s.InMemory = true; s.MaxAge = TimeSpan.FromDays(1); });
            n.Stream(payments, $"{scope.Prefix}.payment.>", s => s.InMemory = true);
        }, ownsStream: false);

        await host.PublishAsync(new OrderPlaced(Guid.NewGuid()));
        await host.SendAsync(new PaymentRequested(Guid.NewGuid()));
        await host.Get<Journal>().WaitForAsync(j => j.Entries.Count == 2);

        var (connection, js) = await nats.ConnectAsync();
        await using var _ = connection;
        var orderingStream = await js.GetStreamAsync(ordering);
        Assert.Equal([$"{scope.Prefix}.order.>"], orderingStream.Info.Config.Subjects);
        Assert.Equal(TimeSpan.FromDays(1), orderingStream.Info.Config.MaxAge);
        Assert.Equal(1L, orderingStream.Info.State.Messages);
        Assert.Equal(1L, (await js.GetStreamAsync(payments)).Info.State.Messages);

        var bindings = host.Get<NatsTransport>().Bindings;
        Assert.Equal(ordering, bindings.Single(b => b.Handler.MessageType == typeof(OrderPlaced)).Stream);
        Assert.Equal($"{scope.Prefix}.payment.payment-requested", bindings.Single(b => b.Handler.MessageType == typeof(PaymentRequested)).Subject);
    }

    [Fact]
    public async Task Startup_fails_for_a_message_without_identity_or_stream()
    {
        var scope = TestScope.Create();

        // routed to NATS: the core already requires an identity for messages leaving the process
        var routed = await Assert.ThrowsAsync<MessengerConfigurationException>(() => NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(WithoutIdentityHandler));
            o.Routing.Route<WithoutIdentity>(NatsUri.Default);
        }, ownsStream: false));
        Assert.Contains(routed.Errors, e => e.Contains(nameof(WithoutIdentity)));

        // only listened to (published by another service): the transport checks it
        var listened = await Assert.ThrowsAsync<MessengerConfigurationException>(() => NatsTestHost.StartAsync(nats, scope,
            o => o.Discovery.AddHandler(typeof(WithoutIdentityHandler)), n => n.Listen<WithoutIdentity>()));
        Assert.StartsWith(NatsDiagnosticCodes.MissingIdentity, Assert.Single(listened.Errors));

        var noStream = TestScope.Create(); // nothing captures its subjects
        var missingStream = await Assert.ThrowsAsync<MessengerConfigurationException>(() => NatsTestHost.StartAsync(nats, noStream, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
        }, ownsStream: false));
        Assert.StartsWith(NatsDiagnosticCodes.MissingStream, Assert.Single(missingStream.Errors));
    }

    [Fact]
    public async Task Content_type_travels_with_the_message()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
        });

        await host.SendAsync(new Ping("typed"));

        var (connection, js) = await nats.ConnectAsync();
        await using var _ = connection;
        var stored = await js.GetStreamAsync(scope.Stream);
        var raw = await stored.GetAsync(new NATS.Client.JetStream.Models.StreamMsgGetRequest { LastBySubj = $"{scope.Prefix}.test.ping" });
        var serialized = NatsEnvelopeMapper.FromMessage(DecodeHeaders(raw.Message.Hdrs), raw.Message.Data.ToArray());
        Assert.Equal(host.Get<IMessageSerializer>().ContentType, serialized.ContentType);
        Assert.Equal("test.ping", serialized.MessageType);
    }

    private static NATS.Client.Core.NatsHeaders DecodeHeaders(string? base64)
    {
        // "NATS/1.0\r\nName: value\r\n..." as stored by JetStream
        var headers = new NATS.Client.Core.NatsHeaders();
        foreach (var line in System.Text.Encoding.UTF8.GetString(Convert.FromBase64String(base64!)).Split("\r\n").Skip(1))
        {
            var colon = line.IndexOf(':');
            if (colon > 0) headers[line[..colon]] = line[(colon + 1)..].Trim();
        }

        return headers;
    }

    private static async Task WaitAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met.");
            await Task.Delay(25);
        }
    }
}
