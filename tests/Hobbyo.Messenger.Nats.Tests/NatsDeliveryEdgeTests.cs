using Hobbyo.Messenger.Delivery;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Serialization;
using Microsoft.Extensions.DependencyInjection;
using NATS.Client.Core;
using NATS.Client.JetStream;

namespace Hobbyo.Messenger.Nats.Tests;

/// <summary>Unreadable messages, several types on one subject, replays inside the duplicate window, subject case.</summary>
[Collection(NatsCollection.Name)]
public class NatsDeliveryEdgeTests(NatsFixture nats)
{
    [Fact]
    public async Task Unreadable_message_follows_the_error_rules_and_is_dead_lettered_with_its_raw_body()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
            // overrides the library rule for the same exception (minutes of cooldown) to keep the test short
            o.ErrorHandling.On<UnknownMessageTypeException>().RetryWithCooldown(TimeSpan.FromMilliseconds(50)).ThenDeadLetter();
        });
        var subject = $"{scope.Prefix}.test.ping";
        var id = Guid.NewGuid();
        var body = """{"text":"from the future"}"""u8.ToArray();

        // e.g. a newer deployment switched the message to a type this one does not know
        await PublishRawAsync(subject, body, NatsEnvelopeMapper.ToHeaders(new SerializedEnvelope
        {
            Id = id,
            MessageType = "test.ping-from-the-future",
            MessageVersion = 1,
            Mode = DeliveryMode.Send,
            CorrelationId = id,
            CreatedAt = DateTimeOffset.UtcNow,
            Headers = { ["tenant-id"] = "acme" },
            ContentType = "application/json",
            Body = body,
        }));

        var deadLetters = (InMemoryDeadLetterQueue)host.Get<IDeadLetterQueue>();
        await WaitAsync(() => deadLetters.Items.Count == 1);
        var deadLetter = Assert.Single(deadLetters.Items);
        var unreadable = Assert.IsType<UnreadableMessage>(deadLetter.Envelope.Message);
        Assert.Equal(body, unreadable.Body);
        Assert.Equal("application/json", unreadable.ContentType);
        Assert.Equal(id, deadLetter.Envelope.Id);
        Assert.Equal("test.ping-from-the-future", deadLetter.Envelope.MessageType);
        Assert.Equal("acme", deadLetter.Envelope.Headers["tenant-id"]);
        Assert.Equal(subject, deadLetter.Envelope.Headers[MessengerHeaders.SourceAddress]);
        Assert.Equal(2, deadLetter.Envelope.Attempts); // one redelivery after the cooldown, then the dead letter
        Assert.IsType<UnknownMessageTypeException>(deadLetter.Exception);
        Assert.Equal(host.Get<NatsTransport>().Bindings.Single().Handler.Id, deadLetter.HandlerId);
        await AssertConsumerDrainedAsync(host);
    }

    [Fact]
    public async Task Unreadable_message_with_oversized_metadata_headers_is_still_dead_lettered()
    {
        var scope = TestScope.Create();
        var deadLetters = new LengthLimitedDeadLetterQueue();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
            o.ErrorHandling.On<UnsupportedContentTypeException>().DeadLetterImmediately();
        }, services: s => s.AddSingleton<IDeadLetterQueue>(deadLetters));
        var id = Guid.NewGuid();
        var messageType = "test." + new string('x', 400);
        var contentType = "application/" + new string('y', 150);

        // a foreign producer on the subject: its headers go into the dead letter's length-limited columns
        await PublishRawAsync($"{scope.Prefix}.test.ping", "{}"u8.ToArray(), NatsEnvelopeMapper.ToHeaders(new SerializedEnvelope
        {
            Id = id,
            MessageType = messageType,
            MessageVersion = 1,
            Mode = DeliveryMode.Send,
            CorrelationId = id,
            CreatedAt = DateTimeOffset.UtcNow,
            ContentType = contentType,
            Body = "{}"u8.ToArray(),
        }));

        await WaitAsync(() => deadLetters.Items.Count == 1);
        var envelope = Assert.Single(deadLetters.Items).Envelope;
        Assert.Equal(messageType[..256], envelope.MessageType);
        Assert.Equal(contentType[..100], Assert.IsType<UnreadableMessage>(envelope.Message).ContentType);
        Assert.Equal(messageType, envelope.Headers[NatsEnvelopeMapper.MessageTypeHeader]); // the full values are kept
        Assert.Equal(contentType, envelope.Headers[NatsEnvelopeMapper.ContentTypeHeader]);
        Assert.Equal(0, deadLetters.Rejected);
        await AssertConsumerDrainedAsync(host);
    }

    [Fact]
    public async Task Message_without_messenger_headers_is_dead_lettered_with_all_its_headers()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
            o.ErrorHandling.On<FormatException>().DeadLetterImmediately();
        });

        await PublishRawAsync($"{scope.Prefix}.test.ping", "not an envelope"u8.ToArray(), new NatsHeaders { ["x-origin"] = "legacy" });

        var deadLetters = (InMemoryDeadLetterQueue)host.Get<IDeadLetterQueue>();
        await WaitAsync(() => deadLetters.Items.Count == 1);
        var deadLetter = Assert.Single(deadLetters.Items);
        Assert.Equal("not an envelope"u8.ToArray(), Assert.IsType<UnreadableMessage>(deadLetter.Envelope.Message).Body);
        Assert.Equal("legacy", deadLetter.Envelope.Headers["x-origin"]);
        Assert.IsType<FormatException>(deadLetter.Exception);
        Assert.Empty(host.Get<Journal>().Entries);
        await AssertConsumerDrainedAsync(host);
    }

    [Fact]
    public async Task Each_handler_on_a_shared_explicit_subject_gets_only_its_own_message_type()
    {
        var scope = TestScope.Create();
        var legacy = NatsUri.Subject($"{scope.Prefix}.legacy.orders");
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler)).AddHandler(typeof(ShippingOnOrderPlaced));
            o.Routing.Route<Ping>(legacy).Route<OrderPlaced>(legacy);
            o.ErrorHandling.On<Exception>().DeadLetterImmediately(); // a foreign message handed to a handler would be dead-lettered at once
        });

        await host.SendAsync(new Ping("one"));
        await host.PublishAsync(new OrderPlaced(Guid.NewGuid()));

        var journal = host.Get<Journal>();
        await journal.WaitForAsync(j => j.For(nameof(PingHandler)).Any() && j.For(nameof(ShippingOnOrderPlaced)).Any());
        await Task.Delay(500);
        Assert.Single(journal.For(nameof(PingHandler)));
        Assert.Single(journal.For(nameof(ShippingOnOrderPlaced)));
        Assert.Empty(((InMemoryDeadLetterQueue)host.Get<IDeadLetterQueue>()).Items);
        Assert.All(host.Get<NatsTransport>().Bindings, b => Assert.Equal(legacy, b.Destination));
    }

    [Fact]
    public async Task Replayed_dead_letter_is_not_dropped_as_a_duplicate()
    {
        var scope = TestScope.Create();
        await using var host = await NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(NatsUri.Default);
        });
        var envelope = new Envelope(new Ping("again")) { MessageType = "test.ping", Mode = DeliveryMode.Send, Destination = NatsUri.Default };
        envelope.CorrelationId = envelope.Id;
        var transport = host.Get<NatsTransport>();
        var journal = host.Get<Journal>();

        await transport.SendAsync(envelope, default);
        await journal.WaitForAsync(j => j.For(nameof(PingHandler)).Any());

        // a dead-letter replay within the stream's duplicate window (2 min): same envelope id, a fresh replay id
        envelope.Headers[MessengerHeaders.ReplayId] = Guid.NewGuid().ToString();
        await transport.SendAsync(envelope, default);
        await transport.SendAsync(envelope, default); // the outbox retrying the replay is still deduplicated

        await journal.WaitForAsync(j => j.For(nameof(PingHandler)).Count() == 2);
        await Task.Delay(500);
        Assert.Equal(2, journal.For(nameof(PingHandler)).Count());
        Assert.All(journal.For(nameof(PingHandler)), e => Assert.Equal(envelope.Id, e.Id)); // the inbox still sees the original id
    }

    [Fact]
    public async Task Upper_case_explicit_subjects_are_rejected()
    {
        Assert.Throws<ArgumentException>(() => NatsUri.Subject("Legacy.Orders"));

        var scope = TestScope.Create();
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() => NatsTestHost.StartAsync(nats, scope, o =>
        {
            o.Discovery.AddHandler(typeof(PingHandler));
            o.Routing.Route<Ping>(new Uri($"nats://{scope.Prefix}.Legacy.Orders"));
        }));
        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(NatsDiagnosticCodes.InvalidSubject, error);
        Assert.Contains("Legacy.Orders", error);
    }

    private async Task PublishRawAsync(string subject, byte[] body, NatsHeaders headers)
    {
        var (connection, js) = await nats.ConnectAsync();
        await using var _ = connection;
        (await js.PublishAsync(subject, body, NatsRawSerializer<byte[]>.Default, headers: headers)).EnsureSuccess();
    }

    private async Task AssertConsumerDrainedAsync(NatsTestHost host)
    {
        var binding = host.Get<NatsTransport>().Bindings.Single();
        var (connection, js) = await nats.ConnectAsync();
        await using var _ = connection;
        await WaitAsync(async () =>
        {
            var consumer = await js.GetConsumerAsync(binding.Stream, binding.ConsumerName);
            return consumer.Info.NumAckPending == 0 && consumer.Info.NumPending == 0;
        });
    }

    private static Task WaitAsync(Func<bool> condition) => WaitAsync(() => Task.FromResult(condition()));

    private static async Task WaitAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met.");
            await Task.Delay(25);
        }
    }
}

/// <summary>Rejects what a database column would (the EF dead-letter table: message type 256, content type 100 characters).</summary>
public sealed class LengthLimitedDeadLetterQueue : IDeadLetterQueue
{
    private readonly InMemoryDeadLetterQueue _inner = new();
    private int _rejected;

    public IReadOnlyCollection<DeadLetter> Items => _inner.Items;

    public int Rejected => _rejected;

    public ValueTask AddAsync(DeadLetter deadLetter, CancellationToken cancellationToken = default)
    {
        var contentType = deadLetter.Envelope.Message is UnreadableMessage unreadable ? unreadable.ContentType : "";
        if (deadLetter.Envelope.MessageType.Length > 256 || contentType.Length > 100)
        {
            Interlocked.Increment(ref _rejected);
            throw new InvalidOperationException("value too long for the column");
        }

        return _inner.AddAsync(deadLetter, cancellationToken);
    }
}
