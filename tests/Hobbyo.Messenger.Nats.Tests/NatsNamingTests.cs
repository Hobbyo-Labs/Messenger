using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Serialization;

namespace Hobbyo.Messenger.Nats.Tests;

public class NatsNamingTests
{
    [Theory]
    [InlineData("hobbyo.order.>", "hobbyo.order.order-placed", true)]
    [InlineData("hobbyo.order.>", "hobbyo.order", false)]
    [InlineData("hobbyo.*.order-placed", "hobbyo.order.order-placed", true)]
    [InlineData("hobbyo.*", "hobbyo.order.order-placed", false)]
    [InlineData("hobbyo.order.order-placed", "hobbyo.order.order-placed", true)]
    [InlineData("hobbyo.payment.>", "hobbyo.order.order-placed", false)]
    public void Wildcards_match_like_NATS(string pattern, string subject, bool expected) =>
        Assert.Equal(expected, NatsNaming.Matches(pattern, subject));

    [Fact]
    public void Subject_is_prefix_plus_identity_or_explicit()
    {
        var types = new MessageTypeRegistry(new MessengerOptions());
        Assert.Equal("hobbyo.order.order-placed", NatsNaming.Subject(typeof(OrderPlaced), NatsUri.Default, "hobbyo", types));
        Assert.Equal("legacy.orders", NatsNaming.Subject(typeof(OrderPlaced), NatsUri.Subject("legacy.orders"), "hobbyo", types));
        Assert.Throws<MessengerException>(() => NatsNaming.Subject(typeof(WithoutIdentity), NatsUri.Default, "hobbyo", types));
    }

    [Fact]
    public void Consumer_name_is_readable_stable_and_safe()
    {
        var method = typeof(PingHandler).GetMethod(nameof(PingHandler.Handle))!;
        var handler = new HandlerDescriptor(typeof(Ping), typeof(PingHandler), method) { Id = "tests.ping:tests.ping" };

        var name = NatsNaming.ConsumerName("ordering service", handler);

        Assert.Equal(name, NatsNaming.ConsumerName("ordering service", handler));
        Assert.StartsWith("ordering_service-tests_ping_tests_ping-", name);
        Assert.Matches("^[A-Za-z0-9_-]+$", name);
    }

    [Fact]
    public void Envelope_round_trips_through_headers()
    {
        var original = new SerializedEnvelope
        {
            Id = Guid.NewGuid(), MessageType = "order.order-placed", MessageVersion = 2, Mode = DeliveryMode.Publish,
            CorrelationId = Guid.NewGuid(), CausationId = Guid.NewGuid(), CreatedAt = DateTimeOffset.UtcNow,
            ContentType = "application/x-custom", Body = [1, 2, 3],
            Headers = new(StringComparer.Ordinal) { ["tenant-id"] = "acme", ["traceparent"] = "00-abc-def-01" },
        };

        var restored = NatsEnvelopeMapper.FromMessage(NatsEnvelopeMapper.ToHeaders(original), original.Body);

        Assert.Equal(original.Id, restored.Id);
        Assert.Equal(original.MessageVersion, restored.MessageVersion);
        Assert.Equal(original.Mode, restored.Mode);
        Assert.Equal(original.CausationId, restored.CausationId);
        Assert.Equal(original.CreatedAt, restored.CreatedAt);
        Assert.Equal("application/x-custom", restored.ContentType);
        Assert.Equal(original.Headers, restored.Headers);
        Assert.Equal(original.Body, restored.Body);
    }
}
