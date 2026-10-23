using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Delivery;
using Hobbyo.Messenger.ErrorHandling;
using Hobbyo.Messenger.Serialization;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class ErrorHandlingTests
{
    public sealed class LibraryConflictException() : Exception("conflict");

    public sealed class SpecificConflictException() : Exception("specific conflict");

    private static readonly MessageVersionTooNewException TooNew = new(new MessageTypeIdentity("test.anything", 9), 1);

    [Fact]
    public async Task A_catch_all_rule_does_not_shadow_the_library_rules()
    {
        // Wolverine style: everything dead-lettered after two retries
        await using var host = await TestHost.StartAsync(o => o.ErrorHandling.On<Exception>().Retry(2).ThenDeadLetter());
        var errors = host.Services.GetRequiredService<MessengerOptions>().ErrorHandling;

        // a message from a newer deployment is still waited for, not dead-lettered on the third attempt
        Assert.All(Enumerable.Range(1, 4), attempt => Assert.IsType<ErrorDecision.RetryAfterDecision>(errors.Decide(TooNew, attempt)));
        Assert.IsType<ErrorDecision.RetryAfterDecision>(errors.Decide(new UnknownMessageTypeException(new MessageTypeIdentity("x", 1)), 3));
        Assert.IsType<ErrorDecision.RetryAfterDecision>(errors.Decide(new UnsupportedContentTypeException("application/x-new"), 3));

        // everything else follows the catch-all
        Assert.IsType<ErrorDecision.RetryNowDecision>(errors.Decide(new InvalidOperationException(), 2));
        Assert.IsType<ErrorDecision.DeadLetterDecision>(errors.Decide(new InvalidOperationException(), 3));
    }

    [Fact]
    public async Task A_rule_for_the_same_exception_type_overrides_a_library_rule()
    {
        await using var host = await TestHost.StartAsync(o =>
        {
            o.ErrorHandling.On<Exception>().DeadLetterImmediately();
            o.ErrorHandling.On<MessageVersionTooNewException>().RetryWithCooldown(TimeSpan.FromHours(1)).ThenDiscard();
        });
        var errors = host.Services.GetRequiredService<MessengerOptions>().ErrorHandling;

        Assert.Equal(ErrorDecision.RetryAfter(TimeSpan.FromHours(1)), errors.Decide(TooNew, 1));
        Assert.IsType<ErrorDecision.DiscardDecision>(errors.Decide(TooNew, 2));
    }

    [Fact]
    public void Precedence_library_then_overriding_user_rule_then_user_rules_then_default()
    {
        var errors = new ErrorHandlingOptions();
        var catchAll = errors.On<Exception>().DeadLetterImmediately();
        var filtered = errors.On<SpecificConflictException>(_ => false).DiscardImmediately();
        var library = errors.Library.On<LibraryConflictException>().Retry(3);
        var otherLibrary = errors.Library.On<SpecificConflictException>().Retry(5);

        Assert.Same(library, errors.RuleFor(new LibraryConflictException()));
        Assert.Same(otherLibrary, errors.RuleFor(new SpecificConflictException())); // the user rule's filter does not match
        Assert.Same(catchAll, errors.RuleFor(new InvalidOperationException()));
        Assert.Equal(typeof(SpecificConflictException), filtered.ExceptionType);

        var overriding = errors.On<LibraryConflictException>().DiscardImmediately();
        Assert.Same(overriding, errors.RuleFor(new LibraryConflictException()));
    }

    [Fact]
    public void Without_rules_the_default_applies()
    {
        var errors = new ErrorHandlingOptions();
        Assert.Same(errors.Default, errors.RuleFor(new InvalidOperationException()));
    }

    [Fact]
    public async Task An_unreadable_message_is_serialized_back_byte_for_byte()
    {
        await using var host = await TestHost.StartAsync(_ => { });
        var raw = new SerializedEnvelope
        {
            Id = Guid.NewGuid(),
            MessageType = "someone-else.unknown",
            MessageVersion = 3,
            Mode = DeliveryMode.Publish,
            CorrelationId = Guid.NewGuid(),
            CreatedAt = DateTimeOffset.UtcNow,
            Headers = { ["tenant"] = "acme" },
            ContentType = "application/x-protobuf",
            Body = [1, 2, 3, 250],
        };
        var envelope = UnreadableMessage.CreateEnvelope(raw);
        envelope.Headers[MessengerHeaders.SourceAddress] = "hobbyo.someone-else.unknown";

        // e.g. what a durable dead letter queue stores — RequireStableIdentity does not apply to the raw payload
        var serialized = host.Services.GetRequiredService<IEnvelopeSerializer>().Serialize(envelope);

        Assert.Equal(raw.Id, serialized.Id);
        Assert.Equal("someone-else.unknown", serialized.MessageType);
        Assert.Equal(3, serialized.MessageVersion);
        Assert.Equal("application/x-protobuf", serialized.ContentType);
        Assert.Equal(raw.Body, serialized.Body);
        Assert.Equal("acme", serialized.Headers["tenant"]);
        Assert.Equal("hobbyo.someone-else.unknown", serialized.Headers[MessengerHeaders.SourceAddress]);
    }
}
