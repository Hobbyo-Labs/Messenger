using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Tests;

public class ValidationTests
{
    public record ParticipantJoined(Guid Id);
    public record ParticipantLeft(Guid Id);

    public interface INotRegistered;

    /// <summary>Bug from hobbyo: HandleJoined was never called.</summary>
    public static class MisnamedHandler
    {
        public static void Handle(ParticipantLeft e) { }

        public static void HandleJoined(ParticipantJoined e) { }
    }

    public static class IgnoredHelperHandler
    {
        public static void Handle(ParticipantLeft e) { }

        [NotHandler]
        public static void HandleHelper(ParticipantJoined e) { }
    }

    public static class UnresolvableDependencyHandler
    {
        public static void Handle(ParticipantLeft e, INotRegistered missing) { }
    }

    [Fact]
    public async Task Suspicious_method_fails_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(MisnamedHandler))));

        var error = Assert.Single(ex.Errors);
        Assert.StartsWith(DiagnosticCodes.SuspiciousMethod, error);
        Assert.Contains("HandleJoined", error);
    }

    [Fact]
    public async Task NotHandler_attribute_silences_the_check()
    {
        await using var host = await TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(IgnoredHelperHandler)));
    }

    [Fact]
    public async Task Unresolvable_parameter_fails_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(UnresolvableDependencyHandler))));

        Assert.StartsWith(DiagnosticCodes.UnboundParameter, Assert.Single(ex.Errors));
    }
}
