using System.Collections.Concurrent;
using System.Diagnostics;
using Hobbyo.Messenger.Metadata;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class MetadataTests
{
    public record Start(string Text);
    public record NestedStep;
    public record SentStep;
    public record PublishedStep;
    public record ScheduledStep;
    public record Overridden;
    public record Greet;
    public record Shout;
    public enum Priority { Low, High }
    public record Origin(string Service, int Instance);

    public class Journal
    {
        public ConcurrentDictionary<string, Envelope> Envelopes { get; } = new();
        public ConcurrentQueue<string> Entries { get; } = new();
    }

    public static class FlowHandlers
    {
        public static async Task Handle(Start _, IMessageContext context, Journal journal)
        {
            journal.Envelopes["start"] = context.Envelope;
            await context.InvokeAsync(new NestedStep());
            await context.SendAsync(new SentStep());
            await context.PublishAsync(new PublishedStep());
            await context.ScheduleAsync(new ScheduledStep(), DateTimeOffset.UtcNow.AddHours(1));
            await context.SendAsync(new Overridden(), new DeliveryOptions().WithHeader("tenant-id", "explicit"));
        }

        public static void Handle(NestedStep _, Envelope envelope, Journal journal) => journal.Envelopes["nested"] = envelope;
        public static void Handle(SentStep _, Envelope envelope, Journal journal) => journal.Envelopes["sent"] = envelope;
        public static void Handle(PublishedStep _, Envelope envelope, Journal journal) => journal.Envelopes["published"] = envelope;
        public static void Handle(ScheduledStep _, Envelope envelope, Journal journal) => journal.Envelopes["scheduled"] = envelope;
        public static void Handle(Overridden _, Envelope envelope, Journal journal) => journal.Envelopes["overridden"] = envelope;
    }

    private static Task<TestHost> StartFlowHostAsync(Action<Configuration.MessengerOptions>? configure = null) =>
        TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(FlowHandlers));
            configure?.Invoke(o);
        }, services => services.AddSingleton<Journal>());

    [Fact]
    public async Task Configured_headers_propagate_to_every_child_and_nested_invoke_inherits_all()
    {
        await using var host = await StartFlowHostAsync(o => o.Metadata.PropagateHeaders("tenant-id"));
        var options = new DeliveryOptions().WithHeader("tenant-id", "acme").WithHeader("request-only", "x");

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new Start("go"), options));

        var journal = host.Services.GetRequiredService<Journal>();
        Assert.Equal("acme", journal.Envelopes["start"].Headers["tenant-id"]);
        Assert.Equal("x", journal.Envelopes["nested"].Headers["request-only"]); // same logical request
        Assert.Equal("acme", journal.Envelopes["nested"].Headers["tenant-id"]);
        foreach (var name in new[] { "sent", "published" })
        {
            Assert.Equal("acme", journal.Envelopes[name].Headers["tenant-id"]);
            Assert.False(journal.Envelopes[name].Headers.ContainsKey("request-only"));
        }

        var scheduled = Assert.Single(tracker.Scheduled);
        Assert.Equal("acme", scheduled.Headers["tenant-id"]);
    }

    [Fact]
    public async Task Explicit_delivery_options_header_wins_over_propagated_one()
    {
        await using var host = await StartFlowHostAsync(o => o.Metadata.PropagateAllHeaders());

        await host.TrackAsync(bus => bus.InvokeAsync(new Start("go"), new DeliveryOptions().WithHeader("tenant-id", "acme")));

        Assert.Equal("explicit", host.Services.GetRequiredService<Journal>().Envelopes["overridden"].Headers["tenant-id"]);
    }

    [Fact]
    public async Task Headers_do_not_propagate_to_async_children_unless_configured()
    {
        await using var host = await StartFlowHostAsync();

        await host.TrackAsync(bus => bus.InvokeAsync(new Start("go"), new DeliveryOptions().WithHeader("tenant-id", "acme")));

        var journal = host.Services.GetRequiredService<Journal>();
        Assert.Equal("acme", journal.Envelopes["nested"].Headers["tenant-id"]);
        Assert.False(journal.Envelopes["sent"].Headers.ContainsKey("tenant-id"));
    }

    // --- custom ambient state: current user ---------------------------------------------------------

    public record RenameProfile(string Name);
    public record ProfileRenamed(string Name);

    public sealed class CurrentUser
    {
        public string? Name { get; set; }
    }

    public sealed class CurrentUserPropagator : IContextPropagator
    {
        public static readonly MetadataKey<string> UserKey = new("user");
        public static int Extracted;

        public void Inject(IServiceProvider scope, Envelope outgoing, IMessageContext? cause)
        {
            if (scope.GetRequiredService<CurrentUser>().Name is { } name)
                outgoing.SetMetadata(UserKey, name);
        }

        public void Extract(Envelope incoming, IServiceProvider scope)
        {
            Interlocked.Increment(ref Extracted);
            scope.GetRequiredService<CurrentUser>().Name = incoming.GetMetadata(UserKey);
        }
    }

    public static class ProfileHandlers
    {
        public static ProfileRenamed Handle(RenameProfile command, CurrentUser user, Journal journal)
        {
            journal.Entries.Enqueue($"rename by {user.Name}");
            return new ProfileRenamed(command.Name);
        }

        public static void Handle(ProfileRenamed e, CurrentUser user, Journal journal) => journal.Entries.Enqueue($"renamed seen by {user.Name}");
    }

    [Fact]
    public async Task Custom_propagator_restores_ambient_state_in_async_handler_scope_and_root_invoke_does_not_extract()
    {
        await using var host = await TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(ProfileHandlers));
            o.Metadata.AddPropagator<CurrentUserPropagator>();
        }, services => services.AddSingleton<Journal>().AddScoped<CurrentUser>());
        var extractedBefore = CurrentUserPropagator.Extracted;

        await host.Tracker.TrackAsync(async () =>
        {
            await using var scope = host.Services.CreateAsyncScope();
            scope.ServiceProvider.GetRequiredService<CurrentUser>().Name = "alice";
            await scope.ServiceProvider.GetRequiredService<IMessageBus>().InvokeAsync(new RenameProfile("Alice B."));
        });

        Assert.Equal(["rename by alice", "renamed seen by alice"], host.Services.GetRequiredService<Journal>().Entries);
        Assert.Equal(1, CurrentUserPropagator.Extracted - extractedBefore); // only the async ProfileRenamed, not the root invoke
    }

    // --- [FromMetadata] and typed keys -------------------------------------------------------------

    public static class GreetHandler
    {
        public static string Handle(
            Greet _,
            [FromMetadata("tenant-id")] Guid tenant,
            [FromMetadata("priority")] Priority priority,
            [FromMetadata("origin")] Origin origin,
            [FromMetadata("lang")] string? language,
            [FromMetadata("count")] int count = 7) =>
            $"{tenant}|{priority}|{origin.Service}#{origin.Instance}|{language ?? "none"}|{count}";
    }

    public static class ShoutHandler
    {
        public static string Handle(Shout _, [FromMetadata("tenant-id")] Guid tenant) => tenant.ToString();
    }

    public static class InvalidMetadataHandlers
    {
        public static void Handle(Greet _, [FromMetadata("service")] IDisposable service) { }

        public static void Handle(Shout _, [FromMetadata("")] string empty) { }
    }

    [Fact]
    public async Task FromMetadata_binds_typed_headers_with_optional_fallbacks()
    {
        await using var host = await TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(GreetHandler)));
        var tenant = Guid.NewGuid();
        var options = new DeliveryOptions()
            .WithMetadata(new MetadataKey<Guid>("tenant-id"), tenant)
            .WithMetadata(new MetadataKey<Priority>("priority"), Priority.High)
            .WithMetadata(new MetadataKey<Origin>("origin"), new Origin("web", 2));

        var result = await host.InScopeAsync(bus => bus.InvokeAsync<string>(new Greet(), options));

        Assert.Equal($"{tenant}|High|web#2|none|7", result);
    }

    [Fact]
    public async Task Missing_required_metadata_fails_the_processing()
    {
        await using var host = await TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(ShoutHandler)));

        var ex = await Assert.ThrowsAsync<MessengerException>(() => host.InScopeAsync(bus => bus.InvokeAsync<string>(new Shout())));

        Assert.Contains("'tenant-id'", ex.Message);
    }

    [Fact]
    public async Task Invalid_FromMetadata_parameters_fail_at_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(InvalidMetadataHandlers))));

        Assert.Equal(2, ex.Errors.Count);
        Assert.All(ex.Errors, e => Assert.StartsWith(Handlers.DiagnosticCodes.InvalidMetadataParameter, e));
    }

    [Fact]
    public void Typed_metadata_round_trips_through_headers()
    {
        var envelope = new Envelope(new Greet());
        var at = new DateTimeOffset(2026, 10, 22, 12, 30, 15, 123, TimeSpan.FromHours(2));

        envelope.SetMetadata(new MetadataKey<DateTimeOffset>("at"), at);
        envelope.SetMetadata(new MetadataKey<decimal>("amount"), 12.5m);
        envelope.SetMetadata(new MetadataKey<Origin>("origin"), new Origin("worker", 1));
        envelope.SetMetadata(new MetadataKey<string?>("gone"), "x");
        envelope.SetMetadata(new MetadataKey<string?>("gone"), null);

        Assert.Equal(at, envelope.GetMetadata(new MetadataKey<DateTimeOffset>("at")));
        Assert.Equal("12.5", envelope.Headers["amount"]);
        Assert.Equal(12.5m, envelope.GetMetadata(new MetadataKey<decimal>("amount")));
        Assert.Equal(new Origin("worker", 1), envelope.GetMetadata(new MetadataKey<Origin>("origin")));
        Assert.False(envelope.TryGetMetadata(new MetadataKey<string?>("gone"), out _));
        Assert.Null(envelope.GetMetadata(new MetadataKey<Guid?>("missing")));
    }

    // --- tracing ---------------------------------------------------------------------------------------

    public record TraceMe;
    public record Traced;

    public static class TraceHandlers
    {
        public static Traced Handle(TraceMe _) => new();

        public static void Handle(Traced _) { }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Trace_continues_across_an_async_hop_when_trace_context_is_enabled(bool traceContext)
    {
        var stopped = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == MessengerDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = stopped.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        await using var host = await TestHost.StartAsync(o =>
        {
            o.Discovery.AddHandler(typeof(TraceHandlers));
            o.Metadata.TraceContext = traceContext;
        });

        var tracker = await host.TrackAsync(bus => bus.InvokeAsync(new TraceMe()));

        var traced = Assert.Single(tracker.Processed).Envelope;
        var root = stopped.Single(a => (string?)a.GetTagItem("messaging.message.id") == traced.CausationId.ToString());
        var consumer = stopped.Single(a => (string?)a.GetTagItem("messaging.message.id") == traced.Id.ToString());

        Assert.Equal(ActivityKind.Consumer, consumer.Kind);
        if (traceContext)
        {
            Assert.Equal(root.TraceId, consumer.TraceId);
            Assert.Equal(root.SpanId, consumer.ParentSpanId);
        }
        else
        {
            Assert.NotEqual(root.TraceId, consumer.TraceId);
        }
    }
}
