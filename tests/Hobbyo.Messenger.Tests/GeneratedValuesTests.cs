using System.Collections.Concurrent;
using Hobbyo.Messenger.Configuration;
using Hobbyo.Messenger.Handlers;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class GeneratedValuesTests
{
    public record CreatePost([Generated] Guid PostId, string Title);
    public record CreateComment(Guid PostId, string Text)
    {
        [Generated] public Guid CommentId { get; init; }
    }
    public record ImportPost([Generated] Guid PostId, string Title);
    public record CreateTag([Generated] string Slug);
    public record ReadOnlyId
    {
        [Generated] public Guid Id { get; }
    }
    public record WrapPost(Guid PostId);

    public sealed class Received
    {
        public ConcurrentQueue<object> Messages { get; } = new();
    }

    public static class PostHandler
    {
        public static Guid Handle(CreatePost command, Received received)
        {
            received.Messages.Enqueue(command);
            return command.PostId;
        }

        public static Guid Handle(CreateComment command) => command.CommentId;

        public static void Handle(ImportPost command, Received received) => received.Messages.Enqueue(command);

        /// <summary>A nested invoke from trusted code — the id must not be overwritten.</summary>
        public static Task<Guid> HandleAsync(WrapPost command, IMessageContext context) =>
            context.InvokeAsync<Guid>(new CreatePost(command.PostId, "nested"));
    }

    public static class TagHandler
    {
        public static string Handle(CreateTag command) => command.Slug;
    }

    public static class InvalidGeneratedHandler
    {
        public static void Handle(ReadOnlyId command) { }

        public static void Handle(CreateTag command) { }
    }

    private static Task<TestHost> StartAsync(Action<MessengerOptions>? configure = null) =>
        TestHost.StartAsync(
            o =>
            {
                o.Discovery.AddHandler(typeof(PostHandler));
                configure?.Invoke(o);
            },
            s => s.AddSingleton<Received>());

    [Fact]
    public async Task Root_invoke_overwrites_spoofed_value()
    {
        await using var host = await StartAsync();
        var spoofed = Guid.NewGuid();

        var id = await host.InScopeAsync(bus => bus.InvokeAsync<Guid>(new CreatePost(spoofed, "Hello")));

        Assert.NotEqual(spoofed, id);
        Assert.NotEqual(Guid.Empty, id);
        Assert.Equal(7, id.Version);
    }

    [Fact]
    public async Task Original_message_instance_is_not_mutated()
    {
        await using var host = await StartAsync();
        var command = new CreatePost(Guid.Empty, "Hello");

        await host.InScopeAsync(bus => bus.InvokeAsync<Guid>(command));

        Assert.Equal(Guid.Empty, command.PostId);
    }

    [Fact]
    public async Task Attribute_on_property_works()
    {
        await using var host = await StartAsync();

        var id = await host.InScopeAsync(bus => bus.InvokeAsync<Guid>(new CreateComment(Guid.NewGuid(), "x") { CommentId = Guid.Empty }));

        Assert.NotEqual(Guid.Empty, id);
    }

    [Fact]
    public async Task Nested_invoke_keeps_value()
    {
        await using var host = await StartAsync();
        var postId = Guid.NewGuid();

        var id = await host.InScopeAsync(bus => bus.InvokeAsync<Guid>(new WrapPost(postId)));

        Assert.Equal(postId, id);
    }

    [Fact]
    public async Task Async_send_keeps_value()
    {
        await using var host = await StartAsync();
        var postId = Guid.NewGuid();

        await host.TrackAsync(bus => bus.SendAsync(new ImportPost(postId, "imported")).AsTask());

        var received = Assert.Single(host.Services.GetRequiredService<Received>().Messages.OfType<ImportPost>());
        Assert.Equal(postId, received.PostId);
    }

    [Fact]
    public async Task WhenDefault_mode_keeps_provided_value()
    {
        await using var host = await StartAsync(o => o.GeneratedValues.Mode = GeneratedValueMode.WhenDefault);
        var provided = Guid.NewGuid();

        var kept = await host.InScopeAsync(bus => bus.InvokeAsync<Guid>(new CreatePost(provided, "a")));
        var generated = await host.InScopeAsync(bus => bus.InvokeAsync<Guid>(new CreatePost(Guid.Empty, "b")));

        Assert.Equal(provided, kept);
        Assert.NotEqual(Guid.Empty, generated);
    }

    [Fact]
    public async Task Custom_generator_is_used()
    {
        await using var host = await StartAsync(o =>
        {
            o.GeneratedValues.For(() => "tag-42");
            o.Discovery.AddHandler(typeof(TagHandler));
        });

        var slug = await host.InScopeAsync(bus => bus.InvokeAsync<string>(new CreateTag("evil")));

        Assert.Equal("tag-42", slug);
    }

    [Fact]
    public async Task ApplyWhen_can_disable_generation()
    {
        await using var host = await StartAsync(o => o.GeneratedValues.ApplyWhen(_ => false));
        var provided = Guid.NewGuid();

        var id = await host.InScopeAsync(bus => bus.InvokeAsync<Guid>(new CreatePost(provided, "a")));

        Assert.Equal(provided, id);
    }

    [Fact]
    public async Task Unwritable_member_and_missing_generator_fail_startup()
    {
        var ex = await Assert.ThrowsAsync<MessengerConfigurationException>(() =>
            TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(InvalidGeneratedHandler))));

        Assert.Equal(2, ex.Errors.Count);
        Assert.All(ex.Errors, e => Assert.StartsWith(DiagnosticCodes.InvalidGeneratedMember, e));
        Assert.Contains(ex.Errors, e => e.Contains("ReadOnlyId.Id") && e.Contains("not writable"));
        Assert.Contains(ex.Errors, e => e.Contains("CreateTag.Slug") && e.Contains("no generator"));
    }
}
