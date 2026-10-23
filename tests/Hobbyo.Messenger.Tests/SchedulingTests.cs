using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Hobbyo.Messenger.Tests;

public class SchedulingTests
{
    public record Remind(string Text);
    public record CreateReminder(string Text, DateTimeOffset At);
    public record CancelReminder;

    public class Received
    {
        public ConcurrentQueue<string> Texts { get; } = new();
    }

    public static class Handlers
    {
        public static void Handle(Remind m, Received received) => received.Texts.Enqueue(m.Text);

        public static OutgoingMessages Handle(CreateReminder m) => new OutgoingMessages().Schedule(new Remind(m.Text), m.At, key: "reminder");

        public static Task Handle(CancelReminder _, IMessageContext context) => context.CancelScheduledAsync("reminder").AsTask();
    }

    private static Task<TestHost> StartAsync(FakeTimeProvider time) => TestHost.StartAsync(
        o => o.Discovery.AddHandler(typeof(Handlers)),
        s => s.AddSingleton<Received>().AddSingleton<TimeProvider>(time));

    [Fact]
    public async Task Scheduling_with_same_key_replaces_previous_message()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(time);

        await host.InScopeAsync(bus => bus.InvokeAsync(new CreateReminder("first", time.GetUtcNow().AddMinutes(10))));
        await host.InScopeAsync(bus => bus.InvokeAsync(new CreateReminder("second", time.GetUtcNow().AddMinutes(20))));

        await host.Tracker.TrackAsync(() =>
        {
            time.Advance(TimeSpan.FromMinutes(30));
            return Task.CompletedTask;
        });

        Assert.Equal(["second"], host.Services.GetRequiredService<Received>().Texts);
    }

    [Fact]
    public async Task Cancelled_schedule_never_fires()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var host = await StartAsync(time);

        await host.InScopeAsync(bus => bus.InvokeAsync(new CreateReminder("x", time.GetUtcNow().AddMinutes(10))));
        await host.InScopeAsync(bus => bus.InvokeAsync(new CancelReminder()));

        time.Advance(TimeSpan.FromMinutes(30));
        await host.Tracker.WaitForIdleAsync();

        Assert.Empty(host.Services.GetRequiredService<Received>().Texts);
    }
}
