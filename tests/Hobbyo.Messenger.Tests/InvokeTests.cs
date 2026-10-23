using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class InvokeTests
{
    public record Add(int A, int B);
    public record Greet(string Name);
    public record Outer(int Value);
    public record Inner(int Value);

    public static class CalculatorHandler
    {
        public static int Handle(Add message) => message.A + message.B;
    }

    public class Greeter(string prefix)
    {
        public Task<string> HandleAsync(Greet message, CancellationToken ct) => Task.FromResult($"{prefix} {message.Name}");
    }

    /// <summary>Scoped service — proves that a nested invoke runs in the same scope.</summary>
    public class ScopeProbe
    {
        public Guid Id { get; } = Guid.NewGuid();
    }

    public static class NestingHandler
    {
        public static async Task<(Guid Outer, Guid Inner, int Depth)> HandleAsync(Outer message, IMessageBus bus, ScopeProbe probe, IMessageContext context)
        {
            var inner = await bus.InvokeAsync<(Guid, int)>(new Inner(message.Value));
            return (probe.Id, inner.Item1, inner.Item2);
        }

        public static (Guid, int) Handle(Inner message, ScopeProbe probe, IMessageContext context) => (probe.Id, context.Depth);
    }

    [Fact]
    public async Task Invoke_returns_result_of_static_handler()
    {
        await using var host = await TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(CalculatorHandler)));

        var result = await host.InScopeAsync(bus => bus.InvokeAsync<int>(new Add(2, 3)));

        Assert.Equal(5, result);
    }

    [Fact]
    public async Task Invoke_creates_instance_handler_with_constructor_injection()
    {
        await using var host = await TestHost.StartAsync(
            o => o.Discovery.AddHandler<Greeter>(),
            s => s.AddSingleton("Hi"));

        var result = await host.InScopeAsync(bus => bus.InvokeAsync<string>(new Greet("Tobi")));

        Assert.Equal("Hi Tobi", result);
    }

    [Fact]
    public async Task Nested_invoke_runs_inline_in_the_same_scope()
    {
        await using var host = await TestHost.StartAsync(
            o => o.Discovery.AddHandler(typeof(NestingHandler)),
            s => s.AddScoped<ScopeProbe>());

        var (outer, inner, depth) = await host.InScopeAsync(bus => bus.InvokeAsync<(Guid, Guid, int)>(new Outer(1)));

        Assert.Equal(outer, inner);
        Assert.Equal(1, depth);
    }

    [Fact]
    public async Task Invoke_without_handler_throws()
    {
        await using var host = await TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(CalculatorHandler)));

        await Assert.ThrowsAsync<NoHandlerException>(() => host.InScopeAsync(bus => bus.InvokeAsync(new Greet("x"))));
    }

    [Fact]
    public async Task Invoke_with_wrong_result_type_throws()
    {
        await using var host = await TestHost.StartAsync(o => o.Discovery.AddHandler(typeof(CalculatorHandler)));

        await Assert.ThrowsAsync<MessengerException>(() => host.InScopeAsync(bus => bus.InvokeAsync<string>(new Add(1, 1))));
    }
}
