using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class MiddlewareTests
{
    public interface IAudited;
    public record DoAudited(int N) : IAudited;
    public record DoPlain(int N);

    public class Calls
    {
        public ConcurrentQueue<string> Log { get; } = new();
    }

    public class OuterMiddleware(Calls calls) : IMessageMiddleware
    {
        public async ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
        {
            calls.Log.Enqueue("outer:before");
            var result = await next(context);
            calls.Log.Enqueue("outer:after");
            return result;
        }
    }

    public class AuditMiddleware(Calls calls) : IMessageMiddleware
    {
        public ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next)
        {
            calls.Log.Enqueue($"audit:{context.Message.GetType().Name}");
            return next(context);
        }
    }

    public class ShortCircuitMiddleware : IMessageMiddleware
    {
        public ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next) => ValueTask.FromResult<object?>(-1);
    }

    public static class Handlers
    {
        public static int Handle(DoAudited m, Calls calls)
        {
            calls.Log.Enqueue("handler");
            return m.N;
        }

        [UseMiddleware(typeof(ShortCircuitMiddleware))]
        public static int Handle(DoPlain m, Calls calls)
        {
            calls.Log.Enqueue("handler");
            return m.N;
        }
    }

    private static Task<TestHost> StartAsync() => TestHost.StartAsync(
        o =>
        {
            o.Discovery.AddHandler(typeof(Handlers));
            o.Middleware.Use<AuditMiddleware>().For<IAudited>().WithOrder(10);
            o.Middleware.Use<OuterMiddleware>();
        },
        s => s.AddSingleton<Calls>());

    [Fact]
    public async Task Middlewares_wrap_handler_in_order_and_respect_filters()
    {
        await using var host = await StartAsync();

        var result = await host.InScopeAsync(bus => bus.InvokeAsync<int>(new DoAudited(7)));

        Assert.Equal(7, result);
        Assert.Equal(["outer:before", "audit:DoAudited", "handler", "outer:after"], host.Services.GetRequiredService<Calls>().Log);
    }

    [Fact]
    public async Task Attribute_middleware_can_short_circuit()
    {
        await using var host = await StartAsync();

        var result = await host.InScopeAsync(bus => bus.InvokeAsync<int>(new DoPlain(7)));

        Assert.Equal(-1, result);
        Assert.Equal(["outer:before", "outer:after"], host.Services.GetRequiredService<Calls>().Log);
    }
}
