using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using Bakery;
using Hobbyo.Messenger;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

// Core + CQRS under Native AOT: `dotnet publish -c Release` gives a native binary with no trim/AOT warnings.
// Handlers are called through the source generator's typed calls; JSON (messages, saga state, metadata values) goes
// through BakeryJson — reflection-based JSON is off in a native app, and MSG015 at startup would name a missing type.
var builder = Host.CreateApplicationBuilder(args);
builder.Logging.ClearProviders().AddSimpleConsole().SetMinimumLevel(LogLevel.Warning); // startup warnings (e.g. MSG014) would show here
builder.Services.AddSingleton<Journal>();
builder.Services.AddSingleton<OrderRepository>();
builder.Services.AddSingleton<IEntityLoader<Order, Guid>>(sp => sp.GetRequiredService<OrderRepository>());
builder.Services.AddSingleton<IEntityStore<Order>>(sp => sp.GetRequiredService<OrderRepository>());
builder.Services
    .AddMessenger(o =>
    {
        o.Identities.Namespace("Bakery", "bakery");
        o.Serialization.AddJsonContext(BakeryJson.Default);
        o.Serialization.JsonReflectionFallback = false; // a `dotnet run` (JIT) checks the same as the native binary
        o.Metadata.PropagateHeaders("shift", "oven-id", "origin");
        o.Middleware.Use<CountingMiddleware>();
        o.Local.AssignQueue(h => h.MessageType == typeof(BakeBatch) ? "oven" : h.HandlerType == typeof(BakingSaga) ? "sagas" : null);
        o.Local.Queue("oven", q => q.MaxParallelism = 4);
        o.Local.Queue("sagas", q => q.MaxParallelism = 1); // one saga step at a time — no optimistic-concurrency retries
    })
    .AddCqrs(o => o.Entity<Order, Guid>()); // typed entity access — required without dynamic code (CQRS006)

using var host = builder.Build();
await host.StartAsync();

var journal = host.Services.GetRequiredService<Journal>();
var failures = new List<string>();
void Check(bool condition, string what)
{
    Console.WriteLine($"  {(condition ? "ok " : "FAIL")} {what}");
    if (!condition) failures.Add(what);
}

// PublishAot also turns dynamic code off for `dotnet run`, so the JIT run takes the same code paths as the native binary
Console.WriteLine($"Dynamic code: {(RuntimeFeature.IsDynamicCodeSupported ? "supported" : "not supported")}");

// 1. use case → aggregate (static + instance Handle) → inline On listener → OrderPlaced → saga → ordered batches → saga completes
var headers = new DeliveryOptions()
    .WithMetadata(BakeryMetadata.Shift, "morning")
    .WithMetadata(BakeryMetadata.Oven, Guid.CreateVersion7())
    .WithMetadata(BakeryMetadata.Origin, new Origin("web", 7));
var spoofed = Guid.NewGuid();
Guid orderId;
await using (var scope = host.Services.CreateAsyncScope())
{
    var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
    orderId = await bus.InvokeAsync<Guid>(new PlaceOrder(spoofed, "Ada", ["rye", "spelt", "rye"]), headers);
}

Console.WriteLine("Place an order (use case + aggregate + saga):");
Check(orderId != spoofed && orderId.Version == 7, "[Generated] order id replaced at the entry point");
var order = await host.Services.GetRequiredService<OrderRepository>().FindAsync(orderId, default);
Check(order is { Customer: "Ada", Loaves.Count: 3 }, "aggregate created by static Handle, loaves added by instance Handle");
Check(await WaitAsync(() => journal.CompletedSagas.ContainsKey(orderId)), "saga started by OrderPlaced and completed after both batches");
Check(journal.Notes.Where(n => n.StartsWith($"bake {orderId:N}/", StringComparison.Ordinal)).Select(n => n.Split(' ')[1][^1..]).SequenceEqual(["1", "2"]),
    "batches of one order baked in send order ([OrderedBy] on a parallel queue)");
Check(journal.Notes.Any(n => n.Contains($"key={orderId}") && n.Contains("shift=morning") && n.Contains("from=web#7")),
    "[FromMetadata] Guid / string? / JSON record bound from propagated headers");
Check(journal.HandledCounts.GetValueOrDefault(nameof(BakeBatch)) == 2, "global middleware created and run");

// 2. a v1 payload (as stored by an older deployment) is upcast on read and starts a saga like a v2 one
Console.WriteLine("Read an old message (upcasting):");
var envelopes = host.Services.GetRequiredService<IEnvelopeSerializer>();
var oldOrder = Guid.CreateVersion7();
var stored = envelopes.Serialize(new Envelope(new OrderPlacedV1(oldOrder, 1)) { MessageType = "bakery.order-placed", MessageVersion = 1, Mode = DeliveryMode.Publish });
var read = envelopes.Deserialize(stored);
Check(read.Message is OrderPlaced { Channel: "phone", Loaves: 1 } && read.MessageVersion == 2, "OrderPlacedV1 → OrderPlaced through IUpcaster");
await using (var scope = host.Services.CreateAsyncScope())
    await scope.ServiceProvider.GetRequiredService<IMessageBus>().PublishAsync(read.Message, headers);
Check(await WaitAsync(() => journal.CompletedSagas.ContainsKey(oldOrder)), "upcast event handled by the saga");

await host.StopAsync();
foreach (var note in journal.Notes) Console.WriteLine($"  · {note}");
Console.WriteLine(failures.Count == 0 ? "All checks passed." : $"{failures.Count} check(s) failed.");
return failures.Count == 0 ? 0 : 1;

static async Task<bool> WaitAsync(Func<bool> condition)
{
    for (var i = 0; i < 200 && !condition(); i++) await Task.Delay(25);
    return condition();
}

/// <summary>
/// Every type that is serialized as JSON: messages that may be stored or transported (all versions), saga states of the JSON saga store
/// and metadata values written as JSON. The messenger applies its own options (web defaults) — the context only supplies the metadata.
/// </summary>
[JsonSerializable(typeof(OrderPlaced))]
[JsonSerializable(typeof(OrderPlacedV1))]
[JsonSerializable(typeof(BakingSaga))]
[JsonSerializable(typeof(Origin))]
internal partial class BakeryJson : JsonSerializerContext;
