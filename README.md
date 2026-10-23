# Hobbyo.Messenger

An in-process message bus for .NET with an optional CQRS layer, inspired by [Wolverine](https://wolverinefx.net) — but not CQRS-only.

- **Use cases** orchestrate several commands and react to the events they raise **in one scope and one DB transaction**: any exception rolls everything back, no compensations needed.
- **Sagas** cover the long-running, asynchronous case **with** compensations and timeouts.
- **Aggregate handlers and `[Entity]` loading**: the bus loads the aggregate/entity by the id from the message through your repository or `DbContext`.
- **Strict startup validation**: a misnamed handler (`HandleJoined` instead of `Handle`), an unresolvable parameter or a missing loader fails at startup, not silently in production.
- **Every component is an interface** and can be replaced.

> Status: early. Reflection-based handler model (source generator planned), in-memory transport/outbox/scheduler. NATS JetStream transport available; payload upcasting and pluggable formats available; durable outbox/inbox available — see [docs/design.md](docs/design.md).

## Why not Wolverine?

Wolverine is great, but for our app it is too CQRS-centric (every message = its own handler and transaction; orchestration in one transaction is not first-class), discovery fails silently, runtime Roslyn codegen costs memory, and the scheduler has no keys. Details in [docs/design.md §1](docs/design.md#1-what-wolverine-does-relevant-part).

## Packages

| Package | Role |
|---|---|
| `Hobbyo.Messenger.Abstractions` | `IMessageBus`, `IMessageContext`, `Envelope`, `IMessageMiddleware`, attributes (`[Handler]`, `[MessageIdentity]`, `[HandlerIdentity]`, `[RenamedFrom]`, `[Generated]`, `[UseMiddleware]`) — what application code references. |
| `Hobbyo.Messenger` | Core runtime: discovery + validation, invokers, middleware pipeline, outbox, routing, local transport, keyed scheduler, error policies. Knows nothing about CQRS. |
| `Hobbyo.Messenger.Cqrs.Abstractions` | `ICommand`/`IQuery<T>`/`IEvent`, `[Entity]`, `[AggregateId]`, `IEntityLoader`/`IEntityStore`, `IHasDomainEvents`, `UseCase<…>`, `Saga`, `[InTransaction]`, `[SagaId]`, `[SagaIdentity]`. |
| `Hobbyo.Messenger.Cqrs` | CQRS layer built only on the core's public extension points: roles + rules, aggregate handlers, entity loading, domain events, use cases, sagas, `ICommandBus`/`IQueryBus`/`IEventBus`. |
| `Hobbyo.Messenger.EntityFrameworkCore` | Transaction middleware, entity access via `DbContext`, domain events from the ChangeTracker, saga stores, and durable messaging (`UseDurableMessaging()`: transactional outbox, durable local queues, inbox, scheduler and dead letters in the database). |
| `Hobbyo.Messenger.Nats` | NATS JetStream transport (`nats://`): streams per module, a durable consumer per handler, ack after commit, `Nats-Msg-Id` dedupe. |
| `Hobbyo.Messenger.Testing` | `MessageTracker` — wait until the whole async cascade has been processed; `IdentitySnapshot` — an `identities.json` snapshot test of the durable identities. |

## Quick start

```csharp
builder.Services
    .AddMessenger(o =>
    {
        o.Middleware.Use<LoggingMiddleware>();                       // everywhere
        o.Middleware.Use<AuthorizationMiddleware>().For<IRequiresLogin>();
        o.ErrorHandling.On<TimeoutException>().Retry(2).RetryWithCooldown(TimeSpan.FromSeconds(1)).ThenDeadLetter();
    })
    .AddCqrs(o => o.AggregatesDerivedFrom(typeof(Entity)))
    .AddEntityFrameworkCore<AppDb>(o => o.TransactionsFor(h => !h.IsQuery()));
```

```csharp
public record CreatePost([Generated] Guid PostId, Guid AuthorId, string Title) : ICommand;
public record PostCreated(Guid PostId, string Title) : IEvent;

public sealed class Post : Entity   // your base class that records domain events (IHasDomainEvents)
{
    // static Handle = creates the aggregate; the bus stores it (DbContext.Add)
    public static Post Handle(CreatePost c) { /* validate, record PostCreated */ }

    // instance Handle = the bus loads the Post by c.PostId from the DB first
    public void Handle(RenamePost c) { ... }
}

[Handler]
public static class PostNotifications
{
    // async subscriber: runs after commit, in its own scope/transaction
    public static Task Handle(PostCreated e, [Entity] Post post, IMailer mailer) => ...;
}

// somewhere in an endpoint
await bus.InvokeAsync(new CreatePost(Guid.Empty, userId, "Hello"));   // PostId is generated server-side
```

## Key concepts

**Invoke vs. Send/Publish — semantics come from the call, not the transport.**

| Call | Runs | Scope / transaction | Result |
|---|---|---|---|
| `InvokeAsync(msg)` / `InvokeAsync<T>(msg)` | inline, exactly one handler | same scope, joins the caller's transaction | yes |
| `SendAsync(cmd)` | async, exactly one receiver | new scope + transaction | no |
| `PublishAsync(evt)` | async, 0..n subscribers (one envelope per handler, own retries) | new scope + transaction each | no |
| `ScheduleAsync(msg, at, key)` / `CancelScheduledAsync(key)` | async, delayed; same key = upsert | like Send | no |

Send/Publish/Schedule always go through the outbox and leave only after the root execution succeeds; on failure everything staged is discarded. The local transport therefore already behaves like a broker will.

**Use cases vs. sagas.**

| | `UseCase<TIn>` / `UseCase<TIn, TOut>` | `Saga` |
|---|---|---|
| Steps | `context.InvokeAsync(cmd)` | records `Send`/`Publish`/`Schedule` on the saga (like an aggregate records events); sent after commit |
| Reactions | `On(TEvent, …)` listeners, inline, same instance | `Handle(TEvent, …)`, async |
| State | instance fields | persisted — JSON table by default, or a mapped entity; optimistic concurrency; migration between stores (static `Start` returns the saga, `void Handle`, `MarkCompleted`, `NotFound`) |
| Failure | rollback of everything | compensations, keyed timeouts |
| Finding the instance | — (one call) | id member on the message, Axon-style associations (`AssociateWith` + `[AssociatedBy]`), or the causal `saga-stack` header for nested sagas |

**Domain events — three tiers.** After every handler, events recorded by entities are (1) staged for async subscribers, (2) delivered inline to `[InTransaction]` handlers (consistent read models), (3) delivered inline to `On` listeners of running use cases. Inline tiers share the transaction.

**Aggregate handlers and `[Entity]`.** Instance `Handle` on an aggregate → loaded by id; static `Handle` returning the aggregate → stored. `[Entity]` parameters work in any handler. Id lookup: `[Entity("Member")]` → `[AggregateId]` → `{Entity}Id` → `Id`; ids are converted to strongly typed ids via `From`/`Create`/`Of`, implicit operators, constructors or `Parse`.

**`[Generated]` values.** Members marked `[Generated]` are overwritten with fresh values at the entry point (root `InvokeAsync`), so clients cannot supply their own ids; nested and async deliveries keep them. Configurable via `o.GeneratedValues`.

**Versioning and formats.** Stored/transported messages carry an explicit identity + version (`[MessageIdentity("order.order-placed", Version = 2)]`) and a content type. Older versions are upcast on read by typed `IUpcaster<V1, V2>` (any format) and `IJsonUpcaster` (JSON payloads, the old type can be deleted) steps; saga state likewise (`[SagaVersion]`, `ISagaStateUpcaster`). Formats are pluggable per message or route (`o.Serialization.For<T>(serializer)`), System.Text.Json by default.

**Identities and renames.** Everything durable keys on identities, never on CLR names: message types (outbox, NATS subjects), handler ids `{handler}:{message}` (inbox, outbox rows, NATS consumer names) and saga identities (saga state rows, associations, saga stack, saga-scoped schedule keys). Each comes from an explicit attribute (`[MessageIdentity]`, `[HandlerIdentity]`, `[SagaIdentity]`), else from a convention — `o.Identities.Namespace("App.Modules.Orders", "orders")` maps a namespace to a prefix and the class name becomes kebab-case, optionally without opted-in suffixes (`CreateOrderCommand` → `orders.create-order-command`, or `orders.create-order` with `StripMessageSuffixes("Command")`; `OrderSaga` → `orders.order-saga`) — else from the CLR name (stored/transported messages then fail with `MSG010`, handlers and sagas get a startup warning). Collisions fail at startup (`MSG005`, `MSG012`, `CQRS016`). A rename is declared with `o.Identities.Renamed(old, new)` (or `[RenamedFrom(old)]`): old messages are read as the new type, sagas move lazily to the new key (`ISagaMigrator.MigrateRenamedAsync` in bulk), the inbox and durable rows accept the old handler ids, and a NATS consumer takes over the old one's position instead of replaying the stream. `IdentitySnapshot.Verify(services)` in a test keeps an `identities.json` and fails — suggesting the `Renamed(...)` — when a refactoring changes an identity; a missing snapshot fails too (create it once with `HOBBYO_ACCEPT_IDENTITIES=1` or `createIfMissing: true` and commit it). With NATS, set a stable `n.ServiceName` — it is required for a consuming service (`NATS005`), consumer names derive from it.

```csharp
o.Identities.Namespace("App.Modules.Orders", "orders").Namespace("App.Modules.Payments", "payments");
o.Identities.Renamed("orders.order-saga", "orders.purchase-saga");   // after renaming OrderSaga → PurchaseSaga
o.Identities.StripMessageSuffixes("Command", "Query").StripHandlerSuffixes("Handler"); // opt-in, nothing is stripped by default
```

**Ordering by key (opt-in).** `[OrderedBy(nameof(OrderId))]` (or `o.Ordering.For<T>(m => m.OrderId)`): messages with the same key are processed in send order per handler, different keys in parallel — in local queues, the durable outbox and NATS (partitioned subjects, one consumer per partition). A retry holds back its key (head-of-line). Transports declare `TransportCapabilities`.

**Errors.** `o.ErrorHandling.On<TException>()` rules (retry, cooldown, dead letter, discard) apply after the library's own rules (a message from a newer deployment, an unknown type, a concurrency conflict, ...): a catch-all `On<Exception>()` never shadows them; a rule for the same exception type overrides one. A transport that cannot read a message (unknown type/format, corrupt payload) follows the same rules and dead-letters it with its raw payload (`UnreadableMessage`). Local queue names are case-insensitive. The assembly calling `AddMessenger` is always scanned besides the included ones (`o.Discovery.ScanCallingAssembly = false` to opt out). Details in [docs/design.md §9](docs/design.md#9-error-handling-).

**Units of work and durable messaging (EF Core).** A nested `InvokeAsync` that fails makes the unit of work **rollback-only** even when the parent catches the exception: the root rolls back and throws `UnitOfWorkRollbackOnlyException`, and the error rules decide by the nested failure (`On<NotFoundException>()` still applies). Inside a transaction you opened yourself, a failed `InvokeAsync` makes every further `SaveChanges` in that transaction throw — roll it back. Dead letters are managed through `IDeadLetterStore` (filtered list/count, replay, purge; bulk operations need a criterion or `DeadLetterFilter.All`, a bulk replay reports the ones it could not replay) and can expire (`d.DeadLetterRetention`). A handler may re-arm or cancel the schedule key it was delivered under (recurring timeouts). Startup checks: `EF001` (a remote transport without `UseDurableMessaging()` — dual write), `EF002` (a mapped saga entity without a concurrency token). Details in [docs/design.md §4 and §6](docs/design.md#6-outbox--inbox--scheduler-ef-core-).

**Middleware.** `IMessageMiddleware` (russian doll), selected by message type (`For<T>()`), handler kind (`ForKinds(...)`), predicate (`When(...)`) or `[UseMiddleware(typeof(T))]`; ordered by `WithOrder(n)`. `context.IsRoot` / `context.Depth` tell entry points from nested calls.

**Extension points.** All services are registered with `TryAdd`; swap any of them with `builder.Replace<TService, TImpl>()` or add one more with `builder.Add<TService, TImpl>()` — handler sources, binders, return value handlers, router, transports, outbox, scheduler, error policy, entity access, event collector/dispatcher, … Full table in [docs/design.md §10](docs/design.md#10-packages-and-extensibility).

**Source generator & Native AOT.** The `Hobbyo.Messenger` package ships a source generator (on by default, nothing extra to install) that emits, per assembly, the list of types discovery scans and a typed call for every method named like a handler — no `Assembly.GetTypes()`, no expression trees, nothing for the trimmer to lose. Discovery itself stays at runtime, so all options keep working; methods it cannot call fall back to reflection (under Native AOT reported as `MSG014`). It also reports `MSG001`/`MSG003`/`MSG010` in the IDE. Turn it off with `<HobbyoMessengerSourceGenerator>false</HobbyoMessengerSourceGenerator>`; add handler method names you configured at runtime with `<HobbyoMessengerHandlerMethodNames>Process;Apply</HobbyoMessengerHandlerMethodNames>`. Details in [docs/design.md §9b](docs/design.md#9b-source-generator--native-aot).

**JSON under Native AOT.** Reflection-based JSON is off in a native app, so declare one `JsonSerializerContext` with the messages that are stored or transported (all versions), saga states of the JSON saga store and JSON metadata values, and register it — the payloads stay byte-for-byte the same as with reflection:

```csharp
[JsonSerializable(typeof(OrderPlaced))] [JsonSerializable(typeof(OrderSaga))]
internal partial class AppJson : JsonSerializerContext;

builder.Services.AddMessenger(o => o.Serialization.AddJsonContext(AppJson.Default));
```

A type the contexts miss fails at startup with `MSG015`, naming the `[JsonSerializable]` line to add; `o.Serialization.JsonReflectionFallback = false` gives the same check in a regular (JIT) test. `examples/Hobbyo.Messenger.Examples.Aot` (core + CQRS) publishes with `dotnet publish -c Release` without trim/AOT warnings; the NATS transport works natively too, the EF Core durable outbox not yet (see [design §9b](docs/design.md#9b-source-generator--native-aot)).

## Examples

The first three are runnable console apps with narrated output (SQLite in-memory — the EF InMemory provider ignores transactions, so it could not show a real rollback). The fourth runs two services over NATS with Postgres in docker compose.

```bash
dotnet run --project examples/Hobbyo.Messenger.Examples.Basic      # core only: invoke, fan-out, middleware, retries + dead letters, keyed scheduling, startup validation
dotnet run --project examples/Hobbyo.Messenger.Examples.UseCases   # the same shop as Sagas, as ONE use case in ONE transaction: rollback instead of compensations
dotnet run --project examples/Hobbyo.Messenger.Examples.Sagas      # async CQRS: order saga with compensations, timeouts, dead letters, fan-in, saga storage migration
dotnet publish examples/Hobbyo.Messenger.Examples.Aot -c Release   # core + CQRS as a Native AOT binary that checks itself (bin/Release/net10.0/<rid>/publish/)
```

```bash
cd examples/Hobbyo.Messenger.Examples.Nats
docker compose up -d --build ordering fulfillment   # Postgres + NATS (JetStream) + both services
docker compose --profile demo run --rm driver        # cross-service saga, compensation, upcasting, ordering by key
./scripts/restart-demo.sh                            # a service down / NATS down: nothing is lost
docker compose down -v
```

`UseCases` and `Sagas` implement **the same shop** (place order → reserve stock → charge payment → confirm) with the same four scenarios — happy path, out of stock, payment declined, gateway outage — so the two styles can be compared side by side: every `UseCases` scenario prints a ⚖ line describing what the async saga does instead. `UseCases` adds scenarios for `[InTransaction]` read-your-writes and cross-aggregate uniqueness, `[Entity]` queries, validation and root-only authorization. `Sagas` adds a multi-line order (one `ReserveStock` per line, the saga waits for every reply before charging; a partial failure releases what was reserved) and a "next deployment" that moves `OrderSaga` from the generic JSON table to its own table — lazily on the next message and in bulk via `ISagaMigrator`.

`Nats` splits the shop into **two services** — Ordering (orders + `OrderSaga`) and Fulfillment (Inventory + Payments) — each with its own Postgres database, durable outbox/inbox and one JetStream stream per module (`ORDERING`, `INVENTORY`, `PAYMENTS`); shared `[MessageIdentity]` contracts live in `Shop.Contracts` (explicit on purpose — they are a published contract), handlers and sagas get their identities by convention. The other examples use the identity conventions for everything. See [its README](examples/Hobbyo.Messenger.Examples.Nats/README.md).

## Build & test

```bash
dotnet build Hobbyo.Messenger.slnx
dotnet test Hobbyo.Messenger.slnx
dotnet test Hobbyo.Messenger.slnx -p:HobbyoMessengerSourceGenerator=false   # the same suites on the reflection fallback
```

## Roadmap

- ✅ Core, CQRS layer, use cases, `[InTransaction]`, sagas, EF Core integration, `[Generated]`, examples (incl. two services over NATS in docker compose)
- ✅ Metadata: typed headers, `[FromMetadata]`, header propagation, custom context propagators, W3C trace context + `ActivitySource`
- ✅ Aggregate base class (`Record` / `Apply`)
- ✅ Saga stores (JSON default / entity), optimistic concurrency, lazy + bulk migration between stores
- ✅ Durable messaging over EF Core (`o.UseDurableMessaging()`): transactional outbox, durable local queues, inbox dedupe, keyed scheduler and dead letters in the DB; SQLite + Postgres (tests via Testcontainers) — see [design §6](docs/design.md)
- ✅ NATS JetStream transport (`Hobbyo.Messenger.Nats`: `builder.AddNats(...)`, streams per module, durable consumer per handler, ack after commit) — see [design §7](docs/design.md)
- ✅ Ordering by key (`[OrderedBy]`): local queues, durable outbox, NATS partitions; `TransportCapabilities`
- ✅ Message versioning: typed + JSON upcasters (chain validated at startup), saga state versions, required identities, pluggable serialization formats per content type
- ✅ Stable identities for messages, handlers and sagas (attributes or namespace conventions), renames (`o.Identities.Renamed`) incl. NATS consumer takeover, identity snapshot tests
- ✅ Source generator (types + typed handler calls, IDE diagnostics; on by default, reflection fallback) and Native AOT
- 📋 Migration of the hobbyo backend, HTTP endpoints

See [docs/design.md](docs/design.md) for the full design.
