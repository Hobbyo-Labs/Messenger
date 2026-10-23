# Message bus + UseCase framework — analysis and design

> Library: **`Hobbyo.Messenger`** (core) + **`Hobbyo.Messenger.Cqrs`** (layer on top) + **`Hobbyo.Messenger.EntityFrameworkCore`**.
> First intended consumer: `hobbyo-monorepo/projects/HobbyoBackend` (currently on WolverineFx 5.16.2).
>
> Status markers used below: ✅ implemented · 🚧 in progress · 📋 planned (design only).

---

## 1. What Wolverine does (relevant part)

| Area | How Wolverine does it |
|---|---|
| **Handler discovery** | Conventions on class/method names (`*Handler`, `Handle/Consume/...`), no interface. Method injection (message, services, `CancellationToken`, `Envelope`). |
| **Codegen** | Generates an "adapter" per handler at runtime via Roslyn (JasperFx.CodeGeneration), with middleware woven in. Alternatively pre-generated code (static mode). Hobbyo: ~400 MB RAM spent on runtime codegen. |
| **Return values** | Cascading messages: message, tuple, `IEnumerable`, `IAsyncEnumerable`, `OutgoingMessages`; `.DelayedFor()`, `.ScheduledAt()`, `.ToEndpoint()`; `Respond.ToSender`. Sent only after the handler succeeds. |
| **Entity/aggregate loading** | `[Entity]` parameter → loaded via `DbContext` by `Id`/`{Entity}Id`/explicit member, `Required = false` for null. Storage side effects `Insert<T>/Update<T>/Delete<T>/Store<T>/IStorageAction<T>` → automatic `SaveChanges`. For Marten `[AggregateHandler]`/`[WriteAggregate]` (event sourcing). |
| **Compound handlers** | `Before/Load/Validate` methods on the handler, returned values are injected further, `HandlerContinuation.Stop`. |
| **Middleware** | Conventional `Before/After/AfterCommit/Finally`, applied by policy (filter on chain), attribute, `Configure(HandlerChain)`, or as a custom codegen `Frame`. |
| **Transactions** | `[Transactional]` / `AutoApplyTransactions()` → `SaveChangesAsync` + outbox flush in one transaction. |
| **Domain events from EF** | `PublishDomainEventsFromEntityFrameworkCore<Entity>(x => x.Events)` — scrapes the ChangeTracker before commit and puts events into the outbox. |
| **Durable inbox/outbox** | Tables `wolverine_incoming/outgoing_envelopes`, `owner_id` per node, durability agent (recovery, stale rows), leader election, dedup by message id. |
| **Transports** | Local queues, TCP, RabbitMQ, ASB, SQS/SNS, Kafka, Pulsar, MQTT, Redis, Postgres/SQL Server queue, **NATS (core + JetStream)**, … |
| **Error handling** | Retry, RetryWithCooldown, ScheduleRetry, Requeue, Discard, MoveToErrorQueue, PauseListener, CircuitBreaker; globally per exception or per handler. `InvokeAsync` applies inline retry only. |
| **Scheduled messages** | Durable scheduling via envelope storage (or natively by the transport). |
| **Sagas** | `Saga` base class, `Start/StartOrHandle/Handle/NotFound`, `MarkCompleted()`, correlation via `[SagaIdentity]` / `{Saga}Id` / `SagaId` / `Id`, `TimeoutMessage`, persistence Marten/EF/JSON table, optimistic concurrency. |
| **Request/reply** | `InvokeAsync<T>` locally and over a transport. |
| **Other** | Wolverine.HTTP (endpoints with the same pipeline), multi-tenancy, partitioned sequential messaging, OTel, "tracked sessions" for testing. |

### What bothers us about Wolverine (user + findings from hobbyo)

1. **Fanatical CQRS** — every message = its own handler, its own transaction. Orchestrating several steps in one transaction is not a first-class concept (hobbyo works around it by calling another use case's `HandleAsync` directly → **outside the pipeline**).
2. **Silent discovery failures** — a method named `HandleJoined` instead of `Handle` never ran (bug in `AmendmentParticipantSync.cs`).
3. **Runtime Roslyn codegen** — memory, startup time, debugging generated code.
4. **The outbox is not atomic** with the EF transaction in hobbyo (`WolverineFx.EntityFrameworkCore` wiring is missing; the middleware publishes through the Wolverine store outside the shared transaction).
5. **Scheduler without keys** — `IJobScheduler.ScheduleAsync(key)` ignores the key, `CancelAsync` is a no-op → old jobs fire anyway, handlers have to no-op.
6. **Middleware applied via name-suffix predicates** (`*CommandUseCase`, `*Policy`, …).
7. Heavyweight infrastructure (node ownership, leader election) for something Postgres can do with `FOR UPDATE SKIP LOCKED`.

---

## 2. What we want — scope

### Must have (v1)
- ✅ In-process **InvokeAsync** (with and without a result), conventional handlers with method injection.
- ✅ **Aggregate handlers / `[Entity]` loading through a repository abstraction** (not necessarily `DbContext` — hobbyo has its own `IRepository<T,TId>` with `.Include()` logic).
- ✅ **Middleware pipeline** with sensible selection (message type, interface, attribute, handler kind, predicate).
- ✅ **UseCase** — orchestration of commands + reactions to events in **one scope and one transaction**, no compensations (chapter 4).
- ✅ **EF Core unit of work** (transaction middleware). 📋 **Atomic transactional outbox** (same `SaveChanges`).
- 📋 **Durable local queue** (Postgres) — hobbyo's current mode.
- ✅ **Keyed scheduler** — upsert + cancel (in-memory). 📋 durable.
- 📋 **Inbox** (idempotent receive).
- ✅ **Error policies** (retry, cooldown, dead letter, discard). 📋 schedule retry via durable outbox.
- ✅ **Sagas** (state in a JSON table by default or as mapped entities, optimistic concurrency, migration between stores, timeouts via keyed scheduled messages).
- 📋 **NATS JetStream transport**.
- ✅ **Test harness** (wait until the whole async cascade finishes; capture sent messages).
- ✅ `MessageIdentity` + version. 📋 upcasters (hobbyo already has the identity convention).
- ✅ Metadata propagation (headers, custom propagators, W3C trace context, `ActivitySource`), 📋 OpenTelemetry metrics.

### Nice to have (later)
- Request/reply over NATS (queries between services).
- ✅ Partitioned/ordered processing by key (§7.1).
- Multi-tenancy.
- More transports.
- Generated HTTP endpoints (Wolverine.HTTP replacement) — see open questions.

### Deliberately NOT
- Event sourcing / Marten integration (the aggregate base keeps `Apply` so rehydration stays possible later).
- Leader election / node ownership (Postgres `SKIP LOCKED` is enough).
- Runtime Roslyn codegen.

---

## 3. Key decisions

### 3.1 Handler model: reflection + compiled expression trees now, source generator later ✅

- At startup the handler model is discovered by reflection, invokers are built from **compiled expression trees**, and the whole model is **validated strictly at boot** — configuration errors throw `MessengerConfigurationException` with all diagnostics at once.
- All discovery and invoker construction goes through one layer (`IHandlerSource` → `HandlerDescriptor` → `IHandlerInvokerFactory`), so the runtime implementation can be swapped for a **source generator** (📋) without touching the rest — then the same diagnostics become compile-time errors and the runtime becomes AOT-friendly.
- Diagnostics (all implemented as startup errors/warnings):

| Code | Meaning |
|---|---|
| `MSG001` | Public method on a handler class looks like a handler but doesn't match the convention (`HandleJoined`). Severity configurable. |
| `MSG002` | Handler parameter cannot be bound (not a service, no binder handles it). |
| `MSG003` | Handler method has no message parameter. |
| `MSG004` | Duplicate handler. |
| `MSG005` | Duplicate message identity (explicit or by convention). |
| `MSG006` | Invalid middleware configuration. |
| `MSG007` | Invalid `[Generated]` member (not writable / no generator for its type). |
| `MSG008` | Invalid `[FromMetadata]` parameter (empty header name / type a header cannot be converted to). |
| `MSG009` | Invalid upcaster or upcasting chain: types without `[MessageIdentity]`, not consecutive versions, a gap/duplicate between the lowest known and the latest version, a JSON step for a message written in a non-JSON format. |
| `MSG010` | A handled message routed to a non-local transport has no stable identity (`[MessageIdentity]` or a namespace convention). |
| `MSG011` | `[OrderedBy]` names a member that does not exist, or `Ordering.Partitions` < 1. |
| `MSG012` | Handler identity: two handlers with one identity, an invalid identity, a rename onto another handler's identity, or one earlier identity claimed by two handlers (errors); handlers whose identity is the CLR name (one warning). |
| `MSG013` | A handler is assigned to a local queue whose name is not a valid queue name (ASCII letters, digits, `-`, `.`, `_`). |
| `NATS001` | A message going through NATS (listened to) has no stable identity. |
| `NATS002` | No JetStream stream captures a consumer's subject. |
| `NATS003` | Invalid subject (empty token, whitespace, wildcard), or an explicit subject route with upper-case letters (URI hosts are lower-cased; NATS subjects are case-sensitive). |
| `NATS004` | `o.Ordering.Partitions` changed since the partition consumers were created: an error while a partition beyond the new count still holds messages, else a warning (§7.1). |
| `NATS005` | The service consumes messages from NATS but `n.ServiceName` is not set (durable consumer names and positions derive from it). |
| `CQRS001` | Aggregate method looks like a handler but doesn't match the convention. |
| `CQRS002` | Command/query doesn't have exactly one handler. |
| `CQRS003` | Query handler result type doesn't match `IQuery<TResult>`. |
| `CQRS004` | Message has no id member for the entity/aggregate. |
| `CQRS005` | Id from the message cannot be converted to the entity id type. |
| `CQRS006` | No loader registered for the entity. |
| `CQRS007` | Use case method looks like a listener but doesn't match the convention. |
| `CQRS008` | Invalid use case class. |
| `CQRS009` | `[InTransaction]` on a command/query handler. |
| `CQRS010`–`CQRS012` | Sagas: suspicious method name, invalid `Start`/`Handle`/`NotFound` signature, missing correlation member — reported only with `SagaStackCorrelation = false` or for an unknown `[AssociatedBy]` member (`SagaDiagnosticCodes`). |
| `CQRS013` | Saga id type cannot be restored from its string form (association store / saga stack). |
| `CQRS014` | Saga `Start` does not return the saga, or a saga `Handle` returns a value (messages are recorded on the saga, not returned). |
| `CQRS015` | Saga state versioning: an `ISagaStateUpcaster` for a non-saga type or for a version not below the saga's `[SagaVersion]`, a gap or duplicate in the chain. |
| `CQRS016` | Saga identity: two sagas with one identity, an identity with `:` or whitespace, a rename onto another saga's identity, or one earlier identity claimed by two sagas (errors); sagas whose identity is the CLR name (warning). |

- Middleware is **not woven into generated code** (Wolverine does that) — it runs as a classic runtime "russian doll" pipeline (`next()`). The delegate cost is negligible compared to DB I/O, and it is much simpler to write and debug. The pipeline is built once per handler at startup.

### 3.2 Explicit marking instead of pure conventions ✅

Class-suffix conventions are a source of silent errors:
- Handler class: `[Handler]` attribute on the class. Suffix conventions are opt-in (`o.Discovery.IncludeTypesWithSuffix("Handler")`), explicit registration via `o.Discovery.AddHandler<T>()`.
- Scanned assemblies: the assembly calling `AddMessenger` **plus** every `o.Discovery.IncludeAssembly(...)` / `IncludeAssemblyOf<T>()` / `AddHandler(...)` assembly — including a module or contracts assembly does not silently stop scanning the host's own handlers (finding T4-19). `o.Discovery.ScanCallingAssembly = false` opts out (e.g. `AddMessenger` called from a shared infrastructure assembly).
- Methods `Handle`/`HandleAsync`/`Consume`/`ConsumeAsync` are handlers (`Start`/`Handle`/`NotFound` on sagas, `ExecuteAsync`/`On` on use cases). Anything public that looks like a handler → `MSG001` / `CQRS001` / `CQRS007` / `CQRS010`. `[NotHandler]` opts out.
- Aggregates: concrete subclasses of the library base class `Aggregate<TId, TEvent>` / `Aggregate<TId>` (`Record` → abstract `Apply`) are recognized by default; more via `CqrsOptions.Aggregates(predicate)` / `AggregatesDerivedFrom(type)`.

### 3.3 Sync vs. async — two semantics, not two modes ✅

"Synchronous now, asynchronous with NATS" is solved by putting **the decision in the API call, not in the transport**:

| Call | Semantics | Scope / transaction | Where it runs | Result |
|---|---|---|---|---|
| `InvokeAsync(msg)` / `InvokeAsync<T>(msg)` | **synchronous**, inline | **same** scope, joins the caller's transaction (or starts one if none) | always in-process | yes |
| `SendAsync(cmd)` | async command, exactly 1 receiver | new scope + new transaction at the receiver | by routing: local queue / (📋 NATS) | no |
| `PublishAsync(evt)` | async event, 0..n subscribers | new scope + new transaction per subscriber | by routing: local queue / (📋 NATS) | no |
| `ScheduleAsync(msg, at, key)` | async, delayed, keyed upsert; `CancelScheduledAsync(key)` | like `SendAsync` | by routing | no |

Rules that keep the move to NATS painless:

1. **`Send/Publish/Schedule` ALWAYS go through the outbox** and leave **only after the root execution succeeds** (after commit) — even with the local transport. The local transport already simulates NATS behaviour (different scope, different transaction, at-least-once, no return channel, one envelope per subscribing handler with its own retries). When routing is switched to NATS, only configuration changes, not behaviour. Routes are validated at staging time (a `Send` without a handler fails inside the caller's transaction).
2. **`InvokeAsync` never goes over the network** within a transaction. If no local handler exists → error (later an explicit `RequestAsync` over NATS for queries, outside the transaction).
3. Transports:
   - ✅ `local://` — `Channel<T>` queues, configurable parallelism (`o.Local.Queue(name, q => q.MaxParallelism = n)`, `o.Local.AssignQueue(...)`), no persistence; for tests and simple dev scenarios. Queue names are **case-insensitive** (the queue is the host of `local://{queue}`, and URI hosts are lower-cased — `Queue("Billing")` configures the queue that `AssignQueue(_ => "billing")` uses) and limited to ASCII letters, digits, `-`, `.`, `_` (`Queue(...)` throws, an assignment fails the startup with `MSG013`). `o.Local.GetQueue(name)` is a read-only lookup (configured options, else defaults) — safe from the hot path. An explicit local route (`o.Routing.Route<OrderPlaced>(new Uri("local://integration"))`) puts the message on that queue with **one delivery per handler**, like the default routing — each handler with its own retries and dead letter (finding F-03: one shared delivery used to be deleted by the first handler of the durable queue, the others rolled back silently); a `Send` with an explicit local route and several handlers is a `MultipleHandlersException` like any send.
   - 📋 Durable local — a Postgres table as the queue; for today's monolith (= today's `UseDurableLocalQueues`).
   - 📋 NATS JetStream — for a future split.
4. **Tests** ✅: `builder.AddTracking()` + `MessageTracker.TrackAsync(() => bus.InvokeAsync(input))` waits until the whole async cascade (local transport) finishes and exposes dispatched/processed/dead-lettered messages. Messages scheduled into the future are not awaited (advance time with `FakeTimeProvider`).

> "Synchronous" = `InvokeAsync` and reactions inside a use case (chapter 4). "Asynchronous" = everything going through `Send/Publish`. Things that are local today but logically asynchronous are written as asynchronous already.

The current in-memory outbox (`InMemoryOutbox`) gives the right *ordering* (nothing leaves before commit, everything is discarded on failure) but not *durability* — a crash between commit and flush loses messages. The durable EF outbox (chapter 6) closes that gap. 📋

### 3.4 Aggregate handlers and `[Entity]` loading ✅

Hobbyo already has aggregates with methods named after commands (`Event.Handle(JoinEventCommand, TimeProvider)`). They become handlers directly:

```csharp
public sealed class Event : Aggregate<Event>
{
    // static Handle returning the aggregate => "create": the bus stores it via IEntityStore<T>.AddAsync / DbContext.Add
    public static Event Handle(CreateEvent cmd, TimeProvider time) { ... }

    // instance Handle => the bus loads the aggregate by the id from the command,
    // calls the method, the rest is handled by the unit of work (EF change tracking)
    public void Handle(JoinEvent cmd, TimeProvider time) { ... }
}

public record JoinEvent(Guid EventId, Guid UserId);   // EventId => convention {Aggregate}Id
public record RenameEvent([property: AggregateId] Guid Target, string Title);
```

A standalone handler with loaded entities:

```csharp
[Handler]
public static class CancelEventHandler
{
    public static EventCancelled Handle(
        CancelEvent cmd,
        [Entity] Event ev,                                // loaded via IEntityLoader<Event, Id<Event>> / DbContext
        [Entity(nameof(CancelEvent.ByUserId))] User by,
        TimeProvider time)
        => ev.Cancel(by, time);                           // returned event = cascading publish (after commit)
}
```

- Id resolution (in this order): explicit member in `[Entity("X")]` → `[AggregateId]` on a property → `{Entity}Id` → `Id`. Validated at startup (`CQRS004`).
- Conversion `Guid` → strongly typed id (`Id<T>.From`, `UserId`, …) via `IIdConverter`: assignability, `op_Implicit`/`op_Explicit`, static `From`/`Create`/`Of`, constructor, `Parse(string)`. Fails at startup with `CQRS005`.
- Loading goes through `IEntityAccess`: default `DependencyInjectionEntityAccess` resolves `IEntityLoader<T, TId>` / `IEntityStore<T>` from DI (hobbyo registers an adapter over its `IRepository<,>`); the EF package replaces it with `EfCoreEntityAccess<TDbContext>` (`DbSet<T>` properties → `FindAsync`/`Add`/`Remove`, everything else falls back to DI).
- `Required = true` (default) → `EntityNotFoundException` (HTTP layer → 404/422). `Required = false` → `null`.
- Saving: tracked entities are saved by `SaveChanges` in the unit of work; for "create" the bus calls `IEntityAccess.AddAsync`; after an instance aggregate handler `UpdateAsync` (no-op with EF). Wolverine-like storage side effects (`Insert/Delete`) maybe later.
- A command returned from a handler (role Command) is cascaded as **Send**; any other message is cascaded as **Publish**.

### 3.5 Domain events — three delivery tiers ✅

The aggregate only records events. The library collects them via `IHasDomainEvents.DequeueDomainEvents()` or custom extraction (`CqrsOptions.DomainEventsFrom<T>(e => e.FlushEvents())`) **after every handler** (`DomainEventsMiddleware`, innermost). The collector looks at entities the messenger loaded/created (`EntityTracker`); the EF package's `ChangeTrackerDomainEventCollector<TDbContext>` also scans the ChangeTracker.

| Tier | Who listens | When | Transaction | Failure |
|---|---|---|---|---|
| **1. Inline (in-transaction) handler** | `[Handler]` with `[InTransaction]` | right after the handler that raised the event, in whatever scope it was raised | same | rollback |
| **2. Use-case listener** | `On(Evt)` method on a running use case | right after the step that raised the event | same | rollback of the whole use case |
| **3. Async subscriber** | ordinary `[Handler]` | after commit via outbox → transport | its own | retry/DLQ per policy (📋 inbox dedup) |

**Implemented order** (learned from the examples): each event is first **staged into the outbox** (so async subscribers receive events in the order they occurred, not in the order inline reactions finished), then `[InTransaction]` handlers run (read models are consistent with the fact before anyone reacts to it), and only then the use-case `On` listeners (orchestration that raises further facts). Inline-only handlers (`HandlerDescriptor.IsInlineOnly`) are invisible to routing and to `InvokeAsync`; extensions run them through `IHandlerExecutor`.

**Returned events** ✅: an event (role Event) returned from a handler — directly, in a tuple or in an enumerable — is treated as a domain event: it goes through `IDomainEventDispatcher` (all three tiers) after the events recorded on entities (`ReturnedEventReturnValueHandler` + `DomainEventsMiddleware`; the same instance is dispatched only once). With `InvokeAsync<TEvent>()` a returned event matching `TEvent` is **both** the result and dispatched through the three tiers: `ReturnedEventReturnValueHandler` runs before the result handler (order `Result - 50`), records the event and sets the result itself (in a tuple, the first matching event is the result, all are dispatched). Consequence: a custom `IReturnValueHandler` never sees a returned event (role Event). `OutgoingMessages.Publish(...)` and an explicit `ctx.PublishAsync(...)` stay async-only — a deliberate choice.

Tier 1 is good for read-model projections that must be consistent with the write model. Tier 3 is the default (notifications, realtime, cross-module reactions, later cross-service via NATS).

---

## 4. UseCase — orchestration in one transaction ✅

Difference from a saga:

| | **Saga** | **UseCase** |
|---|---|---|
| State | persisted in the DB | transient (instance fields) |
| Lifetime | days/weeks, many transactions | one call, one transaction |
| Reacting to events | via transport (async) | inline (sync) |
| Failure | compensations / timeouts | DB transaction rollback |
| Boundary | can cross services (NATS) | only local handlers over the same DB |

API (implemented):

```csharp
public sealed class OrganizeMeetupUseCase(CurrentUser user) : UseCase<OrganizeMeetup, Guid>
{
    private Guid _chatId;

    public override async Task<Guid> ExecuteAsync(OrganizeMeetup input, IMessageContext context, CancellationToken ct)
    {
        await context.InvokeAsync(new CreateMeetup(input.MeetupId, input.Title, input.Capacity), ct);   // static Handle on the Meetup aggregate
        _chatId = Guid.CreateVersion7();
        await context.InvokeAsync(new CreateChat(_chatId, input.MeetupId), ct);                          // another module, through the pipeline
        return input.MeetupId;
    }

    // reactions to events raised DURING this use case (inline, same transaction, same instance)
    public Task On(MeetupCreated e, IMessageContext context, CancellationToken ct) =>
        context.InvokeAsync(new JoinMeetup(e.MeetupId, user.Id), ct);
}
```

- `UseCase<TInput>` / `UseCase<TInput, TResult>` are discovered automatically in scanned assemblies (no `[Handler]`); instances are created with constructor injection. The input does not need to be an `ICommand`; the result comes back through `bus.InvokeAsync<TResult>(input)`.
- `On` listeners: public instance methods named `On` (`void`/`Task`/`ValueTask`), first parameter = event, further parameters bound like handler parameters (services, `IMessageContext`, `CancellationToken`, `[Entity]`).

Mechanics:
1. Root `InvokeAsync(input)` → pipeline (authorization, validation, transaction) → `ExecuteAsync`.
2. Every `context.InvokeAsync(cmd)` goes **through the pipeline** (logging, tracing, validation); the EF `TransactionMiddleware` only **joins** the ambient transaction (and saves changes). Root-only middleware checks `context.IsRoot`.
3. After every step the domain events are collected (3.5) and delivered to `[InTransaction]` handlers and to the `On(...)` listeners of every running use case in the parent chain (nearest first). A listener may invoke more commands → more events → the loop continues; `MessengerOptions.MaxInvokeDepth` (default 32) guards against cycles.
4. End: `SaveChanges` → commit → in-memory outbox flush (📋 durable: outbox rows in the **same** transaction → commit → relay) → `IExecution.OnCompleted` callbacks.
5. Any exception → rollback, nothing is sent, nothing stays. No compensations. **Rollback-only** (EF `TransactionMiddleware`): a nested `InvokeAsync` that fails marks the unit of work rollback-only even when the parent catches the exception — its changes and staged messages already share the transaction and cannot be undone alone — so the root rolls back and throws `UnitOfWorkRollbackOnlyException` (inner = the nested failure) instead of committing. Validate before invoking instead of catching. The error rules decide by the nested failure (the wrapper is registered with `ErrorHandling.Library.Unwrap<UnitOfWorkRollbackOnlyException>()`, §9), so `On<NotFoundException>().DiscardImmediately()` or the library concurrency retry still apply — the unit of work still rolls back (finding F-05).
   - **Caller-owned transaction** (`db.Database.BeginTransaction()` + `bus.InvokeAsync(...)`, e.g. a request-scoped unit of work): there is no messenger root to roll back, so a failed invocation marks the caller's DbContext — every further `SaveChanges` **in that transaction** throws `UnitOfWorkRollbackOnlyException`, and the failed handler's tracked changes cannot be committed by accident (finding F-08). The caller must roll the transaction back, and clear the ChangeTracker (or use a new DbContext) before working on; a later transaction of the same DbContext is not affected. (Committing without `SaveChanges` is not intercepted — what nested invocations already saved into the transaction would commit.)
6. 📋 Concurrency retry (`DbUpdateConcurrencyException`) → the whole use case again in a new scope (today's hobbyo `WolverineMessageBus` behaviour, as a built-in policy).

Safeguards:
- 📋 `context.InvokeAsync` on a handler routed to a remote transport → startup error ("a use case cannot go synchronously over the network"). That is exactly where a use case must be promoted to a saga.
- A use case may call another use case as a step, but only through `context.InvokeAsync` (never a direct `HandleAsync`) — this removes today's pipeline bypass.

Note: the `On(...)` syntax mirrors saga `Handle(...)`, so turning a use case into a saga once a step moves to NATS is a mechanical change plus compensations.

---

## 5. Middleware ✅

```csharp
public interface IMessageMiddleware
{
    ValueTask<object?> InvokeAsync(IMessageContext context, MessageHandlerDelegate next);
}
```

Application (no name-suffix predicates):
```csharp
o.Middleware.Use<TracingMiddleware>();                                          // everywhere
o.Middleware.Use<WritePermissionMiddleware>().For<IAuthorizedWriteInput>();     // by message type/interface
o.Middleware.Use<UnitOfWorkMiddleware>().ForKinds(CqrsHandlerKinds.Aggregate, CqrsHandlerKinds.UseCase);
o.Middleware.Use<ValidationMiddleware>().When(h => h.MessageType.Namespace!.StartsWith("Hobbyo")).WithOrder(-10);
```
Plus `[UseMiddleware(typeof(T))]` on a message type, handler class or handler method.

Order: global registrations by `Order` (lower = outer) and registration order, then attributes on the message type, handler class, method. Middleware instances are resolved from the execution's DI scope (scoped dependencies allowed).

`IMessageContext` carries: message, envelope (id, correlation, causation, headers, attempts), handler descriptor (`Kind`, `Properties`), `Parent`/`IsRoot`/`Depth`, `ExpectedResultType`, the DI scope (`Services`), `Items`, and the root `Execution` (shared `Items`, `OnCompleted`).

Built-in: `GeneratedValuesMiddleware` (outermost), EF `TransactionMiddleware<TDbContext>` (default `Order` 1000, `TransactionsFor(predicate)`), CQRS `AggregateUpdateMiddleware`/`SagaMiddleware`/`DomainEventsMiddleware` (innermost). 📋 Tracing/metrics, concurrency retry, a FluentValidation adapter package. Authorization stays in the application (domain-specific), applied via `For<IAuthorizedWriteInput>()` and typically root-only.

### 5.1 Generated values ✅

```csharp
public record CreatePost([Generated] Guid Id, Guid AuthorId, string Title, string Content);
```
- At the entry point (default: root `InvokeAsync`) the `[Generated]` members are **always overwritten** with fresh values, so a client cannot supply its own id. Nested invocations and async deliveries keep the value (retries stay idempotent).
- The message is not mutated: it is cloned and the clone replaces `Envelope.Message`.
- `o.GeneratedValues.For<T>(() => ...)` (Guid built in: `Guid.CreateVersion7()`), `.ApplyWhen(ctx => ...)`, `.Mode = GeneratedValueMode.Overwrite | WhenDefault`. Validated at startup (`MSG007`).
- The caller gets the value back through the handler result (`ICommand<Guid>`, use case result). For HTTP, combine with `[JsonIgnore]` so the field isn't even offered in the API schema.

### 5.2 Metadata ✅

`Envelope` carries `Id` (v7), `CorrelationId` (shared by the whole flow), `CausationId`, `Headers`, `MessageType`/`MessageVersion`, `Attempts`, `CreatedAt`, `DueAt`/`ScheduleKey`; handlers/middleware read it via an `Envelope` parameter or `IMessageContext`.

- **Setting headers**: `DeliveryOptions.WithHeader(name, value)` / `.WithMetadata(MetadataKey<T>, value)` on `Send/Publish/Schedule` and on `InvokeAsync(message, options)` (overloads; `Destination` is ignored for invocations).
- **Typed keys**: `MetadataKey<T>("user-id")`, `envelope.GetMetadata/TryGetMetadata/SetMetadata`. `MetadataSerializer`: string as is, enums by name, `IParsable<T>` invariant (dates as ISO `O`), anything else JSON.
- **Binding**: `Handle(Foo m, [FromMetadata("tenant-id")] Guid tenant, [FromMetadata("lang")] string? lang = null)` — missing header fails unless nullable/defaulted; invalid name/type → `MSG008` at startup.
- **Propagation**: `o.Metadata.PropagateHeaders("tenant-id")` / `.PropagateAllHeaders()` copy headers of the causing envelope to `Send/Publish/Schedule` children; a nested `InvokeAsync` always inherits all headers (same logical request). Explicit `DeliveryOptions` headers win.
- **Ambient state** (current user, tenant, culture): `IContextPropagator` with `Inject(scope, outgoing, cause)` at envelope creation in the sender's scope and `Extract(incoming, scope)` in the receiver's new scope before the root pipeline (only for envelopes received from a transport — never for a root `InvokeAsync` or nested calls). Register with `o.Metadata.AddPropagator<T>()`. The receiving handler then simply injects e.g. `ICurrentUser`.
- **Tracing**: `ActivitySource("Hobbyo.Messenger")` (`MessengerDiagnostics.ActivitySourceName`) — one activity per handler execution (root + nested; tags `messaging.message.id`, `messaging.message.conversation_id` = correlation id, `hobbyo.message.type`, `hobbyo.handler`, ...). `TraceContextPropagator` writes W3C `traceparent`/`tracestate`; a received envelope continues that trace as a `Consumer` activity (`o.Metadata.TraceContext = false` disables it).

---

## 6. Outbox / inbox / scheduler (EF Core) ✅

```csharp
builder.AddEntityFrameworkCore<AppDbContext>(o => o.UseDurableMessaging(d =>
{
    d.PollingInterval = TimeSpan.FromSeconds(1);   // fallback when not woken up by a commit
    d.LockDuration = TimeSpan.FromSeconds(30);     // renewed while a row runs; bounds how long a crashed instance's rows wait
    d.DurableLocalQueues = true;                   // local:// deliveries survive restarts
    d.Inbox = true;                                // dedupe received envelopes per handler
    d.RunAgent = true;                             // false = this instance only writes rows (e.g. a web node)
    d.DeadLetterRetention = TimeSpan.FromDays(30); // optional; default: dead letters are kept
}));
modelBuilder.AddMessengerDurableMessaging(schema: "bus");   // tables + migration
```

Tables (prefix `messenger_`, optional schema; times are Unix milliseconds so every provider can compare/order them, SQLite included):

```
messenger_outbox        id uuid pk (= envelope id, one row per route), message_type, message_version, mode, correlation_id, causation_id,
                        headers (json), destination, handler_id, due_at, schedule_key (unique), attempts, created_at,
                        content_type, body (bytes), locked_until, locked_by
messenger_inbox         message_id, handler_id, processed_at       pk(message_id, handler_id)
messenger_dead_letters  id, message_id, message_type, …, handler_id, exception_type, exception_message, exception_details, failed_at
```

- **Atomicity**: `EfCoreOutbox` (replaces the scoped `IOutbox`) adds the rows to the same `DbContext` → same `SaveChanges`, same transaction as the domain changes. The fan-out is decided at stage time (one row per route; the router validates there anyway).
  - Rows still unsaved at flush (staged outside a transaction — `bus.SendAsync` from a controller, or a handler without the transaction middleware) are saved right away through a separate DbContext, so nothing else of the caller's unit of work is saved by accident.
  - Inside a transaction the caller opened itself (`BeginTransaction` + `bus.PublishAsync` + commit) the rows are written into that transaction at once, through a second DbContext sharing the caller's connection and transaction — so they commit with it even without `SaveChanges` (e.g. set-based `ExecuteUpdate` work) and roll back with it; the caller's own pending changes are not saved. The agent finds them by polling (and announces them) after the commit.
- **Agent** (`DurableMessagingAgent`, hosted): woken up after every commit (in-process signal), polling as a fallback. Claim = one set-based `UPDATE … SET locked_until, locked_by WHERE id IN (@candidates) AND (locked_until IS NULL OR locked_until < now)`, then the rows are read back by `locked_by = @me AND locked_until = @claim` — portable (SQLite, Postgres, …), several instances without a leader, one round trip per claim instead of one per row. An instance that lost every candidate to another one re-selects at once (up to 2×) instead of sleeping a polling interval. Candidates are ordered by `(due_at, sequence)` (index). (A Postgres-specific `FOR UPDATE SKIP LOCKED` claim is a possible optimization, not needed for correctness.)
  - **Lanes:** each local queue — and all transports together — is a lane with its own workers (`MaxParallelism`; `ProcessorCount` for transports; 1 = claim order). A lane holds at most 4 rows per worker (claimed or running), and there is no batch barrier: a slow serial queue no longer delays other queues or the NATS hand-over. A lane drained to half wakes the agent up to refill it. The transport lane's width is `DurableMessagingOptions.TransportParallelism` (default `ProcessorCount`).
  - **Claim while a lane is full** (finding F-10): the claim then reads only the lanes with room — one `UNION ALL` round trip, each branch one destination through the `(destination, due_at, sequence)` index, at most the lane's room — instead of walking the `(due_at, sequence)` index past the full lane's whole backlog on every commit. A scan of the whole due backlog (full lanes excluded) still runs, at most once per `PollingInterval`, to find destinations no lane has seen yet (a new queue's first rows wait at most a polling interval while another lane is full). With no lane full the claim is the plain `(due_at, sequence)` walk that stops after `BatchSize` rows.
  - **Workers never die** (finding F-01): a failure while running a row is recorded once (postpone / discard / dead letter by the rules); when even that write fails (the database is down), the lane logs it and leaves the row to its lock's expiry — it is then claimed again as an interrupted attempt — and goes on with the next row; a worker that stopped unexpectedly anyway is restarted. Before, one failed write in the failure path ended the worker for good and a serial queue stopped on every instance that hit a database failover.
  - **Lock ownership:** a row is renewed (`UPDATE … WHERE id AND locked_by = @me`) right before it starts unless less than a third of `LockDuration` passed since its claim (then at least two thirds are left — what a renewal would leave by the first heartbeat); no row affected = another instance took it over, skip it. While it runs, the lock is renewed whenever two thirds are left (every `LockDuration / 3`, heartbeat). Every later write (postpone, delete, dead letter, the in-transaction delete) also requires `locked_by = @me`; a row taken over after a stall is left to its new owner.
  - Rows that wait in a lane longer than `LockDuration / 3` (behind a slow row) are **given back** (lock cleared) and the lane takes nothing new while one of its rows still runs — another instance may take them. The condition is derived (rows given back *and* a row running), not latched: a give-back racing with the last row's end used to leave the lane closed with nothing running (finding F-04). On shutdown the agent gives back every row it has not finished. So a lock only expires when its instance died or stalled.
  - **Interrupted attempts (poison rows):** the claim counts an attempt for a row whose lock expired (`attempts = attempts + 1` when `locked_until` was set) — its previous run never finished. Before running it again the error rules decide on `DeliveryInterruptedException` — a library rule (local rows: `o.ErrorHandling`, other destinations: `TransportErrorHandling`): run again at once, then after 5 s and 30 s, then dead-letter at the fourth interruption. Being a library rule, an app's catch-all (`On<Exception>().DeadLetterImmediately()`) does not dead-letter a message because its pod was killed; declare `On<DeliveryInterruptedException>()` to override it. A message that kills the process therefore ends in the dead letters instead of crash-looping; rows of a crashed instance that were claimed but not started are counted too (at most 4 per worker).
- **Durable local queue**: rows with `local://` destinations are the queue. The agent runs the handler through `IEnvelopeReceiver` (same error policy as everywhere) and the row is **deleted in the handler's own transaction** (`DurableReceiveMiddleware`, just inside the transaction middleware) with `locked_by = @me`; no row deleted → `DeliveryLostException` → the transaction rolls back and the receiver returns `ReceiveOutcome.Abandoned` (no retry, no dead letter — the new owner processes it). So a handler's **database changes commit once** per row; side effects outside the database are at-least-once (a run can be repeated after a crash or a stall past the lock). Delayed retry = `due_at` moved + `attempts` stored; dead letter = row moved to `messenger_dead_letters` in one `SaveChanges`. Each local queue keeps its `MaxParallelism` (1 = in order).
- Rows store the stable handler id (§6c); a row staged under an earlier id of a renamed handler is delivered to it (`IHandlerRegistry.FindById` knows the previous ids). Limitation: the ordering-by-key claim rule compares handler ids literally, so rows of one key staged before and after a rename do not hold each other back.
- **Other destinations** (`nats://`, …): the agent hands the row to the transport (which must confirm, e.g. a JetStream PubAck), then deletes it — at-least-once to the broker (JetStream dedupes by `Nats-Msg-Id` = envelope id). A failure to hand the row over (transport error, no transport for the scheme, infrastructure error) counts an attempt and follows `DurableMessagingOptions.TransportErrorHandling` (default 5 s, 30 s, 1 min, 2 min, 5 min, then every 10 min for about a day), then dead-letters the row.
- **Failures before the handler runs** (`MessageVersionTooNewException`, `UnknownMessageTypeException`, `UnsupportedContentTypeException`, and `HandlerUnavailableException` — the row's handler id / message has no handler on this node): typically an older deployment claimed a row of a newer one (the agent is leaderless). They count an attempt and follow `o.ErrorHandling.Decide(exception, attempts)` — by default 5 s, 30 s, 2 min, 10 min, then a dead letter (`HandlerUnavailableException`: 5 s, 30 s, 2 min, then every 10 min for about 2 h — a slow rollout). Attempts are one counter per row, shared with the handler's retries.
- **Scheduler**: a keyed schedule replaces the row with that key, `CancelScheduledAsync(key)` deletes it — in a transaction both are part of it; outside one (a controller, a handler excluded by `TransactionsFor`) both are deferred to the flush and applied there with the new row in one transaction, so a failing handler keeps the existing schedule (the `IMessageBus` contract: "takes effect only after the current processing completes successfully"). Rows simply wait for their `due_at`. **Re-arming the key being delivered** (finding F-02): a handler re-arming or cancelling the key it was delivered under — a timeout that schedules its next run, a saga moving its timeouts to a renamed key — must not delete its own row by the key: the delivered row is excluded from keyed deletes and only gives up its key (`UPDATE … SET schedule_key = NULL` in the handler's transaction, so the replacement can be inserted even by a nested `SaveChanges` before the delivered row is gone — the key is unique); the row is deleted once, by the owner-checked delete. A rollback restores the key. `DurableMessageScheduler` (replaces `IMessageScheduler`) covers code paths outside the outbox (e.g. delayed retries of the in-memory transport); its keyed replace is one transaction too.
- **Inbox**: envelopes received from a transport (root, not `InvokeAsync`) insert `(message_id, handler_id)` in the handler's transaction; already present — under the handler's id or one of its earlier ids (renames, §6c) — → handler skipped (ack). A concurrent duplicate fails on the primary key and is retried, then skipped. Expired entries are deleted every `CleanupInterval` (`InboxRetention`, default 7 days). Durable local rows don't need it (the row delete is the dedupe).
- **Dead letters**: `EfDeadLetterQueue` (replaces `IDeadLetterQueue`); `IDeadLetterStore` lists (newest first, `DeadLetterFilter` by message type / handler / exception type / correlation / failed-at range, skip/take), counts, gets one, replays (back to the outbox with attempts reset and a fresh `messenger-replay-id` header — same envelope id, but NATS publishes it as `{id}-r{replay id}` so the duplicate window does not drop it — in one transaction; one or every matching one) and deletes / purges them. The bulk replay and purge refuse an empty `DeadLetterFilter` — pass `DeadLetterFilter.All` to mean everything (an unset filter built from input that failed to parse must not purge the table); the bulk replay goes on past a dead letter it cannot replay (each in its own transaction) and returns `DeadLetterReplayResult(Replayed, Failed)` (finding F-11). `DurableMessagingOptions.DeadLetterRetention` (default null = keep) lets the agent delete older ones every `CleanupInterval` — like expired inbox entries, in batches of 1 000 rows per statement.
- **Startup check EF001** (warning): EF Core without `UseDurableMessaging()` while a non-local transport (NATS) is registered — messages to it are sent from memory after the commit, a crash in between loses them (dual write).
- **Observers / `MessageTracker`**: rows due at staging are announced as dispatched at flush, scheduled ones (and rows joining the caller's own transaction) when the agent picks them up — `TrackAsync` waits for the durable cascade like for the in-memory one. So that the agent of the same process does not announce a row twice, `DurableDeliveries` remembers the rows announced at flush (marked at staging, before the commit — the agent may claim a row before the flush); only when the process runs the agent, and an entry leaves when the agent takes the row or when the agent finds the row gone (a sweep every `LockDuration`, one chunk of 500 marks — one query — per agent round, so a large backlog of marks never stalls the claim loop) — bounded by the pending rows.
- Saga state ✅: generic JSON table by default (`saga_state`, or per saga type a custom JSON table), or the saga as a mapped entity — see §8.1.
- Limitations: messages need `[MessageIdentity]` (they are serialized); an instance stalled longer than `LockDuration` (GC pause, lost DB connection) loses its rows to another instance — its handler transaction then rolls back, but effects outside the database may happen twice; the transaction middleware's handler predicate also limits the inbox / in-transaction row delete (handlers outside it are at-least-once: the row is deleted only after success).

---

## 6b. Message identity, versioning and payload upcasting

Hobbyo has the convention documented (`Architecture_Messaging.md`: `[MessageIdentity("events.event-created", Version = n)]`, old versions in `OldVersions/` as `XxxV1`), but **no upcasters exist yet** and Wolverine does the pairing. We adopt the convention 1:1 and add the mechanics.

### Identity ✅
- `[MessageIdentity("module.kebab-name", Version = n)]` (default `Version = 1`).
- On the wire / in the outbox the .NET type name is never stored, only `message_type = "events.event-created"` + `message_version = 2` (outbox columns, `bus-type`/`bus-version` headers in NATS).
- Type registry (`IMessageTypeRegistry`): `(identity, version) → CLR type`. Duplicate identity+version = startup error (`MSG005`).
- Without the attribute the identity comes from the naming convention (§6c: `o.Identities.Namespace("App.Modules.Orders", "orders")` → `orders.create-order`); outside every mapped namespace the fallback is the full type name — fine for internal/local messages only.

### Upcasting (reading an older version) ✅
Two kinds of steps, combinable in one chain (each converts version n → n+1):

```csharp
// 1) typed — the old class still exists (same identity name, lower Version); works with ANY payload format
public sealed class EventCreatedV1ToV2 : IUpcaster<EventCreatedV1, EventCreatedV2>
{
    public EventCreatedV2 Upcast(EventCreatedV1 old) => new(old.EventId, old.Title, Subtitle: "");
}

// 2) JSON — the old class is deleted; works only with JSON payloads (application/json, *+json)
public sealed class EventCreatedV2ToV3 : IJsonUpcaster
{
    public string MessageType => "events.event-created";
    public int FromVersion => 2;                                    // → 3
    public JsonNode Upcast(JsonNode payload) { payload["authorId"] = payload["organizerId"]!.DeepClone(); payload.AsObject().Remove("organizerId"); return payload; }
}
```

- **Registration**: upcaster classes are discovered in the scanned assemblies (`o.Upcasting.DiscoverInScannedAssemblies`, default true), plus `o.Upcasting.Add<T>()` / `AddFromAssembly(...)` and `IJsonUpcaster` registrations in DI. Created with `ActivatorUtilities` (constructor injection allowed, keep them pure).
- **Runtime** (`EnvelopeSerializer.Deserialize`): from the stored version up to the latest CLR type of the identity — while the message is still a payload, JSON steps run on the `JsonNode`; once a typed step is needed, the payload is materialized as the CLR type of that version; a JSON step after a typed one re-serializes the instance (JSON formats only). The handler always gets the latest type, `Envelope.MessageVersion` is the latest version.
- **Startup validation `MSG009`**: invalid upcaster declarations (types without `[MessageIdentity]`, different names, not consecutive versions, invalid JSON step), and for every identity with more than one version or any step: one step per version from the lowest known version to the latest CLR type (no gap, no duplicate, nothing beyond the latest), and no JSON steps for a message written in a non-JSON format (best effort: type rules + default; envelope rules cannot be checked).
- Applies to every reader of stored/transported envelopes: durable outbox and scheduled messages (survive deploys), transports (NATS, durable local queue), dead letter replay.
- **Compatible changes do not bump the version** (a new nullable/defaulted field, a field an old consumer ignores) — tolerant reader.

**Saga state** ✅ (JSON saga stores): `[SagaVersion(n)]` on the saga (default 1) + `ISagaStateUpcaster` / `SagaStateUpcaster<TSaga>` steps on the state `JsonNode` (discovered like message upcasters, or DI). `SagaStateCodec` writes the version into the JSON as `"$version"` (only from v2, so v1 state is plain JSON) and runs the chain on load; replacing `ISagaSerializer` keeps it. Startup validation `CQRS015` (gap/duplicate/out-of-range/not a saga). Stored state newer than the deployment → `SagaStateVersionTooNewException`, retried with a cooldown. Sagas in the entity store evolve with EF migrations instead.

### A newer version than the consumer knows (rolling deploy, NATS) ✅
- `MessageVersionTooNewException` (version > latest known), `UnknownMessageTypeException` (identity unknown) and `UnsupportedContentTypeException` (format unknown) are retried with a cooldown (5 s, 30 s, 2 min, 10 min) and only then dead-lettered — typically an older deployment receiving a message from a newer one. Transports that fail before the receiver runs use `o.ErrorHandling.Decide(exception, attempts)` (NATS: Nak with that delay, finally a dead letter with the raw message — except too-new, see §7; the durable EF agent: postpones the row with the attempt counted — and, the same way, a row whose handler does not exist on this node, `HandlerUnavailableException`).
- Optionally a **downcaster** (`IDowncaster<V2, V1>`) on the publisher side + `PublishAs(versions: 1, 2)` for the transition period with old and new consumers. 📋 Not in v1, only room left in the design.

### Required identity ✅
- A message that is stored (durable outbox) or leaves the process (transport) must have a stable identity — explicit `[MessageIdentity]` or by convention (§6c); the CLR type name changes with every refactoring, the identity is a contract (subjects in NATS are derived from it). `EnvelopeSerializer.Serialize` throws otherwise; at startup `MSG010` reports handled messages routed to a non-local transport. Relax with `o.Serialization.RequireStableIdentity = false`.
- Cross-service contracts usually keep the explicit attribute (a published contract should not change because a namespace did); module-internal messages can rely on the convention.

### Serialization — pluggable formats ✅
- `SerializedEnvelope` (all envelope fields + `ContentType` + `Body`) is the storage/transport-neutral form; `IEnvelopeSerializer` converts (and upcasts).
- Formats: every `IMessageSerializer` has a `ContentType`; the content type travels with the message, so formats coexist (JSON for most messages, protobuf for a hot path, XML for a legacy integration, BSON...). The core ships only System.Text.Json (`SystemTextJsonMessageSerializer`, web defaults, configurable `JsonSerializerOptions`); other formats are a few lines implementing `IMessageSerializer`.

```csharp
o.Serialization.Default = new SystemTextJsonMessageSerializer(myJsonOptions);   // writes what no rule matches (null = the one in DI)
o.Serialization.For<TelemetryReading>(new ProtobufMessageSerializer());       // per message type
o.Serialization.When(e => e.Destination?.Host == "legacy", new XmlMessageSerializer()); // per envelope, e.g. route (checked first)
o.Serialization.Add(new BsonMessageSerializer());                              // read-only (e.g. still in flight from an older deployment)
```

- Writing: envelope rules → type rules → default (`IMessageSerializerSelector`, replaceable). Reading: by the envelope's content type (media type, case-insensitive, parameters ignored) among the configured and DI-registered serializers; unknown → `UnsupportedContentTypeException` (retried, see above).
- Upcasting with non-JSON formats: use typed `IUpcaster<,>` steps; a JSON step needed for a non-JSON payload is a clear error at runtime and, where it can be seen, at startup (`MSG009`).

---

## 6c. Identities of messages, handlers and sagas; renames ✅

Everything durable keys on identities, never on CLR names (finding T4-06: a namespace move used to replay a whole JetStream stream into a "new"
consumer and orphan every running saga):

| Identity | Durable uses |
|---|---|
| message `{name}@v{version}` | `message_type` of outbox rows / dead letters, `messenger-type` header, NATS subject `{prefix}.{name}` |
| handler id `{handler type identity}:{message name}` | `handler_id` of outbox rows, inbox `(message_id, handler_id)`, NATS durable consumer name `{service}-{sanitized id}-{hash}` |
| saga identity | `SagaType` of JSON saga rows and association rows, saga-stack entries `{saga}:{id}`, schedule keys `saga:{saga}:{escaped id}:{key}`; also the handler type identity of the saga's handlers |

**Resolution** (`MessengerIdentities`, Cqrs `SagaIdentities`): explicit attribute → convention → CLR full name.

- Attributes: `[MessageIdentity("orders.create-order", Version = n)]`, `[HandlerIdentity("orders.billing")]` on a handler class (or on a method: the whole handler id), `[SagaIdentity("orders.order-saga")]`.
- Convention (`o.Identities`): `Namespace("App.Modules.Orders", "orders")` maps a namespace (and its sub-namespaces; the longest mapping wins, deeper namespaces are ignored) to a prefix; the class name (generic arity removed) loses the first matching suffix and becomes kebab-case (`HTTPRequestSent` → `http-request-sent`, `OrderV2` → `order-v2`). No suffix is stripped by default — opt in explicitly: `StripMessageSuffixes("Command", "Query")`, `StripHandlerSuffixes("Handler")`, `StripSagaSuffixes(...)` (lists `MessageSuffixes`/`HandlerSuffixes`/`SagaSuffixes`). Careful with `Saga` (`OrderSaga` → `order` is the same handler type identity as an `Order` aggregate handling the same event) and with suffixes that are domain nouns (`CreateEvent` → `create`). An empty prefix gives just the name.
- Fallback = CLR full name: a stored/transported message then fails (`MSG010` / serializer); handlers (non-inline) and sagas get one startup warning each (`MSG012` / `CQRS016` warnings).
- Message types with a conventional identity are registered at startup (to read a stored or received message this process never sent): handled message types, types matching a routing rule or `IsMessageType`, and `o.Identities.MessagesWhere(...)` — the CQRS layer adds `ICommand`/`IQuery<>`/`IEvent`.
- Collisions fail at startup: messages `MSG005`, handler ids `MSG012` (e.g. two `Handle` methods of one class for one message — give one a method-level `[HandlerIdentity]`), sagas `CQRS016`. Also an earlier identity claimed by two handlers (`MSG012`) or two sagas (`CQRS016`) — e.g. a class split into two that both say `[RenamedFrom("old")]`: only one can take over the old inbox entries, durable rows, NATS consumer or stored state (finding F-17).

**Renames** — `o.Identities.Renamed(previous, current)` (chains `a → b → c`; contradicting renames throw) or `[RenamedFrom("previous")]` on the type. Keep them while data under the old identity may exist (stream retention, inbox retention, running sagas).

- *Messages* — a bridge: outgoing messages always carry the current identity; an incoming/stored one with the old name is read as the current type (`IMessageTypeRegistry.CurrentName`, used by `EnvelopeSerializer` before upcasting — upcasters are declared for the current name). A declared rename wins over a type that still carries the old identity. NATS consumers of a renamed message also filter the old subject (`FilterSubjects`, when the same stream captures it), so older producers keep reaching them.
- *Handlers* — `HandlerDescriptor.PreviousIds` = every combination of earlier handler type and message identities. The inbox looks for the message under all of them; `IHandlerRegistry.FindById` resolves them (durable rows and dead letters staged under an old id are delivered to the renamed handler).
- *NATS consumer takeover* — at startup, when a handler's consumer does not exist yet but one under a previous id does (per partition for ordered messages), the new consumer is created with `DeliverPolicy = ByStartSequence` where the old consumer stopped, and the old consumer is deleted — no replay of the stream (`StartAt = All` would replay everything, `New` would skip what arrived while nothing ran). The start sequence, per old consumer (the earliest wins; findings F-06/F-13):
  - **nothing pending** (`NumAckPending == 0`: every delivered message acknowledged or terminated) → last *delivered* stream sequence + 1. Exact: nothing twice, nothing lost. This also covers a `StartAt = New` consumer that never acknowledged anything — its ack floor is still 0 while its delivered sequence is the stream's last sequence at creation, so starting at the floor would replay the whole retained history.
  - **messages pending** (in processing, or waiting out a `Nak` delay — JetStream counts those as pending) → ack floor + 1, the only position that loses none of them (JetStream cannot list which sequences are pending). The messages between the floor and the last delivered sequence that *were* acknowledged come again: handlers covered by the inbox skip them (it knows the old handler ids), others run them a second time — keep handlers renamed while messages are failing inbox-covered, or let the failures settle first. The transport logs the size of that window (`up to N already delivered message(s) … come again`).
  - Messages the old consumer delivers between this read and its deletion (old instances still running) lie after the read position and come again (same inbox rule).
  An existing consumer keeps its deliver policy / start sequence on later starts (JetStream cannot update them). **Concurrent starts** (several replicas of the renamed service, F-07): a create that fails because another instance created the consumer meanwhile (`deliver policy / start sequence can not be updated`) re-reads it and joins it with its start position; deleting an old consumer that is already gone is fine. During a rolling deploy, instances still running the old version lose their consumer (they log and retry until replaced); a recreated old consumer is taken over again (its messages are deduplicated by the inbox).
- *Sagas* — lazy migration through the `MigrateFrom` machinery: for every earlier identity, the store under that name (`SagaStoreDescriptor.SagaName`) is chained in as a `MigratingSagaStore` source — load from the new key first, then the old ones; save under the new key and delete the old row in the same unit of work (also for a `MigrateFrom` store). Inserting a new saga (`Start`) whose id still exists under an old key / in the `MigrateFrom` store fails like a duplicate (`SagaConcurrencyException`) instead of creating a second instance next to the unmigrated one (F-14; costs one extra read per `Start` while a migration is configured). The entity store does not key by the saga type and needs nothing. Associations under old names are found and removed (new ones use the current name); saga-stack entries under an old name match; scheduling or cancelling a keyed timeout also cancels it under the old saga keys (no timer fires twice). Bulk: `ISagaMigrator.MigrateRenamedAsync<TSaga>()`.

**Snapshot** — `Hobbyo.Messenger.Testing.IdentitySnapshot.Verify(services)` collects all identities (`IIdentityCatalog`: messages with stable identities, non-inline handlers, sagas) into an `identities.json` next to the test (`{ "handlers": { id: clr }, "messages": {...}, "sagas": {...} }`). It fails when an identity from the file is gone and no rename covers it, listing each one with a suggestion (`o.Identities.Renamed("orders.invoicing", "orders.billing")` — for handler ids the changed part); new identities and covered renames just update the file. Intentional removals: run once with `HOBBYO_ACCEPT_IDENTITIES=1` or edit the file. Used by `tests/Hobbyo.Messenger.Cqrs.Tests` (`identities.json`).
- **A missing snapshot fails** (F-12) — a CI run must never pass by comparing against nothing (a forgotten file, a path that does not resolve). Create it once with `HOBBYO_ACCEPT_IDENTITIES=1` or `Verify(services, createIfMissing: true)` / `VerifyFile(services, path, createIfMissing: true)`, and commit it.
- **Locating the file**: next to the calling source file (`[CallerFilePath]`). In a deterministic / path-mapped build that path is `/_/tests/App.Tests/X.cs` — then the directory is searched for from the test's output directory upwards (in each ancestor the longest existing trailing part of the caller's directory, e.g. `tests/App.Tests`); nothing found → a clear error. An absolute `fileName` or `VerifyFile(services, path)` skips the lookup.
- **Versions read by an upcaster** (F-16): a message version whose CLR type was deleted but which an `IJsonUpcaster` still reads stays in the catalog (`orders.order-placed@v1` → `App.OrderPlaced (upcast from v1)`), so deleting the old CLR type is not reported. A version that is really gone (no type, no upcaster) is reported as "can no longer be read — keep a type with an `IUpcaster<,>` or add an `IJsonUpcaster`", never as a rename to itself.

---

## 7. NATS JetStream transport ✅

Package `Hobbyo.Messenger.Nats` (official `NATS.Net` 3.x), an ordinary `ITransport` with scheme `nats://` — nothing NATS-specific lives in the core or the outbox (they only call `IEnvelopeDispatcher` → `ITransport.SendAsync`), so another broker (RabbitMQ, ...) is just another transport.

```csharp
builder.AddNats(n =>
{
    n.Url = "nats://localhost:4222";
    n.ServiceName = "ordering";                                   // consumer names: {service}-{handler id}-{hash}
    n.SubjectPrefix = "hobbyo";                                   // subject = {prefix}.{message identity}
    n.Stream("ORDERING", "hobbyo.order.>", s => s.MaxAge = TimeSpan.FromDays(30));   // one stream per module (owner of the messages)
    n.Listen<OrderPaid>();                                        // consume events published by another service
    n.ConfigureConsumer((h, c) => { if (h.Kind == "saga") c.MaxParallelism = 1; });
});
o.Routing.Route<IIntegrationEvent>(NatsUri.Default);             // or NatsUri.Subject("legacy.orders")
```

- **Subjects**: `{prefix}.{identity}` (e.g. `hobbyo.order.order-placed`); the version is *not* part of the subject — consumers receive all versions and the envelope serializer upcasts. A message going through NATS needs a stable identity — `[MessageIdentity]` or a convention (core MSG010 for routed messages, NATS001 for listened ones). A consumer of a renamed message also filters its old subject (§6c). Explicit subjects via `NatsUri.Subject(...)` — lower-case only: the subject travels as a URI host, which is lower-cased, while NATS subjects are case-sensitive (`NatsUri.Subject("Legacy.Orders")` throws; a hand-written `new Uri("nats://Legacy.Orders")` route fails the startup with NATS003). Several message types may share an explicit subject: each handler's consumer receives all of them and acknowledges the ones its handler does not take without running it (finding T4-09). Every service consuming a shared subject must know all its types — an unknown type is "unreadable" (below).
- **Streams**: configured per module (`ORDERING` → `hobbyo.order.>`), provisioning `CreateOrUpdate` (default) or `VerifyOnly` at startup. A consumer's stream is the configured one capturing its subject, else looked up on the server; none → NATS002 at startup.
- **Consumers**: a durable pull consumer per (service, handler), named after the stable handler id (`{service}-{handler id with . and : as _}-{sha256 prefix}`), so a CLR refactoring does not create a new consumer. `n.ServiceName` is **required** once the service consumes anything (`NATS005` at startup; a pure producer may leave it unset) — it used to default to the entry assembly's name, which changes with a project rename or differs under a test runner and would silently start every consumer from scratch (F-20); a renamed handler takes over its old consumer's position (§6c) — each subscriber of an event has its own copy, instances of the same service share the consumer (competing consumers). Which handlers: messages this service routes to `nats://` plus `Listen(...)`. Per consumer `MaxParallelism` workers (default 4), each pulling one message at a time; `AckWait` (default 30 s) with progress heartbeats every `AckWait/2` while the handler runs; `MaxDeliver` (default unlimited — the error policy decides); `StartAt` All (default) / New.
- **Send**: the serialized envelope is the body, metadata in headers (`messenger-*` incl. `messenger-id`, `Content-Type` = serializer content type, application headers such as `traceparent`/tenant as they are). Waits for the PubAck. `Nats-Msg-Id` = envelope id → a repeated publish (outbox retry after a lost PubAck) is dropped by JetStream and treated as success. A replayed dead letter carries `MessengerHeaders.ReplayId` (a fresh value per replay, set by the dead-letter store) and is published with `Nats-Msg-Id = {id}-r{replay id}`, so the stream's `DuplicateWindow` (default 2 min) does not swallow a replay of a message that failed moments ago (finding T4-08); the envelope id stays the same, so the inbox still skips handlers that processed the original.
- **Receive / ack**: `IEnvelopeReceiver` (new scope, error policy, dead letters) and only then ack — i.e. after the handler's transaction committed: success/discard → `Ack`, `RetryAfter` → `Nak(delay)`, dead letter → `Term` (the receiver already stored the dead letter). Attempts survive redeliveries (in-memory per consumer + the server's delivery count as a floor), so the error policy always progresses. A message newer than this deployment knows → `Nak` with `TooNewMessageRetryDelay` (never dead-lettered).
- **Unreadable messages** (unknown type or content type, a broken upcaster, corrupt payload, missing `messenger-*` headers; finding T4-07): the error rules decide like for a handler failure (`o.ErrorHandling.Decide(exception, attempts)`; unknown type/format: the library rule waits 5 s, 30 s, 2 min, 10 min — a newer deployment may be rolling out and its instances share the consumer) → `Nak(delay)`; the final step stores a dead letter **with the raw message** — `Envelope.Message` is an `UnreadableMessage(ContentType, Body)` with the metadata as far as it could be read, all application headers (all headers when even the metadata is missing) and `messenger-source-address` = the subject — and only then `Term`s it (a failed dead-letter write → `Nak` 5 s, never a `Term` of the only copy). Metadata taken from raw headers is cut to what a dead-letter store keeps in length-limited columns (message type 256, content type 100 characters; the full values stay in the dead letter's headers `messenger-message-type` / `Content-Type`), so a foreign producer's oversized header cannot make the dead-letter write fail forever (F-09). `EnvelopeSerializer` writes an `UnreadableMessage` back byte for byte, so the EF dead-letter table keeps the original payload and a replay after the deployment learned to read it delivers the original.
- **Scheduled**: via our outbox (`due_at`); the transport does not use native delays.
- Limitations: `MessageTracker` cannot see the server-side fan-out (one dispatch, n deliveries) — tests wait on conditions; request/reply over core NATS for queries later.
- Tests: `tests/Hobbyo.Messenger.Nats.Tests` against a real server via Testcontainers (`nats:2.11`, JetStream).

### 7.1 Ordering by key ✅ (opt-in)

```csharp
[MessageIdentity("payment.payment-completed"), OrderedBy(nameof(OrderId))]
public record PaymentCompleted(Guid OrderId, decimal Amount);

o.Ordering.For<StockChanged>(m => m.ProductId);   // or configured instead of the attribute
o.Ordering.Partitions = 16;                       // broker partitions — the same value in every service exchanging the message
```

- **Semantics:** messages of an ordered type with the same key are *processed* in the order they were sent, per handler; different keys in parallel. Without `[OrderedBy]` / `o.Ordering.For` nothing changes. The key is captured on the envelope (`Envelope.OrderingKey`, formatted with the invariant culture) for Send/Publish/Schedule — never for `InvokeAsync`, which is in-order by nature.
- **Head-of-line blocking (the price):** a message waiting for a retry holds back later messages of its key (in-memory/NATS: of its partition) until it succeeds or is dead-lettered; then the next one continues. Order is "best effort across failures": a dead-lettered message is skipped, a replayed dead letter comes later.
- **In-memory local queue:** ordered envelopes go to one of `MaxParallelism` partitions (stable FNV-1a hash of the key, `OrderingPartitioner`), one worker each; retries are waited out in the partition instead of being rescheduled. Ordered and unordered work share the queue's `MaxParallelism`.
- **Durable outbox / local queue (EF):** rows store `OrderingKey` and a monotonic `Sequence` (ties of `CreatedAt` are common). A row is claimable only if no earlier row (by `Sequence`) with the same key, handler and destination is due, claimed or postponed — so a key is processed (or handed to a transport) strictly in staging order, keys in parallel. Every postponement counts an attempt (`attempts > 0` holds the key): a handler retry, a transport failure, a message too new / unknown for this node — the head row keeps holding the key until it succeeds or is dead-lettered. A *future* scheduled row (never attempted) does not hold its key. `Sequence` is exact within an instance; across instances it follows the clocks, which only matters for concurrent producers of the same key (whose relative order is undefined anyway).
- **NATS:** an ordered message is published to `{subject}.p{n}` (n = hash of the key modulo `Partitions`; still captured by the module's `{module}.>` stream). Each handler gets one consumer per partition (`{consumer}-p{n}`, `MaxAckPending = 1`, a single worker); a retry is waited out in place with progress heartbeats instead of a `Nak`. Throughput per handler is bounded by `Partitions` × handler latency.
- **Transport capabilities:** `ITransport.Capabilities` (`TransportCapabilities`: `Durable`, `NativeDeduplication`, `NativeDelay`, `OrderedPartitions`, `Acknowledgements`; default `None`, a non-breaking default interface member). Local and NATS report `OrderedPartitions`; at startup the core warns when an ordered message is routed to a transport without it (e.g. a future broker that cannot keep the order).
- **Changing `Partitions`** (NATS004): keys move to other partitions, so messages already in flight are not ordered against new ones, and partitions beyond a smaller count get no consumer — their messages would be stranded. At startup each ordered handler's existing partition consumers are compared with the configured count: a partition beyond the new count that still holds messages (pending or unacknowledged) **fails the startup**; otherwise a warning. Procedure: (1) stop the producers of the message (or accept the reordering), (2) let the consumers drain, (3) change `Partitions` in every service exchanging the message at once, (4) delete the consumers `{consumer}-p{n}` beyond the new count once no producer uses the old count. Increasing the count needs no draining for correctness of delivery, only for ordering across the switch.
- **Prefer order-tolerant design** where possible (state machines that postpone or reject out-of-order messages, versions in messages, idempotent handlers) — ordering cannot help when A and B are produced by different services (no shared outbox) or after a dead letter.

---

## 8. Sagas ✅

```csharp
public sealed class OrderSaga : Saga
{
    public Guid Id { get; set; }                                   // correlation (OrderId on messages)
    public Guid ProductId { get; set; }
    public string Step { get; set; } = "";

    // like a static Handle on an aggregate: create the saga, record the first command
    public static OrderSaga Start(OrderPlaced e)
    {
        var saga = new OrderSaga { Id = e.OrderId, ProductId = e.ProductId, Step = "reserving stock" };
        saga.Send(new ReserveStock(e.ProductId, e.OrderId, e.Quantity));
        return saga;
    }

    public void Handle(StockReserved e)
    {
        Step = "payment";
        Schedule(new PaymentTimedOut(Id), TimeSpan.FromMinutes(15), key: "payment");   // key scoped to this saga instance
        Send(new ChargePayment(Id, e.Amount));
    }

    public void Handle(PaymentFailed e)                            // compensation
    {
        CancelSchedule("payment");
        Send(new ReleaseStock(ProductId, Id));
        Send(new CancelOrder(Id, e.Reason));
        MarkCompleted();                                           // messages recorded above are still sent
    }

    public static void NotFound(PaymentTimedOut e) { }             // late message after completion
}
```
- **Aggregate style:** a saga *records* its outgoing messages (`Send`, `Publish`, `Schedule(msg, dueAt | delay, key?)`, `CancelSchedule(key)`) like an aggregate records events. `SagaMiddleware` stages them after the method returns, in the recorded order, in the same unit of work as the saga state (so they leave only after the commit), then updates or removes the saga. Static `Start` returns the saga (`TSaga` / `Task<TSaga>` / `ValueTask<TSaga>`), instance `Handle` returns `void` / `Task` / `ValueTask` — anything else is a startup error (`CQRS014`). The saga is a plain state machine: a unit test calls `Start`/`Handle` and inspects `PendingOutgoing` without a bus. Injected parameters (services, `CancellationToken`, `IMessageContext`) are still allowed.
- **Schedule keys** recorded by a saga are scoped to the instance: `saga:{saga identity}:{id}:{key}` (`SagaIdentities.ScheduleKey<TSaga>(id, key)` to cancel one from outside; the saga identity is stable, §6c). The id is escaped (`%` → `%25`, `:` → `%3A`; ids without them — Guids, numbers — are unchanged) and an identity never contains `:`, so id `a:b` + key `c` and id `a` + key `b:c` no longer share a key (F-20). A timer scheduled before this change for a string id containing `:` or `%` keeps its old key: replace/cancel do not reach it.
- **Fan-out / fan-in** (send N commands, continue after N replies): keep the pending keys in the saga state (e.g. `HashSet<Guid>`), remove one per reply, continue when empty. Parallel replies are safe: a conflicting write fails on the version check and the message is retried (§8.1).
- Discovery: subclasses of `Saga` (`CqrsOptions.Sagas(predicate)` for custom rules). Static `Start`/`StartAsync` = kind `saga-start` (the returned saga is stored via `IEntityAccess.AddAsync`; a saga completed right in `Start` is not stored, its messages are still sent), instance `Handle`/`HandleAsync` = kind `saga` (loaded by correlation; `UpdateAsync` after success, `RemoveAsync` after `MarkCompleted()`). `NotFound(TMsg, ...)` runs when no saga exists. Without it, `CqrsOptions.SagaNotFound` (`SagaNotFoundBehavior`) decides — overridable per saga (`[SagaNotFound(...)]` on the class) or per message (on the `Handle` method, wins over the class): `Warn` (**default** — acknowledged and logged as a Warning, because a missing saga is also how a correlation/association typo, a lost saga stack or an unmigrated rename shows up), `Ignore` (acknowledged, Debug log — for expected cases like a late timeout), `Throw` (`SagaNotFoundException` → default error rule retries after 1 s/5 s/30 s, e.g. when the message overtook the commit of `Start`, then dead-letters). 📋 a counter metric and a startup check of association keys (once the core has metrics).
- **Correlation** — which saga instance(s) a message is for, in this order:
  1. **A message member decides** when it exists and has a value:
     - `[AssociatedBy(nameof(Msg.Member))]` on the handler → lookup in `ISagaAssociationStore` by (saga type, member name, value); **every** matching instance gets the message (Axon semantics);
     - otherwise the id member `[SagaId]` → `{NameWithoutSagaSuffix}Id` → `{SagaName}Id` → `SagaId` → `Id` (`ISagaCorrelationResolver`) → direct load by id.
     A member with a value that matches nothing → `NotFound` (no fallback).
  2. **Causal saga stack** (`CqrsOptions.SagaStackCorrelation`, default on) — only when the message has no such member or its value is null: the innermost saga **of the same type** in the `saga-stack` header.
- **Associations** (Axon-style): `AssociateWith(key, value)` / `RemoveAssociation(key, value)` in `Start`/`Handle`; changes are persisted after the handler in the same unit of work (EF: `SagaAssociationRow`s in the same `SaveChanges`, map them with `modelBuilder.AddMessengerSagaAssociations()`; without the mapping, or without EF, `InMemorySagaAssociationStore`). `Start` also adds the implicit association *(start message's correlation member, saga id)* when some handler looks the saga up by that key. `MarkCompleted()` removes all associations. Values are normalized to strings (`Guid` and `Id<T>(Guid)` match). Use them for webhooks / other services that only know their own reference, and for a parent that knows its child's id.
- **Saga stack** (`SagaStackPropagator`, an `IContextPropagator`): header `saga-stack` = `["{saga identity}:{id}", ...]`, outermost first (entries under an earlier identity of a renamed saga still match). Every envelope inherits its cause's stack; envelopes caused by a saga handler get that saga pushed; the messages a saga recorded (`Send`/`Publish`/`Schedule`) are staged by `SagaMiddleware` only after the handler returned, so their stack is final when staged — a saga created by `Start` is pushed (its id is known by then), a saga that called `MarkCompleted()` is popped (its last step continues with the enclosing saga). This works with any outbox, including the EF Core durable one, which serializes the headers at stage time. Messages a saga handler sends directly through `IMessageContext`/`IMessageBus` are staged before that is known; they are fixed up afterwards, which only reaches an outbox that keeps the envelope until the flush (in-memory) — with durable messaging such a message from `Start` lacks the new saga and one from a completing step keeps the completed saga, so use the recorded API in sagas. It links a child saga to a parent that does not know the child's id (child started by a command and generating its own id, publishing generic messages without ids), and handles recursion of the same saga type (innermost wins, after its completion the outer one). It relies on the causal chain — a webhook or another service that does not propagate headers breaks it; associations do not.
- Persistence ✅: through `ISagaStore`, configurable per saga type — see §8.1.

### 8.1 Saga storage, concurrency and migration ✅

```csharp
.AddCqrs(o =>
{
    o.SagaStorage.UseJsonStore();                                                      // default: JSON rows in "saga_state"
    o.SagaStorage.For<OrderSaga>().UseJsonStore("ordering.order_saga_state");           // own JSON table (schema-qualified ok)
    o.SagaStorage.For<ShipmentSaga>().UseEntityStore();                                 // mapped entity, own columns (DbSet<ShipmentSaga>)
    o.SagaStorage.For<OrderSaga>().UseEntityStore().MigrateFrom(s => s.JsonStore());    // lazy migration json → entity
});
// EF model: modelBuilder.AddMessengerSagaState();  modelBuilder.AddMessengerSagaState("ordering.order_saga_state", stateColumnType: "jsonb");
//           modelBuilder.Entity<ShipmentSaga>().HasSagaVersion();   // optimistic concurrency for the entity store
services.AddSagaMigrationSweep<OrderSaga>(batchSize: 100);                              // moves idle sagas in the background
await sagaMigrator.MigrateAsync<OrderSaga>(SagaStoreDescriptor.Json(), SagaStoreDescriptor.Entity()); // or: bulk, e.g. as a deploy step
```

Choosing the store — most specific wins: `o.SagaStorage.For<TSaga>()` → attribute on the saga → `o.SagaStorage.When(predicate, ...)` rules (first match) → global default (`UseJsonStore()` / `UseEntityStore()`). So "most sagas in their own tables, a few as JSON" is:

```csharp
o.SagaStorage.UseEntityStore();                                          // the default for everything
o.SagaStorage.When(t => t.Namespace!.Contains(".Billing."), s => s.JsonStore("billing.saga_state"));

[JsonSagaStorage]                                         public sealed class AuditSaga : Saga { ... }    // generic JSON table
[JsonSagaStorage("ordering.order_saga_state")]            public sealed class OrderSaga : Saga { ... }    // own JSON table
[EntitySagaStorage(MigrateFrom = SagaStorageKinds.Json)]  public sealed class ShipmentSaga : Saga { ... } // lazy json → entity
```

- **Why JSON by default:** a saga is internal, short-lived process state — adding a field should not need a schema migration, the version column comes for free, and an older state shape can later be upcast on load. Use the entity store when you want to query/report on sagas with plain SQL.
- **`ISagaStore`** (per saga type, created per DI scope by an `ISagaStoreFactory` of a kind — `json`, `entity` or custom; the factory with the highest `Priority` wins, so EF Core's stores replace the in-memory ones regardless of registration order). `SagaPersistence` routes the saga runtime's load/add/update/remove to the store and keeps versions in the scoped `SagaUnitOfWork`.
  - In-memory JSON store (default without EF): serialized copies, real version checks, **not transactional** (a write is applied when the saga handler finishes).
  - EF JSON store: `SagaStateRow(SagaType, Id, State, Version, CreatedAt, UpdatedAt)` — `SagaType` = the saga identity (§6c), not the CLR name; as a shared-type entity per table (`AddMessengerSagaState(table)`), PK (SagaType, Id), `Version` = concurrency token. Writes go to the change tracker → same `SaveChanges` and transaction as everything else. A missing table mapping fails on first use with instructions (it cannot be checked at startup without a scope).
  - Entity store: the saga is a `DbSet<T>` entity (or `IEntityLoader`/`IEntityStore` without EF). Versioning via `HasSagaVersion()` (shadow `long SagaVersion` concurrency token). A mapped saga entity **must** have a concurrency token (`HasSagaVersion()` or one of its own) — otherwise startup fails with `EF002` (checked again on first use when the DbContext cannot be built at startup): without one, parallel messages of a saga silently overwrite each other. The entity store pages ids by its key column (`ListIdsAsync(after, limit)`).
- **Serialization** (`ISagaSerializer`, System.Text.Json by default): public properties incl. private/protected/init setters, get-only mutable collections are populated, a non-public parameterless constructor is used; fields, computed get-only properties and the `Saga` runtime state (completion flag, recorded messages, association changes) are never stored.
- **Optimistic concurrency:** load remembers the version; update/delete expect it and store `version + 1`. A conflict → `SagaConcurrencyException` (in-memory) or `DbUpdateConcurrencyException` (EF, at `SaveChanges`) → the default error rules retry the message 3× immediately, then after 20/100/500 ms, each attempt in a fresh scope that reloads the current state. That makes parallel fan-in safe on any number of instances (for the entity store: with its required concurrency token, see above).
- **Migration between stores** (the conversion always goes through the saga CLR type, so json → entity, json → another JSON table and entity → json all work the same; versions are carried over):
  - *Lazy* (`MigrateFrom`): read the new store first, fall back to the old one; write only to the new one and delete the old row in the same unit of work. Two instances moving the same saga at once: one fails on the duplicate key and is retried, then finds the saga in the new store. Add `AddSagaMigrationSweep<T>()` for idle sagas (it also covers renamed identities, see below); when it logs that the migration is complete, remove `MigrateFrom` and the sweep.
  - *Bulk* (`ISagaMigrator.MigrateAsync`): batches, each in its own scope and storage transaction (`ISagaStorageTransaction`; EF: transaction + `SaveChanges`). Skips sagas removed meanwhile; a saga present in both stores is logged and left alone. A batch that fails (state that no longer deserializes, a concurrent move by another instance) is retried **one saga at a time**, each in its own scope and transaction: the failing saga is logged as an error and stays in the source, the rest move (F-15) — one poison saga no longer rolls its batch back on every pass. `MigrateRenamedAsync` moves earlier identities of a renamed saga; `MigratePendingAsync` runs everything the configuration still asks for (renamed identities, then `MigrateFrom` → store; `SagaStoreProvider.PendingMigrations`).
  - *Keyset paging:* the source is read with `ISagaStore.ListIdsAsync(sagaType, after, limit)` — ids greater than the last id of the previous batch, ascending in the store's own order (EF JSON store: `WHERE SagaType = @t AND Id > @after ORDER BY Id LIMIT n` on the primary key, the database collation). A run reads every id once, and skipped ids stay behind the cursor. The interface has a default implementation over the full listing (ordinal order, O(N) per page) for custom stores; the in-memory and EF JSON stores override it. 📋 EF entity store (`DbSet<T>` as the *source*, i.e. entity → JSON) still uses the default.
  - *Sweep* (`SagaMigrationSweep`): each `interval` (default 1 min) runs `MigratePendingAsync`, then probes every source with a one-id page query (`HasPendingAsync`). Once nothing is left it logs "complete" once and from then on only probes (two one-row queries per source per interval) — it does not stop, because an instance of the previous deployment may still write to the old store during a rolling deploy. Several instances: safe (a duplicate insert rolls the batch back, which is then retried saga by saga, skipping what the other instance moved); to avoid that duplicate work, register the sweep on one instance only. A failing pass (e.g. the database is down) backs off for a jittered 1–2 × interval. No distributed lock on purpose (the core has none and this is a one-off maintenance job). Each pass starts from the beginning of every source (no persistent cursor): moved sagas are gone from it, so a pass re-reads only what could not be moved — sagas in both stores and unreadable ones, each logged on every pass until an operator fixes it (the probe keeps reporting the migration as pending).
  - *Own SQL*: the JSON row shape above is the contract.
  - Limitation: atomic moves need both stores in the same database (same `DbContext`).
- 📋 Upcasting of an older saga state shape on load (hook point: `ISagaSerializer`).
- Timeouts = keyed scheduled messages recorded with `Schedule(msg, delay, key)`, cancelled explicitly with `CancelSchedule(key)`. 📋 automatic cancellation on `MarkCompleted()`.
- A saga handler runs in the unit of work like any other → state change + sent messages are atomic (📋 durably once the EF outbox exists).

---

## 9. Error handling ✅

- Policies per exception type (`o.ErrorHandling.On<TException>(filter?)`) plus a default rule:
  `Retry(n)`, `RetryWithCooldown(delays...)`, `ThenDeadLetter()`, `ThenDiscard()`, `DeadLetterImmediately()`, `DiscardImmediately()`. Default: cooldown 50 ms / 250 ms / 1 s, then dead letter. Replaceable as `IErrorPolicy`.
- **Rule precedence** (finding T4-10: a Wolverine-style catch-all used to disable the rolling-deploy and concurrency rules):
  1. *Library rules* (`o.ErrorHandling.Library.On<T>()`) — registered by the messenger and its packages for their own exceptions: `MessageVersionTooNewException`, `UnknownMessageTypeException`, `UnsupportedContentTypeException` (core), `HandlerUnavailableException`, `DbUpdateConcurrencyException` (EF), `SagaConcurrencyException`, `SagaStateVersionTooNewException`, `SagaNotFoundException` (Cqrs). A catch-all such as `On<Exception>()` never shadows them.
  2. *Your rules* (`o.ErrorHandling.On<T>()`) in registration order. A rule of yours **overrides** a matching library rule when it is declared for the same exception type or a subtype (and its filter matches) — e.g. `o.ErrorHandling.On<MessageVersionTooNewException>().RetryWithCooldown(...)`.
  3. `Default`.
  `ErrorHandlingOptions.RuleFor(exception)` returns the rule that applies.
- **Wrapper exceptions** (`o.ErrorHandling.Library.Unwrap<TException>()`): a package that rethrows the real failure wrapped (EF's `UnitOfWorkRollbackOnlyException`) registers the wrapper; the rules are then chosen for its inner exception — unless a user rule is declared for the wrapper type itself (finding F-05).
- Every attempt runs in a new DI scope. Inline retries repeat immediately; delayed retries are handed back to the transport (`ReceiveOutcome.RetryAfter`).
- `DeliveryLostException` (the consumer no longer owns the delivery, e.g. the durable row's lock was taken over) bypasses the policy: the attempt is abandoned (`ReceiveOutcome.Abandoned`) — neither retried nor dead-lettered.
- Dead letters go to `IDeadLetterQueue` (`InMemoryDeadLetterQueue`; EF: the `messenger_dead_letters` table, §6). A message a transport cannot read is dead-lettered as an `UnreadableMessage` with its raw payload (§7).
- `InvokeAsync` → the exception propagates to the caller (📋 inline concurrency retry).
- 📋 Per-handler policies (`[Retry(3)]`, `static void Configure(HandlerOptions o)`), `ScheduleRetry` via the durable outbox.

---

## 9b. Source generator & Native AOT

A Roslyn source generator removes reflection and runtime code generation from discovery and handler calls, so an app can be published as Native AOT. It is **optional and on by default**; reflection stays as the fallback (generator off, or a method it does not cover), and every test suite runs in both modes.

### Generator and manifest

- **Shipping and switch.** `src/Hobbyo.Messenger.SourceGenerator` (netstandard2.0, `IIncrementalGenerator` + a `DiagnosticAnalyzer`) is packed **inside** the `Hobbyo.Messenger` package (`analyzers/dotnet/cs`), with `buildTransitive/Hobbyo.Messenger.props` setting `HobbyoMessengerSourceGenerator` to `true` unless the project sets it (`false` → the generator and analyzer emit nothing). `HobbyoMessengerHandlerMethodNames` (`;`-separated) adds handler method names when `o.Discovery.MethodNames` is extended. In this repository `Directory.Build.targets` attaches the generator project as an analyzer and imports the same props to every project except the generator, core and Abstractions — examples and tests get exactly what a package consumer gets.
- **It does not decide what a handler is.** Discovery options are runtime (`MethodNames`, suffixes, CQRS sources), so runtime discovery stays the single source of truth. Per assembly the generator emits a `file static class HobbyoMessengerManifest` whose `[ModuleInitializer]` registers a `GeneratedManifest` with `Hobbyo.Messenger.Generated.GeneratedMessengerManifests`:
  - **types** — the assembly's non-generic classes (abstract and static included), structs, records and interfaces, nested ones too (private/protected nested types through `typeof(Outer).GetNestedType("Name", …)`); file-local types and types nested in generic types are left out. `AddType` takes a `[DynamicallyAccessedMembers(MessengerTrimming.ModelMembers)] Type`, so their public constructors/methods/properties/fields and interfaces survive trimming. `TypeScanning` (and `GeneratedMessengerManifests.GetLoadableTypes`, which CQRS uses) reads these instead of `Assembly.GetTypes()`;
  - a type whose kept members would themselves be a trim warning (a public member with `[Requires*]` or `[DynamicallyAccessedMembers]` on it, its parameters or return — e.g. `Exception.TargetSite` of every exception type) is listed with `AddTypeKeepingConstructors` (`PublicConstructors | Interfaces`), or `AddTypeKeepingNothing` when a public constructor is affected;
  - **preserved types** — parameter and return types (with generic arguments / array elements) of every candidate method that are not listed types and do not come from the framework or the messenger's own assemblies, through `Preserve([DAM(ModelMembers)] Type)` (message types from a contracts assembly, `[FromMetadata]` types);
  - **typed calls** — for every public method named `Handle`, `HandleAsync`, `Consume`, `ConsumeAsync`, `Start`, `StartAsync`, `NotFound`, `ExecuteAsync`, `On` (+ the MSBuild names), instance or static, declared on an accessible non-generic class or struct (abstract classes included, so an `ExecuteAsync` override on an intermediate base is covered): a `GeneratedHandlerCall` = `(instance, object?[] arguments) => ValueTask<object?>` that casts, calls, awaits exactly `Task`/`Task<T>`/`ValueTask`/`ValueTask<T>` (a type derived from `Task` is returned as a value, like the reflection path) and boxes. Keyed by declaring type + name + parameter types. Skipped (reflection fallback): generic methods, by-ref/`in`/`out`, ref-struct or pointer parameters/returns, members of non-accessible types, and anything marked `[Experimental]` or `[Requires*]` (calling it would raise a diagnostic in the consumer).
- **Generated code** is `// <auto-generated/>`, `#nullable enable`, uses `global::`-qualified names only (tuples as `ValueTuple<…>`, `dynamic` as `object` so a call never becomes a dynamic one) and disables the obsolete warnings, so it compiles warning-free under `TreatWarningsAsErrors`. It needs C# 11 (file-local types); older language versions get no manifest. The pipeline models are value-equatable records (no symbols), so edits that do not change the model reuse the cached output.
- **Runtime.** `ReflectionHandlerInvokerFactory` takes the generated call first (`GeneratedMessengerManifests.TryGetCall(MethodInfo)`), otherwise compiles an expression tree as before — or, when the process cannot generate code (`RuntimeFeature.IsDynamicCodeSupported` false, i.e. Native AOT), uses `MethodInfo.Invoke` and reports **MSG014** (warning). MSG014 is also reported at startup for every scanned assembly without a manifest under Native AOT (its types come from `Assembly.GetTypes()` and the trimmer may have removed handler methods). A manifest is found even for an assembly that has not run any code yet (the lookup runs its module constructor). `Register` merges a second registration for the same assembly; a manifest with only calls (registered by hand) does not replace `GetTypes()`.
- **Public API** (`Hobbyo.Messenger.Generated`): `GeneratedMessengerManifests.TryGetCall(MethodInfo, out GeneratedHandlerCall?)`, `TryGetTypes(Assembly, out IReadOnlyList<Type>?)`, `GetLoadableTypes(Assembly)`, `HasManifest(Assembly)`, `PreservedMembers`; `Register`, `GeneratedManifest` and `GeneratedCalls` are `[EditorBrowsable(Never)]` (used by generated code).
- **IDE diagnostics** (same IDs as startup, warnings, only cases decided by the code alone): **MSG001** — a public method on a `[Handler]` class looks like a handler (prefix `Handle`/`Consume`/`On` or a `[MessageIdentity]` first parameter) but its name is not a handler name; **MSG003** — a handler-named method of a `[Handler]` class without parameters; **MSG010** — `[MessageIdentity]` with an empty name. Startup checks stay authoritative.
- **`AddMessenger` under Native AOT**: `Assembly.GetCallingAssembly()` throws `PlatformNotSupportedException` there — the entry assembly is scanned instead (others via `o.Discovery.IncludeAssembly`). Propagators are registered from typed descriptors and `MessengerBuilder.Replace/Add` carry `[DynamicallyAccessedMembers(PublicConstructors)]`, so the DI registrations are trim-safe. The core project builds with `IsAotCompatible=true`.

### Trimming contract, JSON chain and the AOT example

- **Trimming contract of the model.** `MessengerTrimming.ModelMembers` (Abstractions: public constructors/methods/properties/fields + interfaces) is what the manifest roots; `MessengerTrimming.Preserved(Type)` restores that annotation where a model type is reflected over (handler activation, `[Generated]` members, the `[OrderedBy]` member, `[FromMetadata]` parameter types, upcasters) — the one justified `UnconditionalSuppressMessage`, so the argument lives in one place. Public APIs that take a type carry the annotation they need: `o.Middleware.Use<T>()`/`Use(Type)` and `[UseMiddleware(typeof(T))]` (public constructors — the pipeline factory creates them), `o.Upcasting.Add<T>()`/`Add(Type)` (`ModelMembers`), `o.Metadata.AddPropagator<T>()`, `MetadataKey<T>` methods (`MetadataSerializer.ValueMembers`). Other suppressions in core: the middleware factory (types only from the annotated APIs) and creating `DefaultJsonTypeInfoResolver` (only when `JsonSerializer.IsReflectionEnabledByDefault`, a feature switch the SDK turns off for trimmed/AOT apps).
- **No runtime code generation outside the invoker.** `[Generated]` members are read and written with plain reflection (once per entry-point message; `WhenDefault` compares with `default(T)` captured by `GeneratedValues.For<T>()` instead of `Activator.CreateInstance`); `[OrderedBy]` uses the property/field getter. Typed upcasters go through the generic helper while dynamic code is available, otherwise through the upcaster's public `Upcast(TFrom)` (`MethodInfo.Invoke`) — an explicitly implemented `IUpcaster<,>.Upcast` is then reported as MSG009. Metadata conversions: the BCL `IParsable<T>` types are a static table, a custom `IParsable<T>` is called through its public static `Parse(string, IFormatProvider)` (an explicit implementation needs dynamic code or `MetadataSerializer.AddParsable<T>()`); `Serialize<T>`/`Deserialize<T>` are the trim-safe API (`Serialize(object)` is `[RequiresUnreferencedCode]`). Without `NullabilityInfoContextSupport` (off in trimmed apps) a `[FromMetadata]` reference parameter without a default value is treated as required, with an MSG008 warning.
- **JSON chain.** A source generator cannot feed the System.Text.Json generator, so the app declares a `JsonSerializerContext` with its messages, saga states and JSON metadata values and registers it: `o.Serialization.AddJsonContext(AppJson.Default)` (`AddJsonTypeInfoResolver` for any resolver). `o.Serialization.JsonTypeInfoResolver` = the contexts in order, then `DefaultJsonTypeInfoResolver` only while `o.Serialization.JsonReflectionFallback` (default `JsonSerializer.IsReflectionEnabledByDefault`; it cannot be turned on where reflection is disabled). `o.Serialization.JsonOptions` (web defaults + that resolver, frozen on first use — adding a context later throws) feeds the default `SystemTextJsonMessageSerializer` and the saga state serializer (CQRS); the serializer always goes through `JsonSerializerOptions.GetTypeInfo`, never the reflection overloads. The context's own options are not used — the payload is byte-for-byte the same as with reflection, so services in both modes interoperate. Metadata values serialized as JSON use the same contexts (with `JsonSerializerOptions.Default` settings, the header format is unchanged).
- **MSG015** (error) — only when the fallback is off: every type that is serialized as JSON must resolve through the chain. Checked: message types (handled here or only known to the type registry) routed to a non-local transport, the types of every `IJsonTypeRequirementSource` (`GetRequiredTypes(handlers)`; CQRS contributes saga states of JSON saga stores), and all CLR versions of those messages (old payloads are read as them); messages written by a non-JSON serializer are skipped. The error lists every missing type with its reason and the `[JsonSerializable(typeof(...))]` lines to add; at runtime the same text is thrown instead of a reflection fallback. Set `JsonReflectionFallback = false` in a JIT test to get the AOT check without publishing.
- **Example** `examples/Hobbyo.Messenger.Examples.Aot` (core + CQRS on the local transport: use case → aggregate static/instance `Handle` → inline `On` → event → JSON-store saga → `[OrderedBy]` batches on a parallel queue; `[Generated]`, `[FromMetadata]` Guid/`string?`/JSON record, global middleware, a typed upcaster on a v1 payload) publishes with `dotnet publish -c Release` and checks itself (exit code). `PublishAot=true` also sets `IsDynamicCodeSupported=false` for `dotnet run`, so the JIT run takes the same paths.
- **EF Core / NATS under Native AOT** (spike, round 9). NATS: the transport publishes without warnings and a native send → JetStream → consumer → handler round trip works. EF Core 10 durable outbox: with a compiled model and precompiled queries, startup, the transaction middleware and staging (`SaveChanges` of outbox rows in the handler's transaction) work natively, but the agent's queries fail (`Query wasn't precompiled and dynamic code isn't supported with NativeAOT`): EF precompiles only query call sites in the app project for a concrete context, while ours live in the library over a generic `TDbContext`. EF itself marks `DbContext`'s constructor `[RequiresDynamicCode]`/`[RequiresUnreferencedCode]`, so an EF app is never warning-free. The way forward is provider SQL over `Database.GetDbConnection()` for the durable queries (claim/lock, delete, inbox, scheduler; Postgres and SQLite dialects) and typed `Set<T>` registration for the EF saga stores.

---

### CQRS under trimming / Native AOT (agent-G3)

The CQRS layer keeps its conventions (runtime discovery stays the source of truth) and reflects over the same model types as the core, so it
relies on the same trimming contract: the generated manifest roots every type of an assembly (and the parameter types of candidate handler
methods) with `MessengerTrimming.ModelMembers`, and `MessengerTrimming.Preserved(type)` restores that annotation where a CQRS source,
binder or convention reflects over a discovered type (aggregate/saga/use-case methods, message id/correlation members, id conversions,
`Id` properties, use-case activation, upcaster activation). What the manifest cannot cover is annotated in `Cqrs.Abstractions`:

- **`Saga`** carries `[DynamicallyAccessedMembers]` incl. `NonPublicConstructors` (saga states written like aggregates have a private
  constructor). A type's annotation reaches its subclasses only once a `Saga`-typed `GetType()` flows into an annotated location — the saga
  serializer does that on purpose (`Serialize` → `TypeInfo([DAM] Type)`), verified with a Native AOT probe.
- **`Entity<TId>` / `Aggregate<TId, …>`**: `TId` is annotated (conversions, `Value`), which also covers generic ids (`Id<Order>`) and ids from
  other assemblies that no manifest lists.

Changes that go beyond annotations:

- **Entity access without generic code made at runtime.** `DependencyInjectionEntityAccess` used `MakeGenericMethod(Load<TEntity, TId>)`.
  Now entities can be declared: `AddCqrs(o => o.Entity<Order, OrderId>())` registers a typed accessor (`EntityAccessor<TEntity, TId>`,
  compiled ahead of time). Undeclared entities still work with the JIT (accessor made with `MakeGenericType`, guarded by
  `RuntimeFeature.IsDynamicCodeSupported`); without dynamic code the startup check (CQRS006) names the line to add. Loaders/stores stay
  plain DI registrations. (`EfCoreEntityAccess` creates its DI fallback without options — EF `DbSet` entities don't need it; other entities in
  an EF app under AOT would need it to pass `CqrsOptions` — open point for the EF AOT spike.)
- **Id conversion** (`DefaultIdConverter`): expression trees replaced by `MethodInvoker`/`ConstructorInvoker` (no `Compile()`, which is
  interpreted under AOT; exceptions of the id type surface unwrapped), and string → `Guid`/integers/`decimal` are built in (invariant culture) —
  BCL method metadata is not kept under AOT and saga ids/associations need exactly these.
- **Saga state JSON** goes through the messenger's chain: the DI `ISagaSerializer` is
  `new SystemTextJsonSagaSerializer(o.Serialization.JsonTypeInfoResolver)` with the saga rules added as a modifier (`WithAddedModifier`) and its own
  General (PascalCase) options — stored state is byte-identical to the reflection format (tested). Saga types go into the app's
  `JsonSerializerContext`; the CQRS `IJsonTypeRequirementSource` (`SagaStateJsonRequirements`) reports every saga with handlers whose store
  (or migrate-from store) is the JSON kind, so MSG015 names a missing one at startup. Get-only collections are recognized by their generic
  definition first (under AOT a `HashSet<T>` may not list `ICollection<T>`), private setters/constructors through reflection invoke.
- **Saga stack header** (`saga-stack`, JSON array of strings): own source-generated `SagaStackJson` context.
- **Saga `NotFound`** is called through the generated call (`GeneratedMessengerManifests.TryGetCall`), reflection `Invoke` as the fallback
  (its `TargetInvocationException` is unwrapped, so both behave alike).
- Upcaster scanning uses `GeneratedMessengerManifests.GetLoadableTypes`.

`IsAotCompatible` is on in both Cqrs projects, so the analyzers keep it that way. Measured: the Cqrs assemblies had 42 trim/AOT analyzer warnings (`-p:IsAotCompatible=true`); now 0 in CQRS code. A Native AOT probe (aggregate with a
typed struct id, `[Entity]` query, use case + `On`, JSON-store saga with private constructor/setters, get-only set, association, saga stack,
static `NotFound`) publishes with no warning from CQRS code and the native binary passes all checks.

## 10. Packages and extensibility

### Layers
- **Core `Hobbyo.Messenger`** only delivers messages to handlers: envelope, message identity and version, routing, transports (delivery strategies), outbox, scheduler, retry/DLQ, middleware pipeline, generated values, and generic "message → method" handlers. It knows nothing about commands, aggregates or use cases.
- **`Hobbyo.Messenger.Cqrs`** adds message roles (command/query/event) and their validation, aggregate handlers, `[Entity]` loading, storing new aggregates, domain events with three delivery tiers, use cases, sagas, and typed facades (`ICommandBus`, `IQueryBus`, `IEventBus`).
- **`Hobbyo.Messenger.EntityFrameworkCore`** adds the transaction middleware, entity access via `DbContext`, and ChangeTracker-based domain event collection.
- Layers on top use **only public extension points of the core** — which also proves the core is open enough.

```
src/Hobbyo.Messenger.Abstractions        // IMessageBus, IMessageContext, Envelope, attributes, IMessageMiddleware — for application code
src/Hobbyo.Messenger                     // core runtime
src/Hobbyo.Messenger.Cqrs.Abstractions   // ICommand/IQuery/IEvent, [Entity], [AggregateId], IEntityLoader/IEntityStore, IHasDomainEvents, UseCase, Saga, [InTransaction]
src/Hobbyo.Messenger.Cqrs                // CQRS runtime
src/Hobbyo.Messenger.EntityFrameworkCore // transactions, entity access, ChangeTracker collector (📋 durable outbox/inbox)
src/Hobbyo.Messenger.Testing             // MessageTracker (waiting for the async cascade), IdentitySnapshot
-- planned --
Hobbyo.Messenger.Postgres                // SKIP LOCKED relay, durable local transport
Hobbyo.Messenger.Nats                    // JetStream transport
Hobbyo.Messenger.FluentValidation
```

### Principle: every component is an interface
Everything is registered with `TryAdd`. Register your own implementation before `AddMessenger()`, or use `builder.Replace<TService, TImpl>()`. Extension points with multiple implementations are added via `builder.Add<TService, TImpl>()`.

| Extension point | Default implementation | Purpose |
|---|---|---|
| `IHandlerSource` (many) | `ConventionHandlerSource`, `AggregateHandlerSource`, `UseCaseHandlerSource`, `SagaHandlerSource` | handler discovery |
| `IHandlerModelConvention` (many) | `CqrsRoleConvention`, `InTransactionConvention` | model tweaks (`Kind`, `IsInlineOnly`, `Properties`) |
| `IHandlerModelValidator` (many) | `CqrsModelValidator`, `GeneratedValuesValidator` | startup rules |
| `IHandlerInvokerFactory` | `ReflectionHandlerInvokerFactory` | later a source generator |
| `IParameterBinder` (many) | message, context, `[Entity]`, DI | parameter binding |
| `IHandlerTargetBinder` (many) | `ActivatorTargetBinder`, `AggregateTargetBinder`, `UseCaseTargetBinder`, `UseCaseListenerTargetBinder`, `SagaTargetBinder` | handler instance |
| `IReturnValueHandler` (many) | result, tuple, `OutgoingMessages`, collections, command cascade (Send), cascade (Publish), new aggregate/saga | return values |
| `IMiddlewarePipelineFactory` | `MiddlewarePipelineFactory` | pipeline composition |
| `IHandlerRegistry`, `IHandlerExecutor` | `HandlerRegistry`, runtime executor | lookup, nested execution of a specific (inline-only) handler |
| `IMessageTypeRegistry`, `IMessageTypeClassifier` | `[MessageIdentity]` attribute, then the `o.Identities` convention | message identity and version, renamed identities |
| `MessengerIdentities`, `SagaIdentities` (Cqrs) | attribute → convention → CLR name | handler and saga identities, renames (§6c) |
| `IIdentityCatalog` (many) | messages + handlers (core), sagas (Cqrs) | identity snapshots (`IdentitySnapshot` in Testing) |
| `IEnvelopeFactory` | correlation/causation | (🚧 + `IEnvelopeEnricher`) |
| `IOutbox` (scoped) | `InMemoryOutbox` | 📋 EF: durable in the transaction |
| `IMessageRouter` | local handlers + explicit rules | |
| `IEnvelopeDispatcher`, `IEnvelopeReceiver` | | sending and receiving |
| `ITransport` (many) | `LocalTransport` (`local://`) | 📋 NATS, durable DB queue |
| `IMessageScheduler` | `InMemoryMessageScheduler` | 📋 Postgres |
| `IErrorPolicy`, `IDeadLetterQueue` | rules from `ErrorHandlingOptions`, in-memory | |
| `IMessengerObserver` (many) | `MessageTracker` (Testing) | tracing, metrics |
| `IEntityIdResolver`, `IIdConverter`, `IEntityAccess` | conventions, `From/Create/op_Implicit/ctor`, DI (EF: `EfCoreEntityAccess`) | entity loading |
| `ISagaCorrelationResolver` | `ConventionSagaCorrelationResolver` | saga correlation |
| `ISagaAssociationStore` (scoped) | `InMemorySagaAssociationStore` (EF: `EfCoreSagaAssociationStore` when the model maps `SagaAssociationRow`) | saga associations |
| `IContextPropagator` (many) | … + `SagaStackPropagator` (Cqrs) | saga stack header |
| `IDomainEventCollector`, `IDomainEventDispatcher` (scoped) | tracked entities (EF: ChangeTracker) → `DomainEventDispatcher` (3 tiers) | domain events |

---

## 11. Phases

| Phase | Content | Status |
|---|---|---|
| **F0 Core** | Abstractions, discovery + diagnostics (reflection), `InvokeAsync`, middleware pipeline, DI, `[Entity]`/aggregate handlers, in-memory transport + keyed scheduler, error policies, Testing | ✅ |
| **F1 UseCase + EF** | UseCase, 3-tier domain events, `[InTransaction]`, EF transaction middleware + entity access + ChangeTracker collector, `[Generated]` values, metadata propagation, aggregate base class (`Record`/`Apply`), durable outbox + durable local queues + keyed scheduler + inbox + DB dead letters (SQLite + Postgres, Testcontainers), saga concurrency retry, message upcasting (typed + JSON, validated chains), pluggable serialization formats | ✅ |
| **F2 Sagas** | ✅ discovery, aggregate-style recording, correlation (id, Axon-style associations, causal saga stack), `ISagaStore` (JSON default, custom JSON table, entity), optimistic concurrency, lazy + bulk migration, `NotFound`, keyed timeouts, saga state versions + upcasting. 📋 automatic timeout cancellation | mostly |
| **F3 NATS** | JetStream transport, provisioning, ack/nak/DLQ, headers, tracing, ordering by key (partitioned subjects) — integration tests with NATS in Testcontainers | ✅ |
| **F4 hobbyo migration** | adapter for hobbyo's `IMessageBus`/`IJobScheduler`, converting `*Policy`/`*Listener`/`*UseCase`, Wolverine.HTTP replacement | 📋 |

Runnable examples: `examples/Hobbyo.Messenger.Examples.Basic` (core only), `…UseCases` (everything in one transaction), `…Sagas` (async CQRS with compensations, a fan-out/fan-in order saga in the default JSON store, and a lazy + bulk JSON → entity storage migration across two "deployments"). They use SQLite in-memory because the EF InMemory provider ignores transactions. `…Nats` runs the same shop as **two services** (Ordering; Fulfillment = Inventory + Payments) over NATS JetStream with a database per service and the durable outbox/inbox, via docker compose: cross-service saga with compensation, a v1 producer upcast to v2, ordering by key, and a scripted service/NATS outage.

---

## 12. Decided

- **Location**: a standalone repository in `~/Buhvico/Programovani/dotnet/Hobbyo.Messenger`; hobbyo will reference the packages.
- **Name**: `Hobbyo.Messenger` (core) + `Hobbyo.Messenger.Cqrs` (layer).
- **Codegen**: a source generator (on by default) emits the type list and typed handler calls; reflection + compiled expression trees remain the fallback, with **strict boot-time validation** (the diagnostics in 3.1) in both modes — see §9b.
- **Base class vs. convention**: use cases and sagas use base classes (`UseCase<TIn>`, `UseCase<TIn, TOut>`, `Saga`); plain handlers have no base class.
- **Authorization on nested invocations**: an application concern — middleware checks `context.IsRoot` (the examples authorize at the entry point only).
- **Query use cases**: queries can run without a transaction — `TransactionsFor(h => !h.IsQuery())`.
- **HTTP**: decided in F4.

## 13. Open questions

1. Durable outbox shape — EF entities in the application's `DbContext` (one `SaveChanges`) vs. a separate messenger `DbContext` sharing the connection/transaction.
2. ~~Saga concurrency~~ — decided: optimistic (version column) + retry; per-saga partitioned processing stays an option for NATS.
3. HTTP endpoints (F4) — generated endpoints vs. thin minimal-API wrappers around `InvokeAsync`.
