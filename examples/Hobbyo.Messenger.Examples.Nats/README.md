# Shop over NATS — two services

The shop from the `Sagas` example, split into two services that talk only through NATS JetStream.

```
Ordering.Service      orders + OrderSaga                  DB "ordering"     HTTP :5101
Fulfillment.Service   Inventory (Product) + Payments      DB "fulfillment"  HTTP :5102
Shop.Contracts        messages crossing services ([MessageIdentity]), the v1 → v2 upcaster
Shop.Platform         shared wiring: messenger + CQRS + EF Core durable messaging + NATS + Postgres
Shop.Driver           console client that runs the scenarios over HTTP
```

```
PlaceOrder (HTTP) ─▶ Order ─▶ OrderSaga ──ReserveStock──▶ NATS ──▶ Product ──StockReserved──▶ NATS ──▶ OrderSaga
                                         ──ChargePayment─▶ NATS ──▶ Wallet  ──PaymentCompleted/Failed─▶ NATS ──▶ OrderSaga
                                         ──ReleaseStock──▶ NATS ──▶ Product   (compensation)
ChangeDeliveryAddress ─▶ Order ──DeliveryAddressChanged [OrderedBy(OrderId)]──▶ NATS ──▶ Shipment
```

Each service has its **own database** with the **durable outbox and inbox** (`bus` schema): an outgoing message is written in the same
transaction as the domain change, published after the commit, and deduplicated per handler on the receiving side.
Streams are **per module** — `ORDERING` (`hobbyo.order.>`), `INVENTORY` (`hobbyo.inventory.>`), `PAYMENTS` (`hobbyo.payment.>`) —
and every handler gets its own durable consumer. Everything that is not an `IIntegrationMessage` stays local (durable local queues).

Identities: the cross-service contracts in `Shop.Contracts` keep an explicit `[MessageIdentity]` — a published contract should not change
because a namespace did. Handlers and sagas get stable identities by convention (`o.Identities.Namespace("Shop.Ordering", "ordering")` in
`Shop.Platform`): `OrderSaga` → `ordering.order-saga` (its `bus.saga_state` rows), `ChargePaymentHandler` → `fulfillment.charge-payment`, so the
durable consumer is `fulfillment-fulfillment_charge-payment_payment_charge-payment-…` and survives moving the class. A rename goes through
`o.Identities.Renamed(old, new)` — the new consumer then takes over the old one's position instead of replaying the stream.

## Run it in docker compose

```bash
docker compose up -d --build ordering fulfillment   # Postgres, NATS (JetStream) and both services
docker compose --profile demo run --rm driver        # the scenarios below
./scripts/restart-demo.sh                            # failures: a service down, NATS down
docker compose logs -f ordering fulfillment          # one line per handled message, with its CorrelationId
docker compose down -v                               # remove containers and data
```

## Or run the services locally against the compose infrastructure

```bash
docker compose up -d postgres nats
dotnet run --project Ordering.Service        # terminal 1
dotnet run --project Fulfillment.Service     # terminal 2
dotnet run --project Shop.Driver             # terminal 3
```

Ports on the host: Postgres `15432`, NATS `14222` (monitoring `18222`), Ordering `5101`, Fulfillment `5102`.

## Scenarios

| # | What | Shows |
|---|---|---|
| 1 | Alice orders 2× Catan → Confirmed | a saga spanning two services; the HTTP call returns after Ordering's commit, the rest is asynchronous |
| 2 | Bob cannot pay → Cancelled, stock back | **compensation** across services (`ReleaseStock`) — there is no shared transaction to roll back |
| 3 | Carol pays via `legacy-pay` → Confirmed | **upcasting**: that adapter still publishes `PaymentCompleted` **v1**; Ordering only knows v2 and the JSON upcaster in `Shop.Contracts` fills in `PaymentReference` |
| 4 | 10 address changes of one order | **ordering by key**: `[OrderedBy(OrderId)]` → one NATS partition per key; the shipping handler is slow and parallel, yet receives revisions 1…10 in order |
| restart 1 | Fulfillment stopped, order placed | the commands wait in JetStream (durable consumer); processed after `docker compose start fulfillment` |
| restart 2 | NATS stopped, order placed | the command waits in Ordering's **outbox** (1 pending row); published when NATS is back |

Abbreviated driver output:

```
━━ 1. Happy path across services: Ordering → (NATS) → Fulfillment → (NATS) → Ordering
   order: Confirmed, payment pay_373305acdf44 | Catan available 100 → 98
━━ 2. Payment declined → compensation in the other service
   order 73f96a: Cancelled (payment declined: balance is only 100)
━━ 3. Upcasting: a producer still publishes PaymentCompleted v1, Ordering only knows v2
   order dd0a6c: Confirmed, payment reference filled in by the v1 → v2 JSON upcaster: legacy-01a16761-…
━━ 4. Ordering by key: 10 address changes of one order, processed in order on the other side
   Fulfillment received revisions [1, 2, 3, 4, 5, 6, 7, 8, 9, 10] → final address 'Main Street 10'
All scenarios passed.
```

The flow of one order across both services (same CorrelationId):

```
ordering    [corr 9e3b38] ordering.place-order@v1  → Order.Handle
ordering    [corr 9e3b38] ordering.order-placed@v1  → OrderSaga.Start
fulfillment [corr 9e3b38] inventory.reserve-stock@v1  → Product.Handle
ordering    [corr 9e3b38] inventory.stock-reserved@v1  → OrderSaga.Handle
fulfillment [corr 9e3b38] payment.charge-payment@v1  → ChargePaymentHandler.Handle
ordering    [corr 9e3b38] payment.payment-completed@v2  → OrderSaga.Handle
ordering    [corr 9e3b38] ordering.confirm-order@v1  → Order.Handle
```

## Notes

- Tables are created with `EnsureCreated` on start (demo shortcut); a real service would use EF migrations.
- Both services declare all three streams (create-or-update is idempotent), so they can start in any order.
- The `legacy-pay` provider stands in for a producer that was not upgraded yet — in real life that would be an older deployment of another service.
- Some distro-packaged .NET SDKs lack the ASP.NET Core prune data; `Directory.Build.props` here sets `AllowMissingPrunePackageData`.
