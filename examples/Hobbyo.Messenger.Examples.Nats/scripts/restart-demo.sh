#!/usr/bin/env bash
# Failure demo against the compose stack (start it first: docker compose up -d --build ordering fulfillment).
#  1) Fulfillment is down: orders are still accepted, the commands wait in JetStream (durable consumers) and are processed after restart.
#  2) NATS is down: the commands wait in Ordering's outbox (same DB transaction as the order) and are published once NATS is back.
set -euo pipefail
cd "$(dirname "$0")/.."
driver() { docker compose --profile demo run --rm --no-deps -T driver "$@"; }

echo "━━ 1. Fulfillment stopped"
docker compose stop fulfillment
id=$(driver place alice | tail -n1)
echo "   placed $id; ReserveStock is waiting in the INVENTORY stream"
sleep 3
driver status "$id"
docker compose start fulfillment
driver wait "$id"

echo
echo "━━ 2. NATS stopped"
docker compose stop nats
id=$(driver place alice | tail -n1)
echo "   placed $id; Ordering could not publish ReserveStock"
sleep 3
driver outbox
driver status "$id"
docker compose start nats
driver wait "$id"
driver outbox
