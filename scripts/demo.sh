#!/usr/bin/env bash
# Scripted live demo (about 5 minutes). Press Enter to advance each step.
# Assumes `make up` has run. See docs/DEMO.md for what to say at each step.
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source .dev-keys
dc() { docker compose --env-file .env -f deploy/compose/compose.yaml "$@"; }
step() { printf '\n\033[1;36m== %s\033[0m\n' "$*"; read -r -p "(enter) " _; }
send() { # key body
  curl -s -w '  -> HTTP %{http_code}\n' -XPOST localhost:8080/v1/events -H "X-API-Key: $1" \
    -H 'Content-Type: application/json' -d "$2"
}
TS=$(date -u +%FT%TZ)
RUN=$(date +%s)

step "1. Send a batch: one valid event, one invalid (partial acceptance)"
send "$ACME_KEY" "{\"events\":[{\"event_id\":\"demo_${RUN}_1\",\"type\":\"page.view\",\"ts\":\"$TS\",\"user_id\":\"u1\"},{\"event_id\":\"bad\",\"type\":\"Page View\",\"ts\":\"$TS\"}]}"

step "2. Wrong API key"
send "nope" '{"events":[]}'

step "3. Analytics: the event is queryable about a second later"
sleep 2
curl -s -H "X-API-Key: $ACME_KEY" localhost:8082/v1/stats/top-types | python3 -m json.tool

step "4. Steady load: 300 req/s x 100 events = 30k events/s for 3 minutes (in the background). Open Grafana: http://localhost:3000"
k6 run -q -e API_KEY="$ACME_KEY" -e RATE=300 -e BATCH=100 -e DURATION=180s -e RUN_ID="demo_${RUN}" loadtest/ingest.js \
  > /tmp/gei-demo-k6.log 2>&1 &
K6=$!
trap 'kill $K6 2>/dev/null || true' EXIT

step "5. Failure: stop ClickHouse. Watch: ingest p99 stays flat, consumer lag climbs"
dc stop clickhouse

step "6. Bring ClickHouse back. Watch: lag drains, nothing is lost"
dc start clickhouse

step "7. Noisy neighbour: globex floods past its 2k/s limit -> 429 + Retry-After, acme is unaffected"
BODY=$(python3 -c "print('{\"events\":[' + ','.join('{\"event_id\":\"g_${RUN}_%05d\",\"type\":\"click\",\"ts\":\"$TS\"}' % i for i in range(500)) + ']}')")
for _ in $(seq 1 30); do # 15k events in ~1 s >> burst 4000 + 2000/s refill
  curl -s -o /dev/null -w '%{http_code} ' -XPOST localhost:8080/v1/events -H "X-API-Key: $GLOBEX_KEY" \
    -H 'Content-Type: application/json' -d "$BODY"
done; echo
curl -s -o /dev/null -D - -XPOST localhost:8080/v1/events -H "X-API-Key: $GLOBEX_KEY" -H 'Content-Type: application/json' \
  -d "$BODY" | grep -iE '^HTTP|^retry-after'

step "8. Broker outage: stop Redpanda -> fast 503 + Retry-After (no hanging requests)"
dc stop redpanda
send "$ACME_KEY" "{\"events\":[{\"event_id\":\"demo_${RUN}_9\",\"type\":\"click\",\"ts\":\"$TS\"}]}"
dc start redpanda

step "9. Alerts that fired or resolved (PagerDuty stand-in); Prometheus alerts at http://localhost:9090/alerts"
make -s pages | head -40 || true

step "Done. Lag drains on its own; 'make drills' proves zero loss by ID."
