#!/usr/bin/env bash
# Failure drills on the compose stack. Each drill runs steady k6 traffic,
# injects a failure mid-run, recovers it, then checks the core guarantee:
# every event the API accepted (202) is in ClickHouse exactly once.
# Usage: scripts/drills.sh [broker|clickhouse|sink|noisy-tenant|all]
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source .dev-keys
CHPW=$(grep '^CLICKHOUSE_PASSWORD=' .env | cut -d= -f2-)
dc() { docker compose --env-file .env -f deploy/compose/compose.yaml "$@"; }
OUT=${OUT:-loadtest/results}
mkdir -p "$OUT"
RATE=${RATE:-300}
BATCH=${BATCH:-100}
DUR=${DUR:-90}
TAG=$(date +%s) # unique per invocation: event_ids never collide with earlier runs
PIDS=()

k6bg() { # name key rate: k6 in the background, summary in $OUT/<name>.json
  k6 run -q -e ACK_LOG=1 -e API_KEY="$2" -e RATE="$3" -e BATCH="$BATCH" -e DURATION="${DUR}s" -e RUN_ID="$1_$TAG" \
    --summary-export "$OUT/$1.json" loadtest/ingest.js > "$OUT/$1.log" 2>&1 &
  PIDS+=($!)
}

waitk6() { # wait for all k6 runs; 0 = ok, 99 = threshold failed (still a valid run)
  local rc
  for p in "${PIDS[@]}"; do
    rc=0; wait "$p" || rc=$?
    if [[ $rc != 0 && $rc != 99 ]]; then echo "k6 failed (exit $rc)"; return 1; fi
  done
  PIDS=()
}

metric() { # name metric field
  python3 - "$OUT/$1.json" "$2" "$3" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))["metrics"].get(sys.argv[2], {})
print(m.get(sys.argv[3], m.get("count", 0)))
PY
}

stored_by_request() { # per acked request prefix: events stored
  docker exec go-event-ingest-clickhouse-1 clickhouse-client -u ingest --password "$CHPW" -d events \
    -q "SELECT substring(event_id, 1, length(event_id) - position(reverse(event_id), '_')) AS req, count()
        FROM events FINAL WHERE startsWith(event_id, '$1_') GROUP BY req FORMAT TSV"
}

# loss_check name -> "accepted stored missing extra": missing = events from a
# 202 response that are not in ClickHouse (must be 0); extra = stored events
# whose request got 503/timeout (a real client retries them; dedup absorbs it).
loss_check() {
  stored_by_request "$1_$TAG" > "$OUT/$1.stored.tsv"
  python3 - "$OUT/$1.log" "$OUT/$1.stored.tsv" <<'PY'
import sys
acked = {}
for line in open(sys.argv[1]):
    i = line.find("ACK ")
    if i >= 0:
        parts = line[i:].split()
        acked[parts[1]] = int(parts[2].rstrip('"'))
stored = {}
for line in open(sys.argv[2]):
    if line.strip():
        req, n = line.split("\t")
        stored[req] = int(n)
missing = sum(max(0, n - stored.get(req, 0)) for req, n in acked.items())
extra = sum(n for req, n in stored.items() if req not in acked)
print(sum(acked.values()), sum(stored.values()), missing, extra)
PY
}

wait_caught_up() {
  for _ in $(seq 1 150); do
    lag=$(dc exec -T redpanda rpk group describe sink-clickhouse 2>/dev/null | awk '/TOTAL-LAG/{print $2}')
    [[ "${lag:-1}" == 0 ]] && return 0
    sleep 2
  done
  echo "sink did not catch up"
  return 1
}

report() { # name description
  local acc st missing extra p99 bp verdict=PASS
  read -r acc st missing extra < <(loss_check "$1")
  p99=$(metric "$1" http_req_duration 'p(99)')
  bp=$(metric "$1" backpressure_responses count)
  [[ "$missing" == 0 && "$acc" -gt 0 ]] || verdict=FAIL # 0 accepted = the drill proved nothing
  printf '| %s | %s | %s | %s | %s | %s | %.1f ms | %s | %s |\n' \
    "$1" "$2" "$acc" "$st" "$missing" "$extra" "$p99" "$bp" "$verdict" | tee -a "$OUT/drills.md"
  [[ "$verdict" == PASS ]]
}

drill_broker() {
  echo "== broker: stop Redpanda for 20s during traffic"
  k6bg drill_broker "$ACME_KEY" "$RATE"
  sleep 25; dc stop redpanda >/dev/null; sleep 20; dc start redpanda >/dev/null
  waitk6; wait_caught_up
  report drill_broker "Redpanda stopped 20s"
}

drill_clickhouse() {
  echo "== clickhouse: stop ClickHouse for 45s during traffic"
  k6bg drill_clickhouse "$ACME_KEY" "$RATE"
  sleep 20; dc stop clickhouse >/dev/null; sleep 45; dc start clickhouse >/dev/null
  waitk6; wait_caught_up
  report drill_clickhouse "ClickHouse stopped 45s"
}

drill_sink() {
  echo "== sink: freeze the sink for 45s (slow consumer)"
  k6bg drill_sink "$ACME_KEY" "$RATE"
  sleep 20; dc pause sink >/dev/null; sleep 45; dc unpause sink >/dev/null
  waitk6; wait_caught_up
  report drill_sink "sink frozen 45s"
}

drill_noisy() {
  echo "== noisy tenant: globex (2k ev/s limit) floods at 10k ev/s next to acme"
  k6bg drill_noisy_acme "$ACME_KEY" "$RATE"
  k6bg drill_noisy_globex "$GLOBEX_KEY" 100
  waitk6; wait_caught_up
  report drill_noisy_acme "acme next to a noisy neighbour"
  report drill_noisy_globex "globex flooding (429s expected)"
}

if [[ ! -s "$OUT/drills.md" ]]; then
  echo "| drill | failure | accepted (202) | in ClickHouse | missing | extra (from 503/timeouts) | p99 | 429/503 | zero loss |" > "$OUT/drills.md"
  echo "|---|---|---|---|---|---|---|---|---|" >> "$OUT/drills.md"
fi
case "${1:-all}" in
  broker) drill_broker ;;
  clickhouse) drill_clickhouse ;;
  sink) drill_sink ;;
  noisy-tenant) drill_noisy ;;
  all) drill_broker; drill_clickhouse; drill_sink; drill_noisy ;;
  *) echo "unknown drill $1"; exit 2 ;;
esac
