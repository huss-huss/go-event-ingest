#!/usr/bin/env bash
# Builds images, creates a kind cluster, installs infra + the Helm chart and
# runs an end-to-end check: events in through ingest-api, out through query-api.
# Usage: scripts/kind-e2e.sh [--keep]   (--keep leaves the cluster running)
set -euo pipefail
cd "$(dirname "$0")/.."
NS=ingest
CLUSTER=ingest
KEEP=${1:-}
log() { printf '\n==> %s\n' "$*"; }

scripts/dev-env.sh >/dev/null
# Read .env literally: `source` would let the shell strip the JSON quotes.
envval() { grep "^$1=" .env | head -1 | cut -d= -f2-; }
TENANTS_JSON=$(envval TENANTS_JSON)
CLICKHOUSE_PASSWORD=$(envval CLICKHOUSE_PASSWORD)
CLICKHOUSE_READER_PASSWORD=$(envval CLICKHOUSE_READER_PASSWORD)
# shellcheck disable=SC1091
source .dev-keys

if ! kind get clusters | grep -qx "$CLUSTER"; then
  log "creating kind cluster"
  kind create cluster --config deploy/kind/kind-config.yaml --wait 120s
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null

log "building and loading images"
for c in ingest-api sink query-api topics; do
  docker build -q --build-arg CMD=$c -t go-event-ingest/$c:dev . >/dev/null
  kind load docker-image --name "$CLUSTER" go-event-ingest/$c:dev >/dev/null
done

log "preloading infra images from the local Docker cache (saves a slow pull per node)"
for img in redpandadata/redpanda:v26.3.2 clickhouse/clickhouse-server:26.8.69.10-alpine; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img" >/dev/null
  kind load docker-image --name "$CLUSTER" "$img" >/dev/null
done

log "namespace + secret (from gitignored .env)"
kubectl create namespace $NS --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n $NS create secret generic go-event-ingest \
  --from-literal=TENANTS_JSON="$TENANTS_JSON" \
  --from-literal=CLICKHOUSE_PASSWORD="$CLICKHOUSE_PASSWORD" \
  --from-literal=CLICKHOUSE_READER_PASSWORD="$CLICKHOUSE_READER_PASSWORD" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

log "infra (redpanda, clickhouse)"
kubectl -n $NS apply -f deploy/kind/infra.yaml >/dev/null
kubectl -n $NS rollout status statefulset/redpanda --timeout=180s
kubectl -n $NS rollout status statefulset/clickhouse --timeout=180s

log "helm install"
helm upgrade --install gei deploy/helm/go-event-ingest -n $NS -f deploy/kind/values-kind.yaml --wait --timeout 5m
kubectl -n $NS get pods -o wide

log "e2e: send events"
kubectl -n $NS port-forward svc/ingest-api 18080:8080 >/dev/null 2>&1 & PF1=$!
kubectl -n $NS port-forward svc/query-api 18082:8082 >/dev/null 2>&1 & PF2=$!
trap 'kill $PF1 $PF2 2>/dev/null || true; [[ "$KEEP" == "--keep" ]] || kind delete cluster --name "$CLUSTER"' EXIT
for _ in $(seq 1 30); do # wait for both port-forwards
  curl -sf localhost:18080/healthz >/dev/null && curl -sf localhost:18082/healthz >/dev/null && break
  sleep 1
done
count() { # events of this tenant in the last hour, per query-api
  curl -s -H "X-API-Key: $ACME_KEY" localhost:18082/v1/stats/top-types |
    python3 -c 'import sys,json; print(sum(t["events"] for t in json.load(sys.stdin)["types"]))' 2>/dev/null || echo -1
}
before=$(count)
[[ "$before" -ge 0 ]] || { echo "FAIL: query-api not answering"; exit 1; }
TS=$(date -u +%FT%TZ)
RUN=$(date +%s)
body="{\"events\":[{\"event_id\":\"e2e_${RUN}_1\",\"type\":\"page.view\",\"ts\":\"$TS\",\"user_id\":\"u1\"},{\"event_id\":\"e2e_${RUN}_2\",\"type\":\"click\",\"ts\":\"$TS\",\"user_id\":\"u2\"}]}"
code=$(curl -s -o /dev/stderr -w '%{http_code}' -XPOST localhost:18080/v1/events \
  -H "X-API-Key: $ACME_KEY" -H 'Content-Type: application/json' -d "$body" || true)
[[ "$code" == 202 ]] || { echo "FAIL: ingest returned '$code'"; exit 1; }

log "e2e: wait for the 2 new events to be queryable (before: $before)"
for _ in $(seq 1 30); do
  n=$(count)
  [[ "$n" -ge $((before + 2)) ]] && { echo "PASS: $((n - before)) new events queryable through query-api"; exit 0; }
  sleep 2
done
echo "FAIL: new events not queryable after 60s"
kubectl -n $NS logs deploy/sink --tail=30
exit 1
