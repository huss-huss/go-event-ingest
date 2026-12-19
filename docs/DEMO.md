# 5-minute live demo

**Setup, before the call:** `make up` (about 1 minute), then open Grafana at http://localhost:3000 on the
"Ingest overview" dashboard, and a terminal. Run `make demo`: each step waits for Enter.

| # | Do | Say (one or two sentences) |
|---|---|---|
| 0 | Show the architecture diagram in the README | "Clients send batches to a stateless Go API. It acknowledges only after Redpanda has durably stored the events. A consumer writes them to ClickHouse, and a materialized view keeps per-minute rollups." |
| 1 | Valid plus invalid event | "Partial acceptance: one bad event is rejected with its index and reason, and the rest go through. Losing 499 good events because of one bad one would be the worst outcome for an SDK." |
| 2 | Bad key, 401 | "Keys are stored only as SHA-256 hashes. A key maps to a tenant, and the tenant drives limits and data isolation." |
| 3 | Query API | "Analytics run in a separate service with a read-only ClickHouse user and its own limits, so dashboards can never slow ingestion." |
| 4 | Start the load, switch to Grafana | "30k events/s. p99 is around 12 ms, and that includes `acks=all`. On this laptop it does 100k/s at a p99 of 17 ms." |
| 5 | Stop ClickHouse | "The database is down, but ingest p99 doesn't move. That's what the stream buys us. Lag climbs, and the sink retries within a budget, then rewinds instead of dropping anything." |
| 6 | Start ClickHouse | "The lag drains on its own. Offsets were never committed for unwritten data, and replayed duplicates collapse on event_id." |
| 7 | Noisy tenant, 429 | "Per-tenant token bucket, counted in events. 429 means it's the tenant's fault, it carries an exact Retry-After, and the other tenant's latency doesn't change." |
| 8 | Stop Redpanda, 503 | "Broker down: the client gets a 503 with Retry-After within the 5 s publish timeout. It doesn't hang, and memory stays bounded. Readiness deliberately stays green so every pod keeps answering with a retryable 503." |
| 9 | `make pages`, Prometheus alerts | "SLO burn-rate alerts route to a PagerDuty stand-in: pages versus tickets, with a runbook link on every alert." Burn-rate alerts need minutes of sustained errors, so in a 5-minute demo show http://localhost:9090/alerts (pending or firing) and the promtool tests (`make test-alerts`). |
| 10 | (if time) `make drills` results | "The drills check zero loss by ID: every 202 is matched against ClickHouse, through broker, ClickHouse and consumer outages." |

**If something goes wrong live:** `make down && make up` takes about 1 minute. A recorded run's numbers
are in [loadtest/results](../loadtest/results/README.md).

**Kubernetes version (optional, 5 more minutes):** `make kind-up`, then `kubectl -n ingest get pods,hpa,pdb,networkpolicy`.
Show the restricted securityContext with `kubectl -n ingest get deploy ingest-api -o yaml | grep -A8 securityContext`.

**Recording a GIF for the README:** with a screen recorder (for example macOS Cmd+Shift+5), capture
steps 4-6 in Grafana at 1280×720 and convert with `ffmpeg -i demo.mov -vf "fps=8,scale=960:-1" docs/demo.gif`.
The README GIF ([demo.gif](demo.gif)) is a terminal recording of `make demo`, made with asciinema and agg.
