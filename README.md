# go-event-ingest

A high-throughput event ingestion platform in Go. It takes product and clickstream events from many
client apps, publishes them to a stream, and turns them into real-time analytics, with the reliability
engineering a production system needs: backpressure, idempotency, SLOs, burn-rate alerts, runbooks and
failure drills.

**On one laptop:** 100,000 events/s with a p99 of 17.5 ms and zero errors. Every failure drill (broker
down, ClickHouse down, frozen consumer, noisy tenant) loses **zero** acknowledged events, verified by ID.
[Results →](loadtest/results/README.md)

> All events are synthetic. Everything below ran locally (docker compose, kind) except the AWS
> Terraform, which is validated and tested but **not applied**. See [what ran where](#what-ran-where).

![make demo: partial acceptance, 401, analytics, ClickHouse outage, noisy-tenant 429, broker-down 503](docs/demo.gif)

*Real recording of `make demo` (terminal only, sped up 1.5x). The live version also shows Grafana; see [docs/DEMO.md](docs/DEMO.md).*

## Architecture

```mermaid
flowchart LR
  C[Client apps / SDKs] -->|"POST /v1/events<br/>batch ≤500, gzip, API key"| I

  subgraph ingest-api [ingest-api - stateless, HPA]
    I[auth → validate → per-tenant<br/>token bucket → admission] --> P[franz-go producer<br/>acks=all, idempotent]
  end

  P -->|key = tenant/user| K[(Redpanda / MSK<br/>events.v1 · 12 partitions)]
  K --> S

  subgraph sink [sink - consumer group]
    S[batch 10k → insert → commit offsets] -->|poison / rejected rows| D[(events.dlq.v1)]
  end

  S --> CH[(ClickHouse<br/>ReplacingMergeTree)]
  CH -->|materialized view| R[(events_per_minute<br/>AggregatingMergeTree)]
  R --> Q[query-api<br/>read-only user, rate limited] --> U[Dashboards / customers]

  I & S & Q -.->|metrics / traces| O[Prometheus · Jaeger · Grafana]
  O -.-> A[Alertmanager] -.->|page / ticket| PG[pager<br/>PagerDuty stand-in]
```

**The request path, in one sentence:** authenticate the API key (SHA-256 lookup), decode and validate
each event on its own, take tokens from the tenant's bucket (counted in events, so 429 when over),
reserve space in a bounded in-flight queue (503 when full), produce with `acks=all`, and answer **202
only after the broker acks**.

## Quickstart

Needs Docker, Go 1.27, and optionally k6, kind, helm and terraform (`brew install k6 kind helm terraform`).

```bash
make up            # Redpanda, ClickHouse, the 3 services, Prometheus, Grafana, Jaeger, Alertmanager, pager
source .dev-keys   # local API keys generated into gitignored files on first run

curl -s -XPOST localhost:8080/v1/events -H "X-API-Key: $ACME_KEY" -H 'Content-Type: application/json' \
  -d "{\"events\":[{\"event_id\":\"evt_$(date +%s)01\",\"type\":\"page.view\",\"ts\":\"$(date -u +%FT%TZ)\",\"user_id\":\"u1\"}]}"
# {"accepted":1}

curl -s -H "X-API-Key: $ACME_KEY" localhost:8082/v1/stats/top-types      # analytics, a second later
open http://localhost:3000                                                # Grafana "Ingest overview"
```

| Command | What it does |
|---|---|
| `make test` / `make test-integration` | unit tests with `-race` / integration against real Redpanda and ClickHouse (testcontainers) |
| `make lint` | golangci-lint (gosec, errorlint, contextcheck, …) |
| `make load RATE=1000` | k6: 1,000 req/s × 100 events |
| `make drills` | failure drills with a zero-loss check by ID |
| `make test-alerts` | promtool unit tests for the SLO alerts, plus an Alertmanager config check |
| `make kind-up` | 3-node kind cluster, Helm install, end-to-end check |
| `make tf-check` | Terraform validate, tflint, checkov, `terraform test` (no AWS account) |
| `make demo` | the scripted 5-minute demo ([docs/DEMO.md](docs/DEMO.md)) |

## Results (local, synthetic)

| Load (100 events per request) | events/s | p50 | p99 | errors |
|---|---|---|---|---|
| 200 req/s | 20,000 | 6.9 ms | 11.9 ms | 0 |
| 600 req/s | 60,000 | 5.5 ms | 13.0 ms | 0 |
| 1,000 req/s | **100,000** | 5.7 ms | **17.5 ms** | 0 |
| 1,500 req/s | 101,600 | 4.9 ms | 83 ms | 32% 429 (the tenant limit is 100k/s; working as designed) |

| Drill (30k events/s) | ingest p99 | acknowledged events missing |
|---|---|---|
| Redpanda stopped 20 s | 5.1 s (bounded by the publish timeout; clients get 503 + Retry-After) | **0** |
| ClickHouse stopped 45 s | 12.8 ms (ingest is unaffected) | **0** |
| Sink frozen 45 s | 15.7 ms | **0** |
| Noisy tenant at 5x its limit | neighbour 14.3 ms; the noisy tenant is held to 2k/s | **0** |

Hardware: Apple M4 Pro, Docker Desktop (12 CPUs, 7.7 GiB), with one container per service on the same
laptop as k6. Full method and caveats: [loadtest/results](loadtest/results/README.md).

## Design decisions

Full ADRs are in [docs/adr](docs/adr/README.md). The short version:

- **202 = durable.** `acks=all` plus an idempotent producer. The client knows a 202 can't be lost.
- **At-least-once plus idempotent storage** instead of "exactly once". A client `event_id`,
  `ReplacingMergeTree`, and rollups that count `uniq(event_id)`, so duplicates never inflate numbers.
- **Backpressure, not buffering.** 429 means it's the tenant's fault, 503 means it's ours, and both carry
  Retry-After. Memory is bounded by an admission semaphore and a byte-capped producer buffer.
- **Partial acceptance.** One bad event in a 500-event batch is rejected on its own (`rejected[]` with
  index and reason). The other 499 go through.
- **The partition key is tenant/user**, not tenant: users keep their ordering, and a big tenant doesn't
  overload one partition.
- **Readiness doesn't follow shared dependencies after startup.** A broker outage gives fast,
  retryable 503s instead of pulling every pod out of the load balancer.
- **Analytics run in a separate service** with a read-only ClickHouse user, per-tenant query limits and
  per-query resource limits.
- **SLO burn-rate alerting**, generated from code and unit-tested, with page/ticket routing and a runbook
  per alert.

## Repository layout

```
cmd/         ingest-api, sink, query-api, topics (Helm hook), pager (PagerDuty stand-in)
internal/    api, event (decode/validate, fuzzed), auth, ratelimit, admission, producer, consumer,
             chsink (+ SQL migrations), query, record, kafkaauth (MSK IAM), telemetry, health, server
deploy/      compose, helm chart, kind, prometheus (rules as code + tests), alertmanager, grafana (dashboards as code)
terraform/   AWS: VPC, EKS, MSK, S3, IAM (validated, not applied)
loadtest/    k6 script + results
docs/        adr/, runbooks/, DEMO.md, INTERVIEW.md
```

## Quality

- Go 1.27: no global state, `context` everywhere, table-driven tests, a fuzz test on the decoder (1M+
  executions clean), benchmarks (about 2 µs per event to decode and validate), and `-race` in every test
  run.
- Integration tests run against real Redpanda and ClickHouse in containers. They cover produce/consume,
  a broker that stops, a full buffer, dedup, DLQ, committed offsets, and rollups with duplicates.
- Statement coverage is 78% (`internal/`, counted per package).
- CI (GitHub Actions) runs lint, vet, unit and integration tests, build, govulncheck, a Trivy image scan,
  helm lint + kubeconform, promtool, and Terraform fmt/validate/test/tflint/checkov.
- Images are distroless and non-root, 9-31 MB (the size is mostly the OpenTelemetry, ClickHouse and AWS SDKs). Pods run read-only with all capabilities dropped and a
  default-deny NetworkPolicy (enforcement checked on kind).

## What ran where

| Part | Status |
|---|---|
| All services, Redpanda, ClickHouse, observability, alerting | **Ran** in docker compose on a laptop |
| Load tests and failure drills | **Ran** on compose (numbers above) |
| Helm chart, HPA/PDB, NetworkPolicy enforcement, end-to-end | **Ran** on a 3-node kind cluster |
| MSK IAM auth path in the services | Unit-tested; **not run** against a real MSK |
| AWS Terraform | **Validated only**: validate, tflint, checkov, `terraform test` with a mocked provider. Never applied. |

## Limits and what I'd do in production

- **Schema:** JSON with a schema header. At scale, move to Protobuf or Avro with a schema registry. That
  is about 3-5x smaller and a typed contract.
- **The ClickHouse sink** is a single writer per partition with 10k-row batches. At 10x, use more
  partitions, more sink replicas, and ClickHouse `async_insert`, or a Kafka table engine as a second path.
- **Replicated ClickHouse** (Keeper and replicas, or ClickHouse Cloud), with backups to the S3 archive
  bucket.
- **Ingress:** an ALB with WAF and TLS (ACM), plus per-IP limits in front of the per-tenant limits.
- **Rate limits are per pod today**, so with N ingest pods a tenant effectively gets N × its limit. Make
  them distributed (Redis GCRA, or a central limiter handing out per-pod leases).
- **Tenants** come from a control-plane database with key rotation, not an env var. Usage metering per
  tenant.
- **Topic management** in Terraform, using a Kafka provider with IAM.
- **Multi-region:** a stream per region, plus MirrorMaker 2 or MSK Replicator into a central analytics
  region.

## Docs

- [Demo script (5 minutes)](docs/DEMO.md)
- [Interview notes](docs/INTERVIEW.md)
- [Runbooks](docs/runbooks/README.md)
- [ADRs](docs/adr/README.md)
- [Terraform](terraform/README.md)
