# Interview notes

## 2-minute pitch

"I built an event ingestion platform in Go, the kind of thing behind product analytics. Client apps send
batches of events to a stateless API. It authenticates the tenant, validates every event on its own,
applies a per-tenant rate limit and global backpressure, and returns 202 only once Redpanda (MSK in AWS)
has stored the events durably with acks=all. A consumer group writes them to ClickHouse in large
batches, and a materialized view keeps per-minute rollups that a separate query service serves.

The interesting part is the reliability work. Delivery is at-least-once with idempotent storage, so
duplicates never inflate numbers. Overload turns into 429 or 503 with Retry-After instead of growing
memory. I defined three SLOs (availability, latency and freshness) with multi-window burn-rate alerts,
routed like PagerDuty, with a runbook per alert. On my laptop it handles 100k events/s at a p99 of 17 ms.
Then I ran failure drills: broker down, ClickHouse down, a frozen consumer and a noisy tenant. I checked
by ID that no acknowledged event was lost. The drills also found two real bugs, a producer hang and a
sink OOM under backlog, which I fixed with regression tests. It deploys with Helm on Kubernetes, and the
AWS infrastructure is in Terraform with least-privilege IAM, validated but not applied."

## Walkthrough (follow one event)

1. `POST /v1/events`. **Auth** (`internal/auth`): SHA-256 of the key → tenant, with no plaintext keys anywhere.
2. **Decode** (`internal/event`): body capped at 1 MiB on the wire *and* after gzip (gzip bombs), the
   envelope parsed strictly, each event decoded and validated on its own. Fuzz-tested.
3. **Rate limit** (`internal/ratelimit`): the tenant's token bucket, counted in events. Refuse rather
   than queue, with an exact Retry-After. Tokens are refunded if we fail.
4. **Admission** (`internal/admission`): a semaphore on events in flight until the broker acks. Wait at
   most 100 ms, then 503.
5. **Produce** (`internal/producer`): franz-go, key `tenant/user`, `acks=all` plus idempotence, zstd,
   5 ms linger. Async `TryProduce` with a per-request deadline (5 s). 202 after every ack.
6. **Sink** (`internal/consumer`): poll up to 10k records, decode (poison → DLQ), insert one batch into
   ClickHouse, then commit offsets. Rebalances are blocked between poll and commit.
7. **ClickHouse** (`internal/chsink/migrations`): `ReplacingMergeTree` dedups on event_id. The MV feeds
   an `AggregatingMergeTree` rollup with `uniq` sketches.
8. **Query** (`internal/query`): parameterised SQL scoped to the tenant, a read-only user, rate and
   concurrency limits, a row cap.

## Trade-offs I chose (and the alternatives)

| Choice | Why | Cost / alternative |
|---|---|---|
| Ack after `acks=all` | 202 means it can't be lost | +ms latency; async-ack loses data on a crash |
| At-least-once + idempotent store | simple, robust, no transactions | needs a client event_id and `FINAL`/`uniq`; Kafka EOS doesn't extend into ClickHouse anyway |
| Partial batch acceptance | one bad event doesn't drop 499 | clients must read `rejected[]` |
| Key = tenant/user | per-user order, no hot partition per tenant | no total per-tenant order (not needed) |
| Refuse, don't queue (429/503) | flat memory, clients back off | clients must retry, so an SDK with backoff is assumed |
| Readiness ignores the broker after startup | 503s beat connection errors | a dead broker isn't visible in readiness; alerts cover it |
| `uniq` sketch in rollups | bounded state, duplicate-proof | ~1% error at high cardinality |
| JSON + schema header | easy to debug in a demo | larger than Protobuf/Avro; the registry is a planned upgrade |
| Separate query-api | analytics can't hurt ingest | one more deployable |
| Pod Identity over IRSA | no per-role OIDC trust policy | EKS-only (fine here) |

## Failure modes

| Failure | What happens | Evidence |
|---|---|---|
| Broker down | 503 + Retry-After within 5 s, memory bounded, recovers on its own | drill: 0 missing, p99 bounded at 5.1 s |
| ClickHouse down | ingest unaffected, lag grows, sink retries within 40 s then rewinds | drill: ingest p99 12.8 ms, 0 missing |
| Sink slow or stuck | lag and freshness alerts, replays when back | drill: 0 missing |
| Poison message | DLQ with diagnostic headers; bad rows isolated by bisecting the batch | integration and unit tests |
| Noisy tenant | 429 for that tenant only | drill: neighbour p99 unchanged |
| Sink crash between insert and commit | redelivery, dedup on event_id | by design (ADR 3) |
| Pod killed (deploy) | readiness fails → drain → in-flight finishes → producer flush | `internal/server` test, grace 40 s |
| One client disconnects mid-produce | other tenants' records unaffected (detached produce ctx) | review fix, M4 |

## What changes at 10x (1M events/s)

- **Ingest:** horizontal (stateless). Tens of pods behind an ALB. Bigger batches, and Protobuf to cut
  bytes 3-5x.
- **Stream:** about 48-96 partitions, more brokers, tiered storage for retention. Partitions are
  provisioned for peak consumer parallelism.
- **Sink:** more replicas (≤ partitions). ClickHouse `async_insert` or larger batches. Watch
  `TOO_MANY_PARTS`.
- **ClickHouse:** a sharded, replicated cluster (Distributed table keyed by tenant). Projections or more
  MVs for hot queries.
- **Rate limits** become distributed (Redis/GCRA, or a central limiter with per-pod leases). Today each
  pod has its own bucket, so the effective limit is N × the per-pod limit.
- **Tenancy:** a control-plane DB for keys and limits, key rotation, usage metering, maybe dedicated
  topics for the biggest tenants.

## Likely questions

**Why not exactly-once?** Kafka transactions stop at the Kafka boundary. Exactly-once into ClickHouse
needs idempotency anyway, so I made the store idempotent and kept the pipeline at-least-once. That is
simpler and fails safe.

**How do you know you don't lose data?** In the drills, k6 logs every 202 with its request ID, and after
recovery I compare those IDs against ClickHouse rows. "Missing" must be 0, and it was, through broker,
database and consumer outages.

**What was the hardest bug?** Two, both found by drills rather than unit tests. (1) With the broker
gone, `ProduceSync` never honoured the request context, so requests hung. Fixed with async produce and
a select on the deadline. A later fix detached the produce context, because one client's cancel was
failing other tenants' batches, and that made a full buffer block forever. Fixed with `TryProduce`.
(2) The sink was OOM-killed draining a 4.6M backlog, because the fetch buffers had no memory bound.
Fixed by bounding fetch bytes and concurrency and setting GOMEMLIMIT.

**Why does a 503 count against the SLO?** It's our capacity failing the client. A 429 is the tenant
exceeding its contract, so it's excluded.

**Why multi-window burn rates?** A single threshold either pages on blips or pages too late. A long
window proves the problem is significant, a short window proves it's still happening (so the alert
resolves quickly), and the rates tie directly to the error budget (14.4x for 1h = 2% of a 30-day budget).

**How is a tenant isolated?** Separate key, separate token bucket, every query filtered by the tenant
from the authenticated context (never from user input), and the read path uses a read-only database
user.

**Why Go here?** Cheap concurrency for many slow I/O-bound requests, predictable latency (GOMEMLIMIT
plus a tuned GC), small static binaries in distroless images, and good Kafka and ClickHouse clients.

**What would you do differently?** Start with Protobuf and a schema registry, a distributed rate
limiter, and an SDK with built-in retry and backoff so the 429/503 contract is enforced on both sides.

**What is validated versus run?** Compose and kind actually ran: load tests, drills, Helm, and
NetworkPolicy enforcement. The AWS Terraform is validated, linted, checkov-scanned and tested with a
mocked provider. It was never applied, and I'm explicit about that.
