# IngestBackpressureSaturated

**Means:** the in-flight queue (events admitted and waiting for a broker ack) has been above 90% of
`MAX_INFLIGHT_EVENTS` for 5 minutes. At 100%, new requests get 503 with Retry-After after `ADMIT_WAIT`.

**Why it exists:** a bounded queue plus fast 503 keeps memory flat and pushes clients to back off. The
alternative is buffering until the pod is OOM-killed and everything in memory is lost.

**Confirm:** Grafana *Backpressure*, *Ingest latency* and broker health. A full queue with high publish
latency is a broker problem. A full queue with normal latency is just load.

**Mitigate:** broker problem, follow [slo-latency](slo-latency.md). Load: scale ingest-api, or tighten
per-tenant limits if one tenant is the cause (*Rate-limited events by tenant*, `ingest_events_total` by
tenant).
