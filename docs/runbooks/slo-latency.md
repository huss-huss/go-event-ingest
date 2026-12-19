# SLO: ingest latency

**Means:** fewer than 99% of `POST /v1/events` finished within 250 ms. Latency includes the broker ack
(acks=all), because a 202 means "durably stored".

**Confirm**
1. Grafana *Ingest latency* p50 against p99. If both rose, the cause is the broker or the network. If only
   p99 rose, look at tail causes: GC, large batches, a partition leader moving.
2. `histogram_quantile(0.99, sum by (le) (rate(kafka_produce_request_duration_seconds_bucket[5m])))`, if
   present, or Redpanda metrics.
3. *Go heap in use*: a rising heap with GC pressure points at very large batches.

**Mitigate**
- Broker slow: check Redpanda disk and CPU (`rpk cluster status`, `docker stats`). Moving partition leaders
  after a broker restart settle within minutes.
- CPU-bound ingest pods: scale out. Check that CPU limits are not throttling (`container_cpu_cfs_throttled_seconds_total`).
- Never "fix" latency by switching to acks=1. That trades durability silently.
