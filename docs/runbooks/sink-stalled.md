# SinkStalled

**Means:** no batch was committed for 5 minutes while lag is above 0.

**Likely causes:** ClickHouse is down or rejecting inserts, the sink crash-looped, or it is stuck in a
rebalance.

**Confirm**
1. `curl -s localhost:8081/readyz` reports the clickhouse check.
2. Sink logs: `write failed, retrying` (transient) or `batch not written within retry budget; rewound`
   (a long outage, behaving as designed).
3. ClickHouse: `curl localhost:8123/ping`, and `docker compose logs clickhouse --since 10m`.

**Mitigate**
- Restore ClickHouse. The sink retries with backoff, rewinds and replays. Duplicates from replay collapse
  in ReplacingMergeTree, and the rollups count unique event_ids.
- If one batch keeps failing with a data error, it should be bisected into the DLQ automatically. If it
  isn't, capture the error and see [dlq](dlq.md).
- Do **not** reset consumer-group offsets to "latest" to clear lag. That throws data away.
