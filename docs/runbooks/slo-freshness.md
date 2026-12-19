# SLO: data freshness

**Means:** fewer than 99% of events were queryable in ClickHouse within 60 s of the API accepting them
(`sink_event_freshness_seconds`).

**Confirm**
1. Grafana: *Consumer lag* and *Freshness*. Lag that keeps rising means the sink is not keeping up or is
   stuck.
2. *Sink throughput & DLQ*: write failures/s above 0 means ClickHouse is rejecting or is unreachable.
3. `docker compose logs sink --since 10m | grep 'write failed'`.

**Mitigate**
- ClickHouse down or slow: see [sink-stalled](sink-stalled.md). No data is lost. Offsets are not committed
  until inserts succeed, so the sink catches up after recovery.
- Sink CPU-bound (lag rising while writes succeed): scale the sink, up to one replica per partition (12).
- `TOO_MANY_PARTS` in the logs: inserts are too small. Raise `SINK_MAX_BATCH` / `SINK_FETCH_MAX_WAIT`.
