# ConsumerLagHigh

**Means:** the sink group `sink-clickhouse` is more than 100k records behind for 10 minutes. Lag comes
from committed offsets compared with the log end, so it is correct even if the sink is dead.

**Impact:** dashboards and the query API show stale data. Nothing is lost while lag stays below retention
(7 days on `events.v1`).

**Confirm:** `rpk group describe sink-clickhouse` (in the redpanda container) shows per-partition lag and
members. Grafana *Consumer lag by partition*: is it one partition (a hot key or a stuck member) or all of
them?

**Mitigate**
- All partitions rising, writes failing: ClickHouse problem, see [sink-stalled](sink-stalled.md).
- All partitions rising, writes OK: the sink is too slow. Scale replicas (max 12 = partitions) or raise
  the batch size.
- One partition: check for a hot tenant/user key, or a member stuck in a retry loop (its logs show
  `rewound`).
- Lag approaching retention is a data-loss risk: escalate.
