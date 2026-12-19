# 5. ClickHouse, MV rollups and a separate query service

**Status:** accepted

**Decision.** ClickHouse is the store: columnar, fast `GROUP BY` over billions of rows, and native
materialized views. A per-minute `AggregatingMergeTree` rollup is maintained on insert. Analytics are
served by a separate `query-api` with its own read-only ClickHouse user, per-tenant query rate limits, a
concurrency cap, and per-query `max_execution_time` and memory limits.

**Consequences.** Dashboards read small rollups, not raw events. Analytics load can't slow ingestion
(different process, different limits). ingest-api doesn't depend on ClickHouse at all, which the
ClickHouse-down drill shows: ingest p99 stays around 13 ms. Trade-off: the rollups use `uniq` sketches,
which are exact at small counts and about 1% off at high cardinality.
