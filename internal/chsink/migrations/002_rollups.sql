-- Per-minute rollup maintained by ClickHouse on every insert into events.
--
-- events = uniq(event_id): a fixed-size adaptive sketch (exact for small
-- counts, ~1% error at high cardinality). Unlike count(), it is immune to
-- at-least-once duplicates, which reach the MV before ReplacingMergeTree
-- merges them away; unlike uniqExact, its state is bounded (KBs per row), so
-- the rollup really is far smaller than the raw table.
-- users = uniqIf(user_id, user_id != ''): anonymous events are not a "user".
CREATE TABLE IF NOT EXISTS events_per_minute
(
    tenant_id LowCardinality(String),
    type      LowCardinality(String),
    minute    DateTime('UTC'),
    events    AggregateFunction(uniq, String),
    users     AggregateFunction(uniqIf, String, UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (tenant_id, minute, type)
TTL minute + INTERVAL 400 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS events_per_minute_mv TO events_per_minute AS
SELECT
    tenant_id,
    type,
    toStartOfMinute(ts) AS minute,
    uniqState(event_id) AS events,
    uniqIfState(user_id, user_id != '') AS users
FROM events
GROUP BY tenant_id, type, minute;
