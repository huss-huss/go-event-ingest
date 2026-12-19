-- Raw events. ReplacingMergeTree collapses rows with the same sorting key
-- (tenant_id, day of ts, event_id) within a monthly partition during merges,
-- so at-least-once
-- redelivery and client retries converge to one row. Queries that need exact
-- numbers before merges finish use FINAL (or the rollups, which count
-- distinct event_ids and are immune to duplicates).
-- Identity contract: a retry must resend the identical event (same ts).
-- ts is in the key on purpose: time-partitioning gives cheap retention and
-- query pruning; a client that re-stamps ts on retry is a client bug.
CREATE TABLE IF NOT EXISTS events
(
    tenant_id   LowCardinality(String),
    event_id    String,
    type        LowCardinality(String),
    ts          DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    user_id     String,
    session_id  String,
    properties  String CODEC(ZSTD(3)),
    inserted_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, toDate(ts), event_id)
TTL toDateTime(ts) + INTERVAL 90 DAY
SETTINGS index_granularity = 8192
