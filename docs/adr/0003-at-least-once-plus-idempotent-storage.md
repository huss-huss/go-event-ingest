# 3. At-least-once delivery plus idempotent storage, not "exactly once"

**Status:** accepted

**Context.** Duplicates come from two places: client retries after a timeout, and sink redelivery when it
crashes between an insert and the offset commit.

**Decision.** Accept at-least-once everywhere and make storage idempotent. Each event carries a
client-generated `event_id`. ClickHouse uses `ReplacingMergeTree` keyed by (tenant, day of ts, event_id).
The rollups count `uniq(event_id)`, so duplicates don't inflate them even before merges run. The sink
commits offsets only after the insert succeeds.

**Consequences.** Simple and robust. No Kafka transactions, no two-phase commit with ClickHouse. Raw-table
queries that need exact counts before a merge use `FINAL`. Identity contract: a retry must resend the
identical event. ts is part of the key on purpose, which gives cheap monthly partition drops and time
pruning. The drills check this by ID: zero accepted events are missing through broker, ClickHouse and
sink outages.
