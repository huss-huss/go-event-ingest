# 2. A 202 means "durably in the stream"

**Status:** accepted

**Context.** An ingest API can acknowledge in three ways: (a) right away, from an in-memory queue; (b) after
the broker acks with acks=1; (c) after all in-sync replicas ack.

**Decision.** (c). The producer uses `acks=all` with idempotence, and the API waits for the ack before
returning 202. On MSK, `min.insync.replicas=2`.

**Consequences.** Latency includes a broker round trip (p99 is about 12-17 ms locally at up to 100k
events/s). A crash after a 202 loses nothing. Option (a) would be faster but loses everything in memory on
a crash or OOM, and that loss is silent. The latency SLO (99% under 250 ms) is set with this cost
included.
