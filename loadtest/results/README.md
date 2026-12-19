# Load test and failure drill results

All numbers are from the **local docker compose stack on one laptop**, not a cluster. That means one
ingest-api container (256 MiB), one sink, one Redpanda (1 core, 1 GiB) and one ClickHouse (1 GiB), on an
Apple M4 Pro with Docker Desktop (12 CPUs, 7.7 GiB). k6 runs on the same machine. The events are
synthetic: 100 events per request, about 200 bytes each, 5 event types and 5,000 users. Recorded
2026-12-19.

## Throughput and latency (`make load RATE=... BATCH=100 DURATION=60s`)

| requests/s | events/s accepted | p50 | p99 | errors | notes |
|---|---|---|---|---|---|
| 100 | 10,000 | 8.0 ms | n/a¹ | 0 | |
| 200 | 20,000 | 6.9 ms | 11.9 ms | 0 | |
| 400 | 40,000 | 5.6 ms | 11.5 ms | 0 | |
| 600 | 60,000 | 5.5 ms | 13.0 ms | 0 | |
| 1,000 | **100,000** | 5.7 ms | **17.5 ms** | 0 | 6.0M events in 60 s |
| 1,500 | 101,600 | 4.9 ms | 83 ms | 32% **429** | the tenant limit (100k ev/s) working as designed |

¹ p99 was not yet in the summary for the first run.

- Latency includes the broker ack (`acks=all`): a 202 means the event is durably stored in Redpanda.
- ingest-api peaked at about 130 MiB RSS at 100k events/s.
- Every run matched exactly: the number of events k6 saw accepted equals the
  `count() FROM events FINAL` for that run (for example 6,098,800 of 6,098,800 at 1,500 req/s). No loss,
  no duplicates.
- **Found by load testing:** after the 1,500 req/s run, the sink (256 MiB) and Jaeger were OOM-killed while
  draining a 4.6M-record backlog, because franz-go's fetch buffers had no memory limit. Fixed by bounding
  the fetches (8 MiB, 2 concurrent) and adding `GOMEMLIMIT`. After the fix the sink drained the 4.6M
  backlog in under 60 s at about 195 MiB. No data was lost: the offsets had not been committed.

## Failure drills (`make drills`): 300 req/s × 100 events for 90 s, failure injected mid-run

The check is by ID, not by count. k6 logs every 202 response. Every event of every accepted request must
be in ClickHouse ("missing" must be 0). "Extra" events come from requests that got a 503 or timed out
but whose records still reached the broker. A real client retries those, and dedup absorbs the retry.

| drill | failure | accepted (202) | in ClickHouse | missing | extra | p99 | 429/503 | zero loss |
|---|---|---|---|---|---|---|---|---|
| broker | Redpanda stopped 20 s | 1,921,500 | 2,268,129 | 0 | 346,629 | 5,098 ms² | 7,549 | PASS |
| clickhouse | ClickHouse stopped 45 s | 2,700,100 | 2,700,100 | 0 | 0 | 12.8 ms | 0 | PASS |
| sink | sink frozen 45 s (slow consumer) | 2,700,100 | 2,700,100 | 0 | 0 | 15.7 ms | 0 | PASS |
| noisy tenant | acme at 30k ev/s next to a flooding tenant | 2,700,300 | 2,700,300 | 0 | 0 | 14.3 ms | 0 | PASS |
| noisy tenant | globex flooding at 10k ev/s (limit 2k) | 183,900 | 183,900 | 0 | 0 | 10.9 ms | 7,162 (429) | PASS |

² While the broker is down, requests wait up to `PUBLISH_TIMEOUT` (5 s) and then get 503 + Retry-After.
That bound is the point. **Found by this drill:** the first run hung requests for 10 s. With a full
producer buffer, `Produce` blocked on a detached context. Switching to `TryProduce` fails fast, and an
integration test now covers it.

What the drills show:
- **ClickHouse or sink down:** ingestion is completely unaffected (p99 stays around 13-16 ms). Lag grows
  and is replayed afterwards. This is the decoupling the stream exists to provide.
- **Broker down:** clients get fast 503s with Retry-After. Nothing that got a 202 is lost.
- **Noisy neighbour:** the flooding tenant is held to its limit (about 2,040 ev/s accepted, the rest
  429), and the other tenant's latency is unchanged.

Raw k6 summaries and ack logs are written next to this file when you run the drills (gitignored).
