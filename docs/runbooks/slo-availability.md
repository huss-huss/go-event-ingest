# SLO: ingest availability

**Means:** more than the allowed share of `POST /v1/events` returns 5xx. The SLO is 99.9% over 30 days
(43 min of full outage per month). Fast burn (14.4x for 1h, 5m) pages. Slow burn (3x/1x) opens a ticket.
503s from backpressure **count as bad**: they are our capacity, not the client's fault. 429 (tenant over
its limit) does not count.

**Impact:** clients retry with backoff (Retry-After), so short bursts lose no data. A sustained burn means SDK
buffers fill up and events may be dropped on the client side.

**Confirm**
1. Grafana "Ingest overview", panel *HTTP status codes*: is it 503 or 500?
2. `sum by (outcome) (rate(ingest_events_total[5m]))` shows overloaded (503) or failed (500).
3. Logs: `docker compose logs ingest-api --since 10m | grep -E '"level":"(ERROR|WARN)"'`.

**Mitigate**
- **503 overloaded + stream unavailable:** the broker is slow or down. Check `rpk cluster health`. See
  [backpressure](backpressure.md).
- **503 with a healthy broker:** the in-flight queue is saturated by load. Scale ingest-api (HPA should
  already do this) or raise `MAX_INFLIGHT_EVENTS` if memory allows.
- **500 failed:** a bug or a non-retriable broker error, for example `MESSAGE_TOO_LARGE`. Look in the logs
  for `publish failed`. Roll back the last deploy if it correlates.

**Follow up:** write a postmortem if more than 10% of the monthly budget was spent.
