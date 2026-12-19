# 4. Shed load with 429/503 + Retry-After; never buffer without a bound

**Status:** accepted

**Decision.** Two separate limits:
- **Per tenant (429):** a token bucket that counts *events*, not requests. It refuses rather than queues,
  and gives an exact Retry-After. If the service refused, the tokens are refunded.
- **Whole service (503):** an admission semaphore on events in flight until the broker acks (20k), plus a cap on requests being decoded (32), so memory is bounded before decoding. It
  waits at most 100 ms, then returns 503 + Retry-After. The producer buffer is also capped by bytes
  (64 MiB).

**Consequences.** Memory stays flat under any load or outage. Clients back off, and no tenant can starve
the others. The drills show this: a tenant flooding at 5x its limit is held to its limit while its
neighbour's p99 doesn't move. With the broker down, clients get 503s within 5 s rather than hanging.
Readiness does not depend on the broker after startup. Otherwise a broker outage would pull every pod
out of the load balancer, and clients would get connection errors instead of retryable 503s.
