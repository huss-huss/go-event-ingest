# TargetDown

**Means:** Prometheus has failed to scrape a service for 2 minutes. The process is down, crash-looping or
unreachable.

**Confirm:** `docker compose ps`, then `docker compose logs <service> --tail 100`. On Kubernetes,
`kubectl -n ingest get pods` and `kubectl describe pod` (look for OOMKilled or a failing probe).

**Mitigate:** a crash loop on config (`fatal` in the logs): fix the env or secret. OOMKilled: check
`PRODUCER_MAX_BUFFERED_MB` against the memory limit. Several targets at once: suspect the node or the
network.
