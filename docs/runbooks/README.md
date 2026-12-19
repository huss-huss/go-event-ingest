# Runbooks

One page per alert. Every alert's `runbook_url` points here. Format: what it means,
impact, how to confirm, how to mitigate, and how to follow up.

| Alert | Severity | Runbook |
|---|---|---|
| SLOAvailabilityBudgetBurn* | page / ticket | [slo-availability](slo-availability.md) |
| SLOLatencyBudgetBurn* | page / ticket | [slo-latency](slo-latency.md) |
| SLOFreshnessBudgetBurn* | page / ticket | [slo-freshness](slo-freshness.md) |
| ConsumerLagHigh | page | [consumer-lag](consumer-lag.md) |
| SinkStalled | page | [sink-stalled](sink-stalled.md) |
| DLQReceivingRecords | ticket | [dlq](dlq.md) |
| IngestBackpressureSaturated | ticket | [backpressure](backpressure.md) |
| TargetDown | page | [target-down](target-down.md) |

Commands assume the compose stack (`make up`). On Kubernetes, use
`kubectl -n ingest logs deploy/<name>` and `kubectl -n ingest exec` instead.
