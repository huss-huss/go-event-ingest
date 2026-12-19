# Architecture decision records

| # | Decision |
|---|---|
| [1](0001-redpanda-for-the-stream.md) | Redpanda locally, MSK on AWS, Kafka protocol in the code |
| [2](0002-ack-after-broker-ack.md) | A 202 means "durably in the stream" (acks=all) |
| [3](0003-at-least-once-plus-idempotent-storage.md) | At-least-once delivery plus idempotent storage |
| [4](0004-backpressure-not-buffering.md) | Shed load with 429/503 + Retry-After; never buffer without a bound |
| [5](0005-clickhouse-rollups-and-separate-query-api.md) | ClickHouse, MV rollups and a separate query service |
| [6](0006-slos-and-burn-rate-alerting.md) | Alert on SLO burn rate, route like PagerDuty |
| [7](0007-eks-pod-identity-and-msk-iam.md) | EKS Pod Identity + MSK IAM auth |
