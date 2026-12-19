# 1. Redpanda locally, MSK on AWS, Kafka protocol in the code

**Status:** accepted

**Context.** We need a durable, partitioned log between ingestion and storage. It has to absorb bursts,
decouple ingest from ClickHouse outages, and allow replay.

**Decision.** Code only against the Kafka protocol (franz-go). Run Redpanda locally and on kind: one
container, no ZooKeeper or KRaft quorum to tune, about 1 GiB of RAM. Target Amazon MSK on AWS (Terraform
in `terraform/`).

**Consequences.** Laptop-friendly and fast to start. Redpanda-specific features are not used, so moving to
MSK or Apache Kafka only changes broker addresses and auth (`KAFKA_SASL_MECHANISM=aws-msk-iam`). Kinesis
was rejected: no consumer groups with per-partition offsets that we control, and a 1 MB record limit per
shard-second.
