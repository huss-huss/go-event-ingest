# AWS infrastructure (validated, **not applied**)

This code describes the production target. It is checked with `terraform validate`, tflint (AWS ruleset),
checkov and `terraform test` against a mocked provider. **It has never been applied.** Applying it creates
billable resources: 3 NAT gateways, EKS, 3 MSK brokers. Rough estimate: USD 1,000-1,300 per month in
eu-west-1 at the defaults.

| File | What |
|---|---|
| `main.tf` | VPC across 3 AZs: private (nodes and brokers), public (load balancers), intra (EKS control plane). One NAT per AZ. Flow logs. |
| `eks.tf` | EKS (module v21) with Graviton managed nodes, IMDSv2 only (hop limit 1), private API endpoint by default, audit logs, Pod Identity agent. |
| `msk.tf` | MSK with 3 brokers, **IAM auth only**, TLS in transit, KMS at rest, `min.insync.replicas=2`, auto-create off, per-partition monitoring, CloudWatch logs. |
| `s3.tf` | Archive and backup bucket: private, KMS, versioned, TLS-only policy, lifecycle (IA at 30d, Glacier IR at 90d, expiry). |
| `iam.tf` | **Least privilege per workload** through EKS Pod Identity. ingest-api may only write `events.v1`. The sink may read `events.v1`, write the DLQ and use only its own group. The topics hook may only create the two topics. ClickHouse may only use `s3://…/clickhouse/*`. |

Check it locally, with no AWS account needed:

```bash
make tf-check   # fmt, init -backend=false, validate, tflint, checkov, terraform test
```

Deploying the chart onto this infrastructure (if it were applied):
- `kafka.brokers` = output `msk_bootstrap_brokers_iam` and `kafka.saslMechanism=aws-msk-iam`. The Go
  services sign Kafka connections with their Pod Identity role (`internal/kafkaauth`).
- `networkPolicy.kafka.to` = ipBlocks of `private_subnet_cidrs`, with `ports: [9098]`.
- Topics: the chart's pre-install hook runs `cmd/topics`, which uses the same IAM auth, as the `topics`
  ServiceAccount. Its role may only create and describe the two topics.

Checkov skips are written inline, each with its reason. Examples: registry modules cannot be pinned by
commit hash, cross-region replication is a DR cost decision, and in a KMS key policy `Resource "*"`
means "this key".

What I'd add before a real apply: a remote state bucket (the S3 backend block is in `versions.tf`), the
CI role through GitHub OIDC, a ClickHouse deployment (ClickHouse Cloud, or the Altinity operator on
EKS), and an ACM certificate plus ALB ingress for the APIs.
