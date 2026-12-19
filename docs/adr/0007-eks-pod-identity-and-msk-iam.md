# 7. EKS Pod Identity + MSK IAM auth (no Kafka passwords)

**Status:** accepted

**Decision.** Each workload's ServiceAccount maps to its own IAM role through EKS Pod Identity, the
successor to IRSA: no per-role OIDC trust policies. MSK accepts only IAM auth over TLS. Policies are
scoped to specific topic and group ARNs. The services sign connections with `AWS_MSK_IAM` through
franz-go's SASL plugin and the default AWS credential chain.

**Consequences.** There are no Kafka credentials to store, rotate or leak. Compromising ingest-api allows
writing to one topic and nothing else. The Terraform is validated, linted, checkov-scanned and tested
against a mocked provider, but **not applied**.
