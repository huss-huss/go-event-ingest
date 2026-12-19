# --- Least-privilege roles per workload via EKS Pod Identity. Each Kubernetes
# ServiceAccount (from the Helm chart) gets exactly the Kafka/S3 actions it
# needs, scoped to specific topic/group/bucket ARNs.
locals {
  namespace    = "ingest"
  msk_arn_base = "arn:aws:kafka:${var.region}:${data.aws_caller_identity.current.account_id}"
  msk_uuid     = split("/", aws_msk_cluster.this.arn)[2]
  topic_arn    = "${local.msk_arn_base}:topic/${local.name}/${local.msk_uuid}"
  group_arn    = "${local.msk_arn_base}:group/${local.name}/${local.msk_uuid}"

  workloads = {
    ingest-api = data.aws_iam_policy_document.ingest_api.json
    sink       = data.aws_iam_policy_document.sink.json
    topics     = data.aws_iam_policy_document.topics.json
    clickhouse = data.aws_iam_policy_document.clickhouse_backup.json
  }
}

data "aws_iam_policy_document" "pod_identity_trust" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "Service"
      identifiers = ["pods.eks.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "ingest_api" {
  statement {
    sid       = "Connect"
    actions   = ["kafka-cluster:Connect"]
    resources = [aws_msk_cluster.this.arn]
  }
  statement {
    sid       = "ProduceEvents"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
    resources = ["${local.topic_arn}/events.v1"]
  }
  statement {
    sid       = "IdempotentProducer"
    actions   = ["kafka-cluster:WriteDataIdempotently"]
    resources = [aws_msk_cluster.this.arn]
  }
}

data "aws_iam_policy_document" "sink" {
  statement {
    sid       = "Connect"
    actions   = ["kafka-cluster:Connect"]
    resources = [aws_msk_cluster.this.arn]
  }
  statement {
    sid       = "ConsumeEvents"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = ["${local.topic_arn}/events.v1"]
  }
  statement {
    sid       = "WriteDLQ"
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
    resources = ["${local.topic_arn}/events.dlq.v1"]
  }
  statement {
    sid       = "IdempotentProducer" # DLQ writes use an idempotent producer
    actions   = ["kafka-cluster:WriteDataIdempotently"]
    resources = [aws_msk_cluster.this.arn]
  }
  statement {
    sid       = "ConsumerGroup"
    actions   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
    resources = ["${local.group_arn}/sink-clickhouse"]
  }
}

# Helm pre-install hook (cmd/topics): create/describe the two topics only.
data "aws_iam_policy_document" "topics" {
  statement {
    sid       = "Connect"
    actions   = ["kafka-cluster:Connect"]
    resources = [aws_msk_cluster.this.arn]
  }
  statement {
    sid       = "ManageEventTopics"
    actions   = ["kafka-cluster:CreateTopic", "kafka-cluster:DescribeTopic", "kafka-cluster:DescribeTopicDynamicConfiguration"]
    resources = ["${local.topic_arn}/events.v1", "${local.topic_arn}/events.dlq.v1"]
  }
}

data "aws_iam_policy_document" "clickhouse_backup" {
  statement {
    sid       = "ListPrefix"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.archive.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["clickhouse/*"]
    }
  }
  statement {
    sid       = "ReadWriteBackups"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.archive.arn}/clickhouse/*"]
  }
  statement {
    sid       = "UseDataKey"
    actions   = ["kms:GenerateDataKey", "kms:Decrypt"]
    resources = [aws_kms_key.data.arn]
  }
}

resource "aws_iam_role" "workload" {
  for_each             = local.workloads
  name                 = "${local.name}-${each.key}"
  assume_role_policy   = data.aws_iam_policy_document.pod_identity_trust.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy" "workload" {
  for_each = local.workloads
  name     = "least-privilege"
  role     = aws_iam_role.workload[each.key].id
  policy   = each.value
}

resource "aws_eks_pod_identity_association" "workload" {
  for_each        = local.workloads
  cluster_name    = module.eks.cluster_name
  namespace       = local.namespace
  service_account = each.key
  role_arn        = aws_iam_role.workload[each.key].arn
}
