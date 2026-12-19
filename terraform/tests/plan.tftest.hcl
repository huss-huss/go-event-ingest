# `terraform test`: assertions against a mocked AWS provider (plan only).
# No credentials, no cost, nothing is created.
mock_provider "aws" {
  override_during = plan # mocked computed values (e.g. the MSK ARN) are known at plan time
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-west-1a", "eu-west-1b", "eu-west-1c"] }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012", arn = "arn:aws:iam::123456789012:user/ci" }
  }
  mock_data "aws_iam_session_context" {
    defaults = { issuer_arn = "arn:aws:iam::123456789012:user/ci" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com", reverse_dns_prefix = "com.amazonaws" }
  }
  mock_resource "aws_msk_cluster" {
    defaults = { arn = "arn:aws:kafka:eu-west-1:123456789012:cluster/gei-dev/0f2c1b2a-1111-2222-3333-444455556666-2" }
  }
}

run "secure_defaults" {
  command = plan

  assert {
    condition     = aws_msk_cluster.this.client_authentication[0].unauthenticated == false && aws_msk_cluster.this.client_authentication[0].sasl[0].iam == true
    error_message = "MSK must allow IAM auth only"
  }
  assert {
    condition     = aws_msk_cluster.this.encryption_info[0].encryption_in_transit[0].client_broker == "TLS"
    error_message = "MSK client traffic must be TLS"
  }
  assert {
    condition     = strcontains(aws_msk_configuration.this.server_properties, "min.insync.replicas=2")
    error_message = "acks=all needs min.insync.replicas=2 to be durable"
  }
  assert {
    condition     = alltrue([aws_s3_bucket_public_access_block.archive.block_public_acls, aws_s3_bucket_public_access_block.archive.restrict_public_buckets])
    error_message = "archive bucket must block public access"
  }
  assert {
    condition     = aws_s3_bucket_versioning.archive.versioning_configuration[0].status == "Enabled"
    error_message = "archive bucket must be versioned"
  }
  assert {
    condition     = length(aws_eks_pod_identity_association.workload) == 4 && alltrue([for a in aws_eks_pod_identity_association.workload : a.namespace == "ingest"])
    error_message = "one pod identity per workload, all in namespace ingest"
  }
}

run "least_privilege_arns" {
  command = plan
  assert {
    condition     = local.topic_arn == "arn:aws:kafka:eu-west-1:123456789012:topic/gei-dev/0f2c1b2a-1111-2222-3333-444455556666-2"
    error_message = "topic ARN prefix must be derived from the cluster ARN (for least-privilege policies)"
  }
}

run "private_api_endpoint_by_default" {
  command = plan
  assert {
    condition     = length(var.admin_cidrs) == 0
    error_message = "default must not expose the EKS API publicly"
  }
}

run "rejects_bad_environment_name" {
  command = plan
  variables {
    environment = "Prod_1!"
  }
  expect_failures = [var.environment]
}
