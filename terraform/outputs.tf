output "cluster_name" {
  value = module.eks.cluster_name
}

output "msk_bootstrap_brokers_iam" {
  description = "Use as kafka.brokers in the Helm values (port 9098, SASL/IAM over TLS)."
  value       = aws_msk_cluster.this.bootstrap_brokers_sasl_iam
}

output "archive_bucket" {
  value = aws_s3_bucket.archive.bucket
}

output "workload_role_arns" {
  value = { for k, r in aws_iam_role.workload : k => r.arn }
}

output "private_subnet_cidrs" {
  description = "For networkPolicy.kafka.to ipBlocks in the Helm values."
  value       = module.vpc.private_subnets_cidr_blocks
}
