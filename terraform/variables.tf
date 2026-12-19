variable "region" {
  description = "AWS region."
  type        = string
  default     = "eu-west-1"
}

variable "environment" {
  description = "Environment name, used in resource names."
  type        = string
  default     = "dev"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,15}$", var.environment))
    error_message = "environment must be 2-16 chars of a-z, 0-9, -."
  }
}

variable "vpc_cidr" {
  description = "VPC CIDR. Three /20 private, public and intra subnets are carved from it."
  type        = string
  default     = "10.40.0.0/16"
}

variable "kubernetes_version" {
  description = "EKS version. Check `aws eks describe-cluster-versions` before applying."
  type        = string
  default     = "1.34"
}

variable "node_instance_types" {
  description = "Graviton instances: about 20% cheaper per vCPU, and the Go images are multi-arch."
  type        = list(string)
  default     = ["m7g.large"]
}

variable "kafka_version" {
  description = "MSK Kafka version. Check `aws kafka list-kafka-versions` before applying."
  type        = string
  default     = "3.9.x"
}

variable "msk_broker_instance_type" {
  type    = string
  default = "kafka.m7g.large"
}

variable "msk_broker_storage_gib" {
  type    = number
  default = 500
}

variable "archive_retention_days" {
  description = "Days before archived events/backups expire from S3."
  type        = number
  default     = 365
}

variable "admin_cidrs" {
  description = "CIDRs allowed to reach the public EKS API endpoint. Empty = private endpoint only."
  type        = list(string)
  default     = []
}
