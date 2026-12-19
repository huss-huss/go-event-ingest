terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }
  # Remote state for real use (S3 with native locking, TF >= 1.10):
  # backend "s3" { bucket = "<state-bucket>", key = "go-event-ingest/terraform.tfstate", region = "eu-west-1", use_lockfile = true, encrypt = true }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "go-event-ingest", environment = var.environment, managed_by = "terraform" }
  }
}
