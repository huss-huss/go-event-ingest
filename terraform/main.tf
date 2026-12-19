data "aws_availability_zones" "available" {
  #checkov:skip=CKV_AWS_394:only the first 3 sorted zones are used, so new AZs cannot change the set
  state = "available"
}

data "aws_caller_identity" "current" {}

locals {
  name = "gei-${var.environment}"
  azs  = slice(data.aws_availability_zones.available.names, 0, 3)
}

# --- Network: 3 AZs. Private subnets for nodes and brokers, public for load
# balancers, intra (no internet route) for the EKS control-plane ENIs.
module "vpc" {
  #checkov:skip=CKV_TF_1:registry module pinned to an exact version (registry sources cannot use commit hashes)
  source  = "terraform-aws-modules/vpc/aws"
  version = "6.9.0"

  name = local.name
  cidr = var.vpc_cidr
  azs  = local.azs

  private_subnets = [for i in range(3) : cidrsubnet(var.vpc_cidr, 4, i)]
  public_subnets  = [for i in range(3) : cidrsubnet(var.vpc_cidr, 4, i + 4)]
  intra_subnets   = [for i in range(3) : cidrsubnet(var.vpc_cidr, 4, i + 8)]

  enable_nat_gateway     = true
  one_nat_gateway_per_az = true # an AZ outage must not cut egress for the others
  enable_dns_hostnames   = true

  enable_flow_log                                 = true
  create_flow_log_cloudwatch_log_group            = true
  create_flow_log_cloudwatch_iam_role             = true
  flow_log_cloudwatch_log_group_retention_in_days = 30

  public_subnet_tags  = { "kubernetes.io/role/elb" = 1 }
  private_subnet_tags = { "kubernetes.io/role/internal-elb" = 1 }
}
