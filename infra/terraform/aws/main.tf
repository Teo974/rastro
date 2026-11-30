# Production blueprint of the rastro platform on AWS:
#   S3 medallion lake (bronze/silver/gold) encrypted with a customer-managed KMS key,
#   Glue Data Catalog databases, MSK Serverless (IAM auth) for the Pix event streams,
#   and one least-privilege IAM role for the Spark jobs (EMR Serverless).

data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

data "aws_vpc" "this" {
  id = var.vpc_id
}

locals {
  prefix = "${var.project}-${var.environment}"
  layers = toset(["bronze", "silver", "gold"])

  tags = {
    project     = var.project
    environment = var.environment
    managed_by  = "terraform"
    data_class  = "confidential" # Pix transactions are personal data under the LGPD
  }
}

resource "aws_kms_key" "lake" {
  description             = "Encrypts the ${local.prefix} lake"
  enable_key_rotation     = true
  deletion_window_in_days = 30
}

resource "aws_kms_alias" "lake" {
  name          = "alias/${local.prefix}-lake"
  target_key_id = aws_kms_key.lake.key_id
}
