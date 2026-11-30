variable "project" {
  description = "Prefix for every resource name."
  type        = string
  default     = "rastro"
}

variable "environment" {
  description = "Deployment environment."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod."
  }
}

variable "region" {
  description = "AWS region. Default: Sao Paulo, close to the Pix infrastructure and the data subjects (LGPD)."
  type        = string
  default     = "sa-east-1"
}

variable "vpc_id" {
  description = "VPC hosting the Kafka cluster and the Spark jobs."
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnets in at least two availability zones."
  type        = list(string)

  validation {
    condition     = length(var.private_subnet_ids) >= 2
    error_message = "MSK Serverless needs subnets in at least two availability zones."
  }
}

variable "bronze_archive_after_days" {
  description = "Raw events move to Glacier Instant Retrieval after this many days (still replayable)."
  type        = number
  default     = 30
}

variable "noncurrent_version_retention_days" {
  description = "How long overwritten object versions are kept (undo window for bad backfills)."
  type        = number
  default     = 30
}
