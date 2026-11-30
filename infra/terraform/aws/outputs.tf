output "lake_buckets" {
  description = "Bucket per medallion layer."
  value       = { for layer, bucket in aws_s3_bucket.lake : layer => bucket.bucket }
}

output "glue_databases" {
  description = "Catalog database per layer."
  value       = { for layer, db in aws_glue_catalog_database.layer : layer => db.name }
}

output "kafka_bootstrap_brokers_iam" {
  description = "Bootstrap string for SASL/IAM clients (RASTRO_KAFKA_BOOTSTRAP)."
  value       = aws_msk_serverless_cluster.events.bootstrap_brokers_sasl_iam
}

output "pipeline_role_arn" {
  description = "Execution role for the Spark jobs."
  value       = aws_iam_role.pipeline.arn
}

output "lake_kms_key_arn" {
  value = aws_kms_key.lake.arn
}
