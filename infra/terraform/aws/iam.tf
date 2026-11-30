# One role for the Spark jobs (EMR Serverless), scoped to this lake, this key,
# this Kafka cluster and these catalog databases - nothing else.

locals {
  account_id = data.aws_caller_identity.current.account_id
  partition  = data.aws_partition.current.partition

  msk_topics = "${replace(aws_msk_serverless_cluster.events.arn, ":cluster/", ":topic/")}/*"
  msk_groups = "${replace(aws_msk_serverless_cluster.events.arn, ":cluster/", ":group/")}/*"
}

data "aws_iam_policy_document" "assume_emr_serverless" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "pipeline" {
  name               = "${local.prefix}-pipeline"
  description        = "Spark jobs of the rastro lakehouse"
  assume_role_policy = data.aws_iam_policy_document.assume_emr_serverless.json
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "ListLakeBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [for b in aws_s3_bucket.lake : b.arn]
  }

  statement {
    sid       = "ReadWriteLakeObjects"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = [for b in aws_s3_bucket.lake : "${b.arn}/*"]
  }

  statement {
    sid       = "UseLakeKey"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.lake.arn]
  }

  statement {
    sid       = "ConnectToKafka"
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [aws_msk_serverless_cluster.events.arn]
  }

  statement {
    sid = "ReadWriteTopics"
    actions = [
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:ReadData",
      "kafka-cluster:WriteData",
    ]
    resources = [local.msk_topics]
  }

  statement {
    sid       = "ConsumerGroups"
    actions   = ["kafka-cluster:AlterGroup", "kafka-cluster:DescribeGroup"]
    resources = [local.msk_groups]
  }

  statement {
    sid = "CatalogTables"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:GetPartitions",
      "glue:BatchCreatePartition",
    ]
    resources = concat(
      ["arn:${local.partition}:glue:${var.region}:${local.account_id}:catalog"],
      [for db in aws_glue_catalog_database.layer : db.arn],
      [for db in aws_glue_catalog_database.layer : "arn:${local.partition}:glue:${var.region}:${local.account_id}:table/${db.name}/*"],
    )
  }
}

resource "aws_iam_role_policy" "pipeline" {
  name   = "lake-events-catalog"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline.json
}
