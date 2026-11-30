resource "aws_glue_catalog_database" "layer" {
  for_each = local.layers

  name         = "${replace(local.prefix, "-", "_")}_${each.key}"
  description  = "rastro ${each.key} layer"
  location_uri = "s3://${aws_s3_bucket.lake[each.key].bucket}/"
}
