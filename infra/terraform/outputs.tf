output "landing_bucket_uri" {
  description = "S3 URI for raw CDC and streaming landing files"
  value       = "s3://${aws_s3_bucket.landing.bucket}/"
}

output "lakehouse_bucket_uri" {
  description = "S3 URI for managed Unity Catalog Delta storage"
  value       = "s3://${aws_s3_bucket.lakehouse.bucket}/"
}

output "uc_iam_role_arn" {
  description = "IAM Role ARN attached to Databricks Unity Catalog Storage Credential"
  value       = aws_iam_role.uc_storage_role.arn
}

output "unity_catalog_name" {
  description = "Provisioned Unity Catalog name"
  value       = databricks_catalog.sentinel.name
}
