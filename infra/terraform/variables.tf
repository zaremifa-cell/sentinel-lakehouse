variable "aws_region" {
  description = "AWS region hosting S3 Lakehouse buckets and Databricks workspace"
  type        = string
  default     = "eu-central-1"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "project_prefix" {
  description = "Global prefix for AWS S3 buckets and IAM roles"
  type        = string
  default     = "sentinel-lakehouse"
}

variable "databricks_account_id" {
  description = "Databricks Account UUID used as sts:ExternalId for Unity Catalog IAM trust"
  type        = string
}
