terraform {
  required_version = ">= 1.7.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.70"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.56"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "sentinel-lakehouse"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

# -----------------------------------------------------------------------------
# 1. KMS Key & Encrypted S3 Medallion Storage Buckets (Landing + Lakehouse)
# -----------------------------------------------------------------------------

resource "aws_kms_key" "lakehouse" {
  description             = "KMS key encrypting Sentinel Lakehouse S3 buckets (${var.environment})"
  deletion_window_in_days = 14
  enable_key_rotation     = true
}

resource "aws_s3_bucket" "landing" {
  bucket = "${var.project_prefix}-${var.environment}-landing"
}

resource "aws_s3_bucket" "lakehouse" {
  bucket = "${var.project_prefix}-${var.environment}-lakehouse"
}

resource "aws_s3_bucket_versioning" "buckets" {
  for_each = {
    landing   = aws_s3_bucket.landing.id
    lakehouse = aws_s3_bucket.lakehouse.id
  }
  bucket = each.value
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "buckets" {
  for_each = {
    landing   = aws_s3_bucket.landing.id
    lakehouse = aws_s3_bucket.lakehouse.id
  }
  bucket = each.value
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lakehouse.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "buckets" {
  for_each = {
    landing   = aws_s3_bucket.landing.id
    lakehouse = aws_s3_bucket.lakehouse.id
  }
  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "landing_lifecycle" {
  bucket = aws_s3_bucket.landing.id

  rule {
    id     = "archive-raw-cdc-after-30d"
    status = "Enabled"
    filter { prefix = "cdc/" }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }
  }
}

# -----------------------------------------------------------------------------
# 2. Least-Privilege IAM Role for Databricks Unity Catalog Storage Credential
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "uc_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.databricks_account_id]
    }
  }
}

resource "aws_iam_role" "uc_storage_role" {
  name               = "${var.project_prefix}-${var.environment}-uc-storage-role"
  assume_role_policy = data.aws_iam_policy_document.uc_assume_role.json
}

data "aws_iam_policy_document" "uc_s3_access" {
  statement {
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [
      aws_s3_bucket.landing.arn,
      "${aws_s3_bucket.landing.arn}/*",
      aws_s3_bucket.lakehouse.arn,
      "${aws_s3_bucket.lakehouse.arn}/*",
    ]
  }

  statement {
    effect = "Allow"
    actions = [
      "kms:Decrypt",
      "kms:Encrypt",
      "kms:GenerateDataKey*",
    ]
    resources = [aws_kms_key.lakehouse.arn]
  }
}

resource "aws_iam_role_policy" "uc_s3_policy" {
  name   = "${var.project_prefix}-${var.environment}-uc-s3-policy"
  role   = aws_iam_role.uc_storage_role.id
  policy = data.aws_iam_policy_document.uc_s3_access.json
}

# -----------------------------------------------------------------------------
# 3. Databricks Unity Catalog Storage Credential, External Locations & Schemas
# -----------------------------------------------------------------------------

resource "databricks_storage_credential" "sentinel" {
  name = "${var.project_prefix}_${var.environment}_s3_cred"
  aws_iam_role {
    role_arn = aws_iam_role.uc_storage_role.arn
  }
  comment = "Least-privilege AWS IAM role for Sentinel Lakehouse Medallion buckets"
}

resource "databricks_external_location" "landing" {
  name            = "${var.project_prefix}_${var.environment}_landing"
  url             = "s3://${aws_s3_bucket.landing.bucket}/"
  credential_name = databricks_storage_credential.sentinel.id
  comment         = "Raw PostgreSQL CDC & streaming payment landing zone"
}

resource "databricks_external_location" "lakehouse" {
  name            = "${var.project_prefix}_${var.environment}_lakehouse"
  url             = "s3://${aws_s3_bucket.lakehouse.bucket}/"
  credential_name = databricks_storage_credential.sentinel.id
  comment         = "Managed Delta Lake Medallion storage root"
}

resource "databricks_catalog" "sentinel" {
  name         = "sentinel_${var.environment}"
  storage_root = "s3://${aws_s3_bucket.lakehouse.bucket}/catalog/"
  comment      = "Sentinel FinTech Payments, CDC & Anti-Fraud Lakehouse"
  depends_on   = [databricks_external_location.lakehouse]
}

resource "databricks_schema" "medallion" {
  for_each     = toset(["bronze", "silver", "gold", "ops"])
  catalog_name = databricks_catalog.sentinel.id
  name         = each.value
  comment      = "Sentinel ${each.value} layer"
}
