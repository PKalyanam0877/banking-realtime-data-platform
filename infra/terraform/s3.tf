resource "aws_kms_key" "data_lake" {
  description             = "KMS key for banking data lake encryption"
  deletion_window_in_days = 7
  enable_key_rotation     = true
  tags                    = local.tags
}

resource "aws_s3_bucket" "landing" {
  bucket = "${local.prefix}-landing"
  tags   = local.tags
}

resource "aws_s3_bucket" "lake" {
  bucket = "${local.prefix}-lake"
  tags   = local.tags
}

resource "aws_s3_bucket" "curated" {
  bucket = "${local.prefix}-curated"
  tags   = local.tags
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake_encryption" {
  bucket = aws_s3_bucket.lake.id

  rule {
    apply_server_side_encryption_by_default {
      kms_master_key_id = aws_kms_key.data_lake.arn
      sse_algorithm     = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_versioning" "landing_versioning" {
  bucket = aws_s3_bucket.landing.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "all" {
  for_each = {
    landing = aws_s3_bucket.landing.id
    lake    = aws_s3_bucket.lake.id
    curated = aws_s3_bucket.curated.id
  }

  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
