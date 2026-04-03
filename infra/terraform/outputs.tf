output "landing_bucket" {
  value = aws_s3_bucket.landing.bucket
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "curated_bucket" {
  value = aws_s3_bucket.curated.bucket
}

output "glue_role_arn" {
  value = aws_iam_role.glue_role.arn
}
