resource "aws_glue_catalog_database" "banking" {
  name = replace("${local.prefix}_catalog", "-", "_")
}

resource "aws_glue_job" "bronze_ingest_transactions" {
  name     = "${local.prefix}-bronze-ingest-transactions"
  role_arn = aws_iam_role.glue_role.arn

  command {
    script_location = "s3://${aws_s3_bucket.curated.bucket}/artifacts/bronze_ingest_transactions.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 10
  timeout           = 60
  tags              = local.tags

  default_arguments = {
    "--job-language"                      = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-metrics"                   = "true"
    "--enable-spark-ui"                  = "true"
    "--additional-python-modules"        = "delta-spark==3.2.0,great-expectations==1.0.0,redshift-connector==2.1.3"
  }
}

resource "aws_glue_job" "silver_merge_transactions" {
  name     = "${local.prefix}-silver-merge-transactions"
  role_arn = aws_iam_role.glue_role.arn

  command {
    script_location = "s3://${aws_s3_bucket.curated.bucket}/artifacts/silver_merge_transactions.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 10
  timeout           = 60
  tags              = local.tags
}

resource "aws_glue_job" "silver_merge_accounts" {
  name     = "${local.prefix}-silver-merge-accounts"
  role_arn = aws_iam_role.glue_role.arn

  command {
    script_location = "s3://${aws_s3_bucket.curated.bucket}/artifacts/silver_merge_accounts.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 5
  timeout           = 45
  tags              = local.tags
}

resource "aws_glue_job" "gold_build_risk_features" {
  name     = "${local.prefix}-gold-build-risk-features"
  role_arn = aws_iam_role.glue_role.arn

  command {
    script_location = "s3://${aws_s3_bucket.curated.bucket}/artifacts/gold_build_risk_features.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.2X"
  number_of_workers = 8
  timeout           = 60
  tags              = local.tags
}
