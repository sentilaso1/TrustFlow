# Glue ETL job that validates one service/month of landed trips and writes the
# curated, quarantine and quality zones. The script and its helper library are
# built locally by scripts/build_glue_artifacts.py (not committed) and uploaded here.

locals {
  glue_artifacts_dir = coalesce(var.glue_artifacts_dir, "${path.module}/../../dist/glue")
  glue_entry_file    = "${local.glue_artifacts_dir}/glue_entry.py"
  glue_lib_file      = "${local.glue_artifacts_dir}/trustflow_lib.zip"

  glue_artifacts_ready = fileexists(local.glue_entry_file) && fileexists(local.glue_lib_file)

  glue_entry_key = "artifacts/glue/glue_entry.py"
  glue_lib_key   = "artifacts/glue/trustflow_lib.zip"
}

check "glue_artifacts_built" {
  assert {
    condition     = local.glue_artifacts_ready
    error_message = "Glue artifacts not found in ${local.glue_artifacts_dir}: run scripts/build_glue_artifacts.py first."
  }
}

resource "aws_s3_object" "glue_entry" {
  bucket = aws_s3_bucket.lake.id
  key    = local.glue_entry_key
  source = local.glue_entry_file
  etag   = local.glue_artifacts_ready ? filemd5(local.glue_entry_file) : null

  lifecycle {
    precondition {
      condition     = local.glue_artifacts_ready
      error_message = "Glue artifacts not found in ${local.glue_artifacts_dir}: run scripts/build_glue_artifacts.py first."
    }
  }
}

resource "aws_s3_object" "glue_lib" {
  bucket = aws_s3_bucket.lake.id
  key    = local.glue_lib_key
  source = local.glue_lib_file
  etag   = local.glue_artifacts_ready ? filemd5(local.glue_lib_file) : null

  lifecycle {
    precondition {
      condition     = local.glue_artifacts_ready
      error_message = "Glue artifacts not found in ${local.glue_artifacts_dir}: run scripts/build_glue_artifacts.py first."
    }
  }
}

# Service, year and month are supplied per run; default driver logs go to the
# account-wide /aws-glue/jobs/* groups, which are deliberately not managed here.
resource "aws_glue_job" "validate" {
  name              = "${var.project}-validate"
  role_arn          = aws_iam_role.glue_etl.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = var.glue_workers
  # STANDARD, not FLEX: Flex waits for spare capacity and the driver is billed while
  # executors sit in PENDING_EXECUTION (observed: ~25 min wait, run cancelled).
  execution_class = "STANDARD"
  timeout         = var.glue_timeout_minutes
  max_retries     = 0

  execution_property {
    # Backfill runs up to 3 months x 2 services at once.
    max_concurrent_runs = 6
  }

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.lake.id}/${local.glue_entry_key}"
  }

  default_arguments = {
    "--extra-py-files"          = "s3://${aws_s3_bucket.lake.id}/${local.glue_lib_key}"
    "--lake_bucket"             = aws_s3_bucket.lake.id
    "--job-language"            = "python"
    "--enable-metrics"          = "false"
    "--enable-job-insights"     = "false"
    "--enable-spark-ui"         = "false"
    "--enable-glue-datacatalog" = "false"
    "--conf"                    = "spark.sql.session.timeZone=UTC"
  }

  depends_on = [aws_s3_object.glue_entry, aws_s3_object.glue_lib]
}
