# Landing-zone check: runs when a parquet file lands under landing/, validates its footer
# against the trip contract and writes a small manifest under manifests/.
# Free-tier friendly: no VPC, no provisioned/reserved concurrency, no CMK, no tracing.

locals {
  landing_check_name = "${var.project}-landing-check"
  landing_src        = "${path.module}/../../lambda/landing_check"
  contract_src       = "${path.module}/../../contract"
}

data "archive_file" "landing_check" {
  type        = "zip"
  output_path = "${path.module}/.build/landing_check.zip"

  source {
    content  = file("${local.landing_src}/handler.py")
    filename = "handler.py"
  }

  source {
    content  = file("${local.landing_src}/parquet_footer.py")
    filename = "parquet_footer.py"
  }

  source {
    content  = file("${local.contract_src}/__init__.py")
    filename = "contract/__init__.py"
  }

  source {
    content  = file("${local.contract_src}/trip_contract.py")
    filename = "contract/trip_contract.py"
  }

  source {
    content  = file("${local.contract_src}/__main__.py")
    filename = "contract/__main__.py"
  }
}

resource "aws_cloudwatch_log_group" "landing_check" {
  name              = "/aws/lambda/${local.landing_check_name}"
  retention_in_days = 14
}

data "aws_iam_policy_document" "landing_check_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_iam_role" "landing_check" {
  name               = local.landing_check_name
  assume_role_policy = data.aws_iam_policy_document.landing_check_trust.json
}

data "aws_iam_policy_document" "landing_check" {
  statement {
    sid       = "ReadLanding"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.lake.arn}/landing/*"]
  }

  statement {
    sid       = "WriteManifests"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.lake.arn}/manifests/*"]
  }

  # Without ListBucket, HEAD on a missing key answers 403 instead of 404.
  statement {
    sid       = "ListForNotFound"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["landing/*", "manifests/*"]
    }
  }

  statement {
    sid       = "WriteOwnLogs"
    effect    = "Allow"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.landing_check.arn}:*"]
  }
}

resource "aws_iam_role_policy" "landing_check" {
  name   = "${local.landing_check_name}-access"
  role   = aws_iam_role.landing_check.id
  policy = data.aws_iam_policy_document.landing_check.json
}

resource "aws_lambda_function" "landing_check" {
  function_name = local.landing_check_name
  description   = "Validates parquet footers of new landing/ objects and writes a manifest."
  role          = aws_iam_role.landing_check.arn

  runtime       = "python3.12"
  architectures = ["arm64"]
  handler       = "handler.lambda_handler"
  memory_size   = 256
  timeout       = 60

  filename         = data.archive_file.landing_check.output_path
  source_code_hash = data.archive_file.landing_check.output_base64sha256

  environment {
    variables = {
      MAX_OBJECT_BYTES = tostring(var.landing_max_object_bytes)
    }
  }

  logging_config {
    log_format = "JSON"
    log_group  = aws_cloudwatch_log_group.landing_check.name
  }

  depends_on = [
    aws_cloudwatch_log_group.landing_check,
    aws_iam_role_policy.landing_check,
  ]
}

resource "aws_lambda_permission" "allow_s3_landing" {
  statement_id   = "AllowS3LandingInvoke"
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.landing_check.function_name
  principal      = "s3.amazonaws.com"
  source_arn     = aws_s3_bucket.lake.arn
  source_account = data.aws_caller_identity.current.account_id
}

resource "aws_s3_bucket_notification" "landing" {
  bucket = aws_s3_bucket.lake.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.landing_check.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "landing/"
    filter_suffix       = ".parquet"
  }

  depends_on = [aws_lambda_permission.allow_s3_landing]
}
