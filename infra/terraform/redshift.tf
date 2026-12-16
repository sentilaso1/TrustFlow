# Optional Redshift Serverless warehouse for loading curated/ parquet. Everything here is
# gated by var.enable_redshift (default false) so a normal apply creates nothing.
#
# Admin credentials: deliberately NOT configured. With no admin_username/admin_user_password
# the namespace is created without a database admin user, so no password exists in config or
# in Terraform state. Callers use the Redshift Data API with IAM identity
# (redshift-serverless:GetCredentials on the workgroup), which needs no network ingress.

locals {
  redshift_count = var.enable_redshift ? 1 : 0
}

data "aws_vpc" "default" {
  count   = local.redshift_count
  default = true
}

data "aws_subnets" "default" {
  count = local.redshift_count

  filter {
    name   = "vpc-id"
    values = [one(data.aws_vpc.default[*].id)]
  }
}

data "aws_subnet" "default" {
  for_each = var.enable_redshift ? toset(one(data.aws_subnets.default[*].ids)) : toset([])
  id       = each.value
}

locals {
  redshift_subnet_ids = var.enable_redshift ? sort(keys(data.aws_subnet.default)) : []
  redshift_az_count   = length(distinct([for s in data.aws_subnet.default : s.availability_zone]))
}

# No ingress rules: all access is through the Data API. Default egress only.
resource "aws_security_group" "redshift" {
  count       = local.redshift_count
  name        = "${var.project}-redshift"
  description = "Redshift Serverless workgroup; no inbound access"
  vpc_id      = one(data.aws_vpc.default[*].id)

  egress {
    description = "Allow all outbound"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project}-redshift"
  }
}

# Role the warehouse assumes for COPY from the curated and reference zones: read-only.
data "aws_iam_policy_document" "redshift_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_iam_role" "redshift_copy" {
  count              = local.redshift_count
  name               = "${var.project}-redshift-copy"
  assume_role_policy = data.aws_iam_policy_document.redshift_trust.json
}

data "aws_iam_policy_document" "redshift_copy" {
  statement {
    sid       = "ReadCuratedAndReference"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.lake.arn}/curated/*",
      "${aws_s3_bucket.lake.arn}/reference/*",
    ]
  }

  statement {
    sid       = "ListCuratedPrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.lake.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["curated/*", "curated", "reference/*", "reference"]
    }
  }
}

resource "aws_iam_role_policy" "redshift_copy" {
  count  = local.redshift_count
  name   = "${var.project}-redshift-copy"
  role   = one(aws_iam_role.redshift_copy[*].id)
  policy = data.aws_iam_policy_document.redshift_copy.json
}

resource "aws_redshiftserverless_namespace" "this" {
  count                = local.redshift_count
  namespace_name       = var.project
  db_name              = var.redshift_database
  iam_roles            = [one(aws_iam_role.redshift_copy[*].arn)]
  default_iam_role_arn = one(aws_iam_role.redshift_copy[*].arn)

  # The role policy must exist before the namespace starts using the role.
  depends_on = [aws_iam_role_policy.redshift_copy]
}

resource "aws_redshiftserverless_workgroup" "this" {
  count                = local.redshift_count
  namespace_name       = one(aws_redshiftserverless_namespace.this[*].namespace_name)
  workgroup_name       = var.project
  base_capacity        = var.redshift_base_rpu
  max_capacity         = var.redshift_max_rpu
  publicly_accessible  = false
  enhanced_vpc_routing = false
  subnet_ids           = local.redshift_subnet_ids
  security_group_ids   = aws_security_group.redshift[*].id

  lifecycle {
    precondition {
      condition     = local.redshift_az_count >= 3
      error_message = "Redshift Serverless needs subnets in at least 3 Availability Zones, but the default VPC only has subnets in ${local.redshift_az_count}. Create the missing default subnets or use a custom VPC."
    }
    precondition {
      condition     = var.redshift_max_rpu >= var.redshift_base_rpu
      error_message = "redshift_max_rpu must be greater than or equal to redshift_base_rpu."
    }
  }
}

# Hard stop for runaway spend: compute is deactivated once the daily budget is used.
resource "aws_redshiftserverless_usage_limit" "daily_compute" {
  count         = local.redshift_count
  resource_arn  = one(aws_redshiftserverless_workgroup.this[*].arn)
  usage_type    = "serverless-compute"
  amount        = var.redshift_daily_rpu_hours_limit
  period        = "daily"
  breach_action = "deactivate"
}
