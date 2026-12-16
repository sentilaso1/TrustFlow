# GitHub Actions deploys through OIDC federation: no long-lived AWS keys are stored in GitHub.

data "aws_partition" "current" {}

locals {
  github_sub_prefix = coalesce(var.github_oidc_subject_prefix, "repo:${var.github_repo}")
}

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_policy_document" "deployer_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    # production environment = apply, pull_request = plan. The immutable subject
    # (owner and repo IDs) means a renamed or re-created repo cannot assume the role.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values = [
        "${local.github_sub_prefix}:environment:production",
        "${local.github_sub_prefix}:pull_request",
      ]
    }
  }
}

resource "aws_iam_role" "deployer" {
  name                 = "${var.project}-github-deployer"
  assume_role_policy   = data.aws_iam_policy_document.deployer_trust.json
  max_session_duration = 3600
}

locals {
  account_id = data.aws_caller_identity.current.account_id
  partition  = data.aws_partition.current.partition
}

data "aws_iam_policy_document" "deployer" {
  # Remote state objects, including the native lock file.
  statement {
    sid       = "StateObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.state.arn}/*"]
  }

  statement {
    sid       = "StateList"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.state.arn]
  }

  # Manage project buckets (data lake) only.
  statement {
    sid     = "ProjectBuckets"
    effect  = "Allow"
    actions = ["s3:*"]
    resources = [
      "arn:${local.partition}:s3:::${var.project}-*",
      "arn:${local.partition}:s3:::${var.project}-*/*",
    ]
  }

  statement {
    sid     = "GlueCatalog"
    effect  = "Allow"
    actions = ["glue:*"]
    resources = [
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:catalog",
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:database/*",
      "arn:${local.partition}:glue:${var.region}:${local.account_id}:table/*/*",
    ]
  }

  statement {
    sid       = "ProjectGlueJobs"
    effect    = "Allow"
    actions   = ["glue:*"]
    resources = ["arn:${local.partition}:glue:${var.region}:${local.account_id}:job/${var.project}-*"]
  }

  statement {
    sid       = "AthenaWorkgroups"
    effect    = "Allow"
    actions   = ["athena:*"]
    resources = ["arn:${local.partition}:athena:${var.region}:${local.account_id}:workgroup/${var.project}*"]
  }

  statement {
    sid    = "ProjectRolesAndPolicies"
    effect = "Allow"
    actions = [
      "iam:CreateRole",
      "iam:DeleteRole",
      "iam:GetRole",
      "iam:UpdateRole",
      "iam:UpdateAssumeRolePolicy",
      "iam:TagRole",
      "iam:UntagRole",
      "iam:ListRoleTags",
      "iam:PutRolePolicy",
      "iam:GetRolePolicy",
      "iam:DeleteRolePolicy",
      "iam:ListRolePolicies",
      "iam:ListAttachedRolePolicies",
      "iam:ListInstanceProfilesForRole",
      "iam:CreatePolicy",
      "iam:DeletePolicy",
      "iam:GetPolicy",
      "iam:ListPolicyVersions",
      "iam:CreatePolicyVersion",
      "iam:DeletePolicyVersion",
      "iam:GetPolicyVersion",
      "iam:TagPolicy",
      "iam:UntagPolicy",
      "iam:ListPolicyTags",
    ]
    resources = [
      "arn:${local.partition}:iam::${local.account_id}:role/${var.project}-*",
      "arn:${local.partition}:iam::${local.account_id}:policy/${var.project}-*",
    ]
  }

  # Needed so a Glue job role can be handed to Glue; limited to the project's roles.
  # Attaching managed policies is limited to policies this project creates, so the
  # deployer can never attach AWS-managed admin policies (e.g. AdministratorAccess).
  statement {
    sid       = "AttachProjectPoliciesOnly"
    effect    = "Allow"
    actions   = ["iam:AttachRolePolicy", "iam:DetachRolePolicy"]
    resources = ["arn:${local.partition}:iam::${local.account_id}:role/${var.project}-*"]
    condition {
      test     = "ArnLike"
      variable = "iam:PolicyARN"
      values   = ["arn:${local.partition}:iam::${local.account_id}:policy/${var.project}-*"]
    }
  }

  # The deployer must never be able to widen its own permissions or trust policy.
  statement {
    sid    = "DenySelfModification"
    effect = "Deny"
    actions = [
      "iam:PutRolePolicy",
      "iam:DeleteRolePolicy",
      "iam:AttachRolePolicy",
      "iam:DetachRolePolicy",
      "iam:UpdateAssumeRolePolicy",
      "iam:UpdateRole",
      "iam:DeleteRole",
      "iam:PutRolePermissionsBoundary",
      "iam:DeleteRolePermissionsBoundary",
    ]
    resources = ["arn:${local.partition}:iam::${local.account_id}:role/${var.project}-github-deployer"]
  }

  # The Terraform state bucket is managed by bootstrap only; CI may read/write state but not delete or reconfigure it.
  statement {
    sid       = "DenyStateBucketAdmin"
    effect    = "Deny"
    actions   = ["s3:DeleteBucket", "s3:PutBucketPolicy", "s3:DeleteBucketPolicy", "s3:PutBucketVersioning", "s3:PutLifecycleConfiguration", "s3:PutBucketPublicAccessBlock"]
    resources = [aws_s3_bucket.state.arn]
  }

  statement {
    sid       = "PassProjectRoles"
    effect    = "Allow"
    actions   = ["iam:PassRole"]
    resources = ["arn:${local.partition}:iam::${local.account_id}:role/${var.project}-*"]
  }

  statement {
    sid       = "ProjectLambdaFunctions"
    effect    = "Allow"
    actions   = ["lambda:*"]
    resources = ["arn:${local.partition}:lambda:${var.region}:${local.account_id}:function:${var.project}-*"]
  }

  statement {
    sid     = "ProjectLogGroups"
    effect  = "Allow"
    actions = ["logs:*"]
    resources = [
      "arn:${local.partition}:logs:${var.region}:${local.account_id}:log-group:/aws/lambda/${var.project}-*",
      "arn:${local.partition}:logs:${var.region}:${local.account_id}:log-group:/aws/lambda/${var.project}-*:*",
    ]
  }

  statement {
    sid       = "LogGroupDiscovery"
    effect    = "Allow"
    actions   = ["logs:DescribeLogGroups"]
    resources = ["*"]
  }

  statement {
    sid       = "BudgetsRead"
    effect    = "Allow"
    actions   = ["budgets:ViewBudget"]
    resources = ["*"]
  }

  # Redshift Serverless (optional warehouse). Namespace, workgroup and usage-limit support
  # resource-level permissions; Describe/List-style calls and usage limits can be evaluated
  # without a resource ARN, so Get/List actions are allowed on "*" below.
  statement {
    sid     = "RedshiftServerlessProject"
    effect  = "Allow"
    actions = ["redshift-serverless:*"]
    resources = [
      "arn:${local.partition}:redshift-serverless:${var.region}:${local.account_id}:namespace/*",
      "arn:${local.partition}:redshift-serverless:${var.region}:${local.account_id}:workgroup/*",
      "arn:${local.partition}:redshift-serverless:${var.region}:${local.account_id}:usagelimit/*",
    ]
  }

  # Read-only calls that the service does not scope to a resource.
  statement {
    sid    = "RedshiftServerlessRead"
    effect = "Allow"
    actions = [
      "redshift-serverless:ListNamespaces",
      "redshift-serverless:ListWorkgroups",
      "redshift-serverless:ListUsageLimits",
      "redshift-serverless:ListTagsForResource",
    ]
    resources = ["*"]
  }

  # The workgroup lives in the default VPC; Terraform needs to read it. Read-only.
  statement {
    sid       = "Ec2DescribeNetwork"
    effect    = "Allow"
    actions   = ["ec2:Describe*"]
    resources = ["*"]
  }

  # Security groups cannot be limited to a VPC by condition, so creation requires the
  # project tag in the request and changes/deletes require it on the existing group.
  statement {
    sid       = "Ec2CreateTaggedSecurityGroup"
    effect    = "Allow"
    actions   = ["ec2:CreateSecurityGroup"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/Project"
      values   = [var.project]
    }
  }

  # Tagging is only allowed as part of creating a security group.
  statement {
    sid       = "Ec2TagOnCreate"
    effect    = "Allow"
    actions   = ["ec2:CreateTags"]
    resources = ["arn:${local.partition}:ec2:${var.region}:${local.account_id}:security-group/*"]
    condition {
      test     = "StringEquals"
      variable = "ec2:CreateAction"
      values   = ["CreateSecurityGroup"]
    }
  }

  statement {
    sid    = "Ec2ManageTaggedSecurityGroup"
    effect = "Allow"
    actions = [
      "ec2:DeleteSecurityGroup",
      "ec2:AuthorizeSecurityGroupEgress",
      "ec2:RevokeSecurityGroupEgress",
    ]
    resources = ["arn:${local.partition}:ec2:${var.region}:${local.account_id}:security-group/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/Project"
      values   = [var.project]
    }
  }

  # Alerting: SNS topic, alarms, dashboard and EventBridge rule, all limited to project-prefixed names.
  statement {
    sid       = "ProjectSnsTopics"
    effect    = "Allow"
    actions   = ["sns:*"]
    resources = ["arn:${local.partition}:sns:${var.region}:${local.account_id}:${var.project}-*"]
  }

  statement {
    sid    = "ProjectAlarms"
    effect = "Allow"
    actions = [
      "cloudwatch:PutMetricAlarm",
      "cloudwatch:DeleteAlarms",
      "cloudwatch:ListTagsForResource",
      "cloudwatch:TagResource",
      "cloudwatch:UntagResource",
    ]
    resources = ["arn:${local.partition}:cloudwatch:${var.region}:${local.account_id}:alarm:${var.project}-*"]
  }

  # DescribeAlarms does not support resource-level permissions.
  statement {
    sid       = "DescribeAlarms"
    effect    = "Allow"
    actions   = ["cloudwatch:DescribeAlarms"]
    resources = ["*"]
  }

  statement {
    sid    = "ProjectDashboards"
    effect = "Allow"
    actions = [
      "cloudwatch:PutDashboard",
      "cloudwatch:GetDashboard",
      "cloudwatch:DeleteDashboards",
    ]
    resources = ["arn:${local.partition}:cloudwatch::${local.account_id}:dashboard/${var.project}-*"]
  }

  statement {
    sid       = "ListDashboards"
    effect    = "Allow"
    actions   = ["cloudwatch:ListDashboards"]
    resources = ["*"]
  }

  statement {
    sid    = "ProjectEventRules"
    effect = "Allow"
    actions = [
      "events:PutRule",
      "events:DeleteRule",
      "events:DescribeRule",
      "events:PutTargets",
      "events:RemoveTargets",
      "events:ListTargetsByRule",
      "events:TagResource",
      "events:ListTagsForResource",
    ]
    resources = ["arn:${local.partition}:events:${var.region}:${local.account_id}:rule/${var.project}-*"]
  }

  statement {
    sid       = "WhoAmI"
    effect    = "Allow"
    actions   = ["sts:GetCallerIdentity"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "deployer" {
  name   = "${var.project}-deployer"
  role   = aws_iam_role.deployer.id
  policy = data.aws_iam_policy_document.deployer.json
}
