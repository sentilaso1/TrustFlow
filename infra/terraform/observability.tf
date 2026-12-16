# Alerting and dashboards. Sized for the free tier: one SNS topic, six alarms, one dashboard,
# eight custom metrics (published by the Glue job) and a rule on the default event bus.

locals {
  services = ["yellow", "fhvhv"]
}

resource "aws_sns_topic" "alerts" {
  name = "${var.project}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  for_each  = toset(var.alert_emails)
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

data "aws_iam_policy_document" "alerts_topic" {
  statement {
    sid       = "AllowCloudWatchAndEventBridgePublish"
    effect    = "Allow"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]

    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com", "events.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.alerts_topic.json
}

# --- Lambda alarms ---------------------------------------------------------------------

resource "aws_cloudwatch_metric_alarm" "landing_check_errors" {
  alarm_name          = "${var.project}-landing-check-errors"
  alarm_description   = "The landing-check Lambda reported at least one error in 5 minutes."
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.landing_check.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "landing_check_throttles" {
  alarm_name          = "${var.project}-landing-check-throttles"
  alarm_description   = "The landing-check Lambda was throttled in the last 5 minutes."
  namespace           = "AWS/Lambda"
  metric_name         = "Throttles"
  dimensions          = { FunctionName = aws_lambda_function.landing_check.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}

# --- Data-quality and runtime alarms (custom metrics from the Glue job) ------------------

resource "aws_cloudwatch_metric_alarm" "accept_rate_low" {
  for_each = toset(local.services)

  alarm_name          = "${var.project}-${each.key}-accept-rate-low"
  alarm_description   = "Share of accepted ${each.key} rows fell below ${var.accept_rate_threshold}."
  namespace           = "TrustFlow"
  metric_name         = "AcceptRate"
  dimensions          = { Service = each.key }
  statistic           = "Minimum"
  period              = 300
  evaluation_periods  = 1
  threshold           = var.accept_rate_threshold
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "run_duration_high" {
  for_each = toset(local.services)

  alarm_name          = "${var.project}-${each.key}-run-duration-high"
  alarm_description   = "A ${each.key} validation run took longer than ${var.glue_duration_alarm_seconds} seconds."
  namespace           = "TrustFlow"
  metric_name         = "RunDurationSeconds"
  dimensions          = { Service = each.key }
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = var.glue_duration_alarm_seconds
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}

# --- Glue job failures (event driven, no metric needed) ------------------------------------

resource "aws_cloudwatch_event_rule" "glue_job_failed" {
  name        = "${var.project}-glue-job-failed"
  description = "Glue validation job ended in a failure state."

  event_pattern = jsonencode({
    source        = ["aws.glue"]
    "detail-type" = ["Glue Job State Change"]
    detail = {
      jobName = [aws_glue_job.validate.name]
      state   = ["FAILED", "TIMEOUT", "STOPPED", "ERROR"]
    }
  })
}

resource "aws_cloudwatch_event_target" "glue_job_failed_sns" {
  rule      = aws_cloudwatch_event_rule.glue_job_failed.name
  target_id = "alerts-topic"
  arn       = aws_sns_topic.alerts.arn

  input_transformer {
    input_paths = {
      job     = "$.detail.jobName"
      runId   = "$.detail.jobRunId"
      state   = "$.detail.state"
      message = "$.detail.message"
    }
    input_template = "\"Glue job <job> run <runId> ended in state <state>: <message>\""
  }

  depends_on = [aws_sns_topic_policy.alerts]
}

# --- Dashboard -------------------------------------------------------------------------------

locals {
  fn = aws_lambda_function.landing_check.function_name

}

resource "aws_cloudwatch_dashboard" "pipeline" {
  dashboard_name = "${var.project}-pipeline"

  dashboard_body = jsonencode({
    widgets = [
      {
        type = "metric", x = 0, y = 0, width = 12, height = 6
        properties = {
          title   = "Accept rate by service"
          region  = var.region
          view    = "timeSeries"
          stat    = "Minimum"
          period  = 300
          metrics = [for s in local.services : ["TrustFlow", "AcceptRate", "Service", s]]
          yAxis   = { left = { min = 0, max = 1 } }
          annotations = {
            horizontal = [{ label = "threshold", value = var.accept_rate_threshold }]
          }
        }
      },
      {
        type = "metric", x = 12, y = 0, width = 12, height = 6
        properties = {
          title  = "Input and rejected rows"
          region = var.region
          view   = "timeSeries"
          stat   = "Maximum"
          period = 300
          metrics = concat(
            [for s in local.services : ["TrustFlow", "InputRows", "Service", s]],
            [for s in local.services : ["TrustFlow", "RejectedRows", "Service", s]],
          )
        }
      },
      {
        type = "metric", x = 0, y = 6, width = 12, height = 6
        properties = {
          title   = "Run duration (seconds)"
          region  = var.region
          view    = "timeSeries"
          stat    = "Maximum"
          period  = 300
          metrics = [for s in local.services : ["TrustFlow", "RunDurationSeconds", "Service", s]]
          annotations = {
            horizontal = [{ label = "alarm", value = var.glue_duration_alarm_seconds }]
          }
        }
      },
      {
        type = "metric", x = 12, y = 6, width = 12, height = 6
        properties = {
          title  = "Landing-check Lambda: invocations, errors, throttles"
          region = var.region
          view   = "timeSeries"
          stat   = "Sum"
          period = 300
          metrics = [
            ["AWS/Lambda", "Invocations", "FunctionName", local.fn],
            ["AWS/Lambda", "Errors", "FunctionName", local.fn],
            ["AWS/Lambda", "Throttles", "FunctionName", local.fn],
          ]
        }
      },
      {
        type = "metric", x = 0, y = 12, width = 12, height = 6
        properties = {
          title  = "Landing-check Lambda duration (ms)"
          region = var.region
          view   = "timeSeries"
          period = 300
          metrics = [
            ["AWS/Lambda", "Duration", "FunctionName", local.fn, { stat = "Average" }],
            ["AWS/Lambda", "Duration", "FunctionName", local.fn, { stat = "Maximum" }],
          ]
        }
      },
    ]
  })
}
