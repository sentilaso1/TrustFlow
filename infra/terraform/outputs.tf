output "lake_bucket" {
  description = "Data lake bucket name."
  value       = aws_s3_bucket.lake.id
}

output "glue_database" {
  description = "Glue catalog database name."
  value       = aws_glue_catalog_database.this.name
}

output "dq_table" {
  description = "Glue table with data-quality reports."
  value       = aws_glue_catalog_table.dq_reports.name
}

output "athena_workgroup" {
  description = "Athena workgroup name."
  value       = aws_athena_workgroup.this.name
}

output "glue_role_arn" {
  description = "Execution role ARN for the Glue ETL job."
  value       = aws_iam_role.glue_etl.arn
}

output "landing_check_function_name" {
  description = "Name of the S3-triggered landing-check Lambda."
  value       = aws_lambda_function.landing_check.function_name
}

output "landing_check_log_group" {
  description = "CloudWatch log group of the landing-check Lambda."
  value       = aws_cloudwatch_log_group.landing_check.name
}

output "glue_job_name" {
  description = "Name of the Glue validation job."
  value       = aws_glue_job.validate.name
}

output "curated_table" {
  description = "Glue table over the curated trips zone."
  value       = aws_glue_catalog_table.curated_trips.name
}

output "quarantine_table" {
  description = "Glue table over the quarantined trips zone."
  value       = aws_glue_catalog_table.quarantine_trips.name
}

output "redshift_workgroup_name" {
  description = "Redshift Serverless workgroup name (null when disabled)."
  value       = one(aws_redshiftserverless_workgroup.this[*].workgroup_name)
}

output "redshift_database" {
  description = "Redshift database name (null when disabled)."
  value       = one(aws_redshiftserverless_namespace.this[*].db_name)
}

output "redshift_copy_role_arn" {
  description = "IAM role Redshift assumes to COPY from curated/ (null when disabled)."
  value       = one(aws_iam_role.redshift_copy[*].arn)
}

output "alerts_topic_arn" {
  description = "SNS topic that receives alarm and Glue failure notifications."
  value       = aws_sns_topic.alerts.arn
}

output "dashboard_name" {
  description = "CloudWatch dashboard for the pipeline."
  value       = aws_cloudwatch_dashboard.pipeline.dashboard_name
}
