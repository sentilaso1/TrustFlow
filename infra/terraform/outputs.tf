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
