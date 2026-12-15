output "state_bucket" {
  description = "Name of the remote state bucket."
  value       = aws_s3_bucket.state.id
}

output "deployer_role_arn" {
  description = "Role GitHub Actions assumes via OIDC (set as repo variable AWS_DEPLOY_ROLE_ARN)."
  value       = aws_iam_role.deployer.arn
}

output "region" {
  description = "Region of the state bucket."
  value       = var.region
}

output "backend_hcl" {
  description = "Paste into infra/terraform/backend.hcl."
  value       = <<-EOT
    bucket       = "${aws_s3_bucket.state.id}"
    key          = "trustflow/main.tfstate"
    region       = "${var.region}"
    use_lockfile = true
    encrypt      = true
  EOT
}
