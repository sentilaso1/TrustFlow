# Bootstrap

One-time setup applied locally with admin credentials and **local state**. It creates:

- budgets: a monthly cost budget and a zero-spend budget, emailing `alert_emails`
- the S3 remote-state bucket (versioned, SSE-S3, TLS-only; locking via S3 native lockfile)
- the GitHub OIDC provider and the `trustflow-github-deployer` role used by CI

```bash
cd infra/terraform/bootstrap
cp terraform.tfvars.example terraform.tfvars   # edit alert_emails
terraform init
terraform apply
terraform output -raw backend_hcl > ../backend.hcl
```

Then set these GitHub repository variables: `AWS_REGION`, `AWS_DEPLOY_ROLE_ARN`
(`deployer_role_arn` output), `TF_STATE_BUCKET` (`state_bucket` output). Confirm the budget
subscription emails sent by AWS.

The local `terraform.tfstate` here is gitignored; keep it safe, or re-import resources if lost.
Everything here is free or near-free (S3 storage of a few KB, IAM, Budgets: first two budgets free).

Teardown: destroy the main config first, empty the state bucket (including versions), then
`terraform destroy` here.
