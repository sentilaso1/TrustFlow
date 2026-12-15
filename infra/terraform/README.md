# Terraform: lake, catalog, Athena

Provisions the data-lake bucket (zones `landing/ curated/ quarantine/ quality/ manifests/
athena-results/`), a Glue database with a partition-projected `dq_reports` table, an Athena
workgroup with a scan cap, and the Glue ETL execution role.

## Workflow

1. Apply `bootstrap/` once (see its README). It outputs a `backend_hcl` snippet.
2. Save the snippet as `infra/terraform/backend.hcl` (see `backend.hcl.example`; the file is gitignored).
3. Initialise and apply:

```bash
cd infra/terraform
terraform init -backend-config=backend.hcl
terraform plan
terraform apply
```

CI (`.github/workflows/terraform.yml`) runs plan on pull requests and apply from a manual
workflow run in the `production` environment, using OIDC.

## Destroy

```bash
terraform destroy              # lake bucket must be emptied first if it holds objects
```

Then tear down `bootstrap/` last.

## Cost notes

- S3 SSE-S3 only (no KMS), no versioning on the lake; lifecycle rules expire landing (14d),
  quarantine (90d), athena-results (7d), and abort stale multipart uploads.
- Athena is pay-per-scan; the workgroup caps each query at 1 GiB. Glue catalog is free at this size.
- No NAT, DynamoDB, Redshift, Glue jobs or crawlers are created here.
