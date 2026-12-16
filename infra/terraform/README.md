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

## Redshift (on demand)

An optional Redshift Serverless warehouse lives in `redshift.tf`. It is off by default
(`enable_redshift = false`), so a normal apply creates nothing. Turn it on only for a real load:

```bash
terraform apply -var enable_redshift=true
# ... load / query through the Redshift Data API ...
terraform apply -var enable_redshift=false      # destroy it right after
```

Guards:

- **Max RPU** (`redshift_max_rpu`, default 8) caps autoscaling, so one heavy query cannot scale compute up.
- **Daily usage limit** (`redshift_daily_rpu_hours_limit`, default 4) uses breach action `deactivate`, which stops compute when the budget is spent.
- **No public access**: `publicly_accessible = false` and a security group with no ingress rules.
- **Data API only**: no admin user or password is configured; callers authenticate with IAM
  (`redshift-serverless:GetCredentials`) and the Data API needs no network ingress.
- The COPY role is read-only on `curated/*` in the lake bucket.
- The default VPC must have subnets in at least 3 Availability Zones (checked by a precondition).

Cost: idle Serverless compute is not billed, but storage and any RPU-seconds are. Check the
current Redshift Serverless pricing and free-trial terms before enabling it.

## Cost notes

- S3 SSE-S3 only (no KMS), no versioning on the lake; lifecycle rules expire landing (14d),
  quarantine (90d), athena-results (7d), and abort stale multipart uploads.
- Athena is pay-per-scan; the workgroup caps each query at 1 GiB. Glue catalog is free at this size.
- No NAT, DynamoDB, Glue crawlers or (by default) Redshift are created here.
