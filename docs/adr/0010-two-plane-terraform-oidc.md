# ADR 0010: Two-Plane Terraform with S3 Native Locking and Non-Escalating GitHub OIDC Deploys

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

Managing AWS infrastructure as code from GitHub Actions introduces three classic operational and security challenges:

1. **The State & Budget Chicken-and-Egg Problem**: Terraform remote state needs an encrypted, versioned S3 bucket before the main stack can initialize, and cost budgets must exist *before* any billable resource is provisioned.
2. **Legacy DynamoDB Lock Overhead**: Traditional Terraform S3 backends required a separate DynamoDB table solely for state locking—adding extra IAM permissions, another resource to bootstrap and tear down, and unnecessary complexity when Terraform `1.10+` supports native S3 conditional-write lockfiles (`use_lockfile = true`).
3. **CI Credential & Privilege-Escalation Risk**: Storing long-lived `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` secrets in GitHub creates static exfiltration risk, while granting a CI OIDC role broad `iam:*` permissions allows a compromised workflow or pull request to attach `AdministratorAccess` or rewrite its own trust policy.

## Decision

Split Terraform into two isolated planes under `infra/terraform/` using Terraform `~> 1.10`:

1. **Bootstrap Plane ([infra/terraform/bootstrap/](../../infra/terraform/bootstrap/README.md), Local State)**:
   - Applied once locally by a human operator; local `terraform.tfstate` is gitignored.
   - Provisions **AWS Budgets first** ([infra/terraform/bootstrap/budgets.tf](../../infra/terraform/bootstrap/budgets.tf)): a `$1` monthly cost budget (50% actual, 100% actual, and 100% forecast email alerts) plus a `$0.01` zero-spend budget alerting on the first cent.
   - Provisions a versioned, `SSE-S3` encrypted, TLS-only S3 state bucket ([infra/terraform/bootstrap/state.tf](../../infra/terraform/bootstrap/state.tf)) configured for **S3 native lockfiles** (`use_lockfile = true`) with 30-day noncurrent version expiration and no DynamoDB table.
   - Provisions the GitHub Actions OIDC provider and the `trustflow-github-deployer` IAM role ([infra/terraform/bootstrap/oidc.tf](../../infra/terraform/bootstrap/oidc.tf)).
2. **Non-Escalating OIDC Deployer Policy**:
   - **Subject Pinning**: Allow `sts:AssumeRoleWithWebIdentity` only for `repo:<owner>/<repo>:pull_request` (plan) and `repo:<owner>/<repo>:environment:production` (apply).
   - **Prefix & Tag Scoping**: Restrict S3, Glue, Athena, Lambda, CloudWatch, EventBridge, SNS, and IAM role/policy actions to `trustflow-*` ARNs (and `Project = trustflow` tags on EC2 security groups).
   - **Anti-Escalation Guardrails**: Restrict `iam:AttachRolePolicy` via `ArnLike` to `arn:aws:iam::<account>:policy/trustflow-*` (`AttachProjectPoliciesOnly`, preventing attachment of `AdministratorAccess`), explicitly `Deny` any mutation of `trustflow-github-deployer` itself (`DenySelfModification`), and explicitly `Deny` deleting or weakening bucket policies/versioning on the Terraform state bucket (`DenyStateBucketAdmin`).
3. **Main Stack ([infra/terraform/](../../infra/terraform/README.md), Remote S3 State)**:
   - Stores remote state at `trustflow/main.tfstate` with `use_lockfile = true` and `encrypt = true`.
   - Validated on every push/PR in [.github/workflows/ci.yml](../../.github/workflows/ci.yml) (`terraform fmt -check` + `terraform validate` across both `bootstrap` and main) and wired for keyless OIDC `plan` on PRs and gated `apply` on `workflow_dispatch` in `production` via [.github/workflows/terraform.yml](../../.github/workflows/terraform.yml).

## Consequences

### Positive

- Zero static AWS credentials stored in GitHub or committed to the repository (enforced continuously by `gitleaks` across full git history).
- Even if a GitHub Actions workflow were compromised, the deployer role cannot modify its own policy/trust, cannot attach AWS-managed admin policies, cannot delete the state bucket, and cannot touch non-`trustflow-*` resources in the AWS account.
- Using Terraform `1.10+` S3 native `.tflock` conditional writes eliminates DynamoDB lock tables completely, keeping the entire bootstrap stack free (first two AWS Budgets are free, IAM is free, and S3 state is a few kilobytes).

### Negative

- The bootstrap plane's small local `terraform.tfstate` must be backed up offline by the account owner (or re-imported if lost), because a stack cannot store its own state bucket inside itself without a manual state migration step.
- Tight prefix/action scoping in `infra/terraform/bootstrap/oidc.tf` means adding a brand-new AWS service family to the main stack requires a deliberate local `terraform apply` in `bootstrap/` to grant the deployer role access—a feature for security, at the cost of an explicit admin step.

## Alternatives Considered

- **Single Terraform root migrating local state into its own S3 bucket**: Rejected because keeping budgets, the state bucket, and the OIDC deployer role in a dedicated `bootstrap/` root cleanly separates human-only admin primitives (`DenySelfModification`, `DenyStateBucketAdmin`) from CI-managed application infrastructure.
- **S3 + DynamoDB state locking**: Rejected because Terraform `1.10+` supports native S3 lockfiles (`use_lockfile = true`), making DynamoDB redundant.
- **Granting `AdministratorAccess` or `PowerUserAccess` to the GitHub OIDC role**: Rejected because overly broad CI roles turn any workflow or dependency vulnerability into full AWS account compromise.

## Evidence

- Bootstrap configuration: [infra/terraform/bootstrap/budgets.tf](../../infra/terraform/bootstrap/budgets.tf), [infra/terraform/bootstrap/state.tf](../../infra/terraform/bootstrap/state.tf), [infra/terraform/bootstrap/oidc.tf](../../infra/terraform/bootstrap/oidc.tf), [infra/terraform/bootstrap/README.md](../../infra/terraform/bootstrap/README.md).
- Main stack & workflows: [infra/terraform/](../../infra/terraform/README.md), [.github/workflows/terraform.yml](../../.github/workflows/terraform.yml), [.github/workflows/ci.yml](../../.github/workflows/ci.yml), [.github/workflows/gitleaks.yml](../../.github/workflows/gitleaks.yml).
- Operational status: Both `bootstrap/` and the main stack (`lake` bucket, Glue Catalog + partition-projected tables, scan-capped Athena workgroup, `landing-check` Lambda, Glue `5.0` job, and CloudWatch/EventBridge/SNS observability) have been applied and verified on AWS with total account spend well under **$1**; executing an end-to-end deploy run from GitHub Actions via OIDC (`.github/workflows/terraform.yml`) is **pending**.
