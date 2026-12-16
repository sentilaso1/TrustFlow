# Architecture Decision Records

This directory documents the core engineering and architectural decisions behind TrustFlow. Every ADR links to the implementing modules and measured observations from runs on real NYC TLC and NYC Open Data records.

| ADR | Title | Status | Date |
| --- | --- | --- | --- |
| [0001](0001-single-source-data-contract.md) | Single declared data contract drives validation, rejection reasons, sensitivity labels, and the data dictionary | Accepted | 2026-12-15 |
| [0002](0002-quarantine-and-three-checkpoint-reconciliation.md) | Quarantine rejected rows with breaking rule IDs and reconcile counts at three checkpoints | Accepted | 2026-12-15 |
| [0003](0003-trip-key-deduplication-and-zstd-parquet.md) | Deterministic SHA-256 `trip_key`, `duplicate_trip_key` rule, and `zstd` curated Parquet | Accepted | 2026-12-15 |
| [0004](0004-stdlib-parquet-footer-reader-in-lambda.md) | Dependency-free Parquet footer reader in the landing-check Lambda | Accepted | 2026-12-15 |
| [0005](0005-glue-standard-execution-and-timeout-cap.md) | AWS Glue `STANDARD` execution class with a 15-minute timeout cap | Accepted | 2026-12-15 |
| [0006](0006-month-level-idempotent-replacement.md) | End-to-end idempotency via month-level replacement across lake, warehouse, and dbt | Accepted | 2026-12-16 |
| [0007](0007-on-demand-redshift-data-api-and-postgres-parity.md) | On-demand Redshift Serverless via Data API paired with PostgreSQL dev/CI parity | Accepted | 2026-12-16 |
| [0008](0008-scd-type-2-with-real-history.md) | SCD Type 2 dimensions: SQL gaps-and-islands for `dim_base` and dbt snapshot for `dim_zone` | Accepted | 2026-12-16 |
| [0009](0009-airflow-3-dual-target-and-non-blocking-observability.md) | Airflow 3 with per-run `local`/`aws` targets and non-blocking observability writes | Accepted | 2026-12-16 |
| [0010](0010-two-plane-terraform-oidc.md) | Two-plane Terraform with S3 native locking and non-escalating GitHub OIDC deploys | Accepted | 2026-12-16 |
