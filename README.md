# TrustFlow — Contract-Driven AWS Pipeline

TrustFlow ingests NYC TLC trip records (Yellow Taxi and High Volume For-Hire Vehicle, 2024) through a
contract-driven pipeline: S3 landing, a Lambda landing check, a Glue PySpark job that applies a declared data
contract and writes partitioned Parquet plus a quarantine zone, then Redshift Serverless and a dbt star schema
(including SCD2 dimensions). Airflow orchestrates the runs, Terraform provisions the infrastructure with GitHub
OIDC, and CloudWatch plus Grafana provide observability.

## Architecture

```
TLC CloudFront (monthly parquet)
      |  ingest task (Airflow)
      v
s3://<lake>/landing/service=yellow|fhvhv/year=YYYY/month=MM/*.parquet
      |  S3 ObjectCreated event
      v
Lambda "landing-check"  (file name, size, parquet footer schema -> manifest JSON)
      v
Airflow DAG (waits for an OK manifest) -> GlueJobOperator
      v
Glue ETL (PySpark) applying the data contract
   |- accepted -> curated/   (partitioned Parquet)
   |- rejected -> quarantine/ (+ rejection_rule)
   '- dq report -> quality/   (queryable via Athena)
      |  reconciliation: input = accepted + rejected
      v
Redshift Serverless (COPY into staging, idempotent delete-insert)
      v
dbt (dbt-redshift): staging -> dimensions (SCD2 via snapshot) -> fct_trips
      v
CloudWatch metrics/alarms + Grafana dashboards
```

## Status

Phase 2 — Terraform foundation (budget, state, OIDC, lake, catalog, Athena)

### Cost guardrails

- Monthly cost budget (default 1 USD) alerts at 50% and 100% actual and 100% forecast; a zero-spend budget alerts on the first cent.
- Only free or near-free resources: S3 with SSE-S3, IAM, Glue catalog, Athena. No NAT, DynamoDB, KMS keys, Redshift, Glue jobs or crawlers yet.
- State locking uses the S3 native lockfile instead of a DynamoDB table.
- Lifecycle rules expire landing (14d), quarantine (90d) and Athena results (7d); the Athena workgroup caps scans at 1 GiB per query.

## Roadmap

1. Phase 0: environment and repo scaffolding
2. Phase 1: data contract and local PySpark transform
3. Phase 2: Terraform foundation (state bootstrap, data lake, IAM, Glue catalog, Athena)
4. Phase 3: ingestion and Lambda landing check
5. Phase 4: Glue ETL
6. Phase 5: Redshift Serverless load
7. Phase 6: dbt star schema with SCD2
8. Phase 7: Airflow DAGs (monthly and backfill)
9. Phase 8: observability (CloudWatch, Grafana)
10. Phase 9: CI/CD hardening and docs (ADRs, governance)
11. Phase 10: final polish and cost teardown
