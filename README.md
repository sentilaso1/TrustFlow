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

## Data model

Two fact tables and their dimensions (dbt, portable across PostgreSQL and Redshift):

- `fct_trips` (grain: one trip) with `dim_zone` (SCD2 from a dbt snapshot), `dim_vendor`, `dim_payment_type`, `dim_date`.
- `fct_base_monthly_activity` (grain: base x month) with `dim_base` and `dim_date`. `dim_base` is an SCD2 built in SQL
  from the public NYC FHV Base Aggregate Report, which already carries each base's name and DBA per month, so no
  snapshot is needed; `mart_base_name_history` lists the bases whose name or DBA changed.

Load the reference file with `python -m ingest.fhv_bases --bucket NAME` (the Socrata API can answer 403 outside
AWS us-east-1) and `python -m loader --backend postgres|redshift --dataset fhv_bases`.

## Status

Phase 8 — observability

## Dashboards

Start the local observability stack (StatsD exporter, Prometheus, and Grafana) and backfill warehouse `ops.*` tables from existing `data/lake` run artifacts:

```bash
make obs-up
make obs-backfill
```

- **Grafana** (`http://localhost:3000`, sign in with `GRAFANA_USER` / `GRAFANA_PASSWORD` from `.env`):
  - **TrustFlow — Data Quality**: latest per-service contract accept rate, rows ingested on the last run, end-to-end reconciliation status (`✓` / `✗`), monthly accept-rate time series, rule-level rejection bar charts (`ops.rejections`, latest month and all months), per-run row comparison (`input` vs `accepted` vs `loaded` vs `fct_trips`), last 20 runs table (`ops.pipeline_runs`), plus daily trip volumes and top 10 pickup zones from `marts.mart_daily_zone_trips`.
  - **TrustFlow — Pipeline Operations**: per-run stacked stage durations (`ingest`, `transform`, `load`, `dbt_build`, `reconcile`), total runtime trend across runs, and live Airflow StatsD/Prometheus panels (DAG run duration, task finish counts by state, scheduler heartbeat, and task p99 duration).
- **Prometheus** (`http://localhost:9090`, 15-day local TSDB retention): scrapes `statsd-exporter` for labelled Airflow 3 runtime metrics.

## Run it locally

1. Copy `.env.example` to `.env` and adjust `POSTGRES_PASSWORD` / `AIRFLOW_ADMIN_PASSWORD` if desired.
2. Build and start PostgreSQL plus the Airflow 3.4.1 stack:
   ```bash
   make airflow-up
   ```
3. Open `http://localhost:8088` and sign in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
4. Trigger `trustflow_monthly` from the UI or CLI with a run configuration (downloads from NYC TLC into `data/lake/landing/`, or reuses a pre-seeded Parquet file):
   ```bash
   make run-month TARGET=local SERVICES=both YEAR=2024 MONTH=1
   ```
   Or trigger a multi-month 2024 backfill (capped at 2 concurrent months):
   ```bash
   make backfill-2024 TARGET=local SERVICES=both
   ```
5. Stop the stack when finished:
   ```bash
   make airflow-down
   ```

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
