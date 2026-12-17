# TrustFlow Architecture Walkthrough

TrustFlow is a contract-driven batch data platform for New York City Taxi and Limousine Commission (NYC TLC) trip records (`yellow` and `fhvhv`) and NYC Open Data For-Hire Vehicle (FHV) base monthly filings (`2v9c-2k7f`). Every pipeline boundary is governed by a single Python data contract ([contract/trip_contract.py](../contract/trip_contract.py)) and three explicit row-count reconciliation checkpoints so that no record is silently dropped, duplicated, or altered in flight.

---

## 1. System Topology

TrustFlow separates infrastructure and execution into three planes—**Data Plane**, **Orchestration & Observability Plane**, and **Control Plane**—and supports two runtime targets (`local` and `aws`) using the same contract, PySpark transform, warehouse SQL loader shape, and dbt project.

```mermaid
flowchart TB
    subgraph Sources["External Public Datasets"]
        TLC["NYC TLC CloudFront<br/>Monthly Parquet (yellow, fhvhv)"]
        SOD["NYC Open Data (2v9c-2k7f)<br/>FHV Base Monthly Filings CSV"]
    end

    subgraph Lake["Data Lake — S3 (aws) / data/lake (local)"]
        LAND["landing/<br/>Raw monthly Parquet (14d TTL)"]
        MAN["manifests/<br/>Landing-check JSON manifests"]
        CUR["curated/<br/>Accepted zstd Parquet by pickup_date"]
        QUAR["quarantine/<br/>Rejected zstd Parquet + rejection_rule (90d TTL)"]
        QUAL["quality/<br/>Per-run dq_report.json"]
        REF["reference/<br/>fhv_base_monthly.csv"]
        RUNS["runs/<br/>Monthly & backfill run_summary.json"]
    end

    subgraph Compute["Validation & Loading"]
        ING["Ingest (ingest/)<br/>Streaming HTTP + size-checked idempotency"]
        LMB["Landing Check (lambda/landing_check/)<br/>Stdlib Thrift Parquet footer validator"]
        GLUE["Contract Transform (glue/)<br/>Glue 5.0 PySpark / Local Spark"]
        ATH["Glue Catalog + Athena<br/>Partition-projected tables (1 GiB scan cap)"]
        LDR["Warehouse Loader (loader/)<br/>Transactional stage + delete-insert + audit"]
    end

    subgraph Warehouse["Analytical Warehouse — Redshift Serverless (aws) / PostgreSQL 16 (local)"]
        RAW["raw.trips, raw.fhv_base_monthly,<br/>raw.load_audit"]
        DBT["dbt Star Schema (dbt/)<br/>Staging -> SCD2 Dims -> Incremental Facts -> Marts"]
        OPS["ops.pipeline_runs, ops.service_runs,<br/>ops.rejections"]
    end

    subgraph Control["Orchestration & Observability"]
        AF["Airflow 3.4.1 (dags/)<br/>LocalExecutor + Deferrable AWS Operators"]
        CW["CloudWatch + EventBridge + SNS<br/>8 Custom Metrics, 6 Alarms, Dashboard"]
        PROM["StatsD Exporter -> Prometheus -> Grafana<br/>Data Quality & Pipeline Ops Dashboards"]
    end

    TLC --> ING --> LAND
    SOD --> ING --> REF
    LAND -->|S3 ObjectCreated / local task| LMB --> MAN
    MAN -->|Checkpoint 1: manifest gate| GLUE
    LAND --> GLUE
    GLUE --> CUR
    GLUE --> QUAR
    GLUE -->|Checkpoint 2: post-write re-read| QUAL
    CUR & QUAR & QUAL -.-> ATH
    CUR & QUAL --> LDR
    REF --> LDR
    LDR --> RAW
    RAW --> DBT
    AF -.->|orchestrates| ING & GLUE & LDR & DBT
    AF -->|Checkpoint 3: audit vs fct_trips| RUNS
    AF -.->|best-effort write| OPS
    AF -.->|StatsD| PROM
    OPS & DBT -.-> PROM
    GLUE -.->|best-effort PutMetricData| CW
    LMB -.-> CW
```

### Target Parity (`local` vs `aws`)

| Capability | `target="local"` (Dev & CI) | `target="aws"` (Cloud) | Shared Code |
| --- | --- | --- | --- |
| Object storage | `data/lake/` on host/container disk | `s3://trustflow-lake-<account>-<region>/` | `glue/storage.py`, `dags/trustflow_common/paths.py` |
| Landing gate | Inline Python task (`run_local_landing_check`) | S3-triggered `arm64` Lambda + `S3KeySensor` (deferrable) | `lambda/landing_check/handler.py`, `parquet_footer.py` |
| Contract ETL | Local PySpark 3.5 (`LocalStorage`) | AWS Glue 5.0 (`2 x G.1X`, `STANDARD`, `S3Storage`) | `contract/trip_contract.py`, `glue/transform.py`, `glue/job.py` |
| Ad-hoc lake SQL | PySpark / DuckDB / local scripts | Glue Data Catalog (partition projection) + Athena | `infra/terraform/glue.tf`, `infra/terraform/athena.tf` |
| Warehouse load | PostgreSQL 16 (`psycopg` v3 `COPY FROM STDIN`) | Redshift Serverless (`BatchExecuteStatement` Data API `COPY`) | `loader/load.py`, `loader/schema.py` |
| Star schema | `dbt-postgres` (`--target postgres`) | `dbt-redshift` (`--target redshift`, full-year 2024 run: 144 nodes in 8 min 3 s) | `dbt/models/`, `dbt/snapshots/`, `dbt/seeds/` |
| Observability | `ops.*` tables + StatsD + Prometheus + Grafana | CloudWatch custom metrics/alarms + EventBridge + SNS | `loader/ops.py`, `glue/metrics.py` |

---

## 2. Data Lake Zones and Retention Policy

The S3 lake bucket ([infra/terraform/s3.tf](../infra/terraform/s3.tf)) disables S3 object versioning intentionally: month partitions are overwritten in place on reruns, so keeping noncurrent versions of multi-hundred-megabyte Parquet files would accumulate unnecessary storage charges. Retention is enforced per key prefix via S3 Lifecycle rules.

| Zone Prefix | Key Pattern | Format | Retention | Purpose |
| --- | --- | --- | --- | --- |
| `landing/` | `landing/service=<svc>/year=YYYY/month=MM/<svc>_tripdata_YYYY-MM.parquet` | Raw Parquet | **14 days** (`var.landing_retention_days`) | Transient staging area for raw monthly files streamed from NYC TLC. Once validated into `curated/` and `quarantine/`, raw files need not stay permanently. |
| `manifests/` | `manifests/service=<svc>/year=YYYY/month=MM/manifest.json` | JSON | Indefinite | Gate artifact produced by `landing-check` recording `ACCEPTED` or `REJECTED` status, footer row count, row-group count, object size, ETag, and contract digest. |
| `curated/` | `curated/service=<svc>/year=YYYY/month=MM/pickup_date=YYYY-MM-DD/*.parquet` | Parquet (`zstd`) | Indefinite | Canonical accepted trip rows partitioned by `pickup_date`. Excludes `confidential` columns (`driver_pay`). Registered in Glue Catalog as `curated_trips`. |
| `quarantine/` | `quarantine/service=<svc>/year=YYYY/month=MM/*.parquet` | Parquet (`zstd`) | **90 days** | Canonical rejected trip rows annotated with `trip_key` and `rejection_rule`. Retained long enough for root-cause inspection in Athena (`quarantine_trips`). |
| `quality/` | `quality/service=<svc>/year=YYYY/month=MM/dq_report.json` | Single-line JSON | Indefinite | Authoritative per-run data-quality and post-write reconciliation report. Queried directly by Athena (`dq_reports`) and read by the warehouse loader. |
| `reference/` | `reference/fhv_base_monthly/fhv_base_monthly.csv` | UTF-8 CSV | Indefinite | Monthly FHV base aggregate filings from NYC Open Data (`2v9c-2k7f`), backing `dim_base` and `fct_base_monthly_activity`. |
| `runs/` | `runs/year=YYYY/month=MM/run_summary.json` | JSON | Indefinite | End-to-end Airflow run timings and four-stage row counts (`input`, `accepted`, `loaded`, `fct_trips`), plus `runs/backfill_2024/backfill_summary.json`. |
| `artifacts/glue/` | `artifacts/glue/glue_entry.py`, `artifacts/glue/trustflow_lib.zip` | Python / ZIP | Indefinite | Deterministic Glue entrypoint and packaged `contract/` + `glue/` library archive uploaded by Terraform. |
| `athena-results/` | `athena-results/*` | CSV / Metadata | **7 days** | Scratch query output location enforced by the `trustflow` Athena workgroup. |
| *(bucket-wide)* | `*` (incomplete multipart uploads) | Multipart parts | **1 day** | Aborts orphaned multipart uploads automatically after 24 hours. |

### Zero-Crawler Glue Data Catalog

All three Glue Data Catalog tables (`dq_reports`, `curated_trips`, and `quarantine_trips` in [infra/terraform/glue.tf](../infra/terraform/glue.tf)) use **Athena Partition Projection** (`projection.enabled = true`). New service, year, month, and `pickup_date` partitions become queryable in Athena the moment S3 objects are written, eliminating Glue Crawler DPU charges and catalog synchronization lag. Because `curated/` and `quarantine/` Parquet files store `service` as a physical column and Hive forbids sharing a name between a data column and a partition key, the catalog maps the `service=<x>/` directory prefix to partition column `svc`.

---

## 3. Stage-by-Stage Data Flow

### Stage 1: Streaming Ingestion (`ingest/`)

- **Trip files ([ingest/tlc.py](../ingest/tlc.py))**: Streams `https://d37ci6vzurychx.cloudfront.net/trip-data/<service>_tripdata_YYYY-MM.parquet` in 1 MiB chunks (`_STREAM_CHUNK_BYTES`) directly into `s3.upload_fileobj` (or an atomic temporary file locally). It validates trailing/leading Parquet magic bytes (`PAR1`) and matches bytes transferred against HTTP `Content-Length`. Before downloading, it compares the remote `Content-Length` against an S3 `HeadObject` (or local file stat) and returns `status="SKIPPED"` if an object of identical byte length already exists (`force=True` overrides). On AWS, the 49,961,641-byte `yellow` `2024-01` file streamed to S3 in **43 s**, and an immediate rerun returned `SKIPPED`.
- **FHV base filings ([ingest/fhv_bases.py](../ingest/fhv_bases.py))**: Downloads the full CSV export of NYC Open Data dataset `2v9c-2k7f`, verifies the exact 9-column header and non-zero row count, and writes `reference/fhv_base_monthly/fhv_base_monthly.csv`. Because the Socrata endpoint returned HTTP 403 to requests originating from Vietnam, the dataset is fetched from AWS (`us-east-1` CloudShell or `target="aws"` in `trustflow_reference`) directly into `s3://<lake>/reference/`.

### Stage 2: S3-Triggered Landing Check (`lambda/landing_check/`)

When a `.parquet` object lands under `landing/`, S3 invokes `trustflow-landing-check` (`python3.12`, `arm64`, `256 MB` RAM, `60 s` timeout; [infra/terraform/lambda.tf](../infra/terraform/lambda.tf)). Locally, Airflow calls `build_manifest` against a local file-range reader.

1. **Key & Size Validation**: `parse_landing_key` enforces `landing/service=<svc>/year=YYYY/month=MM/<svc>_tripdata_YYYY-MM.parquet`, ensuring the filename matches its Hive directory coordinates and does not exceed `MAX_OBJECT_BYTES` (default 2 GiB).
2. **Ranged Parquet Footer Decode**: Rather than bundling a ~100+ MB native `pyarrow` layer or downloading multi-hundred-megabyte files into `/tmp`, [lambda/landing_check/parquet_footer.py](../lambda/landing_check/parquet_footer.py) performs two byte-range `GetObject` calls: the final 8 bytes (`<4-byte footer length><PAR1>`) followed by the exact Thrift Compact Protocol `FileMetaData` byte slice.
3. **Schema & Row Count Extraction**: Decodes `num_rows`, `row_groups`, `created_by`, and leaf column types (`_PHYSICAL_TYPES`, `LogicalType`, and legacy `ConvertedType`), mapping them to Spark SQL types and comparing every expected column in `contract.trip_contract.columns_for(service)`.
4. **Manifest Emission**: Writes `manifests/service=<svc>/year=YYYY/month=MM/manifest.json` with `status: "ACCEPTED"` (or `"REJECTED"` plus `reasons`) and a deterministic `contract_version` SHA-256 digest. On real data, the 19-column `yellow` and 24-column `fhvhv` schemas matched the contract 100%; on AWS Lambda, `yellow` `2024-01` (`2,964,624` rows across 3 row groups) completed in **1.4 s** using **95 MB** of memory.

### Stage 3: Contract Validation & Lake Write (`contract/` + `glue/`)

The PySpark job ([glue/job.py](../glue/job.py), [glue/transform.py](../glue/transform.py)) runs identically on AWS Glue 5.0 (`2 x G.1X`, `STANDARD` execution class, `15`-minute timeout) and local Docker Spark:

1. **Checkpoint 1 — Manifest Gate**: `_load_accepted_manifest` reads `manifest.json` before touching Parquet data. Missing JSON, non-`ACCEPTED` status, or an invalid `num_rows` aborts the job immediately with `ManifestNotReadyError`.
2. **Canonical Normalization & Sensitivity Filtering**: `normalize()` maps service-specific columns into the 12 canonical trip columns in UTC (`spark.sql.session.timeZone = UTC`). Columns marked `confidential` in the contract (`driver_pay` in `fhvhv`) are excluded from the canonical projection so they never enter `curated/` or the warehouse.
3. **Surrogate Key & Pure-Catalyst Rule Compilation**: Computes `trip_key` via `sha2(concat_ws('|', service, pickup_ts, dropoff_ts, pu_location_id, do_location_id, vendor_code, fare_amount, total_amount), 256)`. Compiles all 15 contract rules into native Spark SQL Catalyst expressions (zero Python UDF serialization overhead), including a deterministic `Window.partitionBy("trip_key")` ordering check for `duplicate_trip_key`. Each row receives the first failing `rule_id` in precedence order (or `NULL` if valid).
4. **Partitioned Zstandard Output**: Overwrites the target month directory (`curated/service=<svc>/year=YYYY/month=MM`, partitioned within the month by `pickup_date`) and `quarantine/service=<svc>/year=YYYY/month=MM` using `zstd` compression—cutting `fhvhv` `2024-01` curated output from **1.5 GB** (`snappy`) to **922 MB** (`zstd`) with no runtime penalty.
5. **Checkpoint 2 — Post-Write Storage Reconciliation**: Re-reads both written Parquet directories from storage (`spark.read.schema(...).parquet(...)`) and verifies:
   `written_accepted + written_rejected == manifest.num_rows == input_rows`, `written_accepted == accepted_rows`, and `written_rejected == rejected_rows`. Any mismatch raises `ReconciliationError` before `dq_report.json` is written.
6. **DQ Report & Metrics**: Writes `quality/service=<svc>/year=YYYY/month=MM/dq_report.json` and best-effort publishes `AcceptRate`, `InputRows`, `RejectedRows`, and `RunDurationSeconds` to CloudWatch (`TrustFlow` namespace).

### Stage 4: Transactional Warehouse Load (`loader/`)

[loader/load.py](../loader/load.py) loads one `(service, year, month)` slice at a time into `raw.trips` (DDL generated directly from `CANONICAL_COLUMNS` in [loader/schema.py](../loader/schema.py)) using `written_accepted_rows` from `dq_report.json` as the expected count:

- **PostgreSQL Backend (`PostgresBackend`)**: Streams curated Parquet batches via `pyarrow.dataset` (`batch_size = 65,536`) into a session-scoped `TEMP TABLE stage_trips ON COMMIT DROP` using `psycopg` v3 `COPY ... FROM STDIN`. Inside a single database transaction, it executes `DELETE FROM raw.trips WHERE service = %s AND source_year = %s AND source_month = %s`, `INSERT INTO raw.trips SELECT ... FROM stage_trips`, counts the resulting partition rows, verifies `rows_loaded == expected_rows`, and inserts a `SUCCEEDED` row into `raw.load_audit`. On yellow `2024-01`, **2,926,133** rows loaded in **52–61 s**, and reruns replaced the month with zero duplicates.
- **Redshift Serverless Backend (`RedshiftDataApiBackend`)**: Submits the identical SQL shape over HTTPS via `redshift-data:BatchExecuteStatement` (`CREATE TEMP TABLE stage_trips` -> `COPY stage_trips FROM 's3://.../curated/...' IAM_ROLE '...' FORMAT AS PARQUET` -> `DELETE` target month -> `INSERT` from `stage_trips` -> `INSERT INTO raw.load_audit` -> final count `SELECT`), requiring no JDBC/ODBC driver, no VPC ingress, and no database password. Because `BatchExecuteStatement` auto-commits at the end of a batch, a post-batch count mismatch triggers `redshift_compensating_batch_sql` to delete the slice, clear the optimistic audit entry, and write a `FAILED` row to `raw.load_audit`.

### Stage 5: Dimensional Modeling (`dbt/`)

The dbt project ([dbt/](../dbt/dbt_project.yml)) runs unchanged against both `postgres` and `redshift` targets (**144 nodes** passing on PostgreSQL):

- **Staging (`staging` schema, views)**: `stg_trips` (computes `trip_duration_minutes`, normalizes types), `stg_zones` (reads `zone_snapshot`), and `stg_fhv_base_monthly` (normalizes monthly base filings to `month_start` dates).
- **Dimensions (`marts` schema, tables)**:
  - `dim_date`: Portable SQL calendar covering `2015-01-01` through `2030-12-31`.
  - `dim_vendor` and `dim_payment_type`: Built from version-controlled seeds (`dbt/seeds/`).
  - `dim_zone`: SCD Type 2 built over `dbt/snapshots/zone_snapshot.sql` (`strategy='check'` on `borough`, `zone_name`, `service_zone`). Version 1 per `location_id` backdates `valid_from` to `1900-01-01` so historical trips match `[valid_from, valid_to)`. Because every archived TLC zone lookup from `2024-04` to `2026-11` was byte-for-byte identical, `dim_zone` holds 1 version per zone in production data while its multi-version SCD2 join behavior is verified by a fixture-based dbt unit test.
  - `dim_base`: SCD Type 2 derived directly in SQL ([dbt/models/marts/dim_base.sql](../dbt/models/marts/dim_base.sql)) via gaps-and-islands window logic over 11 years (`2015-01..2026-08`) of NYC FHV base filings. Missing filing months do not trigger spurious version splits; across **1,129** bases it produces **1,150** versions, capturing **21** bases with genuine name or DBA changes in `2019–2020`.
- **Facts & Analytical Marts (`marts` schema, tables)**:
  - `fct_trips`: Incremental table (`incremental_strategy='delete+insert'`, `unique_key=['service', 'source_year', 'source_month']`, `on_schema_change='fail'`; Redshift adds `dist='trip_key'` and `sort=['service', 'pickup_date']`). Uses a `max(loaded_at)` watermark subquery so no-op reruns insert **0 rows**, while reloaded months replace their `(service, source_year, source_month)` slice cleanly. Joins pickup and dropoff zones as-of `pickup_ts` (`pickup_ts >= valid_from AND pickup_ts < valid_to`).
  - `fct_base_monthly_activity`: **60,881** base-month activity rows (`2015-01..2026-08`) with `trips_per_vehicle`, joined as-of `month_start` to `dim_base`.
  - `mart_daily_zone_trips`: Daily trip counts, total revenue, average fare, and average trip duration by service and pickup zone.
  - `mart_base_name_history`: **21** rows auditing every FHV base rename or DBA transition alongside its effective month.

### Stage 6: Orchestration & End-to-End Reconciliation (`dags/`)

Three Airflow 3.4.1 DAGs coordinate execution ([infra/docker-compose.yml](../infra/docker-compose.yml), `LocalExecutor` + `triggerer`):

1. **`trustflow_reference` ([dags/trustflow_reference.py](../dags/trustflow_reference.py))**: Fetches/stages FHV base filings, loads `raw.fhv_base_monthly`, runs `dbt seed` and `dbt snapshot`, and builds all dimensions plus `fct_base_monthly_activity` and `mart_base_name_history`.
2. **`trustflow_monthly` ([dags/trustflow_monthly.py](../dags/trustflow_monthly.py))**: Parameterized per run (`target: local|aws`, `service: yellow|fhvhv|both`, `year`, `month`, `force_ingest`). Maps across selected services, routes through either local tasks (`landing_check` -> `transform_local`) or deferrable AWS tasks (`S3KeySensor` -> `check_manifest` -> `GlueJobOperator`), loads the warehouse, runs `dbt build` (auto-bootstrapping reference seeds/snapshots locally if absent), executes **Checkpoint 3** (`reconcile_marts` comparing `dq_report.written_accepted_rows == raw.load_audit.rows_loaded == COUNT(marts.fct_trips)`), writes `runs/year=YYYY/month=MM/run_summary.json`, and best-effort records `ops.*` rows. On `yellow` `2024-01` locally, the end-to-end DAG completed in **192 s**.
3. **`trustflow_backfill_2024` ([dags/trustflow_backfill_2024.py](../dags/trustflow_backfill_2024.py))**: Orchestrates multi-month 2024 runs via `TriggerDagRunOperator` capped at `MAX_CONCURRENT_MONTHS = 2` and writes a consolidated `backfill_summary.json`.

---

## 4. Failure Modes, Blast Radius, and Recovery

| Stage / Component | Failure Condition | Detection Mechanism | Immediate Behavior & State Left Behind | Recovery Action |
| --- | --- | --- | --- | --- |
| **Ingest** (`ingest/tlc.py`) | Upstream HTTP error, truncated stream, or non-`PAR1` payload | `Content-Length` mismatch or magic-byte check | Local temp file unlinked or S3 upload aborted; `landing/` holds no corrupt final object (incomplete S3 multipart parts expire in 1 day). Airflow retries up to 2 times with exponential backoff. | Re-trigger `trustflow_monthly` once upstream recovers. |
| **Landing Check** (`lambda/landing_check/`) | Corrupt Parquet footer, object > `2 GiB`, or source schema drift vs `contract/trip_contract.py` | Thrift footer parser / schema diff in `build_manifest`; CloudWatch alarm `trustflow-landing-check-errors` on unhandled exceptions | Lambda writes `manifest.json` with `status: "REJECTED"` and structured `reasons` (`missing_columns`, `type_mismatches`, `unexpected_columns`). No downstream job starts. | Inspect `manifest.json`; update the contract (if legitimate TLC schema evolution) or replace the bad landing file with `force_ingest=true`. |
| **Glue / Spark Transform** (`glue/job.py`) | Missing or `REJECTED` manifest; or post-write storage count mismatch (`written_accepted + written_rejected != expected_rows`) | `ManifestNotReadyError` (pre-read) or `ReconciliationError` (post-write re-read) | Job fails **before** writing `quality/.../dq_report.json`. EventBridge rule `trustflow-glue-job-failed` fires an SNS email alert on AWS. Warehouse loader refuses to run without a matching `dq_report.json`. | Fix root cause and rerun the month; `mode("overwrite")` cleanly replaces `curated/` and `quarantine/` for that `(service, year, month)`. |
| **Glue Compute Capacity** (`infra/terraform/glue_job.tf`) | Runaway Spark shuffle or stalled cluster allocation | `timeout = 15` minutes (`max_retries = 0`) + CloudWatch alarm `trustflow-<svc>-run-duration-high` (`> 600 s`) | AWS Glue terminates the run at 15 minutes (`30 DPU-minutes` max at `2 x G.1X`), preventing unbounded DPU billing such as the observed 25-minute `FLEX` `PENDING_EXECUTION` incident. | Investigate Glue driver logs under `/aws-glue/jobs/*` and re-trigger. |
| **Data Quality Degradation** (`glue/metrics.py`) | Sudden spike in quarantined rows (e.g., upstream meter bug) | CloudWatch alarm `trustflow-<svc>-accept-rate-low` when `AcceptRate < 0.95` | Pipeline still reconciles and quarantines bad rows with `rejection_rule` without polluting `curated/`, while notifying operators via SNS email and surfacing rule breakdowns in Athena / Grafana. | Query `quarantine_trips` or `ops.rejections` by `rejection_rule` to inspect offending records. |
| **Warehouse Loader** (`loader/load.py`) | Staging interruption, network drop, or loaded count != `dq_report.written_accepted_rows` | `LoadReconciliationError` / `RedshiftDataApiError` inside `load_month` | **PostgreSQL**: transaction rolls back (`raw.trips` retains its prior committed month state) and a separate transaction records `status = 'FAILED'` in `raw.load_audit`. **Redshift**: compensating batch deletes the partial slice and logs `FAILED` in `raw.load_audit`. | Re-trigger `load` (or the monthly DAG); transactional `DELETE + INSERT` replaces the month atomically. |
| **dbt Build & Marts Reconciliation** (`dbt/`, `reconcile_marts`) | `on_schema_change='fail'`, dbt schema/relationship test failure, or `fct_trips` count mismatch vs `raw.load_audit` | Non-zero `dbt build` exit code or `reconcile_marts` exception | DAG halts before `publish_run_summary` marks the run healthy; Airflow `on_failure_callback` logs structured failure context. | Resolve model/seed issue and rerun; `fct_trips` `delete+insert` on `(service, source_year, source_month)` is idempotent. |
| **Observability Sink** (`glue/metrics.py`, `loader/ops.py`) | CloudWatch `PutMetricData` error or transient `ops.*` table write failure | Caught inside `try / except` with `logger.warning` / `logger.exception` | Data run **succeeds**—telemetry sinks are isolated so monitoring hiccups never fail a reconciled data load. `run_summary.json` and `dq_report.json` remain on the lake. | Run `make obs-backfill` (`scripts/backfill_ops_history.py`) to replay `ops.*` tables from lake JSON artifacts. |

---

## 5. Security and Governance Model

### Two-Plane Terraform & Non-Escalating GitHub OIDC

Infrastructure is split into two Terraform configurations ([ADR 0010](adr/0010-two-plane-terraform-oidc.md)):

1. **Bootstrap Plane ([infra/terraform/bootstrap/](../infra/terraform/bootstrap/README.md))**: Applied once locally with administrator credentials and gitignored local state. Creates AWS Budgets first (`$1` monthly cost budget with 50%/100% actual + 100% forecasted email alerts, plus a `$0.01` zero-spend budget), a versioned TLS-only S3 state bucket using Terraform's native S3 lockfile (`use_lockfile = true`, no DynamoDB table), and the GitHub Actions OIDC provider plus `trustflow-github-deployer` IAM role.
2. **Main Stack ([infra/terraform/](../infra/terraform/README.md))**: Uses remote state in the bootstrap bucket and can be planned on pull requests and applied from the `production` GitHub Environment via OIDC ([.github/workflows/terraform.yml](../.github/workflows/terraform.yml)) with **zero long-lived AWS access keys stored in GitHub**.

The `trustflow-github-deployer` role ([infra/terraform/bootstrap/oidc.tf](../infra/terraform/bootstrap/oidc.tf)) enforces strict blast-radius boundaries:
- **OIDC Subject Pinning**: Trust policy restricts `sts:AssumeRoleWithWebIdentity` to `aud = sts.amazonaws.com` and `sub` matching only `repo:<owner>/<repo>:pull_request` or `repo:<owner>/<repo>:environment:production`.
- **Prefix & Tag Scoping**: Resource mutations are restricted to `trustflow-*` ARNs (or `Project = trustflow` request/resource tags for EC2 security groups).
- **No Privilege Escalation**: `AttachProjectPoliciesOnly` restricts `iam:AttachRolePolicy` via `ArnLike` to policies under `arn:aws:iam::<account>:policy/trustflow-*` (blocking `AdministratorAccess` or other AWS-managed policies), `DenySelfModification` explicitly denies any policy/trust/boundary edit on `trustflow-github-deployer` itself, and `DenyStateBucketAdmin` blocks CI from deleting or weakening the Terraform state bucket.

### Least-Privilege Runtime IAM Roles

Every AWS service component runs under a dedicated IAM role with `aws:SourceAccount` confused-deputy conditions and prefix-scoped permissions:

| Role | Service Principal | Allowed S3 Prefixes | Additional Scoped Permissions |
| --- | --- | --- | --- |
| `trustflow-landing-check` | `lambda.amazonaws.com` | Read `landing/*`; Write `manifests/*`; List `landing/*`, `manifests/*` | `logs:CreateLogStream`, `logs:PutLogEvents` on `/aws/lambda/trustflow-landing-check:*` only |
| `trustflow-glue-etl` | `glue.amazonaws.com` | Read `landing/*`, `manifests/*`, `artifacts/glue/*`; Read/Write/Delete `curated/*`, `quarantine/*`, `quality/*` | Glue Catalog access on `trustflow` database only; logs under `/aws-glue/*`; `cloudwatch:PutMetricData` conditioned on `cloudwatch:namespace == "TrustFlow"` |
| `trustflow-redshift-copy` *(created only when `enable_redshift=true`)* | `redshift.amazonaws.com`, `redshift-serverless.amazonaws.com` | Read-only (`s3:GetObject`, `s3:ListBucket`) on `curated/*` and `reference/*` | None (cannot read `landing/`, `quarantine/`, or `confidential` raw fields) |

### Encryption, Network Isolation, and Credential Hygiene

- **Bucket Hardening & TLS-Only Transport**: Both the Terraform state bucket and the data lake bucket enforce `BucketOwnerEnforced` (ACLs disabled), all four `aws_s3_bucket_public_access_block` settings (`true`), default `AES256` (`SSE-S3`) encryption at rest, and an explicit bucket policy denying `s3:*` whenever `aws:SecureTransport` is `false`.
- **No Public Endpoints or Stored Warehouse Passwords**: Lambda runs outside a VPC (requiring zero NAT Gateways). When Redshift Serverless is enabled ([infra/terraform/redshift.tf](../infra/terraform/redshift.tf)), the workgroup sets `publicly_accessible = false`, attaches a security group with **zero inbound rules**, and omits `admin_username` and `admin_user_password` entirely—no database password exists in code, environment files, or Terraform state. All queries and `COPY` commands authenticate with short-lived IAM credentials through the Redshift Data API, bounded by `max_capacity = 8` RPUs and a `4` RPU-hour daily usage limit with `breach_action = "deactivate"`.
- **Secret Scanning & Sensitivity Governance**: `.env`, `backend.hcl`, and `*.tfstate` are gitignored, and `gitleaks` scans the full repository commit history on pre-commit and in GitHub Actions ([.github/workflows/gitleaks.yml](../.github/workflows/gitleaks.yml)). Every raw and canonical column carries a mandatory sensitivity classification (`public`, `internal`, or `confidential`) in [contract/trip_contract.py](../contract/trip_contract.py); `confidential` compensation fields (`driver_pay`) are stripped prior to `curated/`, and `python -m contract --check` fails CI if [docs/governance/DATA_DICTIONARY.md](governance/DATA_DICTIONARY.md) ever drifts from the contract.
