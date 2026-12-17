# TrustFlow

**Contract-driven batch data platform on AWS and Docker where every input row is validated, reconciled across three checkpoints, and accounted for end to end.**

[![CI](https://github.com/sentilaso1/TrustFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/sentilaso1/TrustFlow/actions/workflows/ci.yml)
[![gitleaks](https://github.com/sentilaso1/TrustFlow/actions/workflows/gitleaks.yml/badge.svg)](https://github.com/sentilaso1/TrustFlow/actions/workflows/gitleaks.yml)

## Why TrustFlow

Public mobility feeds look clean until millions of real rows hit production: negative meter adjustments, dropoffs stamped before pickups, stuck 24-hour meters, and exact-duplicate dispatches appear in every monthly slice. Pipelines that silently filter bad records with `WHERE` clauses cannot tell genuine data-quality rejections apart from partial reads or truncated loads, while pipelines that abort on a single bad row never ship analytics. TrustFlow treats data trust as an accounting invariant: a single Python contract drives schema checks, sensitivity filtering, rule evaluation, warehouse DDL, and generated documentation, routing bad rows to an auditable quarantine zone with their breaking rule ID while verifying `input = accepted + quarantined` and `accepted = loaded = fct_trips` on every run.

## Architecture

See [docs/architecture.md](docs/architecture.md) for the full technical walkthrough (lake zones, retention rules, failure modes, and IAM security boundaries).

```mermaid
flowchart LR
    TLC["NYC TLC &<br/>NYC Open Data"] --> ING["Streaming Ingest<br/>(HTTP -> S3 / Local)"]
    ING --> LAND["S3 landing/<br/>(14d retention)"]
    LAND -->|S3 ObjectCreated| LMB["Lambda landing-check<br/>(arm64, stdlib Thrift footer)"]
    LMB --> MAN["manifests/<br/>manifest.json"]
    MAN -->|Checkpoint 1| GLUE["AWS Glue 5.0 PySpark<br/>(Data Contract, 2x G.1X)"]
    LAND --> GLUE
    GLUE --> CUR["curated/<br/>(zstd Parquet by pickup_date)"]
    GLUE --> QUAR["quarantine/<br/>(+ rejection_rule, 90d)"]
    GLUE -->|Checkpoint 2| QUAL["quality/<br/>dq_report.json -> Athena"]
    CUR & QUAL --> LDR["Warehouse Loader<br/>(stage + delete-insert + audit)"]
    LDR --> WH[("Redshift Serverless<br/>(PostgreSQL 16 locally)")]
    WH --> DBT["dbt Star Schema<br/>(SCD2 dims + incremental facts)"]
    DBT -->|Checkpoint 3| MARTS["Analytical Marts<br/>(fct_trips, marts.*)"]

    AF["Airflow 3.4.1<br/>(local & aws targets)"] -.->|orchestrates| ING & GLUE & LDR & DBT
    GLUE & LMB -.-> CW["CloudWatch Metrics,<br/>Alarms & EventBridge"]
    AF & WH -.-> GRAF["StatsD -> Prometheus<br/>& Grafana Dashboards"]
```

## Highlights

- **Single-source data contract ([contract/trip_contract.py](contract/trip_contract.py))**: Pure-stdlib Python contract defines schemas (19 `yellow` columns, 24 `fhvhv` columns — 100% match against real 2024 Parquet files), 15 ordered validation rules, sensitivity labels (`public`, `internal`, `confidential` — stripping `driver_pay` before `curated/`), warehouse DDL, and [docs/governance/DATA_DICTIONARY.md](docs/governance/DATA_DICTIONARY.md) enforced by CI drift checks.
- **Dependency-free Parquet footer Lambda ([lambda/landing_check/](lambda/landing_check/parquet_footer.py))**: Custom stdlib Thrift Compact Protocol reader validates schemas and row counts via ranged S3 reads without a 100+ MB `pyarrow` layer — processing the real `yellow` `2024-01` file (`2,964,624` rows) on `arm64` (`256 MB`) in **1.4 s** at **95 MB** RAM, matching `pyarrow` row counts identically on both `yellow` (3 row groups) and `fhvhv` (`19,663,930` rows, 19 row groups).
- **Three-checkpoint row conservation**: Reconciles footer manifest count vs. Spark input, post-write storage re-read (`2,926,133 + 38,491 = 2,964,624` on AWS Glue 5.0), and `raw.load_audit` vs. `marts.fct_trips` (`0.2 s` mart assertion).
- **Real duplicate discovery & `zstd` compression**: Discovering **3** exact-duplicate trips in real `fhvhv` `2024-01` data led to the `duplicate_trip_key` rule over deterministic 64-char SHA-256 `trip_key` digests; switching curated Parquet from `snappy` to `zstd` cut `fhvhv` `2024-01` size from **1.5 GB** to **922 MB** at the same **71–74 s** local Spark runtime.
- **Predictable AWS Glue 5.0 execution**: Uses `STANDARD` (`2 x G.1X`, 15-minute timeout) after a real `FLEX` capacity incident stalled in `PENDING_EXECUTION` for ~25 minutes while billing the driver (`3,293 DPU-seconds`, ~$0.27); `STANDARD` completed `yellow` `2024-01` in **126 s** (`252 DPU-seconds`, ~$0.03).
- **Idempotent month replacement everywhere**: Size-checked streaming ingest (`SKIPPED` on rerun), month-scoped S3 overwrite, single-transaction warehouse `DELETE + INSERT` with rollback + `FAILED` audit logging on mismatch, and watermark-gated dbt `delete+insert` (`0` rows inserted on no-op reruns).
- **Dual-backend warehouse & on-demand Redshift Data API**: Local/CI runs on PostgreSQL 16 (`2,926,133` rows loaded in **52–61 s**); cloud Redshift Serverless (`enable_redshift=false` by default) uses IAM-authenticated `BatchExecuteStatement` with no driver, no public endpoint, no admin password, max RPU cap, and a deactivating daily usage limit.
- **SCD Type 2 grounded in real history**: **144** dbt nodes pass on PostgreSQL, including SQL gaps-and-islands `dim_base` over 11 years of NYC FHV base filings (`1,129` bases, `1,150` versions, **21** real corporate renames/DBA changes in `2019–2020`) and snapshot-backed `dim_zone` proven via fixture unit tests.
- **Airflow 3.4.1 & full-stack observability**: Unified `local`/`aws` DAGs complete `yellow` `2024-01` end to end locally in **192 s**, feeding Airflow StatsD -> Prometheus, two provisioned Grafana dashboards, and AWS CloudWatch (8 custom metrics, 6 alarms, EventBridge failure rule, SNS alerts, and 1 CloudWatch dashboard).
- **Two-plane Terraform & non-escalating GitHub OIDC**: Bootstrap creates `$1` + zero-spend AWS Budgets first, a versioned TLS-only state bucket using S3 native lockfiles (no DynamoDB), and a scoped OIDC deployer role that cannot modify itself or attach non-project policies.

## Results on Real Data

All figures below come from measured runs on NYC TLC 2024 Parquet files (January for per-stage numbers, all of 2024 for the backfill) and NYC Open Data (`2v9c-2k7f`).

| Workload / Stage | Environment | Input Rows | Accepted / Output | Quarantined | Measured Runtime / Resource |
| --- | --- | --- | --- | --- | --- |
| Streaming HTTP -> S3 ingest (`yellow` `2024-01`, `49,961,641` B) | AWS S3 | — | 1 object (`SKIPPED` on rerun) | — | **43 s** (`0.1 s` when skipped) |
| Landing-check Lambda (`yellow` `2024-01`, 19 cols, 3 row groups) | AWS Lambda (`arm64`, 256 MB) | `2,964,624` | `ACCEPTED` manifest | — | **1.4 s**, **95 MB** memory |
| Contract ETL (`yellow` `2024-01`) | AWS Glue 5.0 (`STANDARD`, `2 x G.1X`) | `2,964,624` | `2,926,133` (**98.70%**), 31 daily partitions | `38,491` | **126 s** (`252 DPU-s`, **~$0.03**) |
| Contract ETL (`yellow` `2024-01`) | Local Spark (Docker, Python 3.11) | `2,964,624` | `2,926,133` (**98.70%**) | `38,491` | **22 s** standalone (`28.6 s` in DAG) |
| Contract ETL (`fhvhv` `2024-01`, 24 cols, 19 row groups) | Local Spark (Docker, Python 3.11) | `19,663,930` | `19,663,734` (`922 MB` `zstd` vs `1.5 GB` `snappy`) | `196` | **71–74 s** |
| Athena verification over `curated_trips` (`yellow` `2024-01`) | AWS Athena (1 GiB scan cutoff) | `2,926,133` | `2,926,133` distinct `trip_key`, 31 partitions | — | Partition-projected (no crawler) |
| Warehouse load (`yellow` `2024-01`, `raw.trips`) | PostgreSQL 16 (`COPY` + `DELETE/INSERT`) | `2,926,133` | `2,926,133` (exact replacement on rerun) | — | **52–61 s** standalone (`88.6 s` in DAG) |
| dbt star schema + tests (`144` nodes) | `dbt-postgres` | `2,926,133` trips + `60,881` base filings | **144 / 144 PASS** (`0` rows on no-op rerun) | — | **45.4 s** in DAG |
| End-to-end `trustflow_monthly` (`yellow` `2024-01`, `target=local`) | Airflow 3.4.1 (`LocalExecutor`, Docker) | `2,964,624` | `2,926,133` reconciled through `fct_trips` | `38,491` | **192 s** total (`0.2 s` mart reconcile) |
| **Full-year 2024 backfill** (`yellow` + `fhvhv`, 24 service-months) | AWS Glue 5.0 + Redshift Serverless (8 RPU, Data API) + dbt | `280,640,168` | `279,863,249` (**99.72%**), reconciled S3 = warehouse = `fct_trips`, 0 duplicate `trip_key` | `776,919` | **31 min** of pipeline time: 20 min 45 s Glue + loads (3 months in flight), 8 min 3 s `dbt build` (144 nodes), 2 min 17 s reconcile; Glue 15,964 DPU-s (**~$1.95**) |

## Data Model

Built in [dbt/](dbt/dbt_project.yml) with portable SQL across PostgreSQL and Redshift (**144 nodes** passing):

| Table | Kind | Grain / Scope | Notes |
| --- | --- | --- | --- |
| `marts.fct_trips` | Incremental fact | One validated trip (`trip_key`) | `delete+insert` on `(service, source_year, source_month)` gated by `max(loaded_at)` watermark; `2,926,133` rows for `yellow` `2024-01`; joins pickup/dropoff zones as-of `pickup_ts`. |
| `marts.fct_base_monthly_activity` | Fact | `base_license_number x month` | **60,881** rows (`2015-01..2026-08`) from NYC Open Data `2v9c-2k7f` with `trips_per_vehicle` and as-of join to `dim_base`. |
| `marts.dim_base` | SCD2 dimension | One version per base rename/DBA era | SQL gaps-and-islands over 11 years of monthly filings (missing months do not split versions): **1,129** bases, **1,150** versions, **21** bases with real renames/DBA changes in `2019–2020` (e.g., `B02360` `BRIDGES LIMOUSINE INC` -> `PRISTINE TRANSPORTATION GROUP LLC.` from `2020-01`). |
| `marts.dim_zone` | SCD2 dimension | One version per TLC taxi zone | Built from `dbt snapshot` (`zone_snapshot`) with version 1 backdated to `1900-01-01`. Every archived TLC zone lookup from `2024-04` to `2026-11` was identical, so `dim_zone` holds one version per zone in real data; multi-version SCD2 logic is proven by a fixture-based dbt unit test. |
| `marts.dim_date` | Dimension | Calendar day (`2015-01-01..2030-12-31`) | Portable pure-SQL calendar dimension across PostgreSQL and Redshift. |
| `marts.dim_vendor` | Dimension | `(service, vendor_code)` | Seeded TPEP providers (`1, 2, 6, 7`) and HVFHV licenses (`HV0002..HV0005`). |
| `marts.dim_payment_type` | Dimension | `payment_type` (`0..6`) | Seeded TLC payment type codes. |
| `marts.mart_daily_zone_trips` | Analytical mart | `pickup_date x service x pickup zone` | Daily trip volume, total revenue, average fare, and average trip duration. |
| `marts.mart_base_name_history` | Analytical mart | One row per renamed FHV base | **21** rows showing previous name/DBA, current name/DBA, and effective change month. |

> **Regional note on FHV base filings (`2v9c-2k7f`)**: NYC Open Data's Socrata endpoint returned HTTP `403` to requests from Vietnam, so [ingest/fhv_bases.py](ingest/fhv_bases.py) is executed from AWS (CloudShell or `target="aws"`) directly into `s3://<lake>/reference/fhv_base_monthly/fhv_base_monthly.csv`.

## Data Quality & Reconciliation

[contract/trip_contract.py](contract/trip_contract.py) evaluates 15 rules in strict precedence order using native Spark Catalyst expressions (zero Python UDFs) and generates [docs/governance/DATA_DICTIONARY.md](docs/governance/DATA_DICTIONARY.md). Rejected rows are written to `quarantine/` tagged with their first failing `rejection_rule`:

| Service & Partition | Input Rows | Accepted Rows | Quarantined Rows | Rejection Breakdown by Rule |
| --- | --- | --- | --- | --- |
| `yellow` `2024-01` | `2,964,624` | `2,926,133` (**98.70%**) | `38,491` | `fare_amount_range`: `37,442` &middot; `dropoff_after_pickup`: `870` &middot; `total_amount_non_negative`: `120` &middot; `trip_distance_mi_range`: `25` &middot; `pickup_in_month`: `18` &middot; `max_duration_24h`: `16` |
| `fhvhv` `2024-01` | `19,663,930` | `19,663,734` | `196` | `fare_amount_range`: `191` &middot; `duplicate_trip_key`: `3` &middot; `dropoff_after_pickup`: `2` |
| **All of 2024** (`yellow` + `fhvhv`) | `280,640,168` | `279,863,249` (**99.72%**) | `776,919` | `fare_amount_range`: `749,159` &middot; `dropoff_after_pickup`: `23,190` &middot; `total_amount_non_negative`: `2,860` &middot; `trip_distance_mi_range`: `1,039` &middot; `pickup_in_month`: `420` &middot; `max_duration_24h`: `230` &middot; `duplicate_trip_key`: `21` |

Every run enforces three independent reconciliation checkpoints before reporting success:

| Checkpoint | Boundary Verified | Invariant Enforced | On Mismatch |
| --- | --- | --- | --- |
| **1. Manifest vs. Glue Input** | `manifests/.../manifest.json` -> `glue/job.py` | `spark_input_rows == manifest.num_rows` (from Parquet footer) and `status == "ACCEPTED"` | Aborts immediately with `ManifestNotReadyError` or `ReconciliationError` |
| **2. Glue Post-Write Re-Read** | `curated/` + `quarantine/` -> `quality/.../dq_report.json` | Re-reads written Parquet files from storage: `written_accepted + written_rejected == input_rows` | Raises `ReconciliationError` before writing `dq_report.json`; loader will not start |
| **3. Warehouse Audit vs. `fct_trips`** | `raw.load_audit` -> `marts.fct_trips` (`reconcile_marts`) | `dq_report.written_accepted_rows == raw.load_audit.rows_loaded == COUNT(marts.fct_trips)` | Loader rolls back transaction and records `FAILED` in `raw.load_audit`; DAG fails |

## Observability

Each Airflow run writes `runs/year=YYYY/month=MM/run_summary.json` to the lake and records run timings and rule-level rejection counts in `ops.pipeline_runs`, `ops.service_runs`, and `ops.rejections` (isolated in non-blocking `try/except` blocks so telemetry issues never fail a reconciled data load).

- **Local stack ([infra/observability/](infra/observability/prometheus.yml))**: Airflow `3.4.1` emits StatsD metrics -> `statsd-exporter` -> Prometheus (`15d` TSDB), paired with two provisioned Grafana dashboards (*TrustFlow — Data Quality* and *TrustFlow — Pipeline Operations*).
- **AWS stack ([infra/terraform/observability.tf](infra/terraform/observability.tf))**: 8 custom CloudWatch metrics (`AcceptRate`, `InputRows`, `RejectedRows`, `RunDurationSeconds` across `yellow` and `fhvhv`), 6 CloudWatch metric alarms, an EventBridge rule for failed Glue runs, SNS email notifications, and 1 CloudWatch dashboard (all applied via Terraform; alarms await the first cloud metric data points).

### Data Quality Dashboard

![TrustFlow — Data Quality dashboard](docs/images/grafana-data-quality.jpg)

### Pipeline Operations Dashboard

![TrustFlow — Pipeline Operations dashboard](docs/images/grafana-pipeline-ops.jpg)

## Continuous Integration

Every push and pull request runs seven automated checks across [.github/workflows/ci.yml](.github/workflows/ci.yml) and [.github/workflows/gitleaks.yml](.github/workflows/gitleaks.yml):

| Workflow / Job | What It Verifies |
| --- | --- |
| `ci / lint` | `ruff check .` plus `python -m contract --check` (fails on any data-dictionary drift) |
| `ci / test` | Unit and PySpark transformation/reconciliation tests on Python 3.12 + Temurin Java 17 |
| `ci / loader-smoke` | Transactional `PostgresBackend` load, rerun replacement, and rollback audit tests against an isolated Postgres 16 container |
| `ci / dbt-postgres` | Generates fixture lake data, loads `yellow`, `fhvhv`, and `fhv_bases` via the real loader, runs `dbt seed`, `dbt snapshot`, `dbt build`, and verifies an idempotent incremental reload |
| `ci / terraform-validate` | `terraform fmt -check -recursive` and `terraform validate` on both `infra/terraform/bootstrap` and `infra/terraform` |
| `ci / dag-validate` | Installs pinned `apache-airflow==3.4.1` constraints and validates `DagBag` import, cycles, and task wiring |
| `gitleaks / scan` | Full-history (`fetch-depth: 0`) secret scan via `gitleaks-action` |

## Run It Locally

Prerequisites: Docker Desktop, Python 3.12, and GNU Make.

> **Windows note**: Local PySpark on Windows crashes the Python worker; run Spark tests and sample validations inside Docker (Linux + Java 17, matching CI and AWS Glue 5.0) via `make test-docker`.

```bash
# 1. Create .env and local Python virtual environment
cp .env.example .env
# Required: one Fernet key shared by every Airflow container (paste it into AIRFLOW_FERNET_KEY)
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
make venv

# 2. Start PostgreSQL 16, Airflow 3.4.1, StatsD exporter, Prometheus, and Grafana
docker compose --env-file .env -f infra/docker-compose.yml up -d --build
# (or: make airflow-up)

# 3. Trigger trustflow_monthly with a run configuration (streams from NYC TLC into data/lake/landing/)
docker compose --env-file .env -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger trustflow_monthly \
  --conf '{"target":"local","service":"yellow","year":2024,"month":1}'
# (or: make run-month TARGET=local SERVICE=yellow YEAR=2024 MONTH=1)

# Optional: refresh reference seeds, zone snapshot, and FHV base filings (dim_base + fct_base_monthly_activity)
docker compose --env-file .env -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger trustflow_reference --conf '{"target":"local"}'

# Optional: replay lake run_summary.json & dq_report.json history into ops.* warehouse tables
make obs-backfill

# 4. Run ruff, contract drift check, and full PySpark test suite in Docker
make test-docker

# 5. Stop containers when finished
make airflow-down
```

Local endpoints (sign in with credentials from `.env`):
- **Airflow 3.4.1 UI**: `http://localhost:8088` (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`) — end-to-end `yellow` `2024-01` run completes in **192 s** (`0.1 s` skipped ingest, `28.6 s` Spark transform, `88.6 s` Postgres load, `45.4 s` `dbt build`, `0.2 s` mart reconciliation).
- **Grafana**: `http://localhost:3000` (`GRAFANA_USER` / `GRAFANA_PASSWORD`)
- **Prometheus**: `http://localhost:9090`

## Deploy to AWS

Infrastructure uses Terraform `>= 1.10` split into a one-time local-state bootstrap and a remote-state main stack ([infra/terraform/README.md](infra/terraform/README.md)):

```bash
# 1. One-time bootstrap: $1 + zero-spend AWS Budgets, S3 state bucket (native lockfile), GitHub OIDC role
cd infra/terraform/bootstrap
cp terraform.tfvars.example terraform.tfvars   # set alert_emails, then confirm AWS budget/SNS emails
terraform init && terraform apply
terraform output -raw backend_hcl > ../backend.hcl

# 2. Build deterministic Glue artifacts (dist/glue/glue_entry.py + trustflow_lib.zip)
cd ../../..
make glue-artifacts

# 3. Deploy the main stack (lake bucket, Glue Catalog + Athena, Lambda, Glue 5.0 job, CloudWatch/SNS)
cd infra/terraform
terraform init -backend-config=backend.hcl
terraform apply

# 4. Optional: spin up Redshift Serverless on demand (Data API only) and destroy immediately after
terraform apply -var enable_redshift=true
# ... run load & dbt --target redshift ...
terraform apply -var enable_redshift=false
```

## Repository Layout

```text
contract/              Pure-stdlib trip data contract (schemas, 15 rules, sensitivity) + dictionary generator
ingest/                Streaming NYC TLC Parquet ingest (tlc.py) and FHV base CSV ingest (fhv_bases.py)
lambda/landing_check/  S3-event landing gate + pure-stdlib Thrift Parquet footer reader
glue/                  Glue 5.0 / local PySpark contract validation, post-write reconciliation, CloudWatch metrics
loader/                Transactional warehouse loader + ops.* metrics writer (PostgreSQL COPY & Redshift Data API)
dbt/                   Portable star schema (Postgres & Redshift): staging, zone snapshot, SCD2 dims, facts, marts
dags/                  Airflow 3.4.1 DAGs (trustflow_monthly, trustflow_reference, trustflow_backfill_2024)
infra/terraform/       Main AWS stack + bootstrap/ (AWS Budgets, S3 native lockfile state, non-escalating OIDC)
infra/observability/   StatsD mapping, Prometheus config, and provisioned Grafana datasources + dashboards
scripts/               Glue zip packager, local Spark runner, dbt CI fixture builder, and ops.* history backfill
tests/                 Pytest suites (contract, PySpark transform, Lambda footer parity, loader, Airflow DagBag)
docs/                  Architecture walkthrough (architecture.md), ADRs (adr/), governance dictionary, screenshots
.github/workflows/     ci.yml (6 parallel jobs), gitleaks.yml, terraform.yml (OIDC plan/apply)
```

## Engineering Decisions

Full context, trade-offs, alternatives, and measured evidence live in [docs/adr/](docs/adr/README.md):

| ADR | Decision Summary |
| --- | --- |
| [ADR 0001](docs/adr/0001-single-source-data-contract.md) | One declared data contract drives validation, rejection reasons, sensitivity labels, and the data dictionary |
| [ADR 0002](docs/adr/0002-quarantine-and-three-checkpoint-reconciliation.md) | Quarantine rejected rows with breaking rule IDs and reconcile counts at three checkpoints |
| [ADR 0003](docs/adr/0003-trip-key-deduplication-and-zstd-parquet.md) | SHA-256 `trip_key`, `duplicate_trip_key` rule from real `fhvhv` duplicates, and `zstd` curated Parquet (`1.5 GB -> 922 MB`) |
| [ADR 0004](docs/adr/0004-stdlib-parquet-footer-reader-in-lambda.md) | Dependency-free Parquet footer reader in the landing-check Lambda instead of a `pyarrow` layer |
| [ADR 0005](docs/adr/0005-glue-standard-execution-and-timeout-cap.md) | AWS Glue `STANDARD` instead of `FLEX` after the `PENDING_EXECUTION` billing incident, capped at 15 minutes |
| [ADR 0006](docs/adr/0006-month-level-idempotent-replacement.md) | Idempotency via month-level replacement across S3 paths, transactional warehouse loads, and dbt `delete+insert` |
| [ADR 0007](docs/adr/0007-on-demand-redshift-data-api-and-postgres-parity.md) | On-demand Redshift Serverless via Data API (no driver, public endpoint, or admin password) + Postgres parity |
| [ADR 0008](docs/adr/0008-scd-type-2-with-real-history.md) | SCD Type 2 with real history: SQL gaps-and-islands `dim_base` (`21` renames) vs. unit-tested `dim_zone` snapshot |
| [ADR 0009](docs/adr/0009-airflow-3-dual-target-and-non-blocking-observability.md) | Airflow 3.4.1 with per-run `local`/`aws` targets and observability writes isolated from failing data runs |
| [ADR 0010](docs/adr/0010-two-plane-terraform-oidc.md) | Two Terraform planes with S3 native lockfiles and a keyless GitHub OIDC deployer that cannot self-escalate |

## Cost & Guardrails

Total AWS spend for the project, measured from Glue DPU-seconds, Redshift charged RPU-seconds and S3 usage (Cost Explorer lags by up to a day), is **about $8**:
- **Full-year 2024 backfill on Glue `STANDARD`** (24 runs): **~$1.95** (`15,964 DPU-seconds`).
- **Redshift Serverless for the full-year load, dbt build and reconciliation**: **~$5** (about 14 RPU-hours at 8 RPU). About $2.2 of that was a mistake worth recording: a `DELETE ... USING` on the non-unique month key ran for 44 minutes before it was stopped. The query plan is now checked with `EXPLAIN` before heavy warehouse SQL runs ([dbt/macros/redshift_delete_insert.sql](dbt/macros/redshift_delete_insert.sql)).
- **Cancelled Glue `FLEX` attempt**: **~$0.27** (`3,293 DPU-seconds` accrued by the driver while executors waited ~25 minutes in `PENDING_EXECUTION` — [ADR 0005](docs/adr/0005-glue-standard-execution-and-timeout-cap.md)).
- **Calibration and single-month Glue runs**: **~$0.4**.
- **S3 lake (~20 GB), Lambda, Glue Catalog, Athena, CloudWatch**: free tier or cents. Athena counts over the full year scanned 0 bytes (Parquet metadata only).

The Redshift workgroup exists only for the run: it was created with `enable_redshift=true`, capped by a daily usage limit that deactivates it, and destroyed right after the measurements.

| Layer | Active Cost Guardrail |
| --- | --- |
| **Account Budgets** | `$1` monthly budget (alerts at 50% actual, 100% actual, 100% forecast) + `$0.01` zero-spend budget created in `bootstrap/` before any other resource |
| **Terraform State** | S3 native lockfile (`use_lockfile = true`) with 30-day noncurrent version expiration — no DynamoDB lock table |
| **S3 Data Lake** | `SSE-S3` encryption (no paid KMS CMKs), versioning disabled on overwritten partitions, lifecycle expiry on `landing/` (14d), `quarantine/` (90d), `athena-results/` (7d), and stale multipart uploads (1d) |
| **Glue & Athena** | Partition projection on all catalog tables (zero Glue Crawlers), `1 GiB` per-query Athena scan cutoff, Glue `STANDARD` `2 x G.1X` with `15`-minute timeout and `max_retries = 0` |
| **Networking** | No VPC NAT Gateways or bastion hosts; Lambda runs outside VPC and Redshift uses HTTPS Data API |
| **Redshift Serverless** | Disabled by default (`enable_redshift = false`); when enabled, capped at `max_capacity = 8` RPUs with a `4` RPU-hour daily usage limit (`breach_action = "deactivate"`) |

## Roadmap

- [x] **Full-year 2024 backfill**: 280,640,168 rows in, 279,863,249 accepted, 776,919 quarantined; 31 min of pipeline time on Glue + Redshift Serverless + dbt, every service-month reconciled.
- [x] **Redshift Serverless live run**: Data API loads of all 24 service-months, `dbt build --target redshift` (144 nodes) in 8 min 3 s, then the workgroup destroyed.
- [x] **Keyless OIDC plan**: `terraform plan` runs on pull requests through GitHub OIDC (immutable `sub` claim pinned to owner and repo IDs) and reports `No changes` against the live stack.
- [x] **Keyless OIDC apply**: the `apply` job ran from GitHub Actions behind the `production` environment approval, assumed the deployer role through OIDC (no stored AWS keys) and reported `Apply complete! Resources: 0 added, 0 changed, 0 destroyed` against the live stack.
