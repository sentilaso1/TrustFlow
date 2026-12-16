# ADR 0002: Quarantine Rejected Rows with Breaking Rule IDs and Reconcile Counts at Three Checkpoints

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

Public trip telemetry routinely contains dirty records—negative meter adjustments, inverted timestamps (`dropoff_ts <= pickup_ts`), multi-day stuck meters, out-of-month late events, and duplicate dispatches. Handling bad records presents two common failure traps:

1. **Fail-entire-batch**: Aborting a 3M- or 20M-row monthly load over a handful of negative fares blocks all downstream analytics.
2. **Silent `WHERE` filtering**: Dropping invalid rows silently makes it impossible to distinguish genuine data-quality filtering from a partial file read, an S3 write glitch, or a warehouse `COPY` truncation.

## Decision

Never drop rows silently and never allow malformed records into curated tables. Instead, route every failing record to a dedicated `quarantine/` zone annotated with the exact rule it broke, and enforce strict conservation-of-rows across three independent pipeline checkpoints:

1. **Deterministic Quarantine Routing**: Evaluate contract rules in declared precedence order (`1..15`). Valid rows go to `curated/`; invalid rows go to `quarantine/` with `rejection_rule` set to the first failing `rule_id` and `trip_key` preserved for lookup. Both `quarantine/` (`quarantine_trips`) and per-run summaries (`quality/.../dq_report.json` via `dq_reports`) are registered in the Glue Data Catalog with partition projection for immediate SQL inspection in Athena.
2. **Checkpoint 1 — Manifest Footer vs. Spark Input**: The landing-check Lambda extracts `num_rows` directly from the Parquet footer into `manifest.json`. Before transforming, [glue/job.py](../../glue/job.py) verifies `status == "ACCEPTED"` and passes `expected_input_rows = manifest["num_rows"]` into `validate()`, failing if Spark reads a different row count than the file footer declared.
3. **Checkpoint 2 — Glue Post-Write Storage Re-Read**: After writing `curated/` and `quarantine/` Parquet files, [glue/job.py](../../glue/job.py) re-reads both output directories from storage (`spark.read.schema(...).parquet(...)`) and asserts `written_accepted + written_rejected == expected_rows == input_rows`, `written_accepted == accepted_rows`, and `written_rejected == rejected_rows` before emitting `dq_report.json`.
4. **Checkpoint 3 — Warehouse Audit vs. `marts.fct_trips`**: [loader/load.py](../../loader/load.py) reads `written_accepted_rows` from `dq_report.json` and fails (rolling back and recording a `FAILED` row in `raw.load_audit`) if `raw.trips` does not match after `DELETE + INSERT`. After `dbt build`, Airflow's `reconcile_marts` task verifies `dq_report.written_accepted_rows == raw.load_audit.rows_loaded == COUNT(marts.fct_trips)` for every processed `(service, year, month)`.

## Consequences

### Positive

- Every single input row is accounted for end to end: `input_rows = curated + quarantine`, and `curated = raw.trips = marts.fct_trips`.
- Analysts and operators can query rule-level rejection trends over time in Athena (`dq_reports`) and Grafana (`ops.rejections`) and inspect individual quarantined rows in `quarantine_trips` (retained for 90 days via S3 lifecycle).
- Re-reading Parquet files after writing catches storage-layer partial writes or partition-overwrite bugs before any downstream warehouse load begins.

### Negative

- Post-write count verification adds a metadata/footer read pass over the newly written `curated/` and `quarantine/` month directories at the end of each Spark run.
- Storing quarantined rows consumes temporary S3 storage (mitigated by `zstd` compression and a 90-day S3 expiration rule on `quarantine/`).

## Alternatives Considered

- **Silent `WHERE` filtering in Spark or dbt staging views**: Rejected because row loss becomes indistinguishable from pipeline bugs and rejected records cannot be audited.
- **In-memory Spark accumulator counts without post-write re-read**: Rejected because Spark accumulators can overcount on task retries and do not prove what actually landed on S3 or disk.
- **Hard-failing the job on any single invalid row**: Rejected because real NYC TLC monthly files legitimately contain tens of thousands of meter reversals and fare adjustments (`38,491` rows in `yellow` `2024-01`).

## Evidence

- Checkpoints 1 & 2 implementation: [glue/job.py](../../glue/job.py), [glue/transform.py](../../glue/transform.py).
- Checkpoint 3 implementation: [loader/load.py](../../loader/load.py), [dags/trustflow_common/targets.py](../../dags/trustflow_common/targets.py) (`reconcile_marts_counts`), [dags/trustflow_monthly.py](../../dags/trustflow_monthly.py).
- Athena external tables for `dq_reports`, `curated_trips`, and `quarantine_trips`: [infra/terraform/glue.tf](../../infra/terraform/glue.tf).
- Measured on AWS Glue 5.0 (`yellow` `2024-01`): Lambda manifest recorded `2,964,624` footer rows; Glue post-write re-read confirmed `2,926,133 + 38,491 = 2,964,624`; Athena over `curated_trips` returned `2,926,133` rows across `31` daily partitions; local end-to-end Airflow run reconciled `2,964,624` input -> `2,926,133` accepted -> `2,926,133` loaded in PostgreSQL -> `2,926,133` in `marts.fct_trips` (`reconcile_marts` in `0.2 s`). Testing an induced count mismatch in the loader triggered a full rollback plus a `FAILED` row in `raw.load_audit`.
