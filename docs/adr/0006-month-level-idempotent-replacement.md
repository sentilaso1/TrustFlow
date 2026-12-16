# ADR 0006: End-to-End Idempotency via Month-Level Replacement Across Lake, Warehouse, and dbt

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

NYC TLC distributes trip records as monthly files (`<service>_tripdata_YYYY-MM.parquet`) and occasionally republishes historical months with corrected rows. Furthermore, batch pipelines inevitably experience partial retries—whether from network hiccups, Airflow task retries, or full-year backfills. If rerunning `(service, year, month)` appends duplicate records, leaves stale daily files behind, or relies on opaque external bookmark state, row counts silently drift across layers.

## Decision

Standardize on **natural month-partition replacement** (`(service, year, month)`) as the single unit of idempotency at every layer of the platform, with Glue Job Bookmarks explicitly disabled:

1. **Ingestion ([ingest/tlc.py](../../ingest/tlc.py))**: Perform a remote `Content-Length` vs. destination `HEAD` size check before streaming; return `SKIPPED` when an object of matching byte length already exists (overridable via `force_ingest=true`).
2. **Data Lake ([glue/job.py](../../glue/job.py))**: Nest `pickup_date` partitions **under** the month prefix (`curated/service=<svc>/year=YYYY/month=MM/pickup_date=YYYY-MM-DD/`) and write with `.write.mode("overwrite").partitionBy("pickup_date").parquet(curated_uri)` (and `.write.mode("overwrite")` on `quarantine/service=<svc>/year=YYYY/month=MM`). Overwriting the month root removes any stale `pickup_date` subdirectories from prior runs while leaving other months untouched.
3. **Warehouse Raw Layer ([loader/load.py](../../loader/load.py))**: Stage the month's curated Parquet files into a temporary table (`stage_trips`), then inside a single database transaction execute `DELETE FROM raw.trips WHERE service = ... AND source_year = ... AND source_month = ...`, `INSERT INTO raw.trips SELECT ... FROM stage_trips`, assert `COUNT(*) == dq_report.written_accepted_rows`, and record an immutable audit entry in `raw.load_audit`.
4. **dbt Star Schema ([dbt/models/marts/fct_trips.sql](../../dbt/models/marts/fct_trips.sql))**: Materialize `fct_trips` incrementally with `incremental_strategy='delete+insert'` and `unique_key=['service', 'source_year', 'source_month']`, filtered by a `max(loaded_at)` watermark CTE (`having max(bt.loaded_at) > wm.max_loaded_at`).

## Consequences

### Positive

- Rerunning any month—or an entire backfill—is unconditionally safe: a rerun with unchanged warehouse data inserts **0 rows** in dbt, while a rerun after reloading `raw.trips` atomically replaces that exact `(service, source_year, source_month)` slice with zero duplicates.
- No stateful Glue Job Bookmarks or external watermarks need to be reset or synchronized when backfilling or reprocessing a corrected TLC file.
- Scoping `curated/` under `year=YYYY/month=MM/pickup_date=YYYY-MM-DD/` prevents Spark's static `mode("overwrite")` from wiping other months while avoiding edge cases in dynamic partition overwrite when a corrected file drops a previously present date.

### Negative

- Reprocessing a single corrupted day still rewrites the enclosing `(service, year, month)` slice (~3M rows for `yellow`, ~20M rows for `fhvhv`), matching the granularity of NYC TLC's upstream monthly source files.
- S3 `mode("overwrite")` is not transactional across multi-object deletes and puts; if a Glue run crashes mid-overwrite, the month prefix is temporarily incomplete until rerun (mitigated by gating the warehouse loader on `dq_report.json`, which is written only after post-write reconciliation succeeds).

## Alternatives Considered

- **Row-level `MERGE` (`unique_key='trip_key'`) in the warehouse and dbt**: Rejected because joining 20M incoming `fhvhv` rows by 64-byte `trip_key` against hundreds of millions of existing fact rows is orders of magnitude slower and costlier than deleting and inserting a clean `(service, source_year, source_month)` partition slice.
- **AWS Glue Job Bookmarks**: Rejected because bookmarks track file modification state inside AWS Glue rather than data partitions, making local/cloud parity impossible and complicating intentional month reloads.
- **Flat `curated/service=<svc>/pickup_date=YYYY-MM-DD/` layout with Spark dynamic partition overwrite**: Rejected because if a re-issued monthly file no longer contains a stray date produced by an earlier run, dynamic partition overwrite leaves the orphaned `pickup_date=` folder behind.

## Evidence

- Lake month-scoped overwrite: [glue/job.py](../../glue/job.py).
- Transactional warehouse `DELETE + INSERT`: [loader/load.py](../../loader/load.py), CI idempotent reload step in [.github/workflows/ci.yml](../../.github/workflows/ci.yml) (`verify idempotent incremental reload`).
- Watermark-gated incremental fact model: [dbt/models/marts/fct_trips.sql](../../dbt/models/marts/fct_trips.sql).
- Measured on real `yellow` `2024-01` data:
  - Ingest streamed `49,961,641` bytes to S3 in **43 s**; rerunning returned `SKIPPED` (`0.1 s` in Airflow).
  - PostgreSQL loader loaded **2,926,133** rows in **52–61 s**; rerunning replaced the month with exact count parity (`2,926,133` rows, zero duplicates).
  - `dbt build` on `fct_trips` (`2,926,133` rows): a no-op rerun inserted **0 rows**, and reloading the month replaced the `2,926,133` slice identically.
