# ADR 0003: Deterministic SHA-256 `trip_key`, `duplicate_trip_key` Rule, and `zstd` Curated Parquet

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

NYC TLC trip files do not include a native primary key (`trip_id`). Downstream star-schema facts (`marts.fct_trips`), Redshift distribution keys (`DISTKEY(trip_key)`), and dbt uniqueness tests require a deterministic surrogate key per trip that produces identical values across local PySpark, AWS Glue 5.0, and reruns without coordinating stateful sequence generators.

When validating real `fhvhv` `2024-01` data (`19,663,930` rows), three exact-duplicate trip records surfaced in the raw TLC file—each sharing, with an earlier record, identical service, pickup timestamp, dropoff timestamp, pickup zone, dropoff zone, HVFHV license code, base passenger fare, and total charge. Without explicit deduplication in the contract, exact upstream duplicates break `unique` primary-key invariants in `fct_trips`. At the same time, storing a 64-character hex SHA-256 string across ~20M monthly `fhvhv` rows noticeably increased curated Parquet footprint under Spark's default `snappy` codec (`1.5 GB` for one `fhvhv` month).

## Decision

1. **Deterministic 64-char SHA-256 `trip_key`**: Compute `trip_key` in Spark via `sha2(concat_ws('|', service, pickup_ts, dropoff_ts, pu_location_id, do_location_id, vendor_code, fare_amount, total_amount), 256)` over canonical columns ([contract/trip_contract.py](../../contract/trip_contract.py), [glue/transform.py](../../glue/transform.py)). Retain the full 64-character hex digest (`VARCHAR(64)` in warehouse tables) rather than truncating to 64-bit or 128-bit hashes.
2. **Contract Rule 15 (`duplicate_trip_key`)**: Add a `unique_key` rule at the end of the contract precedence chain (`precedence 15`). Using a deterministic window over `trip_key`, accept the first occurrence and route subsequent duplicates to `quarantine/` with `rejection_rule = 'duplicate_trip_key'`. This preserves the row-conservation invariant (`input = accepted + quarantined`) while guaranteeing uniqueness in `curated/` and `fct_trips`.
3. **Zstandard (`zstd`) Parquet Compression**: Write both `curated/` and `quarantine/` Parquet outputs with `.option("compression", "zstd")` instead of Spark's default `snappy`.

## Consequences

### Positive

- `trip_key` is stateless, reproducible across engines, and collision-resistant at full 256-bit width—eliminating birthday-bound collision analysis or custom binary encoding across Parquet, Athena, PostgreSQL, Redshift Data API, and JSON reports.
- Exact upstream duplicate rows are neither allowed to break `fct_trips` primary-key tests nor silently discarded by `SELECT DISTINCT`; every duplicate is quarantined and counted under `duplicate_trip_key`.
- Switching curated Parquet from `snappy` to `zstd` absorbed the 64-character hex key overhead and reduced `fhvhv` `2024-01` curated size from **1.5 GB** to **922 MB** (~38.5% smaller) at the same Spark runtime (**71–74 s**), lowering S3 storage, Athena bytes scanned, and warehouse `COPY` I/O.

### Negative

- `VARCHAR(64)` occupies more uncompressed column memory inside PostgreSQL and Redshift than an 8-byte `BIGINT` or 16-byte `UUID` (mitigated in Redshift by columnar block compression and in Parquet by `zstd`).
- Evaluating `duplicate_trip_key` requires a Spark shuffle partitioned by `trip_key` across the monthly dataset.

## Alternatives Considered

- **Truncating `trip_key` to 16 or 32 hex characters (64-bit / 128-bit) or MD5**: Rejected because `zstd` compressed the 64-char SHA-256 Parquet files down to `922 MB` anyway, making hash truncation unnecessary while avoiding 64-bit birthday-collision risk across hundreds of millions of rows and keeping standard FIPS-friendly SHA-256 everywhere.
- **Monotonic surrogate IDs (`monotonically_increasing_id()` or warehouse `IDENTITY`)**: Rejected because values change across reruns and partition splits, breaking reproducibility and audit traceability between `curated/`, `quarantine/`, and `fct_trips`.
- **Silent `dropDuplicates(["trip_key"])`**: Rejected because dropping rows violates `input_rows == written_accepted_rows + written_rejected_rows` (ADR 0002).

## Evidence

- Surrogate key and rule definition: [contract/trip_contract.py](../../contract/trip_contract.py), [docs/governance/DATA_DICTIONARY.md](../governance/DATA_DICTIONARY.md).
- Window deduplication and `zstd` Parquet writer: [glue/transform.py](../../glue/transform.py), [glue/job.py](../../glue/job.py).
- Measured on real January 2024 data:
  - `fhvhv` `2024-01` (`19,663,930` input rows) surfaced **3** exact-duplicate trips, which were quarantined under `duplicate_trip_key` alongside `191` `fare_amount_range` and `2` `dropoff_after_pickup` rows (`19,663,734` accepted).
  - `yellow` `2024-01` on AWS Glue 5.0 + Athena `curated_trips` verified **2,926,133** rows and **2,926,133** distinct `trip_key` values.
  - Local Docker Spark (Python 3.11, Glue 5.0 parity) processed `fhvhv` `2024-01` in **71–74 s**; changing Parquet compression from `snappy` to `zstd` cut `fhvhv` curated output from **1.5 GB** to **922 MB** at the same runtime.
