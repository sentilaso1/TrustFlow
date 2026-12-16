# ADR 0008: SCD Type 2 Dimensions — SQL Gaps-and-Islands for `dim_base` and dbt Snapshot for `dim_zone`

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

A dimensional warehouse for NYC TLC mobility data must preserve historical attribute changes (Slowly Changing Dimension Type 2) so facts join to the dimension version in force when an event occurred (`[valid_from, valid_to)`). TrustFlow models two candidate entities for SCD Type 2 tracking, and real upstream data inspection revealed fundamentally different history characteristics:

1. **TLC Taxi Zone Lookup (`dim_zone`)**: Shipped as an unversioned lookup table (`LocationID`, `Borough`, `Zone`, `service_zone`). Comparing every archived copy of TLC's `taxi_zone_lookup.csv` from `2024-04` through `2026-11` showed that **zero rows changed** across the entire multi-year archive. Moreover, because `dbt snapshot` stamps `dbt_valid_from` with the wall-clock timestamp of the first snapshot execution (e.g., in `2026`), joining `2024` trip `pickup_ts` timestamps directly to raw `dbt_valid_from` would miss every historical trip unless version 1 is backdated.
2. **NYC FHV Dispatching Bases (`dim_base`)**: NYC Open Data publishes the *FHV Base Aggregate Report* (`2v9c-2k7f`), containing 11 years (`2015-01..2026-08`) of monthly filings with each base's `base_license_number`, registered `base_name`, and `dba` ("doing business as") as of each filing month. Because the historical timeline already exists as rows in a single table—and bases intermittently skip filing in inactive months before resuming under the exact same name—`dbt snapshot` (which only diffs current state on polling dates) cannot reconstruct past transitions, while naive month-to-month diffing would misclassify an inactive filing gap as an attribute change.

## Decision

Implement both SCD Type 2 patterns—using each where it matches the true structure of the source data—and document their real-data behavior transparently:

1. **Snapshot-Backed `dim_zone` with Initial-Version Backdating**:
   - Track `taxi_zone_lookup` changes going forward with `dbt snapshot` (`strategy='check'` on `borough`, `zone_name`, `service_zone` in [dbt/snapshots/zone_snapshot.sql](../../dbt/snapshots/zone_snapshot.sql)).
   - In [dbt/models/marts/dim_zone.sql](../../dbt/models/marts/dim_zone.sql), number versions per `location_id` by `dbt_valid_from ASC` and backdate `version_number = 1` to `valid_from = 1900-01-01` (with open-ended `valid_to = 9999-12-31`), joining `fct_trips` via `pickup_ts >= valid_from AND pickup_ts < valid_to`.
   - Prove multi-version SCD2 splitting and boundary joins via a fixture-based dbt unit test, rather than fabricating fake changes in the seed CSV.
2. **SQL Gaps-and-Islands `dim_base` Over 11 Years of Real Monthly Filings**:
   - Ingest dataset `2v9c-2k7f` ([ingest/fhv_bases.py](../../ingest/fhv_bases.py))—fetching from AWS (`us-east-1` CloudShell / `target="aws"`) into `s3://<lake>/reference/` when Socrata blocks regional IPs (HTTP 403 observed from Vietnam)—and load it into `raw.fhv_base_monthly`.
   - Build [dbt/models/marts/dim_base.sql](../../dbt/models/marts/dim_base.sql) using `lag(base_name)` and `lag(dba)` ordered by `month_start` per `base_license_number`. Flag a new version (`is_new_version = 1`) **only** on the first filing or when `(base_name, dba)` differs from the base's *previous* filing (including `NULL` vs. non-`NULL` DBA transitions). Because absent months simply do not appear in the partition window, a filing gap followed by unchanged attributes remains a single continuous version (`[valid_from, valid_to)`).
   - Expose [dbt/models/marts/mart_base_name_history.sql](../../dbt/models/marts/mart_base_name_history.sql) to audit every base with `version_count > 1`, and join [dbt/models/marts/fct_base_monthly_activity.sql](../../dbt/models/marts/fct_base_monthly_activity.sql) as-of `month_start` (`month_start >= d.valid_from AND month_start < d.valid_to`).

## Consequences

### Positive

- Honest, verifiable SCD Type 2 history on real public data: `dim_base` captures genuine corporate renames and DBA transitions across 11 years of filings without synthetic seed edits, while `dim_zone` stays ready for future TLC zone updates with unit-tested SCD2 semantics.
- Missing monthly filings for seasonal or temporarily inactive FHV bases do not fragment `dim_base` into redundant identical versions.
- Backdating `version_number = 1` in `dim_zone` to `1900-01-01` prevents `NULL` surrogate keys (`pu_zone_sk`, `do_zone_sk`) when processing historical trip partitions older than the first `dbt snapshot` timestamp.

### Negative

- `dim_base` recomputes its window functions across all historical base-month filings (`60,881` rows) on full table rebuilds—negligible at ~61K rows (sub-second in PostgreSQL and Redshift), though multi-hundred-million-row entity histories would require incremental windowing.
- Regional geo-blocking on NYC Open Data's Socrata endpoint requires running `python -m ingest.fhv_bases --bucket <lake>` from AWS (`us-east-1`) rather than directly from restricted networks.

## Alternatives Considered

- **Injecting artificial mutations into `taxi_zone_lookup.csv` to fake `dim_zone` history**: Rejected because fabricating changes in real reference data undermines data trustworthiness; testing multi-version logic belongs in fixture-based dbt unit tests while real history comes from `dim_base`.
- **Running `dbt snapshot` over `fhv_base_monthly`**: Rejected because `dbt snapshot` captures changes between *dbt invocation timestamps*, not historical `year`/`month` columns already embedded inside an 11-year panel dataset.
- **Grouping `dim_base` by `(base_license_number, base_name, dba)` without `lag()`**: Rejected because if a base changed `A -> B -> A` over time, simple `GROUP BY` collapses the two distinct `A` eras into overlapping `[min, max)` intervals and corrupts `[valid_from, valid_to)` as-of joins.

## Evidence

- `dim_zone` snapshot and backdated model: [dbt/snapshots/zone_snapshot.sql](../../dbt/snapshots/zone_snapshot.sql), [dbt/models/marts/dim_zone.sql](../../dbt/models/marts/dim_zone.sql), [dbt/models/marts/fct_trips.sql](../../dbt/models/marts/fct_trips.sql).
- `dim_base` ingestion, SCD2 SQL model, fact, and audit mart: [ingest/fhv_bases.py](../../ingest/fhv_bases.py), [dbt/models/marts/dim_base.sql](../../dbt/models/marts/dim_base.sql), [dbt/models/marts/fct_base_monthly_activity.sql](../../dbt/models/marts/fct_base_monthly_activity.sql), [dbt/models/marts/mart_base_name_history.sql](../../dbt/models/marts/mart_base_name_history.sql).
- Measured on PostgreSQL (`144` dbt nodes passing):
  - `fct_base_monthly_activity`: **60,881** rows spanning `2015-01..2026-08`.
  - `dim_base`: **1,129** distinct FHV bases producing **1,150** SCD2 versions, with **21** bases undergoing genuine corporate renames or DBA changes in `2019–2020` (for example, `B02360` `BRIDGES LIMOUSINE INC` -> `PRISTINE TRANSPORTATION GROUP LLC.` effective `2020-01`), surfaced as **21** rows in `mart_base_name_history`.
  - `dim_zone`: 1 version per zone across identical `2024-04..2026-11` TLC archives, with multi-version SCD2 transitions verified by a fixture-based dbt unit test.
