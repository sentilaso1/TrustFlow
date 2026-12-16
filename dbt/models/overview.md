{% docs __overview__ %}

# TrustFlow warehouse models

These models turn validated NYC TLC trip data and the monthly for-hire base filings into a small
star schema. Use the lineage graph (blue button, bottom right) to follow any column from the raw
tables to the marts.

## Pipeline

1. Raw files are validated against a data contract and written to the lake as curated Parquet.
2. The monthly loader replaces each slice of `raw.trips` (delete the month, insert the validated
   rows) and checks the loaded row count against the count expected from the validated lake
   slice. Every attempt, successful or failed, is recorded in `raw.load_audit`.
3. dbt reads the raw tables as sources, types them in the **staging** views, and builds the
   **marts** tables (dimensions, facts and analytics marts).

## Layers

| Layer | Schema | Models |
| :-- | :-- | :-- |
| Sources | `raw` | `trips`, `load_audit`, `fhv_base_monthly` |
| Seeds | `ref` | `taxi_zone_lookup`, `payment_type`, `vendor` |
| Snapshot | `snapshots` | `zone_snapshot` |
| Staging (views) | `staging` | `stg_trips`, `stg_zones`, `stg_fhv_base_monthly` |
| Marts (tables) | `marts` | `dim_zone`, `dim_date`, `dim_vendor`, `dim_payment_type`, `dim_base`, `fct_trips`, `fct_base_monthly_activity`, `mart_daily_zone_trips`, `mart_base_name_history` |

## Star schema

- `fct_trips` is the trip fact (one row per accepted trip). It points at `dim_date`, `dim_vendor`,
  `dim_payment_type` and, twice, `dim_zone` (pickup and dropoff).
- `fct_base_monthly_activity` is the base-by-month fact. It points at `dim_date` and `dim_base`.
- `mart_daily_zone_trips` and `mart_base_name_history` are analytics marts built on the facts.

## Slowly changing dimensions (SCD2)

Both versioned dimensions use the half-open validity interval `[valid_from, valid_to)`; a join
matches a fact timestamp `t` when `valid_from <= t < valid_to`. The current version has
`valid_to = 9999-12-31` and `is_current = true`.

- `dim_zone` is built from a dbt **snapshot** of the zone lookup (check strategy on borough, zone
  name and service zone). The snapshot is taken after historical trips already happened, so the
  first version of every zone is backdated to `1900-01-01` to let old trips join.
- `dim_base` is built in SQL (gaps-and-islands) from the monthly filings, which already carry their
  own history. A new version starts when the base name or DBA changes; months a base did not file
  are not treated as changes.

## Reconciliation and idempotency

The loader compares the rows it loaded with the count expected from the validated lake slice and
records both in the audit table, with the outcome. A mismatch is recorded as a failed load. `fct_trips` is incremental with a delete+insert
strategy keyed on `(service, source_year, source_month)`, so reloading a month replaces it rather
than duplicating it.

## Tests

Primary keys carry `unique` and `not_null` tests, foreign keys carry `relationships` tests, and
`service` carries an `accepted_values` test. Two unit tests exercise the SCD2 logic of `dim_zone`
and `dim_base` with mocked inputs.

{% enddocs %}
