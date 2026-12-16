# ADR 0001: Single Declared Data Contract Drives Validation, Sensitivity Labels, and the Data Dictionary

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

NYC TLC publishes monthly Parquet files with distinct physical schemas per service (`yellow` has 19 columns; `fhvhv` has 24 columns, including driver compensation fields such as `driver_pay`). In typical batch pipelines, source schema expectations, Spark validation logic, warehouse DDL types, governance sensitivity tags, and Markdown documentation live in separate files maintained by hand. Over time, validation rules drift from documentation, schema checks diverge between ingestion gates and ETL jobs, and sensitive fields risk leaking into analytical tables.

## Decision

Declare a single, pure-Python data contract in [contract/trip_contract.py](../../contract/trip_contract.py) using frozen standard-library dataclasses (`SourceColumn`, `CanonicalColumn`, `ColumnMapping`, `Rule`) with zero third-party runtime dependencies:

1. **Source & Canonical Schemas**: Declare exact column names, Spark SQL types, descriptions, and mandatory sensitivity classifications (`public`, `internal`, `confidential`) for every raw service column and the 12 shared canonical columns.
2. **Confidential Column Exclusion**: Exclude `confidential` source columns (`driver_pay` in `fhvhv`) from canonical mappings so they never enter `curated/` Parquet files or warehouse tables.
3. **Ordered Validation Rules**: Define 15 declarative rules in explicit precedence order so every consumer evaluates identical constraints and assigns deterministic `rejection_rule` identifiers.
4. **Shared Runtime Reuse**: Import the same standard-library `contract` package inside the 256 MB S3 landing-check Lambda, the PySpark rule compiler ([glue/transform.py](../../glue/transform.py)), the warehouse DDL generator ([loader/schema.py](../../loader/schema.py)), and lightweight CI jobs without installing PySpark.
5. **Generated Governance Docs + Drift Gate**: Generate [docs/governance/DATA_DICTIONARY.md](../governance/DATA_DICTIONARY.md) directly via `python -m contract` and enforce `python -m contract --check` in CI so pull requests fail if documentation and code diverge.

## Consequences

### Positive

- One edit in `contract/trip_contract.py` propagates simultaneously to Lambda footer checks, Glue PySpark normalization and validation, warehouse column definitions, and the governance dictionary.
- Keeping `contract/` pure Python stdlib lets the Lambda deployment archive remain a few kilobytes and lets CI lint/drift checks finish in seconds.
- Sensitivity classification is structural rather than advisory: `confidential` columns are omitted by construction from downstream canonical projections.

### Negative

- Expressing validation rules through a typed declarative DSL (`not_null`, `num_range`, `in_set`, `ts_order`, `in_month`, `max_duration_hours`, `unique_key`) requires adding a new `RuleKind` handler in `glue/transform.py` whenever a fundamentally new class of constraint is introduced.
- Contributors must run `make dictionary` (`python -m contract`) whenever modifying schemas or rules, or CI will reject the commit.

## Alternatives Considered

- **YAML/JSON contract files + external validation framework (Great Expectations / Soda)**: Rejected because bundling heavy dependencies into both AWS Lambda and Glue 5.0 increases cold-start time, package size, and dependency friction, while still requiring custom glue code to derive warehouse DDL and sensitivity filtering.
- **Separate SQL checks in dbt only**: Rejected because invalid timestamps, out-of-range fares, and raw schema drift need to be caught at the lake boundary before spending warehouse compute and storage.
- **Hand-maintained Markdown data dictionary**: Rejected because manual documentation inevitably drifts from live pipeline rules.

## Evidence

- Contract definition and CLI drift check: [contract/trip_contract.py](../../contract/trip_contract.py), [contract/__main__.py](../../contract/__main__.py), [.github/workflows/ci.yml](../../.github/workflows/ci.yml) (`python -m contract --check`).
- Downstream consumers of the contract: [lambda/landing_check/handler.py](../../lambda/landing_check/handler.py), [glue/transform.py](../../glue/transform.py), [loader/schema.py](../../loader/schema.py), and [docs/governance/DATA_DICTIONARY.md](../governance/DATA_DICTIONARY.md).
- Measured on real NYC TLC January 2024 files: both the 19-column `yellow` Parquet schema and the 24-column `fhvhv` Parquet schema matched the declared contract **100%**. On `yellow` `2024-01` (`2,964,624` rows), the contract accepted `2,926,133` rows (**98.70%**) and quarantined `38,491` rows (`fare_amount_range`: `37,442`; `dropoff_after_pickup`: `870`; `total_amount_non_negative`: `120`; `trip_distance_mi_range`: `25`; `pickup_in_month`: `18`; `max_duration_24h`: `16`). On `fhvhv` `2024-01` (`19,663,930` rows), it accepted `19,663,734` rows and quarantined `196` rows (`fare_amount_range`: `191`; `duplicate_trip_key`: `3`; `dropoff_after_pickup`: `2`).
