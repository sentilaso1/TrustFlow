# ADR 0004: Dependency-Free Parquet Footer Reader in the Landing-Check Lambda

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

Whenever a monthly Parquet file lands under `s3://<lake>/landing/`, an S3-triggered AWS Lambda function (`trustflow-landing-check`) validates the object path, byte size, column schema, and total row count against [contract/trip_contract.py](../../contract/trip_contract.py), then writes `manifests/.../manifest.json` before Airflow starts AWS Glue.

Using `pyarrow` inside AWS Lambda introduces substantial operational weight: `pyarrow` wheels carry ~100+ MB of compiled C++ shared libraries requiring platform-specific Linux `arm64` packaging (Lambda Layers or container images), larger memory allocations, slower cold starts, and ongoing native binary rebuilds across Python minor versions. Yet the landing check never reads columnar data pages—everything it needs (`num_rows`, `row_groups`, `created_by`, physical types, `LogicalType`, and `ConvertedType`) sits in the compact Thrift `FileMetaData` structure at the tail of every Parquet file.

## Decision

Implement a pure-Python standard-library Parquet footer reader and minimal Apache Thrift Compact Protocol decoder in [lambda/landing_check/parquet_footer.py](../../lambda/landing_check/parquet_footer.py), packaged directly with `handler.py` and `contract/` as a tiny zip archive via Terraform's `archive_file` data source ([infra/terraform/lambda.tf](../../infra/terraform/lambda.tf)):

1. **Two Ranged S3 Reads**: Read only the trailing 8 bytes (`Range: bytes=<size-8>-<size-1>`) to verify the `PAR1` magic trailer and unpack the 32-bit little-endian footer length, then fetch only those trailing footer bytes (`MAX_FOOTER_BYTES = 64 MiB` safety cap). Never download the multi-hundred-megabyte Parquet body.
2. **Minimal Thrift Compact Decoder**: Decode varints, zigzag integers, structs, lists, binary strings, and recursive depth-bounded (`_MAX_THRIFT_DEPTH = 64`) skipped fields from Parquet's `FileMetaData` schema elements, translating Parquet physical + logical/converted types to Spark SQL type names (`INT`, `BIGINT`, `DOUBLE`, `STRING`, `TIMESTAMP`, etc.).
3. **Lightweight `arm64` Runtime**: Deploy on `python3.12` (`arm64`, `256 MB` RAM, no Lambda Layers, no container registry, no VPC).

## Consequences

### Positive

- Zero third-party packages or native C++ binaries to build, upload, or patch: `terraform apply` zips five pure-Python source files directly into `.build/landing_check.zip`.
- Constant-time, low-memory execution regardless of whether the landing Parquet file is 50 MB (`yellow`) or several hundred megabytes (`fhvhv`), because only a few kilobytes of footer metadata cross the network.
- Identical validation code runs in AWS Lambda, local Airflow tasks, and unit tests (`pytest`) on Windows and Linux without `moto` or native layer discrepancies.

### Negative

- Maintaining a custom Thrift Compact Protocol subset (~390 lines in `parquet_footer.py`) requires unit tests against real `pyarrow`-generated and NYC TLC Parquet footers, and would need targeted extensions if a future contract introduced nested structs/maps/decimals not currently used by TLC schemas.
- Footer validation proves file trailer integrity, row count, and column types, but intentionally does not detect mid-file bit rot inside compressed column pages (which is caught immediately in the subsequent Glue full-scan stage).

## Alternatives Considered

- **`pyarrow` via AWS Lambda Layer or AWS SDK for pandas (awswrangler) layer**: Rejected due to >100 MB layer footprint, slower cold starts, larger memory requirements, and coupling Terraform deployments to external layer ARNs or platform-specific wheel builds.
- **Container-image Lambda (`aws_lambda_function` with ECR)**: Rejected because ECR repositories, Docker image builds in CI, and image storage/lifecycle policies add unnecessary cost and moving parts for a footer metadata check.
- **Skipping Lambda and validating schemas only inside AWS Glue**: Rejected because spinning up Glue workers just to discover a truncated upload, wrong filename, or drifted source schema wastes DPU-minutes compared to a 1.4-second Lambda gate.

## Evidence

- Implementation: [lambda/landing_check/parquet_footer.py](../../lambda/landing_check/parquet_footer.py), [lambda/landing_check/handler.py](../../lambda/landing_check/handler.py), [infra/terraform/lambda.tf](../../infra/terraform/lambda.tf).
- Parity verification against `pyarrow` on real NYC TLC January 2024 files:
  - `yellow` `2024-01`: **2,964,624** rows across **3** row groups (`19` columns) — matched `pyarrow` 100%.
  - `fhvhv` `2024-01`: **19,663,930** rows across **19** row groups (`24` columns) — matched `pyarrow` 100%.
- Measured on AWS Lambda (`arm64`, `256 MB`): triggered by S3 on the real 49,961,641-byte `yellow` `2024-01` Parquet upload, it validated the footer and wrote an `ACCEPTED` manifest with `2,964,624` rows in **1.4 s** using **95 MB** of memory.
