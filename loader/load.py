"""Idempotent monthly curated-Parquet warehouse loader for PostgreSQL and Redshift Data API."""

from __future__ import annotations

import argparse
import csv
import json
import os
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from datetime import date, datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from contract.trip_contract import SERVICES
from loader.schema import (
    AUDIT_COLUMN_NAMES,
    AUDIT_TABLE,
    CURATED_STAGE_COLUMNS,
    FHV_BASES_COLUMN_NAMES,
    FHV_BASES_CSV_COLUMN_NAMES,
    FHV_BASES_SERVICE,
    FHV_BASES_TABLE,
    OTHER_CANONICAL_COLUMN_NAMES,
    SCHEMA_NAME,
    TRIPS_COLUMN_NAMES,
    TRIPS_TABLE,
    ddl_statements,
    fhv_bases_ddl,
    load_audit_ddl,
)

if TYPE_CHECKING:
    from glue.storage import Storage

MIN_YEAR = 2009
MAX_YEAR = 2100
DEFAULT_LAKE_ROOT = Path("data/lake")
COPY_BATCH_SIZE = 65_536
DEFAULT_POLL_INTERVAL_SECONDS = 1.0
DEFAULT_POLL_TIMEOUT_SECONDS = 900.0
MAX_AUDIT_ERROR_LEN = 2000
FHV_BASES_REL_PATH = "reference/fhv_base_monthly/fhv_base_monthly.csv"
FHV_BASES_STAGE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("base_license_number", "VARCHAR(16)"),
    ("base_name", "VARCHAR(128)"),
    ("dba", "VARCHAR(128)"),
    ("report_year", "SMALLINT"),
    ("report_month", "SMALLINT"),
    ("month_name", "VARCHAR(16)"),
    ("total_dispatched_trips", "BIGINT"),
    ("total_dispatched_shared_trips", "BIGINT"),
    ("unique_dispatched_vehicles", "INTEGER"),
)


class LoadReconciliationError(ValueError):
    """Raised when warehouse rows loaded do not equal DQ report written_accepted_rows."""


class RedshiftDataApiError(RuntimeError):
    """Raised when a Redshift Data API statement fails, aborts, or returns invalid results."""


def _validate_partition(service: str, year: int, month: int) -> None:
    if service not in SERVICES:
        raise ValueError(f"Unsupported service {service!r}; expected one of {SERVICES}.")
    if isinstance(year, bool) or not isinstance(year, int) or not (MIN_YEAR <= year <= MAX_YEAR):
        raise ValueError(f"Invalid year {year!r}; expected integer in {MIN_YEAR}..{MAX_YEAR}.")
    if isinstance(month, bool) or not isinstance(month, int) or not (1 <= month <= 12):
        raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")


def _validate_expected_rows(expected_rows: int) -> int:
    if isinstance(expected_rows, bool) or not isinstance(expected_rows, int) or expected_rows < 0:
        raise ValueError(f"Invalid expected_rows {expected_rows!r}; expected a non-negative integer.")
    return int(expected_rows)


@dataclass(frozen=True)
class LoadArgs:
    """Validated runtime arguments for loading one monthly curated partition."""

    service: str
    year: int
    month: int
    run_id: str

    def __post_init__(self) -> None:
        _validate_partition(self.service, self.year, self.month)
        if not isinstance(self.run_id, str) or not self.run_id.strip():
            raise ValueError("Invalid run_id; expected a non-empty string.")


class LoaderBackend(Protocol):
    """Warehouse backend capable of loading and reconciling one curated month."""

    def load_month(self, args: LoadArgs, expected_rows: int) -> dict[str, Any]:
        """Atomically replace and reconcile one (service, year, month) partition."""
        ...


def curated_month_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative curated directory for (service, year, month)."""
    _validate_partition(service, year, month)
    return f"curated/service={service}/year={year:04d}/month={month:02d}"


def quality_report_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative Glue DQ report JSON path for (service, year, month)."""
    _validate_partition(service, year, month)
    return f"quality/service={service}/year={year:04d}/month={month:02d}/dq_report.json"


def read_expected_rows(storage: Storage, service: str, year: int, month: int) -> int:
    """Read written_accepted_rows from the Glue DQ report for (service, year, month)."""
    rel_path = quality_report_rel_path(service, year, month)
    raw_text = storage.read_text(rel_path)
    if raw_text is None:
        raise FileNotFoundError(
            f"Glue DQ report not found at {rel_path!r} for service={service!r} ({year:04d}-{month:02d})."
        )

    try:
        payload = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in DQ report at {rel_path!r}: {exc}") from exc

    if not isinstance(payload, dict):
        raise ValueError(f"DQ report at {rel_path!r} must decode to a JSON object.")

    if "written_accepted_rows" not in payload:
        raise ValueError(f"DQ report at {rel_path!r} is missing 'written_accepted_rows'.")

    raw_expected = payload["written_accepted_rows"]
    if isinstance(raw_expected, bool) or not isinstance(raw_expected, int) or raw_expected < 0:
        raise ValueError(
            f"DQ report at {rel_path!r} has invalid written_accepted_rows={raw_expected!r}; "
            "expected a non-negative integer."
        )
    return int(raw_expected)


def _utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _coerce_utc_naive(value: Any) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise ValueError(f"Expected datetime value for timestamp column, got {value!r}.")
    if value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _coerce_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return date.fromisoformat(value)
    raise ValueError(f"Cannot coerce partition pickup_date={value!r} to date.")


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_timestamp(value: datetime) -> str:
    naive = _coerce_utc_naive(value)
    assert naive is not None
    return f"TIMESTAMP '{naive.strftime('%Y-%m-%d %H:%M:%S.%f')}'"


def _validate_clean_token(value: str, label: str, *, forbid_slash: bool = False) -> str:
    cleaned = value.strip() if isinstance(value, str) else ""
    if not cleaned:
        raise ValueError(f"{label} must not be empty.")
    forbidden = {"'", '"', ";", "\n", "\r", "\t", " "}
    if forbid_slash:
        forbidden.add("/")
    if any(ch in cleaned for ch in forbidden):
        raise ValueError(f"Invalid characters in {label}: {value!r}")
    return cleaned


def redshift_stage_ddl_sql(stage_table: str = "stage_trips") -> str:
    """Render CREATE TEMP TABLE DDL matching the physical curated Parquet schema.

    Curated Parquet files contain the 12 canonical columns plus trip_key; pickup_date
    exists only in the Hive directory path and is derived from pickup_ts on INSERT.
    """
    table = _validate_clean_token(stage_table, "stage_table", forbid_slash=True)
    cols = ",\n".join(f"    {name} {sql_type}" for name, sql_type in CURATED_STAGE_COLUMNS)
    return f"CREATE TEMP TABLE {table} (\n{cols}\n)"


def redshift_copy_sql(
    s3_bucket: str,
    service: str,
    year: int,
    month: int,
    iam_role_arn: str,
    stage_table: str = "stage_trips",
) -> str:
    """Render Redshift COPY SQL loading one month's curated Parquet prefix into *stage_table*."""
    bucket = _validate_clean_token(s3_bucket, "s3_bucket", forbid_slash=True)
    role_arn = _validate_clean_token(iam_role_arn, "iam_role_arn")
    table = _validate_clean_token(stage_table, "stage_table", forbid_slash=True)
    rel_dir = curated_month_rel_path(service, year, month)
    s3_uri = f"s3://{bucket}/{rel_dir}/"
    return f"COPY {table}\nFROM {_sql_quote(s3_uri)}\nIAM_ROLE {_sql_quote(role_arn)}\nFORMAT AS PARQUET"


def redshift_delete_month_sql(service: str, year: int, month: int) -> str:
    """Render DELETE SQL removing one (service, source_year, source_month) slice from raw.trips."""
    _validate_partition(service, year, month)
    return (
        f"DELETE FROM {TRIPS_TABLE}\n"
        f"WHERE service = {_sql_quote(service)} AND source_year = {int(year)} AND source_month = {int(month)}"
    )


def redshift_insert_from_stage_sql(
    args: LoadArgs,
    loaded_at: datetime,
    stage_table: str = "stage_trips",
) -> str:
    """Render INSERT ... SELECT moving staged rows into raw.trips.

    In glue/transform.py (with Spark session timeZone pinned to UTC in glue/job.py),
    pickup_date is constructed as F.to_date(F.col('pickup_ts')) on non-null UTC
    pickup_ts values, so DATE(pickup_ts) in UTC reconstructs pickup_date identically.
    """
    table = _validate_clean_token(stage_table, "stage_table", forbid_slash=True)
    target_cols = ",\n    ".join(TRIPS_COLUMN_NAMES)
    other_cols = ",\n    ".join(OTHER_CANONICAL_COLUMN_NAMES)
    select_exprs = (
        "    trip_key,\n"
        f"    {_sql_quote(args.service)} AS service,\n"
        "    DATE(pickup_ts) AS pickup_date,\n"
        f"    {other_cols},\n"
        f"    {int(args.year)} AS source_year,\n"
        f"    {int(args.month)} AS source_month,\n"
        f"    {_sql_quote(args.run_id)} AS load_run_id,\n"
        f"    {_sql_timestamp(loaded_at)} AS loaded_at"
    )
    return f"INSERT INTO {TRIPS_TABLE} (\n    {target_cols}\n)\nSELECT\n{select_exprs}\nFROM {table}"


def redshift_load_batch_sql(
    args: LoadArgs,
    expected_rows: int,
    s3_bucket: str,
    iam_role_arn: str,
    started_at: datetime,
) -> list[str]:
    """Build the atomic Redshift Data API batch statements for loading one month."""
    checked_expected = _validate_expected_rows(expected_rows)
    month_where = (
        f"service = {_sql_quote(args.service)} "
        f"AND source_year = {int(args.year)} "
        f"AND source_month = {int(args.month)}"
    )
    audit_cols = ", ".join(AUDIT_COLUMN_NAMES)

    count_pre_delete_sql = (
        "CREATE TEMP TABLE stage_counts AS\n"
        "SELECT COUNT(*)::BIGINT AS rows_deleted\n"
        f"FROM {TRIPS_TABLE}\n"
        f"WHERE {month_where}"
    )
    insert_audit_sql = (
        f"INSERT INTO {AUDIT_TABLE} ({audit_cols})\n"
        "SELECT\n"
        f"    {_sql_quote(args.run_id)},\n"
        f"    {_sql_quote(args.service)},\n"
        f"    {int(args.year)},\n"
        f"    {int(args.month)},\n"
        f"    {checked_expected},\n"
        "    c.rows_deleted,\n"
        f"    (SELECT COUNT(*)::BIGINT FROM {TRIPS_TABLE} WHERE {month_where}),\n"
        "    'SUCCEEDED',\n"
        f"    {_sql_timestamp(started_at)},\n"
        "    GETDATE(),\n"
        "    NULL\n"
        "FROM stage_counts AS c"
    )
    final_counts_sql = (
        "SELECT\n"
        "    c.rows_deleted,\n"
        f"    (SELECT COUNT(*)::BIGINT FROM {TRIPS_TABLE} WHERE {month_where}) AS rows_loaded\n"
        "FROM stage_counts AS c"
    )

    return [
        *ddl_statements("redshift"),
        redshift_stage_ddl_sql("stage_trips"),
        redshift_copy_sql(s3_bucket, args.service, args.year, args.month, iam_role_arn, "stage_trips"),
        count_pre_delete_sql,
        redshift_delete_month_sql(args.service, args.year, args.month),
        redshift_insert_from_stage_sql(args, started_at, "stage_trips"),
        insert_audit_sql,
        final_counts_sql,
    ]


def redshift_compensating_batch_sql(
    args: LoadArgs,
    expected_rows: int,
    rows_deleted: int,
    rows_loaded: int,
    started_at: datetime,
    finished_at: datetime,
    error: str,
) -> list[str]:
    """Build compensating SQL when post-batch row counts do not match expected_rows.

    Redshift Data API executes BatchExecuteStatement as a single server-side transaction
    that commits upon finishing the final SELECT; it cannot conditionally roll back
    mid-batch based on a client-side assertion. On mismatch, this compensating batch
    removes the loaded partition slice, clears the optimistic SUCCEEDED audit row for
    this run_id, and records a FAILED audit entry.
    """
    checked_expected = _validate_expected_rows(expected_rows)
    audit_cols = ", ".join(AUDIT_COLUMN_NAMES)
    truncated_err = error[:MAX_AUDIT_ERROR_LEN]

    clear_optimistic_audit = (
        f"DELETE FROM {AUDIT_TABLE}\n"
        f"WHERE run_id = {_sql_quote(args.run_id)} AND status = 'SUCCEEDED'"
    )
    failed_audit_sql = (
        f"INSERT INTO {AUDIT_TABLE} ({audit_cols})\n"
        "VALUES (\n"
        f"    {_sql_quote(args.run_id)},\n"
        f"    {_sql_quote(args.service)},\n"
        f"    {int(args.year)},\n"
        f"    {int(args.month)},\n"
        f"    {checked_expected},\n"
        f"    {int(rows_deleted)},\n"
        f"    {int(rows_loaded)},\n"
        "    'FAILED',\n"
        f"    {_sql_timestamp(started_at)},\n"
        f"    {_sql_timestamp(finished_at)},\n"
        f"    {_sql_quote(truncated_err)}\n"
        ")"
    )
    return [
        redshift_delete_month_sql(args.service, args.year, args.month),
        clear_optimistic_audit,
        failed_audit_sql,
    ]


def redshift_failed_audit_batch_sql(
    args: LoadArgs,
    expected_rows: int,
    started_at: datetime,
    finished_at: datetime,
    error: str,
) -> list[str]:
    """Build SQL batch recording a FAILED audit row when the main batch itself aborts."""
    checked_expected = _validate_expected_rows(expected_rows)
    audit_cols = ", ".join(AUDIT_COLUMN_NAMES)
    truncated_err = error[:MAX_AUDIT_ERROR_LEN]
    insert_failed = (
        f"INSERT INTO {AUDIT_TABLE} ({audit_cols})\n"
        "VALUES (\n"
        f"    {_sql_quote(args.run_id)},\n"
        f"    {_sql_quote(args.service)},\n"
        f"    {int(args.year)},\n"
        f"    {int(args.month)},\n"
        f"    {checked_expected},\n"
        "    0,\n"
        "    0,\n"
        "    'FAILED',\n"
        f"    {_sql_timestamp(started_at)},\n"
        f"    {_sql_timestamp(finished_at)},\n"
        f"    {_sql_quote(truncated_err)}\n"
        ")"
    )
    return [
        f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}",
        load_audit_ddl("redshift"),
        insert_failed,
    ]


# ---------------------------------------------------------------------------
# Reference dataset: monthly FHV base filings (full replace, not partitioned)
# ---------------------------------------------------------------------------


class ReferenceLoaderBackend(Protocol):
    """Warehouse backend capable of fully replacing the FHV base reference table."""

    def load_fhv_bases(self, run_id: str, source: str | Path) -> dict[str, Any]:
        """Replace raw.fhv_base_monthly from *source* in one transaction and audit the load."""
        ...


def load_reference_bases(backend: ReferenceLoaderBackend, run_id: str, source: str | Path) -> dict[str, Any]:
    """Fully replace raw.fhv_base_monthly from *source* using *backend* and record an audit row."""
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("Invalid run_id; expected a non-empty string.")
    return backend.load_fhv_bases(run_id.strip(), source)


def _opt_text(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _opt_int(value: str | None) -> int | None:
    cleaned = _opt_text(value)
    return None if cleaned is None else int(Decimal(cleaned))


def read_fhv_bases_csv(path: Path) -> list[tuple[Any, ...]]:
    """Parse the FHV base CSV into tuples ordered like FHV_BASES_CSV_COLUMN_NAMES.

    Empty strings become NULL; year/month/count columns are cast to integers.
    """
    rows: list[tuple[Any, ...]] = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for rec in reader:
            license_no = _opt_text(rec.get("base_license_number"))
            year = _opt_int(rec.get("year"))
            month = _opt_int(rec.get("month"))
            if license_no is None or year is None or month is None:
                raise ValueError(f"FHV base row is missing license/year/month: {rec!r}")
            rows.append(
                (
                    license_no,
                    _opt_text(rec.get("base_name")),
                    _opt_text(rec.get("dba")),
                    year,
                    month,
                    _opt_int(rec.get("total_dispatched_trips")),
                    _opt_int(rec.get("total_dispatched_shared_trips")),
                    _opt_int(rec.get("unique_dispatched_vehicles")),
                )
            )
    return rows


def redshift_fhv_bases_batch_sql(
    run_id: str,
    s3_bucket: str,
    iam_role_arn: str,
    started_at: datetime,
) -> list[str]:
    """Build the Redshift Data API batch fully replacing raw.fhv_base_monthly from the lake CSV.

    The last statement returns (rows_deleted, rows_loaded, expected_rows) where expected_rows is
    the number of data rows COPY staged from the file.
    """
    bucket = _validate_clean_token(s3_bucket, "s3_bucket", forbid_slash=True)
    role_arn = _validate_clean_token(iam_role_arn, "iam_role_arn")
    audit_cols = ", ".join(AUDIT_COLUMN_NAMES)
    target_cols = ", ".join(FHV_BASES_COLUMN_NAMES)
    stage_cols = ",\n".join(f"    {name} {sql_type}" for name, sql_type in FHV_BASES_STAGE_COLUMNS)
    s3_uri = f"s3://{bucket}/{FHV_BASES_REL_PATH}"
    csv_cols = ",\n    ".join(FHV_BASES_CSV_COLUMN_NAMES)
    copy_sql = (
        "COPY stage_fhv_bases (\n    base_license_number, base_name, dba, report_year, report_month,\n"
        "    month_name, total_dispatched_trips, total_dispatched_shared_trips, unique_dispatched_vehicles\n)\n"
        f"FROM {_sql_quote(s3_uri)}\nIAM_ROLE {_sql_quote(role_arn)}\nCSV IGNOREHEADER 1 EMPTYASNULL"
    )
    count_sql = (
        "CREATE TEMP TABLE stage_fhv_counts AS\n"
        "SELECT\n"
        f"    (SELECT COUNT(*) FROM {FHV_BASES_TABLE})::BIGINT AS rows_deleted,\n"
        "    (SELECT COUNT(*) FROM stage_fhv_bases)::BIGINT AS expected_rows,\n"
        "    COALESCE(MAX(report_year * 100 + report_month), 190001)::INTEGER AS max_period\n"
        "FROM stage_fhv_bases"
    )
    insert_sql = (
        f"INSERT INTO {FHV_BASES_TABLE} ({target_cols})\n"
        f"SELECT\n    {csv_cols},\n"
        f"    {_sql_quote(run_id)},\n"
        f"    {_sql_timestamp(started_at)}\n"
        "FROM stage_fhv_bases"
    )
    audit_sql = (
        f"INSERT INTO {AUDIT_TABLE} ({audit_cols})\n"
        "SELECT\n"
        f"    {_sql_quote(run_id)},\n"
        f"    {_sql_quote(FHV_BASES_SERVICE)},\n"
        "    c.max_period / 100,\n"
        "    c.max_period % 100,\n"
        "    c.expected_rows,\n"
        "    c.rows_deleted,\n"
        f"    (SELECT COUNT(*)::BIGINT FROM {FHV_BASES_TABLE}),\n"
        "    'SUCCEEDED',\n"
        f"    {_sql_timestamp(started_at)},\n"
        "    GETDATE(),\n"
        "    NULL\n"
        "FROM stage_fhv_counts AS c"
    )
    final_sql = (
        "SELECT\n"
        "    c.rows_deleted,\n"
        f"    (SELECT COUNT(*)::BIGINT FROM {FHV_BASES_TABLE}) AS rows_loaded,\n"
        "    c.expected_rows\n"
        "FROM stage_fhv_counts AS c"
    )
    return [
        f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}",
        fhv_bases_ddl("redshift"),
        load_audit_ddl("redshift"),
        f"CREATE TEMP TABLE stage_fhv_bases (\n{stage_cols}\n)",
        copy_sql,
        count_sql,
        f"DELETE FROM {FHV_BASES_TABLE}",
        insert_sql,
        audit_sql,
        final_sql,
    ]


def redshift_fhv_bases_failure_batch_sql(
    run_id: str,
    expected_rows: int,
    rows_deleted: int,
    rows_loaded: int,
    started_at: datetime,
    finished_at: datetime,
    error: str,
    *,
    clear_table: bool,
) -> list[str]:
    """Build SQL recording a FAILED reference load; optionally empties a mismatched table first."""
    audit_cols = ", ".join(AUDIT_COLUMN_NAMES)
    failed = (
        f"INSERT INTO {AUDIT_TABLE} ({audit_cols})\n"
        "VALUES (\n"
        f"    {_sql_quote(run_id)},\n"
        f"    {_sql_quote(FHV_BASES_SERVICE)},\n"
        "    1900,\n"
        "    1,\n"
        f"    {_validate_expected_rows(expected_rows)},\n"
        f"    {int(rows_deleted)},\n"
        f"    {int(rows_loaded)},\n"
        "    'FAILED',\n"
        f"    {_sql_timestamp(started_at)},\n"
        f"    {_sql_timestamp(finished_at)},\n"
        f"    {_sql_quote(error[:MAX_AUDIT_ERROR_LEN])}\n"
        ")"
    )
    stmts = [f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}", load_audit_ddl("redshift")]
    if clear_table:
        stmts.append(f"DELETE FROM {FHV_BASES_TABLE}")
        stmts.append(
            f"DELETE FROM {AUDIT_TABLE} WHERE run_id = {_sql_quote(run_id)} "
            f"AND service = {_sql_quote(FHV_BASES_SERVICE)} AND status = 'SUCCEEDED'"
        )
    stmts.append(failed)
    return stmts


class PostgresBackend:
    """Local/CI PostgreSQL warehouse loader using psycopg v3 COPY and pyarrow.dataset."""

    def __init__(self, dsn: str, lake_root: str | Path = DEFAULT_LAKE_ROOT) -> None:
        if not isinstance(dsn, str) or not dsn.strip():
            raise ValueError("PostgreSQL DSN must be a non-empty string.")
        if not str(lake_root).strip():
            raise ValueError("lake_root must not be empty.")
        self.dsn: str = dsn.strip()
        self.lake_root: Path = Path(lake_root).resolve()

    def _stage_curated_parquet(
        self,
        cur: Any,
        args: LoadArgs,
        expected_rows: int,
        loaded_at: datetime,
    ) -> None:
        import pyarrow as pa
        import pyarrow.dataset as ds

        rel_dir = curated_month_rel_path(args.service, args.year, args.month)
        month_dir = self.lake_root.joinpath(*rel_dir.split("/"))
        if not month_dir.exists():
            if expected_rows == 0:
                return
            raise FileNotFoundError(f"Curated Parquet directory not found: {month_dir}")

        partitioning = ds.partitioning(pa.schema([("pickup_date", pa.date32())]), flavor="hive")
        dataset = ds.dataset(
            month_dir,
            format="parquet",
            partitioning=partitioning,
            ignore_prefixes=[".", "_"],
        )
        if not dataset.files:
            return

        read_cols = ["trip_key", "pickup_date", *OTHER_CANONICAL_COLUMN_NAMES]
        missing = [col for col in read_cols if col not in dataset.schema.names]
        if missing:
            raise ValueError(f"Curated Parquet dataset at {month_dir} is missing required columns: {missing}")

        copy_sql = f"COPY stage_trips ({', '.join(TRIPS_COLUMN_NAMES)}) FROM STDIN"
        ts_columns = {"pickup_ts", "dropoff_ts"}
        with cur.copy(copy_sql) as copy:
            for batch in dataset.to_batches(columns=read_cols, batch_size=COPY_BATCH_SIZE):
                cols = {name: batch.column(name).to_pylist() for name in read_cols}
                trip_keys = cols["trip_key"]
                pickup_dates = [_coerce_date(val) for val in cols["pickup_date"]]
                canonical_cols = [
                    [_coerce_utc_naive(val) for val in cols[name]] if name in ts_columns else cols[name]
                    for name in OTHER_CANONICAL_COLUMN_NAMES
                ]
                for idx in range(batch.num_rows):
                    copy.write_row(
                        (
                            trip_keys[idx],
                            args.service,
                            pickup_dates[idx],
                            *(col_vals[idx] for col_vals in canonical_cols),
                            args.year,
                            args.month,
                            args.run_id,
                            loaded_at,
                        )
                    )

    def load_month(self, args: LoadArgs, expected_rows: int) -> dict[str, Any]:
        """Execute an atomic delete-insert load into PostgreSQL and reconcile row counts."""
        import psycopg

        checked_expected = _validate_expected_rows(expected_rows)
        audit_cols_csv = ", ".join(AUDIT_COLUMN_NAMES)
        audit_placeholders = ", ".join(["%s"] * len(AUDIT_COLUMN_NAMES))
        insert_audit_sql = f"INSERT INTO {AUDIT_TABLE} ({audit_cols_csv}) VALUES ({audit_placeholders})"
        trips_cols_csv = ", ".join(TRIPS_COLUMN_NAMES)

        with psycopg.connect(self.dsn) as conn:
            # Bootstrap schema/tables in an initial transaction so raw.load_audit persists across rollbacks.
            with conn.cursor() as ddl_cur:
                ddl_cur.execute("SET TIME ZONE 'UTC'")
                for stmt in ddl_statements("postgres"):
                    ddl_cur.execute(stmt)
            conn.commit()

            started_at = _utc_now_naive()
            rows_deleted = 0
            rows_loaded = 0
            try:
                with conn.cursor() as cur:
                    cur.execute("SET TIME ZONE 'UTC'")
                    cur.execute(f"CREATE TEMP TABLE stage_trips (LIKE {TRIPS_TABLE}) ON COMMIT DROP")
                    self._stage_curated_parquet(cur, args, checked_expected, started_at)

                    cur.execute(
                        f"DELETE FROM {TRIPS_TABLE} WHERE service = %s AND source_year = %s AND source_month = %s",
                        (args.service, args.year, args.month),
                    )
                    rows_deleted = max(0, int(cur.rowcount))

                    cur.execute(
                        f"INSERT INTO {TRIPS_TABLE} ({trips_cols_csv}) SELECT {trips_cols_csv} FROM stage_trips"
                    )

                    cur.execute(
                        f"SELECT COUNT(*) FROM {TRIPS_TABLE} "
                        "WHERE service = %s AND source_year = %s AND source_month = %s",
                        (args.service, args.year, args.month),
                    )
                    row = cur.fetchone()
                    rows_loaded = int(row[0]) if row is not None else 0

                    if rows_loaded != checked_expected:
                        raise LoadReconciliationError(
                            f"Warehouse reconciliation failed for service={args.service!r} "
                            f"({args.year:04d}-{args.month:02d}): expected_rows={checked_expected}, "
                            f"rows_loaded={rows_loaded}."
                        )

                    finished_at = _utc_now_naive()
                    cur.execute(
                        insert_audit_sql,
                        (
                            args.run_id,
                            args.service,
                            args.year,
                            args.month,
                            checked_expected,
                            rows_deleted,
                            rows_loaded,
                            "SUCCEEDED",
                            started_at,
                            finished_at,
                            None,
                        ),
                    )
                conn.commit()
            except Exception as exc:
                conn.rollback()
                finished_at = _utc_now_naive()
                with conn.cursor() as audit_cur:
                    audit_cur.execute(
                        insert_audit_sql,
                        (
                            args.run_id,
                            args.service,
                            args.year,
                            args.month,
                            checked_expected,
                            rows_deleted,
                            rows_loaded,
                            "FAILED",
                            started_at,
                            finished_at,
                            str(exc)[:MAX_AUDIT_ERROR_LEN],
                        ),
                    )
                conn.commit()
                raise

        return {
            "service": args.service,
            "year": args.year,
            "month": args.month,
            "run_id": args.run_id,
            "expected_rows": checked_expected,
            "rows_deleted": rows_deleted,
            "rows_loaded": rows_loaded,
            "status": "SUCCEEDED",
        }

    def load_fhv_bases(self, run_id: str, source: str | Path) -> dict[str, Any]:
        """Replace raw.fhv_base_monthly from a local CSV in one transaction (COPY) and audit it."""
        import psycopg

        rows = read_fhv_bases_csv(Path(source))
        expected_rows = len(rows)
        if expected_rows == 0:
            raise ValueError(f"FHV base CSV {source} contains no data rows.")
        max_year, max_month = max((row[3], row[4]) for row in rows)
        audit_cols_csv = ", ".join(AUDIT_COLUMN_NAMES)
        audit_placeholders = ", ".join(["%s"] * len(AUDIT_COLUMN_NAMES))
        insert_audit_sql = f"INSERT INTO {AUDIT_TABLE} ({audit_cols_csv}) VALUES ({audit_placeholders})"
        target_cols_csv = ", ".join(FHV_BASES_COLUMN_NAMES)

        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as ddl_cur:
                ddl_cur.execute("SET TIME ZONE 'UTC'")
                for stmt in ddl_statements("postgres"):
                    ddl_cur.execute(stmt)
                ddl_cur.execute(fhv_bases_ddl("postgres"))
            conn.commit()

            started_at = _utc_now_naive()
            rows_deleted = 0
            rows_loaded = 0
            try:
                with conn.cursor() as cur:
                    cur.execute("SET TIME ZONE 'UTC'")
                    cur.execute(f"DELETE FROM {FHV_BASES_TABLE}")
                    rows_deleted = max(0, int(cur.rowcount))
                    with cur.copy(f"COPY {FHV_BASES_TABLE} ({target_cols_csv}) FROM STDIN") as copy:
                        for row in rows:
                            copy.write_row((*row, run_id, started_at))
                    cur.execute(f"SELECT COUNT(*) FROM {FHV_BASES_TABLE}")
                    fetched = cur.fetchone()
                    rows_loaded = int(fetched[0]) if fetched is not None else 0
                    if rows_loaded != expected_rows:
                        raise LoadReconciliationError(
                            f"FHV base reconciliation failed: expected_rows={expected_rows}, "
                            f"rows_loaded={rows_loaded}."
                        )
                    cur.execute(
                        insert_audit_sql,
                        (
                            run_id,
                            FHV_BASES_SERVICE,
                            max_year,
                            max_month,
                            expected_rows,
                            rows_deleted,
                            rows_loaded,
                            "SUCCEEDED",
                            started_at,
                            _utc_now_naive(),
                            None,
                        ),
                    )
                conn.commit()
            except Exception as exc:
                conn.rollback()
                with conn.cursor() as audit_cur:
                    audit_cur.execute(
                        insert_audit_sql,
                        (
                            run_id,
                            FHV_BASES_SERVICE,
                            max_year,
                            max_month,
                            expected_rows,
                            rows_deleted,
                            rows_loaded,
                            "FAILED",
                            started_at,
                            _utc_now_naive(),
                            str(exc)[:MAX_AUDIT_ERROR_LEN],
                        ),
                    )
                conn.commit()
                raise

        return {
            "service": FHV_BASES_SERVICE,
            "run_id": run_id,
            "expected_rows": expected_rows,
            "rows_deleted": rows_deleted,
            "rows_loaded": rows_loaded,
            "status": "SUCCEEDED",
        }


def _extract_int_cell(cell: Mapping[str, Any], label: str) -> int:
    if "longValue" in cell:
        return int(cell["longValue"])
    if "stringValue" in cell:
        return int(cell["stringValue"])
    if "doubleValue" in cell:
        return int(cell["doubleValue"])
    raise RedshiftDataApiError(f"Unexpected Redshift Data API result cell for {label}: {cell!r}")


class RedshiftDataApiBackend:
    """Amazon Redshift Serverless warehouse loader using the boto3 Redshift Data API."""

    def __init__(
        self,
        workgroup: str,
        database: str,
        iam_role_arn: str,
        s3_bucket: str,
        client: Any = None,
        *,
        poll_interval_seconds: float = DEFAULT_POLL_INTERVAL_SECONDS,
        timeout_seconds: float = DEFAULT_POLL_TIMEOUT_SECONDS,
    ) -> None:
        self.workgroup: str = _validate_clean_token(workgroup, "workgroup")
        self.database: str = _validate_clean_token(database, "database")
        self.iam_role_arn: str = _validate_clean_token(iam_role_arn, "iam_role_arn")
        self.s3_bucket: str = _validate_clean_token(s3_bucket, "s3_bucket", forbid_slash=True)
        if poll_interval_seconds < 0:
            raise ValueError("poll_interval_seconds must be >= 0.")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0.")
        self.poll_interval_seconds: float = float(poll_interval_seconds)
        self.timeout_seconds: float = float(timeout_seconds)
        self._client: Any = client

    def _get_client(self) -> Any:
        if self._client is None:
            import boto3

            self._client = boto3.client("redshift-data")
        return self._client

    def _wait_for_statement(self, statement_id: str) -> dict[str, Any]:
        client = self._get_client()
        deadline = time.monotonic() + self.timeout_seconds
        while True:
            desc: dict[str, Any] = client.describe_statement(Id=statement_id)
            status = str(desc.get("Status", ""))
            if status == "FINISHED":
                return desc
            if status in {"FAILED", "ABORTED"}:
                detail = desc.get("Error") or "no error detail returned"
                raise RedshiftDataApiError(
                    f"Redshift Data API batch {statement_id!r} ended with status={status!r}: {detail}"
                )
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Timed out after {self.timeout_seconds}s waiting for Redshift Data API "
                    f"statement {statement_id!r} (last status={status!r})."
                )
            if self.poll_interval_seconds > 0:
                time.sleep(self.poll_interval_seconds)

    def _execute_batch(self, sqls: list[str]) -> tuple[str, dict[str, Any]]:
        client = self._get_client()
        resp = client.batch_execute_statement(
            WorkgroupName=self.workgroup,
            Database=self.database,
            Sqls=sqls,
        )
        statement_id = str(resp["Id"])
        desc = self._wait_for_statement(statement_id)
        return statement_id, desc

    def _read_load_counts(self, statement_id: str, desc: Mapping[str, Any]) -> tuple[int, int]:
        result_id = statement_id
        sub_statements = desc.get("SubStatements") or []
        for sub in reversed(sub_statements):
            if isinstance(sub, Mapping) and sub.get("HasResultSet") and "Id" in sub:
                result_id = str(sub["Id"])
                break
        else:
            if sub_statements and isinstance(sub_statements[-1], Mapping) and "Id" in sub_statements[-1]:
                result_id = str(sub_statements[-1]["Id"])

        result = self._get_client().get_statement_result(Id=result_id)
        records = result.get("Records") or []
        if not records or len(records[0]) < 2:
            raise RedshiftDataApiError(
                f"Redshift Data API result {result_id!r} did not return (rows_deleted, rows_loaded): {result!r}"
            )
        first_row = records[0]
        rows_deleted = _extract_int_cell(first_row[0], "rows_deleted")
        rows_loaded = _extract_int_cell(first_row[1], "rows_loaded")
        return rows_deleted, rows_loaded

    def load_month(self, args: LoadArgs, expected_rows: int) -> dict[str, Any]:
        """Load one curated month via Redshift Data API and reconcile against expected_rows."""
        checked_expected = _validate_expected_rows(expected_rows)
        started_at = _utc_now_naive()
        sqls = redshift_load_batch_sql(
            args=args,
            expected_rows=checked_expected,
            s3_bucket=self.s3_bucket,
            iam_role_arn=self.iam_role_arn,
            started_at=started_at,
        )

        try:
            statement_id, desc = self._execute_batch(sqls)
        except Exception as exc:
            finished_at = _utc_now_naive()
            failed_sqls = redshift_failed_audit_batch_sql(
                args=args,
                expected_rows=checked_expected,
                started_at=started_at,
                finished_at=finished_at,
                error=str(exc),
            )
            self._execute_batch(failed_sqls)
            raise

        rows_deleted, rows_loaded = self._read_load_counts(statement_id, desc)
        if rows_loaded != checked_expected:
            err = LoadReconciliationError(
                f"Warehouse reconciliation failed for service={args.service!r} "
                f"({args.year:04d}-{args.month:02d}): expected_rows={checked_expected}, "
                f"rows_loaded={rows_loaded}."
            )
            finished_at = _utc_now_naive()
            comp_sqls = redshift_compensating_batch_sql(
                args=args,
                expected_rows=checked_expected,
                rows_deleted=rows_deleted,
                rows_loaded=rows_loaded,
                started_at=started_at,
                finished_at=finished_at,
                error=str(err),
            )
            self._execute_batch(comp_sqls)
            raise err

        return {
            "service": args.service,
            "year": args.year,
            "month": args.month,
            "run_id": args.run_id,
            "expected_rows": checked_expected,
            "rows_deleted": rows_deleted,
            "rows_loaded": rows_loaded,
            "status": "SUCCEEDED",
        }

    def load_fhv_bases(self, run_id: str, source: str | Path = FHV_BASES_REL_PATH) -> dict[str, Any]:
        """Replace raw.fhv_base_monthly from the lake CSV via COPY (*source* is informational)."""
        started_at = _utc_now_naive()
        sqls = redshift_fhv_bases_batch_sql(run_id, self.s3_bucket, self.iam_role_arn, started_at)
        try:
            statement_id, desc = self._execute_batch(sqls)
        except Exception as exc:
            self._execute_batch(
                redshift_fhv_bases_failure_batch_sql(
                    run_id, 0, 0, 0, started_at, _utc_now_naive(), str(exc), clear_table=False
                )
            )
            raise

        result_id = statement_id
        for sub in reversed(desc.get("SubStatements") or []):
            if isinstance(sub, Mapping) and sub.get("HasResultSet") and "Id" in sub:
                result_id = str(sub["Id"])
                break
        records = self._get_client().get_statement_result(Id=result_id).get("Records") or []
        if not records or len(records[0]) < 3:
            raise RedshiftDataApiError(f"Redshift Data API result {result_id!r} did not return 3 counts.")
        rows_deleted = _extract_int_cell(records[0][0], "rows_deleted")
        rows_loaded = _extract_int_cell(records[0][1], "rows_loaded")
        expected_rows = _extract_int_cell(records[0][2], "expected_rows")
        if rows_loaded != expected_rows or expected_rows == 0:
            err = LoadReconciliationError(
                f"FHV base reconciliation failed: expected_rows={expected_rows}, rows_loaded={rows_loaded}."
            )
            self._execute_batch(
                redshift_fhv_bases_failure_batch_sql(
                    run_id,
                    expected_rows,
                    rows_deleted,
                    rows_loaded,
                    started_at,
                    _utc_now_naive(),
                    str(err),
                    clear_table=True,
                )
            )
            raise err
        return {
            "service": FHV_BASES_SERVICE,
            "run_id": run_id,
            "expected_rows": expected_rows,
            "rows_deleted": rows_deleted,
            "rows_loaded": rows_loaded,
            "status": "SUCCEEDED",
        }


def load_month(backend: LoaderBackend, args: LoadArgs, expected_rows: int) -> dict[str, Any]:
    """Load one (service, year, month) partition using *backend* and reconcile against *expected_rows*."""
    if not isinstance(args, LoadArgs):
        raise TypeError(f"Expected LoadArgs instance, got {type(args).__name__}.")
    checked_expected = _validate_expected_rows(expected_rows)
    return backend.load_month(args, checked_expected)


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Required environment variable {name} is not set.")
    return value


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m loader",
        description="Idempotently load one monthly curated Parquet partition into Postgres or Redshift.",
    )
    parser.add_argument(
        "--backend",
        required=True,
        choices=("postgres", "redshift"),
        help="Target warehouse backend ('postgres' or 'redshift').",
    )
    parser.add_argument(
        "--dataset",
        choices=("trips", "fhv_bases"),
        default="trips",
        help="Dataset to load: curated trips (default; needs --service/--year/--month) or the FHV base reference.",
    )
    parser.add_argument(
        "--service",
        choices=SERVICES,
        help="TLC service identifier ('yellow' or 'fhvhv').",
    )
    parser.add_argument(
        "--year",
        type=int,
        help="Target four-digit partition year (e.g. 2024).",
    )
    parser.add_argument(
        "--month",
        type=int,
        choices=range(1, 13),
        metavar="{1..12}",
        help="Target partition month in 1..12.",
    )
    loc_group = parser.add_mutually_exclusive_group()
    loc_group.add_argument(
        "--lake-root",
        type=Path,
        default=None,
        help="Local lake root directory (used with --backend postgres; defaults to data/lake).",
    )
    loc_group.add_argument(
        "--bucket",
        type=str,
        default=None,
        help="S3 data-lake bucket override (used with --backend redshift; defaults to DATA_LAKE_BUCKET).",
    )
    parser.add_argument(
        "--run-id",
        type=str,
        default=None,
        help="Optional run identifier (defaults to a fresh UUID4).",
    )
    return parser


def _main_fhv_bases(parser: argparse.ArgumentParser, parsed: argparse.Namespace, run_id: str) -> int:
    """Load the FHV base reference dataset (full replace) and print the result."""
    if parsed.backend == "postgres":
        if parsed.bucket is not None:
            parser.error("--bucket cannot be used with --backend postgres; pass --lake-root instead.")
        lake_root = parsed.lake_root if parsed.lake_root is not None else DEFAULT_LAKE_ROOT
        csv_path = Path(lake_root).resolve().joinpath(*FHV_BASES_REL_PATH.split("/"))
        if not csv_path.is_file():
            raise FileNotFoundError(f"FHV base CSV not found: {csv_path}")
        pg_backend = PostgresBackend(dsn=_require_env("PG_DSN"), lake_root=lake_root)
        result = load_reference_bases(pg_backend, run_id, csv_path)
    else:
        if parsed.lake_root is not None:
            parser.error("--lake-root cannot be used with --backend redshift; pass --bucket instead.")
        bucket = (parsed.bucket or "").strip() or _require_env("DATA_LAKE_BUCKET")
        rs_backend = RedshiftDataApiBackend(
            workgroup=_require_env("REDSHIFT_WORKGROUP"),
            database=_require_env("REDSHIFT_DATABASE"),
            iam_role_arn=_require_env("REDSHIFT_COPY_ROLE_ARN"),
            s3_bucket=bucket,
        )
        result = load_reference_bases(rs_backend, run_id, FHV_BASES_REL_PATH)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for loading and reconciling one curated monthly partition."""
    parser = _build_parser()
    parsed = parser.parse_args(argv)

    from glue.storage import LocalStorage, S3Storage

    run_id = (parsed.run_id or "").strip() or str(uuid.uuid4())

    if parsed.dataset == "fhv_bases":
        return _main_fhv_bases(parser, parsed, run_id)

    if parsed.service is None or parsed.year is None or parsed.month is None:
        parser.error("--service, --year and --month are required for --dataset trips.")
    load_args = LoadArgs(
        service=parsed.service,
        year=parsed.year,
        month=parsed.month,
        run_id=run_id,
    )

    if parsed.backend == "postgres":
        if parsed.bucket is not None:
            parser.error("--bucket cannot be used with --backend postgres; pass --lake-root instead.")
        dsn = _require_env("PG_DSN")
        lake_root = parsed.lake_root if parsed.lake_root is not None else DEFAULT_LAKE_ROOT
        storage: Storage = LocalStorage(lake_root)
        expected_rows = read_expected_rows(storage, load_args.service, load_args.year, load_args.month)
        pg_backend = PostgresBackend(dsn=dsn, lake_root=lake_root)
        result = load_month(pg_backend, load_args, expected_rows)
    else:
        if parsed.lake_root is not None:
            parser.error("--lake-root cannot be used with --backend redshift; pass --bucket instead.")
        workgroup = _require_env("REDSHIFT_WORKGROUP")
        database = _require_env("REDSHIFT_DATABASE")
        iam_role_arn = _require_env("REDSHIFT_COPY_ROLE_ARN")
        bucket = (parsed.bucket or "").strip() or _require_env("DATA_LAKE_BUCKET")
        storage = S3Storage(bucket)
        expected_rows = read_expected_rows(storage, load_args.service, load_args.year, load_args.month)
        rs_backend = RedshiftDataApiBackend(
            workgroup=workgroup,
            database=database,
            iam_role_arn=iam_role_arn,
            s3_bucket=bucket,
        )
        result = load_month(rs_backend, load_args, expected_rows)

    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
