"""Contract-driven warehouse DDL generator for PostgreSQL and Amazon Redshift."""

from __future__ import annotations

from typing import Literal

from contract.trip_contract import CANONICAL_COLUMNS

Dialect = Literal["postgres", "redshift"]
DIALECTS: tuple[Dialect, ...] = ("postgres", "redshift")

SCHEMA_NAME = "raw"
TRIPS_TABLE = f"{SCHEMA_NAME}.trips"
AUDIT_TABLE = f"{SCHEMA_NAME}.load_audit"

_STRING_WIDTHS: dict[str, int] = {
    "service": 8,
    "vendor_code": 16,
}
_DEFAULT_STRING_WIDTH = 64

_SPARK_TO_SQL_TYPE: dict[str, str] = {
    "TIMESTAMP": "TIMESTAMP",
    "DOUBLE": "DOUBLE PRECISION",
    "INT": "INTEGER",
    "BIGINT": "BIGINT",
    "DATE": "DATE",
    "SMALLINT": "SMALLINT",
}


def validate_dialect(dialect: str) -> Dialect:
    """Validate and return a supported warehouse SQL dialect."""
    if dialect not in DIALECTS:
        raise ValueError(f"Unsupported dialect {dialect!r}; expected one of {DIALECTS}.")
    return dialect  # type: ignore[return-value]


def sql_type_for(column_name: str, spark_type: str) -> str:
    """Map a contract Spark SQL type and column name to a warehouse SQL type."""
    if spark_type == "STRING":
        width = _STRING_WIDTHS.get(column_name, _DEFAULT_STRING_WIDTH)
        return f"VARCHAR({width})"
    mapped = _SPARK_TO_SQL_TYPE.get(spark_type)
    if mapped is None:
        raise ValueError(f"Unsupported contract spark_type {spark_type!r} for column {column_name!r}.")
    return mapped


_SERVICE_COLUMN = next(col for col in CANONICAL_COLUMNS if col.name == "service")
_OTHER_CANONICAL_COLUMNS = tuple(col for col in CANONICAL_COLUMNS if col.name != "service")

OTHER_CANONICAL_COLUMN_NAMES: tuple[str, ...] = tuple(col.name for col in _OTHER_CANONICAL_COLUMNS)

TRIPS_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("trip_key", "VARCHAR(64)", True),
    ("service", sql_type_for(_SERVICE_COLUMN.name, _SERVICE_COLUMN.spark_type), True),
    ("pickup_date", "DATE", True),
    *((col.name, sql_type_for(col.name, col.spark_type), False) for col in _OTHER_CANONICAL_COLUMNS),
    ("source_year", "SMALLINT", True),
    ("source_month", "SMALLINT", True),
    ("load_run_id", "VARCHAR(64)", True),
    ("loaded_at", "TIMESTAMP", True),
)

TRIPS_COLUMN_NAMES: tuple[str, ...] = tuple(name for name, _, _ in TRIPS_COLUMNS)

# Physical columns written inside each curated Parquet file by Glue (pickup_date is a Hive path partition).
CURATED_STAGE_COLUMNS: tuple[tuple[str, str], ...] = (
    *((col.name, sql_type_for(col.name, col.spark_type)) for col in CANONICAL_COLUMNS),
    ("trip_key", "VARCHAR(64)"),
)

CURATED_STAGE_COLUMN_NAMES: tuple[str, ...] = tuple(name for name, _ in CURATED_STAGE_COLUMNS)

AUDIT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "VARCHAR(64) NOT NULL"),
    ("service", "VARCHAR(8) NOT NULL"),
    ("source_year", "SMALLINT NOT NULL"),
    ("source_month", "SMALLINT NOT NULL"),
    ("expected_rows", "BIGINT NOT NULL"),
    ("rows_deleted", "BIGINT NOT NULL"),
    ("rows_loaded", "BIGINT NOT NULL"),
    ("status", "VARCHAR(16) NOT NULL"),
    ("started_at", "TIMESTAMP NOT NULL"),
    ("finished_at", "TIMESTAMP NOT NULL"),
    ("error", "VARCHAR(2000) NULL"),
)

AUDIT_COLUMN_NAMES: tuple[str, ...] = tuple(name for name, _ in AUDIT_COLUMNS)


def trips_ddl(dialect: str) -> str:
    """Render CREATE TABLE IF NOT EXISTS DDL for raw.trips for *dialect*.

    PostgreSQL enforces PRIMARY KEY (trip_key); Redshift treats PRIMARY KEY as
    informational planner metadata and applies DISTKEY/SORTKEY physical layout.
    """
    validated = validate_dialect(dialect)
    col_lines = [
        f"    {name} {sql_type}{' NOT NULL' if not_null else ''}"
        for name, sql_type, not_null in TRIPS_COLUMNS
    ]
    col_lines.append("    PRIMARY KEY (trip_key)")
    body = ",\n".join(col_lines)
    ddl = f"CREATE TABLE IF NOT EXISTS {TRIPS_TABLE} (\n{body}\n)"
    if validated == "redshift":
        ddl += "\nDISTKEY(trip_key)\nSORTKEY(service, pickup_date)"
    return ddl


def load_audit_ddl(dialect: str = "postgres") -> str:
    """Render CREATE TABLE IF NOT EXISTS DDL for raw.load_audit."""
    validate_dialect(dialect)
    body = ",\n".join(f"    {name} {col_spec}" for name, col_spec in AUDIT_COLUMNS)
    return f"CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (\n{body}\n)"


def ddl_statements(dialect: str) -> list[str]:
    """Return ordered idempotent DDL statements for the raw warehouse schema."""
    validated = validate_dialect(dialect)
    return [
        f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}",
        trips_ddl(validated),
        load_audit_ddl(validated),
    ]
