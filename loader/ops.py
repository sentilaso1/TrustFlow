"""Idempotent warehouse observability writer for pipeline run timings and DQ metrics."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from loader.load import PostgresBackend
from loader.schema import (
    PIPELINE_RUNS_COLUMN_NAMES,
    PIPELINE_RUNS_TABLE,
    REJECTIONS_COLUMN_NAMES,
    REJECTIONS_TABLE,
    SERVICE_RUNS_COLUMN_NAMES,
    SERVICE_RUNS_TABLE,
    ops_ddl_statements,
)


@dataclass(frozen=True)
class OpsRunRows:
    """Normalized tuple rows ready to persist into ops.pipeline_runs, ops.service_runs, and ops.rejections."""

    dag_run_id: str
    pipeline_run: tuple[Any, ...]
    service_runs: list[tuple[Any, ...]]
    rejections: list[tuple[Any, ...]]


def _utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _parse_utc_naive(value: Any, label: str) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            raise ValueError(f"{label} timestamp string must not be empty.")
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        parsed = datetime.fromisoformat(cleaned)
        if parsed.tzinfo is not None:
            return parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed
    raise ValueError(f"Expected ISO-8601 string or datetime for {label}, got {value!r}.")


def _checked_non_empty_str(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a non-empty string, got {value!r}.")
    cleaned = value.strip()
    if "\x00" in cleaned:
        raise ValueError(f"{label} must not contain NUL bytes.")
    return cleaned


def _checked_int(value: Any, label: str, *, allow_negative: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError(f"Invalid integer for {label}: {value!r}")
    parsed = int(value)
    if not allow_negative and parsed < 0:
        raise ValueError(f"{label} must be >= 0, got {parsed}.")
    return parsed


def _checked_float(value: Any, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError(f"Invalid float for {label}: {value!r}")
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError(f"{label} must be finite, got {value!r}.")
    return parsed


def _sql_literal(value: Any) -> str:
    """Format a Python scalar as a properly escaped SQL literal for Redshift Data API batches."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"Cannot render non-finite float as SQL literal: {value!r}")
        return repr(value)
    if isinstance(value, datetime):
        naive = _parse_utc_naive(value, "timestamp")
        return f"TIMESTAMP '{naive.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("SQL string literal must not contain NUL bytes.")
        escaped = value.replace("'", "''")
        return f"'{escaped}'"
    raise TypeError(f"Unsupported SQL literal value type {type(value).__name__}: {value!r}")


def _sql_values_tuple(row: tuple[Any, ...]) -> str:
    return "(" + ", ".join(_sql_literal(cell) for cell in row) + ")"


def extract_ops_rows(
    summary: Mapping[str, Any],
    dq_reports: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    recorded_at: datetime | None = None,
) -> OpsRunRows:
    """Extract normalized ops table rows from a monthly run summary dict and per-service DQ reports."""
    if not isinstance(summary, Mapping):
        raise TypeError(f"summary must be a mapping, got {type(summary).__name__}.")

    dq_map: Mapping[str, Mapping[str, Any]] = dq_reports or {}
    dag_run_id = _checked_non_empty_str(summary.get("dag_run_id"), "dag_run_id")
    dag_id = _checked_non_empty_str(summary.get("dag_id", "trustflow_monthly"), "dag_id")
    target = _checked_non_empty_str(summary.get("target", "local"), "target")
    year = _checked_int(summary.get("year"), "year")
    month = _checked_int(summary.get("month"), "month")
    if not (1 <= month <= 12):
        raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")

    status = _checked_non_empty_str(summary.get("status", "SUCCEEDED"), "status")
    started_at = _parse_utc_naive(summary.get("started_at"), "started_at")
    finished_at = _parse_utc_naive(summary.get("finished_at"), "finished_at")
    recorded_ts = _parse_utc_naive(recorded_at, "recorded_at") if recorded_at is not None else _utc_now_naive()

    timings = summary.get("stage_timings_seconds") or {}
    if not isinstance(timings, Mapping):
        raise TypeError("stage_timings_seconds must be a mapping when provided.")

    duration_seconds = _checked_float(
        summary.get("duration_seconds", timings.get("total_seconds", 0.0)),
        "duration_seconds",
    )
    ingest_seconds = _checked_float(timings.get("ingest_seconds", 0.0), "ingest_seconds")
    transform_seconds = _checked_float(timings.get("transform_seconds", 0.0), "transform_seconds")
    load_seconds = _checked_float(timings.get("load_seconds", 0.0), "load_seconds")
    dbt_build_seconds = _checked_float(timings.get("dbt_build_seconds", 0.0), "dbt_build_seconds")
    reconcile_seconds = _checked_float(
        timings.get("reconcile_marts_seconds", timings.get("reconcile_seconds", 0.0)),
        "reconcile_seconds",
    )

    per_service = summary.get("per_service") or {}
    if not isinstance(per_service, Mapping):
        raise TypeError("per_service must be a mapping when provided.")

    raw_services = summary.get("services")
    if isinstance(raw_services, (list, tuple)) and raw_services:
        services = [_checked_non_empty_str(svc, "service") for svc in raw_services]
    else:
        services = [_checked_non_empty_str(svc, "service") for svc in per_service.keys()]

    service_rows: list[tuple[Any, ...]] = []
    rejection_rows: list[tuple[Any, ...]] = []

    sum_input = 0
    sum_accepted = 0
    sum_rejected = 0

    for svc in services:
        svc_entry = per_service.get(svc) or {}
        dq_entry = dq_map.get(svc) or {}
        if not isinstance(svc_entry, Mapping) or not isinstance(dq_entry, Mapping):
            raise TypeError(f"Service metrics for {svc!r} must be mappings.")

        in_rows = _checked_int(svc_entry.get("input_rows", dq_entry.get("input_rows", 0)), f"{svc}.input_rows")
        acc_rows = _checked_int(
            svc_entry.get("accepted_rows", dq_entry.get("written_accepted_rows", dq_entry.get("accepted_rows", 0))),
            f"{svc}.accepted_rows",
        )
        rej_rows = _checked_int(
            svc_entry.get("rejected_rows", dq_entry.get("written_rejected_rows", dq_entry.get("rejected_rows", 0))),
            f"{svc}.rejected_rows",
        )
        raw_svc_rate = svc_entry.get("accept_rate", dq_entry.get("accept_rate"))
        if raw_svc_rate is not None:
            svc_accept_rate = _checked_float(raw_svc_rate, f"{svc}.accept_rate")
        else:
            svc_accept_rate = round(acc_rows / in_rows, 6) if in_rows > 0 else 1.0

        rows_loaded = _checked_int(svc_entry.get("rows_loaded", acc_rows), f"{svc}.rows_loaded")
        fct_rows = _checked_int(svc_entry.get("fct_trips_rows", rows_loaded), f"{svc}.fct_trips_rows")
        svc_transform_sec = _checked_float(
            svc_entry.get(
                "transform_duration_seconds",
                svc_entry.get("transform_seconds", dq_entry.get("duration_seconds", 0.0)),
            ),
            f"{svc}.transform_seconds",
        )
        svc_reconciled = bool(svc_entry.get("reconciled", rows_loaded == fct_rows == acc_rows))

        service_rows.append(
            (
                dag_run_id,
                svc,
                in_rows,
                acc_rows,
                rej_rows,
                svc_accept_rate,
                rows_loaded,
                fct_rows,
                svc_transform_sec,
                svc_reconciled,
            )
        )

        sum_input += in_rows
        sum_accepted += acc_rows
        sum_rejected += rej_rows

        rejections_by_rule = dq_entry.get("rejections_by_rule") or {}
        if not isinstance(rejections_by_rule, Mapping):
            raise TypeError(f"rejections_by_rule for service={svc!r} must be a mapping.")
        for rule_name, rule_count in sorted(rejections_by_rule.items(), key=lambda item: str(item[0])):
            checked_rule = _checked_non_empty_str(str(rule_name), f"{svc}.rejection_rule")
            checked_count = _checked_int(rule_count, f"{svc}.rejections_by_rule[{checked_rule}]")
            rejection_rows.append((dag_run_id, svc, year, month, checked_rule, checked_count))

    totals = summary.get("totals") or {}
    if not isinstance(totals, Mapping):
        raise TypeError("totals must be a mapping when provided.")

    total_input = _checked_int(totals.get("input_rows", sum_input), "total_input_rows")
    total_accepted = _checked_int(totals.get("accepted_rows", sum_accepted), "total_accepted_rows")
    total_rejected = _checked_int(totals.get("rejected_rows", sum_rejected), "total_rejected_rows")
    raw_total_rate = totals.get("accept_rate")
    if raw_total_rate is not None:
        overall_accept_rate = _checked_float(raw_total_rate, "accept_rate")
    else:
        overall_accept_rate = round(total_accepted / total_input, 6) if total_input > 0 else 1.0

    reconciled = bool(summary.get("reconciled", all(row[-1] for row in service_rows)))

    pipeline_row: tuple[Any, ...] = (
        dag_run_id,
        dag_id,
        target,
        year,
        month,
        status,
        started_at,
        finished_at,
        duration_seconds,
        ingest_seconds,
        transform_seconds,
        load_seconds,
        dbt_build_seconds,
        reconcile_seconds,
        total_input,
        total_accepted,
        total_rejected,
        overall_accept_rate,
        reconciled,
        recorded_ts,
    )
    return OpsRunRows(
        dag_run_id=dag_run_id,
        pipeline_run=pipeline_row,
        service_runs=service_rows,
        rejections=rejection_rows,
    )


def build_postgres_ops_statements() -> dict[str, str]:
    """Return parameterized PostgreSQL DELETE and INSERT SQL templates for ops tables."""
    pr_cols = ", ".join(PIPELINE_RUNS_COLUMN_NAMES)
    pr_placeholders = ", ".join(["%s"] * len(PIPELINE_RUNS_COLUMN_NAMES))
    sr_cols = ", ".join(SERVICE_RUNS_COLUMN_NAMES)
    sr_placeholders = ", ".join(["%s"] * len(SERVICE_RUNS_COLUMN_NAMES))
    rej_cols = ", ".join(REJECTIONS_COLUMN_NAMES)
    rej_placeholders = ", ".join(["%s"] * len(REJECTIONS_COLUMN_NAMES))

    return {
        "delete_rejections": f"DELETE FROM {REJECTIONS_TABLE} WHERE dag_run_id = %s",
        "delete_service_runs": f"DELETE FROM {SERVICE_RUNS_TABLE} WHERE dag_run_id = %s",
        "delete_pipeline_runs": f"DELETE FROM {PIPELINE_RUNS_TABLE} WHERE dag_run_id = %s",
        "insert_pipeline_runs": f"INSERT INTO {PIPELINE_RUNS_TABLE} ({pr_cols}) VALUES ({pr_placeholders})",
        "insert_service_runs": f"INSERT INTO {SERVICE_RUNS_TABLE} ({sr_cols}) VALUES ({sr_placeholders})",
        "insert_rejections": f"INSERT INTO {REJECTIONS_TABLE} ({rej_cols}) VALUES ({rej_placeholders})",
    }


def build_redshift_ops_batch_sql(
    summary: Mapping[str, Any],
    dq_reports: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    recorded_at: datetime | None = None,
) -> list[str]:
    """Build an atomic Redshift Data API SQL batch upserting ops tables for one dag_run_id."""
    rows = extract_ops_rows(summary, dq_reports, recorded_at=recorded_at)
    quoted_run_id = _sql_literal(rows.dag_run_id)

    pr_cols = ", ".join(PIPELINE_RUNS_COLUMN_NAMES)
    sr_cols = ", ".join(SERVICE_RUNS_COLUMN_NAMES)
    rej_cols = ", ".join(REJECTIONS_COLUMN_NAMES)

    sqls: list[str] = [
        *ops_ddl_statements("redshift"),
        f"DELETE FROM {REJECTIONS_TABLE} WHERE dag_run_id = {quoted_run_id}",
        f"DELETE FROM {SERVICE_RUNS_TABLE} WHERE dag_run_id = {quoted_run_id}",
        f"DELETE FROM {PIPELINE_RUNS_TABLE} WHERE dag_run_id = {quoted_run_id}",
        f"INSERT INTO {PIPELINE_RUNS_TABLE} ({pr_cols})\nVALUES {_sql_values_tuple(rows.pipeline_run)}",
    ]

    if rows.service_runs:
        sr_values = ",\n    ".join(_sql_values_tuple(row) for row in rows.service_runs)
        sqls.append(f"INSERT INTO {SERVICE_RUNS_TABLE} ({sr_cols})\nVALUES\n    {sr_values}")

    if rows.rejections:
        rej_values = ",\n    ".join(_sql_values_tuple(row) for row in rows.rejections)
        sqls.append(f"INSERT INTO {REJECTIONS_TABLE} ({rej_cols})\nVALUES\n    {rej_values}")

    return sqls


def _record_run_postgres(dsn: str, rows: OpsRunRows) -> dict[str, Any]:
    cleaned_dsn = dsn.strip() if isinstance(dsn, str) else ""
    if not cleaned_dsn:
        raise ValueError("PostgreSQL DSN must be a non-empty string.")

    import psycopg

    stmts = build_postgres_ops_statements()
    with psycopg.connect(cleaned_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TIME ZONE 'UTC'")
            for ddl_stmt in ops_ddl_statements("postgres"):
                cur.execute(ddl_stmt)

            cur.execute(stmts["delete_rejections"], (rows.dag_run_id,))
            cur.execute(stmts["delete_service_runs"], (rows.dag_run_id,))
            cur.execute(stmts["delete_pipeline_runs"], (rows.dag_run_id,))

            cur.execute(stmts["insert_pipeline_runs"], rows.pipeline_run)
            if rows.service_runs:
                cur.executemany(stmts["insert_service_runs"], rows.service_runs)
            if rows.rejections:
                cur.executemany(stmts["insert_rejections"], rows.rejections)
        conn.commit()

    return {
        "dag_run_id": rows.dag_run_id,
        "pipeline_runs": 1,
        "rejections": len(rows.rejections),
        "service_runs": len(rows.service_runs),
    }


def ensure_ops_schema(dsn_or_backend: Any) -> None:
    """Create the ops schema and observability tables idempotently if they do not exist."""
    if isinstance(dsn_or_backend, str):
        cleaned_dsn = dsn_or_backend.strip()
        if not cleaned_dsn:
            raise ValueError("PostgreSQL DSN must be a non-empty string.")
        import psycopg

        with psycopg.connect(cleaned_dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SET TIME ZONE 'UTC'")
                for stmt in ops_ddl_statements("postgres"):
                    cur.execute(stmt)
            conn.commit()
        return

    if isinstance(dsn_or_backend, PostgresBackend):
        ensure_ops_schema(dsn_or_backend.dsn)
        return

    execute_batch = getattr(dsn_or_backend, "execute_batch", None) or getattr(dsn_or_backend, "_execute_batch", None)
    if callable(execute_batch):
        execute_batch(ops_ddl_statements("redshift"))
        return

    raise TypeError(
        "dsn_or_backend must be a PostgreSQL DSN string, PostgresBackend, or RedshiftDataApiBackend, "
        f"got {type(dsn_or_backend).__name__}."
    )


def record_run(
    dsn_or_backend: Any,
    summary: Mapping[str, Any],
    dq_reports: Mapping[str, Mapping[str, Any]] | None = None,
    *,
    recorded_at: datetime | None = None,
) -> dict[str, Any]:
    """Idempotently record a pipeline run summary and per-service DQ rejections into schema ops.

    Accepts a PostgreSQL DSN string (or PostgresBackend instance) for local PostgreSQL transactions,
    or a RedshiftDataApiBackend (any backend exposing ``_execute_batch`` / ``execute_batch``) for
    Redshift Serverless Data API batch execution.
    """
    rows = extract_ops_rows(summary, dq_reports, recorded_at=recorded_at)

    if isinstance(dsn_or_backend, str):
        return _record_run_postgres(dsn_or_backend, rows)

    if isinstance(dsn_or_backend, PostgresBackend):
        return _record_run_postgres(dsn_or_backend.dsn, rows)

    execute_batch = getattr(dsn_or_backend, "execute_batch", None) or getattr(dsn_or_backend, "_execute_batch", None)
    if callable(execute_batch):
        sqls = build_redshift_ops_batch_sql(summary, dq_reports, recorded_at=recorded_at)
        execute_batch(sqls)
        return {
            "dag_run_id": rows.dag_run_id,
            "pipeline_runs": 1,
            "rejections": len(rows.rejections),
            "service_runs": len(rows.service_runs),
        }

    raise TypeError(
        "dsn_or_backend must be a PostgreSQL DSN string, PostgresBackend, or RedshiftDataApiBackend, "
        f"got {type(dsn_or_backend).__name__}."
    )
