"""Pure-Python builders and writers for monthly and backfill lake run summaries."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from .paths import (
    TextStore,
    backfill_summary_rel_path,
    monthly_run_summary_rel_path,
)

logger = logging.getLogger(__name__)


def utc_now_iso() -> str:
    """Return the current UTC timestamp as an ISO-8601 string with trailing Z."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_iso_utc(ts: str) -> datetime:
    """Parse an ISO-8601 timestamp string (including trailing Z) into a timezone-aware UTC datetime."""
    normalized = ts.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def elapsed_seconds_between(started_at: str, finished_at: str) -> float:
    """Compute non-negative elapsed seconds between two ISO-8601 timestamps."""
    delta = (parse_iso_utc(finished_at) - parse_iso_utc(started_at)).total_seconds()
    return round(max(0.0, float(delta)), 4)


def build_monthly_run_summary(
    *,
    dag_run_id: str,
    target: str,
    year: int,
    month: int,
    started_at: str,
    finished_at: str | None = None,
    services: Sequence[str],
    dq_reports: Mapping[str, Mapping[str, Any]],
    ingest_by_service: Mapping[str, Mapping[str, Any]] | None = None,
    load_by_service: Mapping[str, Mapping[str, Any]] | None = None,
    reconcile_by_service: Mapping[str, Mapping[str, Any]] | None = None,
    stage_timings_seconds: Mapping[str, float] | None = None,
    dbt_skipped: bool = False,
) -> dict[str, Any]:
    """Assemble a structured monthly run summary covering timings, row counts, and accept rates.

    With ``dbt_skipped`` the run is loaded but not modelled: marts are not reconciled and
    ``fct_trips_rows`` is reported as 0 until a later dbt build runs.
    """
    if not (1 <= int(month) <= 12):
        raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")
    if not services:
        raise ValueError("services must contain at least one service.")

    end_iso = finished_at if finished_at is not None else utc_now_iso()
    total_duration = elapsed_seconds_between(started_at, end_iso)

    ingest_map = ingest_by_service or {}
    load_map = load_by_service or {}
    reconcile_map = reconcile_by_service or {}

    per_service: dict[str, dict[str, Any]] = {}
    total_input = 0
    total_accepted = 0
    total_rejected = 0
    total_loaded = 0
    total_fct_trips = 0
    total_ingest_bytes = 0
    all_reconciled = True

    for svc in services:
        dq = dq_reports.get(svc)
        if dq is None:
            raise ValueError(f"Missing DQ report metrics for service={svc!r}.")

        input_rows = int(dq["input_rows"])
        accepted_rows = int(dq.get("written_accepted_rows", dq["accepted_rows"]))
        rejected_rows = int(dq.get("written_rejected_rows", dq["rejected_rows"]))
        raw_rate = dq.get("accept_rate")
        if raw_rate is not None:
            accept_rate = round(float(raw_rate), 6)
        else:
            accept_rate = round(accepted_rows / input_rows, 6) if input_rows > 0 else 1.0

        ing = ingest_map.get(svc, {})
        ld = load_map.get(svc, {})
        rec = reconcile_map.get(svc, {})

        rows_loaded = int(rec.get("audit_rows_loaded", ld.get("rows_loaded", accepted_rows)))
        ingest_bytes = int(ing.get("bytes", 0))
        if dbt_skipped:
            fct_rows = 0
            svc_reconciled = False
        else:
            fct_rows = int(rec.get("fct_trips_rows", rows_loaded))
            svc_reconciled = bool(rec.get("reconciled", rows_loaded == fct_rows == accepted_rows))
        all_reconciled = all_reconciled and svc_reconciled

        per_service[svc] = {
            "accept_rate": accept_rate,
            "accepted_rows": accepted_rows,
            "fct_trips_rows": fct_rows,
            "ingest_bytes": ingest_bytes,
            "ingest_status": str(ing.get("status", "UNKNOWN")),
            "input_rows": input_rows,
            "reconciled": svc_reconciled,
            "rejected_rows": rejected_rows,
            "rows_loaded": rows_loaded,
            "transform_duration_seconds": round(float(dq.get("duration_seconds", 0.0)), 4),
        }

        total_input += input_rows
        total_accepted += accepted_rows
        total_rejected += rejected_rows
        total_loaded += rows_loaded
        total_fct_trips += fct_rows
        total_ingest_bytes += ingest_bytes

    overall_accept_rate = round(total_accepted / total_input, 6) if total_input > 0 else 1.0
    timings = {str(k): round(float(v), 4) for k, v in (stage_timings_seconds or {}).items()}
    timings["total_seconds"] = total_duration

    return {
        "dag_id": "trustflow_monthly",
        "dag_run_id": str(dag_run_id),
        "dbt_skipped": bool(dbt_skipped),
        "duration_seconds": total_duration,
        "finished_at": end_iso,
        "month": int(month),
        "per_service": per_service,
        "reconciled": all_reconciled,
        "services": list(services),
        "stage_timings_seconds": timings,
        "started_at": started_at,
        "status": "SUCCEEDED",
        "target": str(target),
        "totals": {
            "accept_rate": overall_accept_rate,
            "accepted_rows": total_accepted,
            "fct_trips_rows": total_fct_trips,
            "ingest_bytes": total_ingest_bytes,
            "input_rows": total_input,
            "rejected_rows": total_rejected,
            "rows_loaded": total_loaded,
        },
        "year": int(year),
    }


def write_monthly_run_summary(
    store: TextStore,
    summary: Mapping[str, Any],
    *,
    log: logging.Logger | None = None,
) -> tuple[str, str]:
    """Emit a single-line monthly run summary JSON to logs and runs/year=YYYY/month=MM/run_summary.json."""
    year = int(summary["year"])
    month = int(summary["month"])
    rel_path = monthly_run_summary_rel_path(year, month)
    line = json.dumps(dict(summary), sort_keys=True)

    active_logger = log if log is not None else logger
    active_logger.info(line)
    store.write_text(rel_path, line + "\n")
    return rel_path, line


def build_backfill_summary(
    *,
    dag_run_id: str,
    target: str,
    year: int,
    months: Sequence[int],
    services: Sequence[str],
    started_at: str,
    finished_at: str | None = None,
    max_active_months: int = 2,
    stage_timings_seconds: Mapping[str, float] | None = None,
    total_rows_reconciled: int | None = None,
) -> dict[str, Any]:
    """Assemble a structured wall-clock duration summary for a multi-month backfill run."""
    if not months:
        raise ValueError("months must contain at least one month.")
    cleaned_months = [int(m) for m in months]
    for m in cleaned_months:
        if not (1 <= m <= 12):
            raise ValueError(f"Invalid month {m!r}; expected integer in 1..12.")

    end_iso = finished_at if finished_at is not None else utc_now_iso()
    duration_seconds = elapsed_seconds_between(started_at, end_iso)

    summary: dict[str, Any] = {
        "dag_id": "trustflow_backfill_2024",
        "dag_run_id": str(dag_run_id),
        "duration_seconds": duration_seconds,
        "finished_at": end_iso,
        "max_active_months": int(max_active_months),
        "months": cleaned_months,
        "months_count": len(cleaned_months),
        "services": list(services),
        "started_at": started_at,
        "status": "SUCCEEDED",
        "target": str(target),
        "year": int(year),
    }
    if stage_timings_seconds is not None:
        summary["stage_timings_seconds"] = {
            str(k): round(float(v), 4) for k, v in stage_timings_seconds.items()
        }
    if total_rows_reconciled is not None:
        summary["total_rows_reconciled"] = int(total_rows_reconciled)
    return summary


def write_backfill_summary(
    store: TextStore,
    summary: Mapping[str, Any],
    *,
    ts_slug: str,
    log: logging.Logger | None = None,
) -> tuple[str, str]:
    """Emit a single-line backfill duration summary JSON to logs and runs/backfill_<ts>.json."""
    rel_path = backfill_summary_rel_path(ts_slug)
    line = json.dumps(dict(summary), sort_keys=True)

    active_logger = log if log is not None else logger
    active_logger.info(line)
    store.write_text(rel_path, line + "\n")
    return rel_path, line
