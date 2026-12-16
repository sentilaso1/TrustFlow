"""Scan existing lake run summaries and DQ reports and backfill warehouse ops.* tables."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from loader.ops import ensure_ops_schema, record_run  # noqa: E402

logger = logging.getLogger(__name__)
DEFAULT_LAKE_ROOT = Path("data/lake")


def _quality_rel_path(service: str, year: int, month: int) -> Path:
    return (
        Path("quality")
        / f"service={service}"
        / f"year={int(year):04d}"
        / f"month={int(month):02d}"
        / "dq_report.json"
    )


def resolve_pg_dsn(explicit_dsn: str | None = None) -> str:
    """Resolve PostgreSQL warehouse DSN from CLI flag, PG_DSN, or POSTGRES_* environment variables."""
    if explicit_dsn is not None and explicit_dsn.strip():
        return explicit_dsn.strip()

    env_dsn = os.environ.get("PG_DSN", "").strip()
    if env_dsn:
        return env_dsn

    user = os.environ.get("POSTGRES_USER", "").strip()
    password = os.environ.get("POSTGRES_PASSWORD", "").strip()
    host = os.environ.get("POSTGRES_HOST", "localhost").strip() or "localhost"
    port = os.environ.get("POSTGRES_PORT", "5432").strip() or "5432"
    dbname = os.environ.get("POSTGRES_DB", "").strip()
    if user and dbname:
        auth = f"{user}:{password}" if password else user
        return f"postgresql://{auth}@{host}:{port}/{dbname}"

    raise ValueError(
        "PostgreSQL DSN is not configured; set PG_DSN (or POSTGRES_USER and POSTGRES_DB) or pass --dsn."
    )


def backfill_ops_history(lake_root: str | Path, dsn_or_backend: Any) -> dict[str, Any]:
    """Scan runs/**/run_summary.json under *lake_root*, pair with DQ reports, and upsert ops tables."""
    ensure_ops_schema(dsn_or_backend)
    root = Path(lake_root).resolve()
    runs_dir = root / "runs"
    summary_files = sorted(runs_dir.rglob("run_summary.json")) if runs_dir.is_dir() else []

    runs_recorded = 0
    service_runs_recorded = 0
    rejections_recorded = 0
    recorded_ids: list[str] = []

    for summary_path in summary_files:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        if not isinstance(summary, dict):
            raise ValueError(f"Run summary at {summary_path} did not decode to a JSON object.")

        year = int(summary["year"])
        month = int(summary["month"])
        per_service = summary.get("per_service") or {}
        raw_services = summary.get("services")
        services = (
            [str(svc) for svc in raw_services]
            if isinstance(raw_services, list) and raw_services
            else [str(svc) for svc in per_service.keys()]
        )

        dq_reports: dict[str, dict[str, Any]] = {}
        for service in services:
            dq_path = root / _quality_rel_path(service, year, month)
            if dq_path.is_file():
                parsed_dq = json.loads(dq_path.read_text(encoding="utf-8"))
                if not isinstance(parsed_dq, dict):
                    raise ValueError(f"DQ report at {dq_path} did not decode to a JSON object.")
                dq_reports[service] = parsed_dq
            else:
                logger.warning(
                    "Matching DQ report not found at %s for dag_run_id=%r; recording run without rule rejections.",
                    dq_path,
                    summary.get("dag_run_id"),
                )

        res = record_run(dsn_or_backend, summary, dq_reports)
        runs_recorded += int(res["pipeline_runs"])
        service_runs_recorded += int(res["service_runs"])
        rejections_recorded += int(res["rejections"])
        recorded_ids.append(str(res["dag_run_id"]))

    return {
        "dag_run_ids": recorded_ids,
        "lake_root": str(root),
        "rejections_recorded": rejections_recorded,
        "runs_found": len(summary_files),
        "runs_recorded": runs_recorded,
        "service_runs_recorded": service_runs_recorded,
    }


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python scripts/backfill_ops_history.py",
        description="Backfill ops.pipeline_runs, ops.service_runs, and ops.rejections from lake JSON artifacts.",
    )
    parser.add_argument(
        "--lake-root",
        type=Path,
        default=DEFAULT_LAKE_ROOT,
        help="Local data lake directory containing runs/ and quality/ (default: data/lake).",
    )
    parser.add_argument(
        "--dsn",
        type=str,
        default=None,
        help="Optional PostgreSQL DSN override (defaults to PG_DSN or POSTGRES_* env vars).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint scanning a local lake root and recording historical runs into PostgreSQL."""
    parsed = _parse_args(argv)
    dsn = resolve_pg_dsn(parsed.dsn)
    result = backfill_ops_history(parsed.lake_root, dsn)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
