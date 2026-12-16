"""Manual 2024 backfill orchestrator triggering trustflow_monthly with bounded concurrency."""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, dag, get_current_context, task

_DAGS_DIR = str(Path(__file__).resolve().parent)
if _DAGS_DIR not in sys.path:
    sys.path.insert(0, _DAGS_DIR)

from trustflow_common.run_summary import (  # noqa: E402
    build_backfill_summary,
    elapsed_seconds_between,
    utc_now_iso,
    write_backfill_summary,
)
from trustflow_common.targets import (  # noqa: E402
    log_failure_callback,
    make_text_store,
    reconcile_marts_counts,
    resolve_glue_capacity,
    resolve_services,
    run_dbt_for_target,
    service_selector_token,
    validate_target,
)

logger = logging.getLogger(__name__)

BACKFILL_YEAR = 2024
MAX_CONCURRENT_MONTHS = 3

DEFAULT_ARGS: dict[str, Any] = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": log_failure_callback,
}


def _normalize_months(raw_months: Any) -> list[int]:
    if raw_months is None:
        return list(range(1, 13))
    if not isinstance(raw_months, Sequence) or isinstance(raw_months, (str, bytes)):
        raise ValueError(f"Expected 'months' to be a list of integers in 1..12, got {raw_months!r}.")

    seen: set[int] = set()
    ordered: list[int] = []
    for item in raw_months:
        if isinstance(item, bool):
            raise ValueError(f"Invalid month {item!r}; expected integer in 1..12.")
        month = int(item)
        if not (1 <= month <= 12):
            raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")
        if month not in seen:
            seen.add(month)
            ordered.append(month)

    if not ordered:
        raise ValueError("Parameter 'months' must contain at least one month in 1..12.")
    return ordered


def build_trigger_kwargs_list(meta: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Build per-month trigger kwargs; dbt is deferred to one build after all months load."""
    return [
        {
            "trigger_run_id": f"backfill_{BACKFILL_YEAR}_{int(month):02d}_{meta['ts_slug']}",
            "conf": {
                **dict(meta.get("glue_overrides") or {}),
                "month": int(month),
                "run_dbt": False,
                "service": service_selector_token(list(meta["services"])),
                "target": meta["target"],
                "year": BACKFILL_YEAR,
            },
        }
        for month in meta["months"]
    ]


@dag(
    dag_id="trustflow_backfill_2024",
    description="Manual 2024 backfill triggering trustflow_monthly across selected months (max 3 active months).",
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    on_failure_callback=log_failure_callback,
    params={
        "months": Param(
            list(range(1, 13)),
            type="array",
            description="List of months in 1..12 to backfill for 2024.",
        ),
        "services": Param(
            "both",
            type=["string", "array"],
            description="Services to backfill ('yellow', 'fhvhv', 'both', or a list of service names).",
        ),
        "target": Param(
            "local",
            enum=["local", "aws"],
            description="Execution target passed to each triggered trustflow_monthly run.",
        ),
    },
    tags=["trustflow", "backfill"],
)
def trustflow_backfill_2024() -> None:
    """Define the 2024 multi-month backfill orchestration DAG."""

    @task(task_id="prepare_backfill")
    def prepare_backfill() -> dict[str, Any]:
        context = get_current_context()
        params = context.get("params") or {}
        dag_run = context.get("dag_run")
        conf = getattr(dag_run, "conf", None) or {}

        raw_months = conf.get("months") if conf.get("months") is not None else params.get("months")
        raw_services = (
            conf.get("services")
            if conf.get("services") is not None
            else (conf.get("service") if conf.get("service") is not None else params.get("services"))
        )
        target = validate_target(conf.get("target") or params.get("target") or "local")

        months = _normalize_months(raw_months)
        services = resolve_services(raw_services)
        glue_overrides = {
            key: conf[key] for key in ("glue_workers", "glue_timeout_minutes") if conf.get(key) is not None
        }
        # Fail fast on bad capacity overrides before any month is triggered.
        resolve_glue_capacity(
            services, glue_overrides.get("glue_workers"), glue_overrides.get("glue_timeout_minutes")
        )

        now_utc = datetime.now(timezone.utc)
        started_at = now_utc.isoformat().replace("+00:00", "Z")
        ts_slug = now_utc.strftime("%Y%m%dT%H%M%SZ")
        dag_run_id = str(getattr(dag_run, "run_id", None) or context.get("run_id") or f"backfill_{ts_slug}")

        meta = {
            "dag_run_id": dag_run_id,
            "glue_overrides": glue_overrides,
            "months": months,
            "services": services,
            "started_at": started_at,
            "target": target,
            "ts_slug": ts_slug,
            "year": BACKFILL_YEAR,
        }
        return meta

    # Airflow 3 only maps over a task's return_value, so the trigger kwargs list
    # is returned by its own task rather than as a key of prepare_backfill.
    @task(task_id="build_trigger_kwargs")
    def build_trigger_kwargs(meta: Mapping[str, Any]) -> list[dict[str, Any]]:
        return build_trigger_kwargs_list(meta)

    @task(task_id="dbt_build_all", execution_timeout=timedelta(minutes=120), retries=0)
    def dbt_build_all(meta: Mapping[str, Any]) -> dict[str, Any]:
        months_done_at = utc_now_iso()  # runs only after every monthly run finished
        t0 = time.monotonic()
        dbt_target = run_dbt_for_target(str(meta["target"]), full=True, log=logger)
        return {
            "dbt_target": dbt_target,
            "duration_seconds": round(max(0.0, time.monotonic() - t0), 4),
            "months_done_at": months_done_at,
        }

    @task(task_id="reconcile_all", execution_timeout=timedelta(minutes=30), retries=0)
    def reconcile_all(meta: Mapping[str, Any], dbt_result: Mapping[str, Any]) -> dict[str, Any]:
        t0 = time.monotonic()
        per_month: dict[str, Any] = {}
        failures: list[str] = []
        total_rows = 0
        for month in meta["months"]:
            try:
                result = reconcile_marts_counts(
                    target=str(meta["target"]),
                    services=list(meta["services"]),
                    year=int(meta["year"]),
                    month=int(month),
                )
            except RuntimeError as exc:
                failures.append(str(exc))
                continue
            per_month[f"{int(month):02d}"] = result
            total_rows += sum(int(r.get("fct_trips_rows", 0)) for r in result.values())
        if failures:
            raise RuntimeError(
                f"Backfill reconciliation failed for {len(failures)} month(s):\n" + "\n".join(failures)
            )
        return {
            "dbt_seconds": float(dbt_result.get("duration_seconds", 0.0)),
            "duration_seconds": round(max(0.0, time.monotonic() - t0), 4),
            "months_done_at": dbt_result.get("months_done_at"),
            "per_month": per_month,
            "total_rows_reconciled": total_rows,
        }

    @task(task_id="record_backfill_summary", execution_timeout=timedelta(minutes=5))
    def record_backfill_summary(meta: Mapping[str, Any], reconcile_result: Mapping[str, Any]) -> dict[str, Any]:
        target = str(meta["target"])
        finished_at = utc_now_iso()
        months_done_at = reconcile_result.get("months_done_at")
        months_seconds = (
            elapsed_seconds_between(str(meta["started_at"]), str(months_done_at)) if months_done_at else 0.0
        )
        summary = build_backfill_summary(
            dag_run_id=str(meta["dag_run_id"]),
            target=target,
            year=int(meta["year"]),
            months=[int(m) for m in meta["months"]],
            services=[str(s) for s in meta["services"]],
            started_at=str(meta["started_at"]),
            finished_at=finished_at,
            max_active_months=MAX_CONCURRENT_MONTHS,
            stage_timings_seconds={
                "months_seconds": months_seconds,
                "dbt_seconds": float(reconcile_result.get("dbt_seconds", 0.0)),
                "reconcile_seconds": float(reconcile_result.get("duration_seconds", 0.0)),
            },
            total_rows_reconciled=int(reconcile_result.get("total_rows_reconciled", 0)),
        )
        rel_path, _ = write_backfill_summary(
            make_text_store(target),
            summary,
            ts_slug=str(meta["ts_slug"]),
            log=logger,
        )
        return {
            "duration_seconds": summary["duration_seconds"],
            "months_count": summary["months_count"],
            "summary_path": rel_path,
        }

    meta = prepare_backfill()
    trigger_kwargs = build_trigger_kwargs(meta)

    triggered_months = TriggerDagRunOperator.partial(
        task_id="trigger_monthly",
        trigger_dag_id="trustflow_monthly",
        wait_for_completion=True,
        deferrable=True,
        poke_interval=15,
        reset_dag_run=True,
        max_active_tis_per_dag=MAX_CONCURRENT_MONTHS,
        retries=0,
    ).expand_kwargs(trigger_kwargs)

    dbt_built = dbt_build_all(meta)
    reconciled = reconcile_all(meta, dbt_built)
    summary_done = record_backfill_summary(meta, reconciled)
    triggered_months >> dbt_built >> reconciled >> summary_done


trustflow_backfill_2024()
