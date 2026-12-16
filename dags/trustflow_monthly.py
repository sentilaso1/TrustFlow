"""Monthly NYC TLC contract pipeline DAG supporting both local (free) and AWS execution targets."""

from __future__ import annotations

import logging
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sdk import Asset, Param, dag, get_current_context, task

_DAGS_DIR = str(Path(__file__).resolve().parent)
if _DAGS_DIR not in sys.path:
    sys.path.insert(0, _DAGS_DIR)

from trustflow_common.paths import manifest_rel_path  # noqa: E402
from trustflow_common.run_summary import (  # noqa: E402
    build_monthly_run_summary,
    utc_now_iso,
    write_monthly_run_summary,
)
from trustflow_common.targets import (  # noqa: E402
    ensure_repo_on_sys_path,
    GLUE_WORKER_TYPE,
    get_glue_job_name,
    get_lake_bucket,
    get_local_lake_root,
    log_failure_callback,
    make_text_store,
    read_dq_report,
    reconcile_marts_counts,
    resolve_glue_capacity,
    resolve_ops_backend,
    resolve_run_dbt,
    resolve_services,
    resolve_year_month,
    run_dbt_for_target,
    run_local_landing_check,
    run_local_spark_transform,
    run_warehouse_load,
    validate_target,
    verify_s3_manifest,
)

logger = logging.getLogger(__name__)

FCT_TRIPS_ASSET = Asset("trustflow://marts/fct_trips")

DEFAULT_ARGS: dict[str, Any] = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": log_failure_callback,
}


@dag(
    dag_id="trustflow_monthly",
    description="Monthly NYC TLC ingestion, contract validation, warehouse load, dbt marts, and reconciliation.",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=3,
    max_active_tasks=4,
    default_args=DEFAULT_ARGS,
    on_failure_callback=log_failure_callback,
    params={
        "target": Param(
            "local",
            enum=["local", "aws"],
            description="Execution target: 'local' (filesystem + Spark local + Postgres) or 'aws' (S3 + Glue + Redshift).",
        ),
        "service": Param(
            "both",
            enum=["yellow", "fhvhv", "both"],
            description="TLC trip service to process ('yellow', 'fhvhv', or 'both').",
        ),
        "year": Param(
            None,
            type=["null", "integer"],
            minimum=2009,
            maximum=2100,
            description="Optional partition year override (defaults to DAG run data interval start).",
        ),
        "month": Param(
            None,
            type=["null", "integer"],
            minimum=1,
            maximum=12,
            description="Optional partition month 1..12 override (defaults to DAG run data interval start).",
        ),
        "force_ingest": Param(
            False,
            type="boolean",
            description="Re-download or re-upload landing Parquet even when an object of matching size exists.",
        ),
        "run_dbt": Param(
            True,
            type="boolean",
            description="Run dbt build and marts reconciliation (set false to load only, e.g. during a backfill).",
        ),
    },
    tags=["trustflow", "monthly"],
)
def trustflow_monthly() -> None:
    """Define the monthly TrustFlow DAG task graph."""

    @task(task_id="resolve_run")
    def resolve_run() -> dict[str, Any]:
        context = get_current_context()
        params = context.get("params") or {}
        dag_run = context.get("dag_run")
        conf = getattr(dag_run, "conf", None) or {}
        fallback_dt = (
            context.get("data_interval_start")
            or context.get("logical_date")
            or getattr(dag_run, "run_after", None)
        )

        target = validate_target(conf.get("target") or params.get("target") or "local")
        raw_service = (
            conf.get("service")
            if conf.get("service") is not None
            else (conf.get("services") if conf.get("services") is not None else params.get("service"))
        )
        services = resolve_services(raw_service)
        year, month = resolve_year_month(params, conf, fallback_dt)
        force_ingest = bool(conf.get("force_ingest", params.get("force_ingest", False)))
        run_dbt_flag = resolve_run_dbt(conf.get("run_dbt", params.get("run_dbt")))
        glue_capacity = resolve_glue_capacity(
            services, conf.get("glue_workers"), conf.get("glue_timeout_minutes")
        )
        dag_run_id = str(
            getattr(dag_run, "run_id", None)
            or context.get("run_id")
            or f"manual_{year:04d}_{month:02d}"
        )

        spec = {
            "dag_run_id": dag_run_id,
            "force_ingest": force_ingest,
            "glue_capacity": glue_capacity,
            "month": month,
            "run_dbt": run_dbt_flag,
            "services": services,
            "started_at": utc_now_iso(),
            "target": target,
            "year": year,
        }
        return spec

    # Airflow 3 only maps over a task's return_value, so each list that downstream
    # tasks expand over is returned by its own small task instead of a dict key.
    @task(task_id="resolve_services")
    def resolve_services_list(spec: Mapping[str, Any]) -> list[str]:
        return [str(svc) for svc in spec["services"]]

    @task(task_id="resolve_local_services")
    def resolve_local_services(spec: Mapping[str, Any]) -> list[str]:
        if spec["target"] != "local":
            return []
        return [str(svc) for svc in spec["services"]]

    @task(task_id="resolve_aws_services")
    def resolve_aws_services(spec: Mapping[str, Any]) -> list[str]:
        if spec["target"] == "local":
            return []
        return [str(svc) for svc in spec["services"]]

    @task(task_id="resolve_aws_manifest_kwargs")
    def resolve_aws_manifest_kwargs(spec: Mapping[str, Any]) -> list[dict[str, Any]]:
        if spec["target"] == "local":
            return []
        lake_bucket = get_lake_bucket()
        return [
            {
                "bucket_name": lake_bucket,
                "bucket_key": manifest_rel_path(str(svc), int(spec["year"]), int(spec["month"])),
            }
            for svc in spec["services"]
        ]

    @task(task_id="resolve_aws_glue_kwargs")
    def resolve_aws_glue_kwargs(spec: Mapping[str, Any]) -> list[dict[str, Any]]:
        if spec["target"] == "local":
            return []
        lake_bucket = get_lake_bucket()
        glue_job_name = get_glue_job_name()
        return [
            {
                "job_name": glue_job_name,
                "script_args": {
                    "--service": str(svc),
                    "--year": f"{int(spec['year']):04d}",
                    "--month": f"{int(spec['month']):02d}",
                    "--lake_bucket": lake_bucket,
                },
                "run_job_kwargs": {
                    "WorkerType": GLUE_WORKER_TYPE,
                    "NumberOfWorkers": int(spec["glue_capacity"][str(svc)]["workers"]),
                    "Timeout": int(spec["glue_capacity"][str(svc)]["timeout_minutes"]),
                },
            }
            for svc in spec["services"]
        ]

    @task(task_id="ingest", execution_timeout=timedelta(minutes=20))
    def ingest(spec: Mapping[str, Any], service: str) -> dict[str, Any]:
        ensure_repo_on_sys_path()
        from ingest.tlc import ingest_month, ingest_month_local

        t0 = time.monotonic()
        year = int(spec["year"])
        month = int(spec["month"])
        force = bool(spec.get("force_ingest", False))
        target = str(spec["target"])

        if target == "local":
            result = ingest_month_local(
                service,
                year,
                month,
                get_local_lake_root(),
                force=force,
            )
        else:
            result = ingest_month(
                service,
                year,
                month,
                get_lake_bucket(),
                force=force,
            )

        return {
            **result,
            "duration_seconds": round(max(0.0, time.monotonic() - t0), 4),
            "service": service,
        }

    @task(task_id="landing_check", execution_timeout=timedelta(minutes=5))
    def landing_check(spec: Mapping[str, Any], service: str) -> dict[str, Any]:
        manifest = run_local_landing_check(
            service=service,
            year=int(spec["year"]),
            month=int(spec["month"]),
        )
        return {
            "num_rows": manifest["num_rows"],
            "service": service,
            "size_bytes": manifest["size_bytes"],
            "status": manifest["status"],
        }

    @task(task_id="check_manifest", execution_timeout=timedelta(minutes=5))
    def check_manifest(spec: Mapping[str, Any], service: str) -> dict[str, Any]:
        manifest = verify_s3_manifest(
            service=service,
            year=int(spec["year"]),
            month=int(spec["month"]),
        )
        return {
            "num_rows": manifest["num_rows"],
            "service": service,
            "size_bytes": manifest["size_bytes"],
            "status": manifest["status"],
        }

    @task(task_id="transform_local", execution_timeout=timedelta(minutes=45))
    def transform_local(spec: Mapping[str, Any], service: str) -> dict[str, Any]:
        report = run_local_spark_transform(
            service=service,
            year=int(spec["year"]),
            month=int(spec["month"]),
            run_id=str(spec["dag_run_id"]),
        )
        return {
            "accept_rate": report["accept_rate"],
            "accepted_rows": report["written_accepted_rows"],
            "duration_seconds": report["duration_seconds"],
            "input_rows": report["input_rows"],
            "rejected_rows": report["written_rejected_rows"],
            "service": service,
        }

    @task(
        task_id="load",
        execution_timeout=timedelta(minutes=30),
        trigger_rule="none_failed_min_one_success",
        max_active_tis_per_dag=1,
    )
    def load(spec: Mapping[str, Any], service: str) -> dict[str, Any]:
        t0 = time.monotonic()
        result = run_warehouse_load(
            target=str(spec["target"]),
            service=service,
            year=int(spec["year"]),
            month=int(spec["month"]),
            run_id=str(spec["dag_run_id"]),
        )
        return {
            **result,
            "duration_seconds": round(max(0.0, time.monotonic() - t0), 4),
        }

    @task(
        task_id="dbt_build",
        execution_timeout=timedelta(minutes=30),
        outlets=[FCT_TRIPS_ASSET],
        max_active_tis_per_dag=1,
    )
    def dbt_build(spec: Mapping[str, Any]) -> dict[str, Any]:
        if not spec.get("run_dbt", True):
            logger.info("run_dbt=false; skipping dbt build for %s.", spec["dag_run_id"])
            return {
                "dbt_target": "postgres" if str(spec["target"]) == "local" else "redshift",
                "duration_seconds": 0.0,
                "skipped": True,
            }
        t0 = time.monotonic()
        dbt_target = run_dbt_for_target(str(spec["target"]), log=logger)

        return {
            "dbt_target": dbt_target,
            "duration_seconds": round(max(0.0, time.monotonic() - t0), 4),
        }

    @task(task_id="reconcile_marts", execution_timeout=timedelta(minutes=10))
    def reconcile_marts(spec: Mapping[str, Any]) -> dict[str, Any]:
        if not spec.get("run_dbt", True):
            logger.info("run_dbt=false; skipping marts reconciliation for %s.", spec["dag_run_id"])
            return {"duration_seconds": 0.0, "per_service": {}, "skipped": True}
        t0 = time.monotonic()
        per_service = reconcile_marts_counts(
            target=str(spec["target"]),
            services=list(spec["services"]),
            year=int(spec["year"]),
            month=int(spec["month"]),
        )
        return {
            "duration_seconds": round(max(0.0, time.monotonic() - t0), 4),
            "per_service": per_service,
        }

    @task(task_id="publish_run_summary", execution_timeout=timedelta(minutes=5))
    def publish_run_summary(
        spec: Mapping[str, Any],
        ingest_results: Sequence[Mapping[str, Any]],
        load_results: Sequence[Mapping[str, Any]],
        dbt_result: Mapping[str, Any],
        reconcile_result: Mapping[str, Any],
    ) -> dict[str, Any]:
        target = str(spec["target"])
        year = int(spec["year"])
        month = int(spec["month"])
        services = [str(svc) for svc in spec["services"]]

        dq_reports = {svc: read_dq_report(target, svc, year, month) for svc in services}
        ingest_by_service = {str(item["service"]): item for item in ingest_results}
        load_by_service = {str(item["service"]): item for item in load_results}
        reconcile_by_service = dict(reconcile_result.get("per_service") or {})
        dbt_skipped = bool(dbt_result.get("skipped") or reconcile_result.get("skipped"))

        stage_timings = {
            "ingest_seconds": sum(float(item.get("duration_seconds", 0.0)) for item in ingest_results),
            "transform_seconds": sum(
                float(dq_reports[svc].get("duration_seconds", 0.0)) for svc in services
            ),
            "load_seconds": sum(float(item.get("duration_seconds", 0.0)) for item in load_results),
            "dbt_build_seconds": float(dbt_result.get("duration_seconds", 0.0)),
            "reconcile_marts_seconds": float(reconcile_result.get("duration_seconds", 0.0)),
        }

        summary = build_monthly_run_summary(
            dag_run_id=str(spec["dag_run_id"]),
            target=target,
            year=year,
            month=month,
            started_at=str(spec["started_at"]),
            services=services,
            dq_reports=dq_reports,
            ingest_by_service=ingest_by_service,
            load_by_service=load_by_service,
            reconcile_by_service=reconcile_by_service,
            stage_timings_seconds=stage_timings,
            dbt_skipped=dbt_skipped,
        )
        rel_path, _ = write_monthly_run_summary(make_text_store(target), summary, log=logger)
        try:
            ensure_repo_on_sys_path()
            from loader.ops import record_run

            record_run(resolve_ops_backend(target), summary, dq_reports)
        except Exception:
            logger.exception(
                "Failed to record ops metrics for dag_run_id=%r (target=%r); continuing without failing run.",
                summary.get("dag_run_id"),
                target,
            )
        return {
            "duration_seconds": summary["duration_seconds"],
            "summary_path": rel_path,
            "totals": summary["totals"],
        }

    spec = resolve_run()
    services = resolve_services_list(spec)
    local_services = resolve_local_services(spec)
    aws_services = resolve_aws_services(spec)
    aws_manifest_kwargs = resolve_aws_manifest_kwargs(spec)
    aws_glue_kwargs = resolve_aws_glue_kwargs(spec)

    ingested = ingest.partial(spec=spec).expand(service=services)

    checked_local = landing_check.partial(spec=spec).expand(
        service=local_services
    )
    transformed_local = transform_local.partial(spec=spec).expand(
        service=local_services
    )

    wait_manifest = S3KeySensor.partial(
        task_id="wait_manifest",
        aws_conn_id="aws_default",
        deferrable=True,
        poke_interval=30,
        timeout=15 * 60,
        execution_timeout=timedelta(minutes=20),
    ).expand_kwargs(aws_manifest_kwargs)

    checked_aws = check_manifest.partial(spec=spec).expand(
        service=aws_services
    )

    transform_glue = GlueJobOperator.partial(
        task_id="transform_glue",
        aws_conn_id="aws_default",
        wait_for_completion=True,
        deferrable=True,
        verbose=False,
        retries=0,  # a timed-out Glue run is billed; never rerun it automatically
        execution_timeout=timedelta(minutes=45),
    ).expand_kwargs(aws_glue_kwargs)

    loaded = load.partial(spec=spec).expand(service=services)
    dbt_built = dbt_build(spec=spec)
    reconciled = reconcile_marts(spec=spec)
    published = publish_run_summary(
        spec=spec,
        ingest_results=ingested,
        load_results=loaded,
        dbt_result=dbt_built,
        reconcile_result=reconciled,
    )

    ingested >> checked_local >> transformed_local
    ingested >> wait_manifest >> checked_aws >> transform_glue
    [transformed_local, transform_glue] >> loaded >> dbt_built >> reconciled >> published


trustflow_monthly()
