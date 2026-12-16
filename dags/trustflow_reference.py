"""Reference datasets DAG: dbt seeds, taxi-zone SCD2 snapshot, and FHV base monthly filings."""

from __future__ import annotations

import logging
import sys
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow.sdk import Param, dag, get_current_context, task

_DAGS_DIR = str(Path(__file__).resolve().parent)
if _DAGS_DIR not in sys.path:
    sys.path.insert(0, _DAGS_DIR)

from trustflow_common.dbt_runner import run_dbt  # noqa: E402
from trustflow_common.paths import FHV_BASES_REL_PATH  # noqa: E402
from trustflow_common.targets import (  # noqa: E402
    ensure_repo_on_sys_path,
    get_lake_bucket,
    get_local_lake_root,
    get_pg_dsn,
    get_redshift_settings,
    log_failure_callback,
    validate_target,
)

logger = logging.getLogger(__name__)

DEFAULT_ARGS: dict[str, Any] = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": log_failure_callback,
}


@dag(
    dag_id="trustflow_reference",
    description="Refresh dbt seeds, zone SCD2 snapshot, and FHV base monthly reference tables.",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    on_failure_callback=log_failure_callback,
    params={
        "target": Param(
            "local",
            enum=["local", "aws"],
            description="Execution target ('local' for Postgres + local lake CSV, 'aws' for S3 fetch + Redshift).",
        ),
    },
    tags=["trustflow", "reference"],
)
def trustflow_reference() -> None:
    """Define the reference data and zone snapshot refresh DAG."""

    @task(task_id="resolve_target")
    def resolve_target() -> dict[str, str]:
        context = get_current_context()
        params = context.get("params") or {}
        dag_run = context.get("dag_run")
        conf = getattr(dag_run, "conf", None) or {}

        target = validate_target(conf.get("target") or params.get("target") or "local")
        dbt_target = "postgres" if target == "local" else "redshift"
        run_id = str(getattr(dag_run, "run_id", None) or context.get("run_id") or "manual_reference")
        return {
            "dbt_target": dbt_target,
            "run_id": run_id,
            "target": target,
        }

    @task(task_id="seed_and_snapshot", execution_timeout=timedelta(minutes=20))
    def seed_and_snapshot(spec: Mapping[str, str]) -> dict[str, str]:
        dbt_target = str(spec["dbt_target"])
        run_dbt(["seed"], target=dbt_target, log=logger)
        run_dbt(["snapshot"], target=dbt_target, log=logger)
        run_dbt(
            [
                "build",
                # Skip relationship tests whose other parent (a fact) is not built yet.
                "--indirect-selection",
                "cautious",
                "-s",
                "stg_zones",
                "dim_zone",
                "dim_vendor",
                "dim_payment_type",
                "dim_date",
            ],
            target=dbt_target,
            log=logger,
        )
        return {"dbt_target": dbt_target, "status": "SUCCEEDED"}

    @task(task_id="prepare_fhv_bases", execution_timeout=timedelta(minutes=20))
    def prepare_fhv_bases(spec: Mapping[str, str]) -> dict[str, Any]:
        ensure_repo_on_sys_path()
        target = str(spec["target"])
        if target == "aws":
            import boto3
            from botocore.exceptions import ClientError

            from ingest.fhv_bases import upload

            bucket = get_lake_bucket()
            refresh = bool((get_current_context()["dag_run"].conf or {}).get("refresh_fhv_bases", False))
            if not refresh:
                # The Socrata API refuses requests from some regions (HTTP 403), so an object
                # staged earlier (e.g. from AWS CloudShell) is reused unless a refresh is asked for.
                try:
                    head = boto3.client("s3").head_object(Bucket=bucket, Key=FHV_BASES_REL_PATH)
                except ClientError as exc:
                    if exc.response.get("Error", {}).get("Code") not in ("404", "NoSuchKey", "NotFound"):
                        raise
                else:
                    logger.info("Reusing staged FHV base CSV s3://%s/%s.", bucket, FHV_BASES_REL_PATH)
                    return {"bytes": int(head["ContentLength"]), "path": FHV_BASES_REL_PATH, "status": "S3_READY"}
            return upload(bucket)

        lake_root = get_local_lake_root()
        csv_path = lake_root.joinpath(*FHV_BASES_REL_PATH.split("/"))
        logger.info(
            "Local target skips remote NYC Open Data Socrata fetch because the API refuses requests "
            "from some regions (HTTP 403); reading existing lake CSV at %s.",
            csv_path,
        )
        if not csv_path.is_file():
            raise FileNotFoundError(
                f"Expected pre-staged FHV base reference CSV at {csv_path}. "
                "Stage it into the local lake (for example from AWS us-east-1 or scripts/make_dbt_fixture.py) "
                "before running trustflow_reference on the local target."
            )
        return {
            "bytes": int(csv_path.stat().st_size),
            "path": str(csv_path),
            "status": "LOCAL_READY",
        }

    @task(task_id="load_fhv_bases", execution_timeout=timedelta(minutes=20))
    def load_fhv_bases(spec: Mapping[str, str]) -> dict[str, Any]:
        ensure_repo_on_sys_path()
        from loader.load import PostgresBackend, RedshiftDataApiBackend, load_reference_bases

        target = str(spec["target"])
        run_id = str(spec["run_id"])

        if target == "local":
            lake_root = get_local_lake_root()
            csv_path = lake_root.joinpath(*FHV_BASES_REL_PATH.split("/"))
            pg_backend = PostgresBackend(dsn=get_pg_dsn(), lake_root=lake_root)
            return load_reference_bases(pg_backend, run_id, csv_path)

        rs_cfg = get_redshift_settings()
        rs_backend = RedshiftDataApiBackend(
            workgroup=rs_cfg["workgroup"],
            database=rs_cfg["database"],
            iam_role_arn=rs_cfg["iam_role_arn"],
            s3_bucket=rs_cfg["s3_bucket"],
        )
        return load_reference_bases(rs_backend, run_id, FHV_BASES_REL_PATH)

    @task(task_id="dbt_build_fhv_bases", execution_timeout=timedelta(minutes=30))
    def dbt_build_fhv_bases(spec: Mapping[str, str]) -> dict[str, str]:
        dbt_target = str(spec["dbt_target"])
        run_dbt(
            ["build", "--indirect-selection", "cautious", "-s", "staging.stg_fhv_base_monthly+"],
            target=dbt_target,
            log=logger,
        )
        return {"dbt_target": dbt_target, "selector": "staging.stg_fhv_base_monthly+", "status": "SUCCEEDED"}

    spec = resolve_target()
    zones_ready = seed_and_snapshot(spec)
    bases_prepared = prepare_fhv_bases(spec)
    bases_loaded = load_fhv_bases(spec)

    bases_prepared >> bases_loaded
    [zones_ready, bases_loaded] >> dbt_build_fhv_bases(spec)


trustflow_reference()
