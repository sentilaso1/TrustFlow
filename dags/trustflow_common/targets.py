"""Target resolution, failure callbacks, local Spark runner, and warehouse reconciliation helpers."""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .dbt_runner import run_dbt
from .paths import (
    DEFAULT_LOCAL_LAKE_ROOT,
    LocalTextStore,
    S3TextStore,
    TextStore,
    manifest_rel_path,
    quality_rel_path,
    resolve_repo_root,
)
from .run_summary import utc_now_iso

TARGETS: tuple[str, ...] = ("local", "aws")
SUPPORTED_SERVICES: tuple[str, ...] = ("yellow", "fhvhv")
MIN_YEAR = 2009
MAX_YEAR = 2100
DEFAULT_SPARK_DRIVER_MEMORY = "3g"
DEFAULT_GLUE_JOB_NAME = "trustflow-validate"
GLUE_WORKER_TYPE = "G.1X"
# Per-service Glue capacity defaults: fhvhv months are ~6x larger than yellow months.
DEFAULT_GLUE_CAPACITY: dict[str, dict[str, int]] = {
    "yellow": {"workers": 2, "timeout_minutes": 15},
    "fhvhv": {"workers": 6, "timeout_minutes": 20},
}
GLUE_WORKERS_RANGE = (2, 10)
GLUE_TIMEOUT_MINUTES_RANGE = (5, 30)
_REDSHIFT_POLL_INTERVAL_SECONDS = 1.0
_REDSHIFT_POLL_TIMEOUT_SECONDS = 300.0

logger = logging.getLogger(__name__)


def ensure_repo_on_sys_path() -> Path:
    """Ensure the TrustFlow repository root is importable on sys.path and return it."""
    repo_root = resolve_repo_root()
    repo_str = str(repo_root)
    if repo_str not in sys.path:
        sys.path.insert(0, repo_str)
    return repo_root


def validate_target(raw_target: Any) -> str:
    """Validate execution target ('local' or 'aws')."""
    cleaned = str(raw_target or "local").strip().lower()
    if cleaned not in TARGETS:
        raise ValueError(f"Unsupported target {raw_target!r}; expected one of {TARGETS}.")
    return cleaned


def resolve_services(raw_service: Any) -> list[str]:
    """Normalise service selection ('yellow', 'fhvhv', 'both', or a sequence) into canonical order."""
    if raw_service is None:
        return list(SUPPORTED_SERVICES)

    if isinstance(raw_service, str):
        cleaned = raw_service.strip().lower()
        if cleaned == "both":
            return list(SUPPORTED_SERVICES)
        if cleaned in SUPPORTED_SERVICES:
            return [cleaned]
        raise ValueError(
            f"Unsupported service {raw_service!r}; expected 'yellow', 'fhvhv', or 'both'."
        )

    if isinstance(raw_service, Sequence):
        selected = {str(item).strip().lower() for item in raw_service if str(item).strip()}
        if selected == {"both"}:
            return list(SUPPORTED_SERVICES)
        invalid = selected - set(SUPPORTED_SERVICES)
        if invalid or not selected:
            raise ValueError(
                f"Invalid services {raw_service!r}; expected non-empty subset of {SUPPORTED_SERVICES}."
            )
        return [svc for svc in SUPPORTED_SERVICES if svc in selected]

    raise ValueError(f"Unsupported service parameter value: {raw_service!r}")


def service_selector_token(services: Sequence[str]) -> str:
    """Convert a validated services list back to the trustflow_monthly 'service' param string."""
    normalized = resolve_services(list(services))
    if len(normalized) == len(SUPPORTED_SERVICES):
        return "both"
    return normalized[0]


def _validate_glue_overrides(
    raw: Any,
    *,
    key: str,
    bounds: tuple[int, int],
) -> dict[str, int]:
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise ValueError(f"Parameter {key!r} must be a mapping of service -> integer, got {raw!r}.")
    unknown = sorted(str(k) for k in raw if str(k) not in SUPPORTED_SERVICES)
    if unknown:
        raise ValueError(f"Unknown service keys {unknown} in {key!r}; expected a subset of {SUPPORTED_SERVICES}.")
    low, high = bounds
    cleaned: dict[str, int] = {}
    for svc, value in raw.items():
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{key}[{svc!r}] must be an integer, got {value!r}.")
        if not (low <= value <= high):
            raise ValueError(f"{key}[{svc!r}]={value} is out of range; expected {low}..{high}.")
        cleaned[str(svc)] = value
    return cleaned


def resolve_glue_capacity(
    services: Sequence[str],
    raw_workers: Any = None,
    raw_timeouts: Any = None,
) -> dict[str, dict[str, int]]:
    """Resolve per-service Glue workers/timeout (defaults plus validated run-conf overrides)."""
    workers = _validate_glue_overrides(raw_workers, key="glue_workers", bounds=GLUE_WORKERS_RANGE)
    timeouts = _validate_glue_overrides(
        raw_timeouts, key="glue_timeout_minutes", bounds=GLUE_TIMEOUT_MINUTES_RANGE
    )
    return {
        str(svc): {
            "workers": workers.get(str(svc), DEFAULT_GLUE_CAPACITY[str(svc)]["workers"]),
            "timeout_minutes": timeouts.get(str(svc), DEFAULT_GLUE_CAPACITY[str(svc)]["timeout_minutes"]),
        }
        for svc in services
    }


def resolve_run_dbt(raw: Any) -> bool:
    """Validate the optional run-conf 'run_dbt' flag (default True)."""
    if raw is None:
        return True
    if not isinstance(raw, bool):
        raise ValueError(f"Parameter 'run_dbt' must be a boolean, got {raw!r}.")
    return raw


def resolve_year_month(
    params: Mapping[str, Any] | None,
    conf: Mapping[str, Any] | None,
    fallback_dt: datetime | None,
) -> tuple[int, int]:
    """Resolve (year, month) from explicit DAG run conf/params or the run's data interval start."""
    merged_params = params or {}
    merged_conf = conf or {}

    raw_year = merged_conf.get("year") if merged_conf.get("year") is not None else merged_params.get("year")
    raw_month = merged_conf.get("month") if merged_conf.get("month") is not None else merged_params.get("month")

    ref_dt = fallback_dt if fallback_dt is not None else datetime.now(timezone.utc)
    year = int(raw_year) if raw_year is not None and str(raw_year).strip() != "" else int(ref_dt.year)
    month = int(raw_month) if raw_month is not None and str(raw_month).strip() != "" else int(ref_dt.month)

    if not (MIN_YEAR <= year <= MAX_YEAR):
        raise ValueError(f"Invalid year {year!r}; expected integer in {MIN_YEAR}..{MAX_YEAR}.")
    if not (1 <= month <= 12):
        raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")
    return year, month


def get_setting(
    var_names: str | Sequence[str],
    env_names: Sequence[str] = (),
    default: str | None = None,
) -> str:
    """Read a runtime setting from Airflow Variables (lazily) or environment variables."""
    from airflow.sdk import Variable

    names = (var_names,) if isinstance(var_names, str) else tuple(var_names)
    for var_name in names:
        val = Variable.get(var_name, None)
        if val is not None and str(val).strip():
            return str(val).strip()

    for env_name in env_names:
        env_val = os.environ.get(env_name, "").strip()
        if env_val:
            return env_val

    if default is not None:
        return default

    raise ValueError(
        f"Required configuration missing: set Airflow Variable {names[0]!r}"
        + (f" (or env {env_names[0]})" if env_names else "")
        + "."
    )


def get_local_lake_root() -> Path:
    """Return the local lake root directory (defaults to /opt/trustflow/lake)."""
    raw = get_setting(
        "trustflow_lake_root",
        env_names=("TRUSTFLOW_LAKE_ROOT",),
        default=str(DEFAULT_LOCAL_LAKE_ROOT),
    )
    return Path(raw).resolve()


def get_lake_bucket() -> str:
    """Return the S3 data lake bucket name for AWS target runs."""
    return get_setting("trustflow_lake_bucket", env_names=("DATA_LAKE_BUCKET",))


def get_glue_job_name() -> str:
    """Return the AWS Glue validation job name from Airflow Variable trustflow_glue_job."""
    return get_setting(
        "trustflow_glue_job",
        env_names=("TRUSTFLOW_GLUE_JOB",),
        default=DEFAULT_GLUE_JOB_NAME,
    )


def get_redshift_settings() -> dict[str, str]:
    """Resolve Redshift Serverless Data API parameters and S3 bucket for AWS target loads."""
    return {
        "workgroup": get_setting(
            "trustflow_redshift_workgroup",
            env_names=("REDSHIFT_WORKGROUP",),
        ),
        "database": get_setting(
            ("trustflow_redshift_database", "database"),
            env_names=("REDSHIFT_DATABASE",),
        ),
        "iam_role_arn": get_setting(
            ("trustflow_redshift_copy_role_arn", "copy_role_arn"),
            env_names=("REDSHIFT_COPY_ROLE_ARN",),
        ),
        "s3_bucket": get_lake_bucket(),
    }


def get_pg_dsn() -> str:
    """Resolve PostgreSQL warehouse DSN from PG_DSN, Airflow connection/Variable, or POSTGRES_* env vars."""
    dsn = os.environ.get("PG_DSN", "").strip()
    if dsn:
        return dsn

    conn_dsn = os.environ.get("AIRFLOW_CONN_TRUSTFLOW_POSTGRES", "").strip()
    if conn_dsn:
        return conn_dsn

    from airflow.sdk import Variable

    var_dsn = Variable.get("trustflow_pg_dsn", None)
    if var_dsn is not None and str(var_dsn).strip():
        return str(var_dsn).strip()

    user = os.environ.get("POSTGRES_USER", "").strip()
    password = os.environ.get("POSTGRES_PASSWORD", "").strip()
    host = os.environ.get("POSTGRES_HOST", "localhost").strip()
    port = os.environ.get("POSTGRES_PORT", "5432").strip()
    dbname = os.environ.get("POSTGRES_DB", "").strip()
    if user and dbname:
        auth = f"{user}:{password}" if password else user
        return f"postgresql://{auth}@{host}:{port}/{dbname}"

    raise ValueError("PostgreSQL DSN is not configured; set PG_DSN or POSTGRES_* environment variables.")


def resolve_ops_backend(target: str) -> Any:
    """Resolve the warehouse backend (PostgreSQL DSN or RedshiftDataApiBackend) for ops recording."""
    validated = validate_target(target)
    if validated == "local":
        return get_pg_dsn()

    ensure_repo_on_sys_path()
    from loader.load import RedshiftDataApiBackend

    rs_cfg = get_redshift_settings()
    return RedshiftDataApiBackend(
        workgroup=rs_cfg["workgroup"],
        database=rs_cfg["database"],
        iam_role_arn=rs_cfg["iam_role_arn"],
        s3_bucket=rs_cfg["s3_bucket"],
    )


def make_text_store(target: str) -> TextStore:
    """Instantiate the lake TextStore matching *target* ('local' or 'aws')."""
    validated = validate_target(target)
    if validated == "local":
        return LocalTextStore(get_local_lake_root())
    return S3TextStore(get_lake_bucket())


def log_failure_callback(context: Mapping[str, Any]) -> None:
    """Emit a single-line structured JSON failure event (Phase 8 alerting hook)."""
    ti = context.get("ti") or context.get("task_instance")
    dag_run = context.get("dag_run")
    dag_obj = context.get("dag")
    exc = context.get("exception")

    payload = {
        "dag_id": getattr(ti, "dag_id", None) or getattr(dag_obj, "dag_id", None),
        "event": "airflow_task_failure",
        "exception": str(exc) if exc is not None else None,
        "map_index": getattr(ti, "map_index", None),
        "run_id": getattr(ti, "run_id", None) or getattr(dag_run, "run_id", None),
        "task_id": getattr(ti, "task_id", None),
        "timestamp": utc_now_iso(),
        "try_number": getattr(ti, "try_number", None),
    }
    logger.error(json.dumps(payload, sort_keys=True))


def _load_landing_check_handler() -> Any:
    repo_root = ensure_repo_on_sys_path()
    landing_dir = repo_root / "lambda" / "landing_check"
    landing_str = str(landing_dir)
    if landing_str not in sys.path:
        sys.path.insert(0, landing_str)

    import handler as landing_handler

    return landing_handler


def run_local_landing_check(service: str, year: int, month: int) -> dict[str, Any]:
    """Run the Parquet footer/contract check on a local file, write manifest.json, and assert ACCEPTED."""
    landing_handler = _load_landing_check_handler()
    lake_root = get_local_lake_root()
    manifest: dict[str, Any] = landing_handler.check_local_landing_file(
        lake_root,
        service,
        year,
        month,
    )
    status = manifest.get("status")
    if status != "ACCEPTED":
        reasons = manifest.get("reasons") or []
        raise RuntimeError(
            f"Local landing check failed for service={service!r} ({year:04d}-{month:02d}): "
            f"status={status!r}, reasons={reasons}."
        )
    return manifest


def verify_s3_manifest(service: str, year: int, month: int, bucket: str | None = None) -> dict[str, Any]:
    """Read an S3 landing manifest written by Lambda and fail clearly unless status == ACCEPTED."""
    target_bucket = bucket.strip() if bucket and bucket.strip() else get_lake_bucket()
    rel_key = manifest_rel_path(service, year, month)
    raw = S3TextStore(target_bucket).read_text(rel_key)
    if raw is None:
        raise FileNotFoundError(
            f"Landing manifest not found at s3://{target_bucket}/{rel_key} "
            f"for service={service!r} ({year:04d}-{month:02d})."
        )

    manifest = json.loads(raw)
    if not isinstance(manifest, dict):
        raise ValueError(f"Manifest at s3://{target_bucket}/{rel_key} did not decode to a JSON object.")

    status = manifest.get("status")
    if status != "ACCEPTED":
        reasons = manifest.get("reasons") or []
        raise RuntimeError(
            f"AWS landing manifest at s3://{target_bucket}/{rel_key} was not accepted: "
            f"status={status!r}, reasons={reasons}."
        )
    return manifest


def run_local_spark_transform(service: str, year: int, month: int, run_id: str) -> dict[str, Any]:
    """Run glue.job.run with a local[*] SparkSession and LocalStorage."""
    ensure_repo_on_sys_path()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    driver_mem = (
        os.environ.get("SPARK_DRIVER_MEMORY", DEFAULT_SPARK_DRIVER_MEMORY).strip()
        or DEFAULT_SPARK_DRIVER_MEMORY
    )

    from pyspark.sql import SparkSession

    from glue.job import JobArgs, run
    from glue.storage import LocalStorage

    lake_root = get_local_lake_root()
    app_name = f"trustflow-airflow-{service}-{year:04d}-{month:02d}"
    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", driver_mem)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    try:
        return run(
            spark,
            LocalStorage(lake_root),
            JobArgs(service=service, year=year, month=month, run_id=run_id),
        )
    finally:
        spark.stop()


def run_warehouse_load(
    target: str,
    service: str,
    year: int,
    month: int,
    run_id: str,
) -> dict[str, Any]:
    """Load one curated month into Postgres (local) or Redshift Data API (aws)."""
    ensure_repo_on_sys_path()
    from glue.storage import LocalStorage, S3Storage
    from loader.load import (
        LoadArgs,
        PostgresBackend,
        RedshiftDataApiBackend,
        load_month,
        read_expected_rows,
    )

    validated_target = validate_target(target)
    args = LoadArgs(service=service, year=year, month=month, run_id=run_id)

    if validated_target == "local":
        lake_root = get_local_lake_root()
        expected_rows = read_expected_rows(LocalStorage(lake_root), service, year, month)
        pg_backend = PostgresBackend(dsn=get_pg_dsn(), lake_root=lake_root)
        return load_month(pg_backend, args, expected_rows)

    rs_cfg = get_redshift_settings()
    expected_rows = read_expected_rows(S3Storage(rs_cfg["s3_bucket"]), service, year, month)
    rs_backend = RedshiftDataApiBackend(
        workgroup=rs_cfg["workgroup"],
        database=rs_cfg["database"],
        iam_role_arn=rs_cfg["iam_role_arn"],
        s3_bucket=rs_cfg["s3_bucket"],
    )
    return load_month(rs_backend, args, expected_rows)


def read_dq_report(target: str, service: str, year: int, month: int) -> dict[str, Any]:
    """Read the JSON DQ report for (service, year, month) from the configured lake target."""
    store = make_text_store(target)
    rel = quality_rel_path(service, year, month)
    raw = store.read_text(rel)
    if raw is None:
        raise FileNotFoundError(
            f"DQ report not found at {rel!r} (target={target!r}) "
            f"for service={service!r} ({year:04d}-{month:02d})."
        )
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError(f"DQ report at {rel!r} must decode to a JSON object.")
    return parsed


def postgres_reference_dims_ready(dsn: str) -> bool:
    """Return True when static seed/snapshot dimensions required by fct_trips already exist."""
    import psycopg

    required_relations = (
        "snapshots.zone_snapshot",
        "marts.dim_zone",
        "marts.dim_vendor",
        "marts.dim_payment_type",
        "marts.dim_date",
    )
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        for rel in required_relations:
            cur.execute("SELECT to_regclass(%s)", (rel,))
            row = cur.fetchone()
            if row is None or row[0] is None:
                return False
    return True


def run_dbt_for_target(
    target: str,
    *,
    full: bool = False,
    log: logging.Logger | None = None,
) -> str:
    """Run dbt build for an execution target and return the dbt target name.

    AWS runs a full ``dbt build`` on Redshift. Local bootstraps seeds, the zone snapshot and
    static dimensions on PostgreSQL when missing, then builds either everything (``full``) or
    just the trip models and their descendants.
    """
    active_log = log if log is not None else logger
    if validate_target(target) == "aws":
        run_dbt(["build"], target="redshift", log=active_log)
        return "redshift"

    dbt_target = "postgres"
    if not postgres_reference_dims_ready(get_pg_dsn()):
        active_log.info(
            "Reference dimensions not found in PostgreSQL; initializing seeds, zone snapshot, and static dims."
        )
        run_dbt(["seed"], target=dbt_target, log=active_log)
        run_dbt(["snapshot"], target=dbt_target, log=active_log)
        run_dbt(
            ["build", "--indirect-selection", "cautious", "-s", "stg_zones", "dim_zone", "dim_vendor", "dim_payment_type", "dim_date"],
            target=dbt_target,
            log=active_log,
        )
    selection = ["build"] if full else ["build", "-s", "stg_trips", "fct_trips+"]
    run_dbt(selection, target=dbt_target, log=active_log)
    return dbt_target


def _reconcile_marts_postgres(
    dsn: str,
    services: Sequence[str],
    year: int,
    month: int,
) -> dict[str, dict[str, Any]]:
    import psycopg

    results: dict[str, dict[str, Any]] = {}
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        for svc in services:
            cur.execute(
                "SELECT COUNT(*) FROM marts.fct_trips "
                "WHERE service = %s AND source_year = %s AND source_month = %s",
                (svc, year, month),
            )
            fct_row = cur.fetchone()
            fct_count = int(fct_row[0]) if fct_row is not None else 0

            cur.execute(
                "SELECT rows_loaded FROM \"raw\".load_audit "
                "WHERE service = %s AND source_year = %s AND source_month = %s AND status = 'SUCCEEDED' "
                "ORDER BY finished_at DESC, started_at DESC LIMIT 1",
                (svc, year, month),
            )
            audit_row = cur.fetchone()
            if audit_row is None:
                raise RuntimeError(
                    f"Marts reconciliation failed for service={svc!r} ({year:04d}-{month:02d}): "
                    "no SUCCEEDED row found in raw.load_audit."
                )
            audit_loaded = int(audit_row[0])
            if fct_count != audit_loaded:
                raise RuntimeError(
                    f"Marts reconciliation failed for service={svc!r} ({year:04d}-{month:02d}): "
                    f"marts.fct_trips count={fct_count} != raw.load_audit rows_loaded={audit_loaded}."
                )
            results[svc] = {
                "audit_rows_loaded": audit_loaded,
                "fct_trips_rows": fct_count,
                "reconciled": True,
            }
    return results


def _redshift_scalar_int(client: Any, workgroup: str, database: str, sql: str) -> int | None:
    resp = client.execute_statement(
        WorkgroupName=workgroup,
        Database=database,
        Sql=sql,
    )
    stmt_id = str(resp["Id"])
    deadline = time.monotonic() + _REDSHIFT_POLL_TIMEOUT_SECONDS
    while True:
        desc = client.describe_statement(Id=stmt_id)
        status = str(desc.get("Status", ""))
        if status == "FINISHED":
            break
        if status in {"FAILED", "ABORTED"}:
            raise RuntimeError(
                f"Redshift Data API query {stmt_id!r} failed with status={status!r}: {desc.get('Error')}"
            )
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for Redshift Data API query {stmt_id!r}.")
        time.sleep(_REDSHIFT_POLL_INTERVAL_SECONDS)

    records = client.get_statement_result(Id=stmt_id).get("Records") or []
    if not records or not records[0]:
        return None
    cell = records[0][0]
    if cell.get("isNull"):
        return None
    if "longValue" in cell:
        return int(cell["longValue"])
    if "stringValue" in cell:
        return int(cell["stringValue"])
    if "doubleValue" in cell:
        return int(cell["doubleValue"])
    raise RuntimeError(f"Unexpected Redshift Data API cell payload: {cell!r}")


def _reconcile_marts_redshift(
    workgroup: str,
    database: str,
    services: Sequence[str],
    year: int,
    month: int,
) -> dict[str, dict[str, Any]]:
    import boto3

    client = boto3.client("redshift-data")
    results: dict[str, dict[str, Any]] = {}
    for svc in services:
        if svc not in SUPPORTED_SERVICES:
            raise ValueError(f"Unsupported service {svc!r}.")
        quoted_svc = "'" + svc.replace("'", "''") + "'"
        fct_sql = (
            "SELECT COUNT(*)::BIGINT FROM marts.fct_trips "
            f"WHERE service = {quoted_svc} AND source_year = {int(year)} AND source_month = {int(month)}"
        )
        audit_sql = (
            "SELECT rows_loaded::BIGINT FROM \"raw\".load_audit "
            f"WHERE service = {quoted_svc} AND source_year = {int(year)} AND source_month = {int(month)} "
            "AND status = 'SUCCEEDED' "
            "ORDER BY finished_at DESC, started_at DESC LIMIT 1"
        )

        fct_val = _redshift_scalar_int(client, workgroup, database, fct_sql)
        fct_count = 0 if fct_val is None else fct_val
        audit_loaded = _redshift_scalar_int(client, workgroup, database, audit_sql)
        if audit_loaded is None:
            raise RuntimeError(
                f"Marts reconciliation failed for service={svc!r} ({year:04d}-{month:02d}): "
                "no SUCCEEDED row found in raw.load_audit."
            )
        if fct_count != audit_loaded:
            raise RuntimeError(
                f"Marts reconciliation failed for service={svc!r} ({year:04d}-{month:02d}): "
                f"marts.fct_trips count={fct_count} != raw.load_audit rows_loaded={audit_loaded}."
            )
        results[svc] = {
            "audit_rows_loaded": audit_loaded,
            "fct_trips_rows": fct_count,
            "reconciled": True,
        }
    return results


def reconcile_marts_counts(
    target: str,
    services: Sequence[str],
    year: int,
    month: int,
) -> dict[str, dict[str, Any]]:
    """Verify per-service marts.fct_trips count equals latest SUCCEEDED raw.load_audit rows_loaded."""
    validated_target = validate_target(target)
    validated_services = resolve_services(list(services))
    if validated_target == "local":
        return _reconcile_marts_postgres(get_pg_dsn(), validated_services, int(year), int(month))

    rs_cfg = get_redshift_settings()
    return _reconcile_marts_redshift(
        rs_cfg["workgroup"],
        rs_cfg["database"],
        validated_services,
        int(year),
        int(month),
    )
