"""CLI for running the TrustFlow monthly Glue ETL job against a local lake directory."""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _build_spark_session(app_name: str) -> SparkSession:
    """Create a local SparkSession in UTC with console progress disabled."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    driver_memory = os.environ.get("SPARK_DRIVER_MEMORY", "4g").strip() or "4g"

    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    from contract.trip_contract import SERVICES

    parser = argparse.ArgumentParser(
        prog="python scripts/run_job_local.py",
        description="Run the monthly TrustFlow PySpark ETL job against a local lake root.",
    )
    parser.add_argument(
        "--service",
        required=True,
        choices=SERVICES,
        help="TLC service identifier ('yellow' or 'fhvhv').",
    )
    parser.add_argument(
        "--year",
        required=True,
        type=int,
        help="Target four-digit partition year (e.g. 2024).",
    )
    parser.add_argument(
        "--month",
        required=True,
        type=int,
        choices=range(1, 13),
        metavar="{1..12}",
        help="Target partition month in 1..12.",
    )
    parser.add_argument(
        "--lake-root",
        required=True,
        type=Path,
        help="Local directory acting as the data lake root.",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Optional run identifier (defaults to a fresh UUID4).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Execute the monthly ETL job locally and print the enriched DQ report JSON."""
    parsed = _parse_args(argv)

    from glue.job import JobArgs, run
    from glue.storage import LocalStorage

    run_id = (parsed.run_id or "").strip() or str(uuid.uuid4())
    job_args = JobArgs(
        service=parsed.service,
        year=parsed.year,
        month=parsed.month,
        run_id=run_id,
    )
    storage = LocalStorage(parsed.lake_root)
    app_name = f"trustflow-job-{job_args.service}-{job_args.year:04d}-{job_args.month:02d}"
    spark = _build_spark_session(app_name)
    try:
        report = run(spark, storage, job_args)
    finally:
        spark.stop()

    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
