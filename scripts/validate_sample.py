"""CLI for running contract validation against a local NYC TLC Parquet sample."""

from __future__ import annotations

import argparse
import json
import os
import sys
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
        prog="python scripts/validate_sample.py",
        description="Validate a local NYC TLC Parquet file against the trip contract and emit a DQ report.",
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
        "--path",
        required=True,
        type=Path,
        help="Path to the local input Parquet file or directory.",
    )
    parser.add_argument(
        "--out",
        default=None,
        type=Path,
        help="Optional directory to write <service>_<yyyy>-<mm>_dq_report.json.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Run contract validation over a local Parquet sample and print/write the DQ report JSON."""
    args = _parse_args(argv)
    input_path = Path(args.path)
    if not input_path.exists():
        print(f"Input Parquet path does not exist: {input_path}", file=sys.stderr)
        return 1

    from glue.transform import validate

    app_name = f"trustflow-validate-{args.service}-{args.year:04d}-{args.month:02d}"
    spark = _build_spark_session(app_name)
    try:
        df = spark.read.parquet(str(input_path))
        expected_input_rows = df.count()
        result = validate(
            df,
            service=args.service,
            year=args.year,
            month=args.month,
            expected_input_rows=expected_input_rows,
        )
    finally:
        spark.stop()

    report_json = json.dumps(result.report, indent=2, sort_keys=True)
    print(report_json)

    if args.out is not None:
        out_dir = Path(args.out)
        out_dir.mkdir(parents=True, exist_ok=True)
        out_file = out_dir / f"{args.service}_{args.year:04d}-{args.month:02d}_dq_report.json"
        out_file.write_text(report_json + "\n", encoding="utf-8", newline="\n")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
