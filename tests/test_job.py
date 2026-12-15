"""PySpark and storage tests for the monthly Glue ETL job."""

from __future__ import annotations

import ast
import json
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws
from pyspark.sql import SparkSession

from contract.trip_contract import CANONICAL_COLUMN_NAMES
from glue import job as job_module
from glue import storage as storage_module
from glue.job import (
    JobArgs,
    ManifestNotReadyError,
    curated_rel_path,
    landing_rel_path,
    manifest_rel_path,
    quality_rel_path,
    quarantine_rel_path,
    run,
)
from glue.storage import LocalStorage, S3Storage
from glue.transform import ReconciliationError
from scripts.stage_local_lake import stage_local_lake

YELLOW_ARROW_SCHEMA = pa.schema(
    [
        pa.field("VendorID", pa.int32()),
        pa.field("tpep_pickup_datetime", pa.timestamp("us", tz="UTC")),
        pa.field("tpep_dropoff_datetime", pa.timestamp("us", tz="UTC")),
        pa.field("passenger_count", pa.int64()),
        pa.field("trip_distance", pa.float64()),
        pa.field("RatecodeID", pa.int64()),
        pa.field("store_and_fwd_flag", pa.string()),
        pa.field("PULocationID", pa.int32()),
        pa.field("DOLocationID", pa.int32()),
        pa.field("payment_type", pa.int64()),
        pa.field("fare_amount", pa.float64()),
        pa.field("extra", pa.float64()),
        pa.field("mta_tax", pa.float64()),
        pa.field("tip_amount", pa.float64()),
        pa.field("tolls_amount", pa.float64()),
        pa.field("improvement_surcharge", pa.float64()),
        pa.field("total_amount", pa.float64()),
        pa.field("congestion_surcharge", pa.float64()),
        pa.field("Airport_fee", pa.float64()),
    ]
)


def _utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)


def _yellow_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "VendorID": 2,
        "tpep_pickup_datetime": _utc(2024, 1, 15, 9, 0, 0),
        "tpep_dropoff_datetime": _utc(2024, 1, 15, 9, 20, 0),
        "passenger_count": 2,
        "trip_distance": 3.5,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "fare_amount": 18.5,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 2.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 25.5,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }
    row.update(overrides)
    return row


def _sample_yellow_rows() -> list[dict[str, Any]]:
    """Build 3 valid rows across 2 dates, 1 duplicate row, and 3 invalid rows (7 total)."""
    valid_jan15_a = _yellow_row(
        tpep_pickup_datetime=_utc(2024, 1, 15, 9, 0, 0),
        tpep_dropoff_datetime=_utc(2024, 1, 15, 9, 20, 0),
        PULocationID=161,
        DOLocationID=236,
        fare_amount=18.5,
        tip_amount=2.0,
        total_amount=25.5,
    )
    valid_jan15_b = _yellow_row(
        tpep_pickup_datetime=_utc(2024, 1, 15, 14, 0, 0),
        tpep_dropoff_datetime=_utc(2024, 1, 15, 14, 30, 0),
        PULocationID=132,
        DOLocationID=170,
        fare_amount=70.0,
        tip_amount=10.0,
        total_amount=85.0,
    )
    valid_jan16 = _yellow_row(
        tpep_pickup_datetime=_utc(2024, 1, 16, 8, 15, 0),
        tpep_dropoff_datetime=_utc(2024, 1, 16, 8, 35, 0),
        PULocationID=100,
        DOLocationID=200,
        fare_amount=15.0,
        tip_amount=3.0,
        total_amount=22.0,
    )
    duplicate_jan15_a = dict(valid_jan15_a)
    bad_fare = _yellow_row(tip_amount=101.0, fare_amount=-5.0)
    bad_pu_zone = _yellow_row(tip_amount=102.0, PULocationID=999)
    bad_month = _yellow_row(
        tip_amount=103.0,
        tpep_pickup_datetime=_utc(2024, 2, 1, 0, 10, 0),
        tpep_dropoff_datetime=_utc(2024, 2, 1, 0, 25, 0),
    )
    return [
        valid_jan15_a,
        valid_jan15_b,
        valid_jan16,
        duplicate_jan15_a,
        bad_fare,
        bad_pu_zone,
        bad_month,
    ]


def _stage_yellow_dataset(
    lake_root: Path,
    rows: list[dict[str, Any]],
    *,
    status: str = "ACCEPTED",
    manifest_num_rows: int | None = None,
    etag: str = "etag-yellow-2024-01",
    reasons: list[str] | None = None,
) -> LocalStorage:
    storage = LocalStorage(lake_root)
    in_rel = landing_rel_path("yellow", 2024, 1)
    in_file = Path(storage.uri(in_rel))
    in_file.parent.mkdir(parents=True, exist_ok=True)

    table = pa.Table.from_pylist(rows, schema=YELLOW_ARROW_SCHEMA)
    pq.write_table(table, in_file)

    manifest = {
        "etag": etag,
        "month": 1,
        "num_rows": len(rows) if manifest_num_rows is None else manifest_num_rows,
        "reasons": reasons or [],
        "service": "yellow",
        "source_bucket": "local",
        "source_key": in_rel,
        "status": status,
        "year": 2024,
    }
    storage.write_text(
        manifest_rel_path("yellow", 2024, 1),
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
    )
    return storage


def test_job_outputs_reconciliation_and_idempotent_rerun(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    rows = _sample_yellow_rows()
    storage = _stage_yellow_dataset(tmp_path, rows)

    report_1 = run(spark, storage, JobArgs("yellow", 2024, 1, "run-001"))

    curated_dir = Path(storage.uri(curated_rel_path("yellow", 2024, 1)))
    part_jan15 = curated_dir / "pickup_date=2024-01-15"
    part_jan16 = curated_dir / "pickup_date=2024-01-16"
    assert part_jan15.is_dir()
    assert part_jan16.is_dir()

    jan15_files = list(part_jan15.glob("part-*.parquet"))
    jan16_files = list(part_jan16.glob("part-*.parquet"))
    assert jan15_files
    assert jan16_files

    physical_cols = pq.read_schema(jan15_files[0]).names
    assert "trip_key" in physical_cols
    assert "pickup_date" not in physical_cols

    curated_df = spark.read.parquet(str(curated_dir))
    assert set(curated_df.columns) == {*CANONICAL_COLUMN_NAMES, "trip_key", "pickup_date"}
    assert curated_df.count() == 3
    per_date = {
        row["pickup_date"]: int(row["count"])
        for row in curated_df.groupBy("pickup_date").count().collect()
    }
    assert per_date == {date(2024, 1, 15): 2, date(2024, 1, 16): 1}

    quarantine_dir = Path(storage.uri(quarantine_rel_path("yellow", 2024, 1)))
    assert list(quarantine_dir.glob("part-*.parquet"))
    quarantine_df = spark.read.parquet(str(quarantine_dir))
    assert set(quarantine_df.columns) == {*CANONICAL_COLUMN_NAMES, "trip_key", "rejection_rule"}
    assert quarantine_df.count() == 4
    observed_rules = {row["rejection_rule"] for row in quarantine_df.collect()}
    assert observed_rules == {
        "duplicate_trip_key",
        "fare_amount_range",
        "pu_location_id_range",
        "pickup_in_month",
    }

    raw_quality = storage.read_text(quality_rel_path("yellow", 2024, 1))
    assert raw_quality is not None
    assert raw_quality.endswith("\n")
    quality_lines = raw_quality.splitlines()
    assert len(quality_lines) == 1
    parsed_quality = json.loads(quality_lines[0])
    assert parsed_quality == report_1

    assert report_1["input_rows"] == 7
    assert report_1["accepted_rows"] == 3
    assert report_1["rejected_rows"] == 4
    assert report_1["written_accepted_rows"] == 3
    assert report_1["written_rejected_rows"] == 4
    assert report_1["written_accepted_rows"] + report_1["written_rejected_rows"] == report_1["input_rows"]
    assert report_1["reconciled"] is True
    assert report_1["run_id"] == "run-001"
    assert report_1["started_at"].endswith("Z")
    assert report_1["finished_at"].endswith("Z")
    assert isinstance(report_1["duration_seconds"], float)
    assert report_1["duration_seconds"] >= 0.0
    assert report_1["source_key"] == landing_rel_path("yellow", 2024, 1)
    assert report_1["source_etag"] == "etag-yellow-2024-01"

    # Run a second time on the same lake root to prove idempotent overwrite without duplication.
    report_2 = run(spark, storage, JobArgs("yellow", 2024, 1, "run-002"))
    assert report_2["input_rows"] == report_1["input_rows"]
    assert report_2["accepted_rows"] == report_1["accepted_rows"]
    assert report_2["rejected_rows"] == report_1["rejected_rows"]
    assert report_2["written_accepted_rows"] == 3
    assert report_2["written_rejected_rows"] == 4
    assert report_2["rejections_by_rule"] == report_1["rejections_by_rule"]
    assert report_2["run_id"] == "run-002"
    assert spark.read.parquet(str(curated_dir)).count() == 3
    assert spark.read.parquet(str(quarantine_dir)).count() == 4


def test_missing_manifest_raises_manifest_not_ready(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    storage = LocalStorage(tmp_path)
    with pytest.raises(ManifestNotReadyError, match="not found"):
        run(spark, storage, JobArgs("yellow", 2024, 1, "run-missing"))


def test_rejected_manifest_raises_manifest_not_ready(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    storage = _stage_yellow_dataset(
        tmp_path,
        _sample_yellow_rows(),
        status="REJECTED",
        reasons=["missing required columns: fare_amount"],
    )
    with pytest.raises(ManifestNotReadyError, match="REJECTED"):
        run(spark, storage, JobArgs("yellow", 2024, 1, "run-rejected"))


def test_wrong_manifest_num_rows_raises_reconciliation_error(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    rows = _sample_yellow_rows()
    storage = _stage_yellow_dataset(
        tmp_path,
        rows,
        status="ACCEPTED",
        manifest_num_rows=len(rows) + 2,
    )
    with pytest.raises(ReconciliationError):
        run(spark, storage, JobArgs("yellow", 2024, 1, "run-mismatch"))


def test_stage_local_lake_helper_stages_parquet_and_accepted_manifest(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    raw_parquet = tmp_path / "raw_yellow.parquet"
    rows = _sample_yellow_rows()
    pq.write_table(pa.Table.from_pylist(rows, schema=YELLOW_ARROW_SCHEMA), raw_parquet)

    lake_root = tmp_path / "lake"
    manifest = stage_local_lake(
        service="yellow",
        year=2024,
        month=1,
        source=raw_parquet,
        lake_root=lake_root,
    )
    assert manifest["status"] == "ACCEPTED"
    assert manifest["num_rows"] == len(rows)

    report = run(spark, LocalStorage(lake_root), JobArgs("yellow", 2024, 1, "run-staged"))
    assert report["written_accepted_rows"] == 3
    assert report["written_rejected_rows"] == 4


def test_job_args_validation() -> None:
    with pytest.raises(ValueError, match="service"):
        JobArgs("green", 2024, 1, "run-1")
    with pytest.raises(ValueError, match="year"):
        JobArgs("yellow", 1990, 1, "run-1")
    with pytest.raises(ValueError, match="year"):
        JobArgs("yellow", True, 1, "run-1")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="month"):
        JobArgs("yellow", 2024, 13, "run-1")
    with pytest.raises(ValueError, match="run_id"):
        JobArgs("yellow", 2024, 1, "   ")


def test_local_and_s3_storage_round_trip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    local = LocalStorage(tmp_path)
    assert local.read_text("manifests/missing.json") is None
    local.write_text("manifests/test.json", '{"ok":true}\n')
    assert local.read_text("manifests/test.json") == '{"ok":true}\n'
    assert Path(local.uri("curated/service=yellow")).is_absolute()

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="trustflow-unit-lake")
        s3_store = S3Storage("trustflow-unit-lake", s3_client=client)
        assert s3_store.read_text("manifests/missing.json") is None
        s3_store.write_text("manifests/test.json", '{"ok":true}\n')
        assert s3_store.read_text("manifests/test.json") == '{"ok":true}\n'
        assert s3_store.uri("curated/service=yellow") == "s3://trustflow-unit-lake/curated/service=yellow"


def test_library_modules_do_not_import_awsglue() -> None:
    for mod in (job_module, storage_module):
        source = Path(mod.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        roots: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    roots.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                roots.add(node.module.split(".")[0])
        assert "awsglue" not in roots
