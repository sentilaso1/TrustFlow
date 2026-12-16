"""Moto S3 unit tests for the landing-check AWS Lambda handler."""

from __future__ import annotations

import ast
import io
import json
import logging
import sys
import urllib.parse
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from contract.trip_contract import columns_for

REPO_ROOT = Path(__file__).resolve().parent.parent
LANDING_CHECK_DIR = REPO_ROOT / "lambda" / "landing_check"
if str(LANDING_CHECK_DIR) not in sys.path:
    sys.path.insert(0, str(LANDING_CHECK_DIR))

import handler  # noqa: E402
import parquet_footer  # noqa: E402

LAKE_BUCKET = "trustflow-test-lake"


@pytest.fixture()
def s3_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("MANIFEST_BUCKET", raising=False)
    monkeypatch.delenv("MAX_OBJECT_BYTES", raising=False)

    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=LAKE_BUCKET)
        handler._s3 = None
        yield client
        handler._s3 = None


def _build_parquet_bytes(
    service: str = "yellow",
    *,
    num_rows: int = 4,
    drop_columns: set[str] | None = None,
    override_types: dict[str, pa.DataType] | None = None,
    extra_columns: dict[str, tuple[pa.DataType, list[Any]]] | None = None,
) -> bytes:
    drop = drop_columns or set()
    overrides = override_types or {}
    fields: list[pa.Field] = []
    arrays: list[pa.Array] = []

    for col in columns_for(service):
        if col.name in drop:
            continue
        if col.name in overrides:
            dtype = overrides[col.name]
            values: list[Any] = [f"v_{idx}" for idx in range(num_rows)]
        elif col.spark_type == "INT":
            dtype = pa.int32()
            values = [idx + 1 for idx in range(num_rows)]
        elif col.spark_type == "BIGINT":
            dtype = pa.int64()
            values = [idx + 10 for idx in range(num_rows)]
        elif col.spark_type == "DOUBLE":
            dtype = pa.float64()
            values = [float(idx) + 1.25 for idx in range(num_rows)]
        elif col.spark_type == "STRING":
            dtype = pa.string()
            values = [f"s_{idx}" for idx in range(num_rows)]
        elif col.spark_type == "TIMESTAMP":
            dtype = pa.timestamp("us")
            values = [datetime(2024, 1, idx + 1, 8, 15, 0) for idx in range(num_rows)]
        else:
            raise AssertionError(f"Unsupported spark_type: {col.spark_type}")

        fields.append(pa.field(col.name, dtype))
        arrays.append(pa.array(values, type=dtype))

    if extra_columns:
        for extra_name, (extra_type, extra_vals) in extra_columns.items():
            fields.append(pa.field(extra_name, extra_type))
            arrays.append(pa.array(extra_vals, type=extra_type))

    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _s3_event(bucket: str, key: str, *, event_name: str = "ObjectCreated:Put") -> dict[str, Any]:
    return {
        "Records": [
            {
                "eventSource": "aws:s3",
                "eventName": event_name,
                "s3": {
                    "bucket": {"name": bucket},
                    "object": {"key": key},
                },
            }
        ]
    }


def _read_manifest(s3: Any, service: str, year: int, month: int, *, bucket: str = LAKE_BUCKET) -> dict[str, Any]:
    key = f"manifests/service={service}/year={year:04d}/month={month:02d}/manifest.json"
    resp = s3.get_object(Bucket=bucket, Key=key)
    raw = resp["Body"].read().decode("utf-8")
    parsed: dict[str, Any] = json.loads(raw)
    assert raw == json.dumps(parsed, indent=2, sort_keys=True) + "\n"
    return parsed


def test_lambda_modules_only_import_stdlib_boto3_and_contract() -> None:
    allowed = set(sys.stdlib_module_names) | {"boto3", "botocore", "contract", "parquet_footer"}
    for module in (parquet_footer, handler):
        source = Path(module.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        imported_roots: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported_roots.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_roots.add(node.module.split(".")[0])
        assert imported_roots.issubset(allowed)
        assert "pyarrow" not in imported_roots
        assert "pyspark" not in imported_roots


def test_valid_yellow_file_produces_accepted_manifest(
    s3_client: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    key = "landing/service=yellow/year=2024/month=01/yellow_tripdata_2024-01.parquet"
    payload = _build_parquet_bytes(
        "yellow",
        num_rows=5,
        extra_columns={"bonus_fee": (pa.float64(), [0.1, 0.2, 0.3, 0.4, 0.5])},
    )
    s3_client.put_object(Bucket=LAKE_BUCKET, Key=key, Body=payload)

    with caplog.at_level(logging.INFO):
        handler.lambda_handler(_s3_event(LAKE_BUCKET, key), None)

    manifest = _read_manifest(s3_client, "yellow", 2024, 1)
    assert manifest["status"] == "ACCEPTED"
    assert manifest["service"] == "yellow"
    assert manifest["year"] == 2024
    assert manifest["month"] == 1
    assert manifest["source_bucket"] == LAKE_BUCKET
    assert manifest["source_key"] == key
    assert manifest["size_bytes"] == len(payload)
    assert manifest["etag"]
    assert manifest["num_rows"] == 5
    assert manifest["num_row_groups"] >= 1
    assert manifest["missing_columns"] == []
    assert manifest["type_mismatches"] == []
    assert manifest["extra_columns"] == ["bonus_fee"]
    assert manifest["reasons"] == []
    assert manifest["checked_at"].endswith("Z")

    records = [rec for rec in caplog.records if rec.name == handler.__name__]
    assert len(records) == 1
    assert records[0].getMessage() == "landing_check ACCEPTED"
    assert records[0].status == "ACCEPTED"
    assert records[0].service == "yellow"
    assert records[0].year == 2024
    assert records[0].month == 1
    assert records[0].num_rows == 5
    assert records[0].source_key == key
    assert records[0].reasons == []


def test_missing_column_and_type_mismatch_produce_rejected_manifest(s3_client: Any) -> None:
    key = "landing/service=yellow/year=2024/month=03/yellow_tripdata_2024-03.parquet"
    payload = _build_parquet_bytes(
        "yellow",
        num_rows=3,
        drop_columns={"fare_amount"},
        override_types={"VendorID": pa.string()},
    )
    s3_client.put_object(Bucket=LAKE_BUCKET, Key=key, Body=payload)

    handler.lambda_handler(_s3_event(LAKE_BUCKET, key), None)

    manifest = _read_manifest(s3_client, "yellow", 2024, 3)
    assert manifest["status"] == "REJECTED"
    assert manifest["missing_columns"] == ["fare_amount"]
    assert manifest["type_mismatches"] == [
        {"column": "VendorID", "expected": "INT", "actual": "STRING"}
    ]
    assert len(manifest["reasons"]) == 2


def test_wrong_key_patterns_are_ignored_without_writing_manifests(s3_client: Any) -> None:
    invalid_keys = [
        "landing/service=yellow/year=2024/month=01/yellow_tripdata_2024-02.parquet",
        "landing/service=yellow/year=2024/month=1/yellow_tripdata_2024-01.parquet",
        "landing/service=green/year=2024/month=01/green_tripdata_2024-01.parquet",
        "curated/service=yellow/year=2024/month=01/yellow_tripdata_2024-01.parquet",
        "landing/readme.txt",
    ]
    for bad_key in invalid_keys:
        handler.lambda_handler(_s3_event(LAKE_BUCKET, bad_key), None)

    listed = s3_client.list_objects_v2(Bucket=LAKE_BUCKET, Prefix="manifests/")
    assert listed.get("KeyCount", 0) == 0


def test_zero_byte_and_oversized_objects_are_rejected_without_raising(
    s3_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    zero_key = "landing/service=yellow/year=2024/month=04/yellow_tripdata_2024-04.parquet"
    s3_client.put_object(Bucket=LAKE_BUCKET, Key=zero_key, Body=b"")

    handler.lambda_handler(_s3_event(LAKE_BUCKET, zero_key), None)
    zero_manifest = _read_manifest(s3_client, "yellow", 2024, 4)
    assert zero_manifest["status"] == "REJECTED"
    assert zero_manifest["size_bytes"] == 0
    assert zero_manifest["num_rows"] is None
    assert zero_manifest["reasons"]

    monkeypatch.setenv("MAX_OBJECT_BYTES", "16")
    big_key = "landing/service=yellow/year=2024/month=05/yellow_tripdata_2024-05.parquet"
    s3_client.put_object(Bucket=LAKE_BUCKET, Key=big_key, Body=_build_parquet_bytes("yellow", num_rows=2))

    handler.lambda_handler(_s3_event(LAKE_BUCKET, big_key), None)
    big_manifest = _read_manifest(s3_client, "yellow", 2024, 5)
    assert big_manifest["status"] == "REJECTED"
    assert any("MAX_OBJECT_BYTES" in reason for reason in big_manifest["reasons"])


def test_url_encoded_key_and_manifest_bucket_override(
    s3_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    alt_bucket = "trustflow-test-manifests"
    s3_client.create_bucket(Bucket=alt_bucket)
    monkeypatch.setenv("MANIFEST_BUCKET", alt_bucket)

    raw_key = "landing/service=fhvhv/year=2024/month=11/fhvhv_tripdata_2024-11.parquet"
    encoded_key = urllib.parse.quote(raw_key, safe="/")
    assert "%3D" in encoded_key

    payload = _build_parquet_bytes("fhvhv", num_rows=2)
    s3_client.put_object(Bucket=LAKE_BUCKET, Key=raw_key, Body=payload)

    handler.lambda_handler(_s3_event(LAKE_BUCKET, encoded_key), None)

    manifest = _read_manifest(s3_client, "fhvhv", 2024, 11, bucket=alt_bucket)
    assert manifest["status"] == "ACCEPTED"
    assert manifest["source_key"] == raw_key
    assert manifest["num_rows"] == 2


def test_contract_version_is_deterministic_and_service_specific() -> None:
    yellow_v1 = handler.contract_version_for("yellow")
    yellow_v2 = handler.contract_version_for("yellow")
    fhvhv_v = handler.contract_version_for("fhvhv")

    assert len(yellow_v1) == 64
    assert yellow_v1 == yellow_v2
    assert yellow_v1 != fhvhv_v



def test_corrupt_footer_is_rejected_not_raised(s3_client: Any) -> None:
    """Random footer bytes behind valid magic must yield a REJECTED manifest, never an exception."""
    import random
    import struct

    rng = random.Random(1234)
    key = "landing/service=yellow/year=2024/month=01/yellow_tripdata_2024-01.parquet"
    for attempt in range(50):
        footer = bytes(rng.randrange(256) for _ in range(rng.randrange(1, 200)))
        body = b"PAR1" + footer + struct.pack("<I", len(footer)) + b"PAR1"
        s3_client.put_object(Bucket=LAKE_BUCKET, Key=key, Body=body)
        handler.lambda_handler(_s3_event(LAKE_BUCKET, key), None)
        manifest = _read_manifest(s3_client, "yellow", 2024, 1)
        assert manifest["status"] == "REJECTED", (attempt, manifest["reasons"])


def test_build_manifest_pure_function_with_local_file_range_reader(tmp_path: Path) -> None:
    """build_manifest validates local Parquet files via local_file_range_reader without boto3."""
    parquet_file = tmp_path / "yellow_tripdata_2024-02.parquet"
    payload = _build_parquet_bytes("yellow", num_rows=6)
    parquet_file.write_bytes(payload)

    manifest = handler.build_manifest(
        "yellow",
        2024,
        2,
        len(payload),
        "local-etag-123",
        handler.local_file_range_reader(parquet_file),
    )
    assert manifest["status"] == "ACCEPTED"
    assert manifest["service"] == "yellow"
    assert manifest["year"] == 2024
    assert manifest["month"] == 2
    assert manifest["num_rows"] == 6
    assert manifest["size_bytes"] == len(payload)
    assert manifest["etag"] == "local-etag-123"
    assert manifest["reasons"] == []

    bad_file = tmp_path / "bad_yellow.parquet"
    bad_payload = _build_parquet_bytes("yellow", num_rows=2, drop_columns={"trip_distance"})
    bad_file.write_bytes(bad_payload)

    rejected = handler.build_manifest(
        "yellow",
        2024,
        2,
        len(bad_payload),
        "local-etag-bad",
        handler.local_file_range_reader(bad_file),
    )
    assert rejected["status"] == "REJECTED"
    assert rejected["missing_columns"] == ["trip_distance"]


def test_check_local_landing_file_writes_manifest_to_local_lake(tmp_path: Path) -> None:
    rel_landing = handler.landing_key_for("fhvhv", 2024, 1)
    landing_path = tmp_path.joinpath(*rel_landing.split("/"))
    landing_path.parent.mkdir(parents=True, exist_ok=True)
    payload = _build_parquet_bytes("fhvhv", num_rows=4)
    landing_path.write_bytes(payload)

    manifest = handler.check_local_landing_file(tmp_path, "fhvhv", 2024, 1)
    assert manifest["status"] == "ACCEPTED"
    assert manifest["num_rows"] == 4
    assert manifest["source_bucket"] == "local"
    assert manifest["source_key"] == rel_landing

    manifest_path = tmp_path.joinpath(*handler.manifest_key_for("fhvhv", 2024, 1).split("/"))
    assert manifest_path.is_file()
    persisted = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert persisted == manifest
