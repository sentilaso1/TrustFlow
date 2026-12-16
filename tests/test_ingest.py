"""Moto S3 and fake-HTTP unit tests for monthly NYC TLC ingestion."""

from __future__ import annotations

import io
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import boto3
import pytest
from moto import mock_aws

from ingest.tlc import ingest_month, ingest_month_local, landing_key, source_url

LAKE_BUCKET = "trustflow-ingest-test-lake"


@pytest.fixture()
def s3_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=LAKE_BUCKET)
        yield client


class _FakeHttpResponse:
    """Minimal HTTP response stub exposing only headers and read()."""

    def __init__(self, body: bytes, headers: dict[str, str]) -> None:
        self.headers = headers
        self._buf = io.BytesIO(body)

    def read(self, size: int = -1) -> bytes:
        return self._buf.read(size)


def _make_fake_opener(
    payload_ref: list[bytes],
) -> tuple[Callable[..., _FakeHttpResponse], list[tuple[str, str, float | None]]]:
    calls: list[tuple[str, str, float | None]] = []

    def opener(req: urllib.request.Request, timeout: float | None = None) -> _FakeHttpResponse:
        method = req.get_method()
        calls.append((method, req.full_url, timeout))
        current = payload_ref[0]
        headers = {"Content-Length": str(len(current))}
        body = b"" if method == "HEAD" else current
        return _FakeHttpResponse(body, headers)

    return opener, calls


def test_source_url_and_landing_key_formatting() -> None:
    assert (
        source_url("yellow", 2024, 1)
        == "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
    )
    assert (
        landing_key("fhvhv", 2024, 12)
        == "landing/service=fhvhv/year=2024/month=12/fhvhv_tripdata_2024-12.parquet"
    )


def test_ingest_month_uploads_skips_on_idempotent_rerun_and_reuploads_on_force(
    s3_client: Any,
) -> None:
    initial_bytes = b"PAR1-fake-parquet-payload-v1-PAR1"
    payload_ref = [initial_bytes]
    opener, calls = _make_fake_opener(payload_ref)
    expected_key = "landing/service=yellow/year=2024/month=01/yellow_tripdata_2024-01.parquet"

    first = ingest_month(
        "yellow",
        2024,
        1,
        LAKE_BUCKET,
        s3_client=s3_client,
        opener=opener,
    )
    assert first == {
        "status": "UPLOADED",
        "key": expected_key,
        "bytes": len(initial_bytes),
    }
    stored = s3_client.get_object(Bucket=LAKE_BUCKET, Key=expected_key)["Body"].read()
    assert stored == initial_bytes
    assert [c[0] for c in calls] == ["HEAD", "GET"]
    assert all(c[2] is not None and c[2] > 0 for c in calls)

    calls.clear()
    second = ingest_month(
        "yellow",
        2024,
        1,
        LAKE_BUCKET,
        s3_client=s3_client,
        opener=opener,
    )
    assert second == {
        "status": "SKIPPED",
        "key": expected_key,
        "bytes": len(initial_bytes),
    }
    assert [c[0] for c in calls] == ["HEAD"]

    calls.clear()
    forced = ingest_month(
        "yellow",
        2024,
        1,
        LAKE_BUCKET,
        s3_client=s3_client,
        opener=opener,
        force=True,
    )
    assert forced == {
        "status": "UPLOADED",
        "key": expected_key,
        "bytes": len(initial_bytes),
    }
    assert [c[0] for c in calls] == ["HEAD", "GET"]


@pytest.mark.parametrize(
    ("service", "year", "month"),
    [
        ("yellow", 2024, 0),
        ("yellow", 2024, 13),
        ("yellow", 2008, 1),
        ("yellow", 2101, 1),
        ("green", 2024, 1),
    ],
)
def test_invalid_partition_arguments_raise_value_error(
    s3_client: Any,
    service: str,
    year: int,
    month: int,
) -> None:
    opener, _ = _make_fake_opener([b"unused"])
    with pytest.raises(ValueError):
        ingest_month(service, year, month, LAKE_BUCKET, s3_client=s3_client, opener=opener)


def test_ingest_month_local_downloads_skips_and_supports_preseeded_file(tmp_path: Path) -> None:
    remote_bytes = b"PAR1-remote-full-month-parquet-payload-PAR1"
    opener, calls = _make_fake_opener([remote_bytes])
    expected_key = "landing/service=yellow/year=2024/month=01/yellow_tripdata_2024-01.parquet"
    dest = tmp_path.joinpath(*expected_key.split("/"))

    first = ingest_month_local("yellow", 2024, 1, tmp_path, opener=opener)
    assert first["status"] == "DOWNLOADED"
    assert first["bytes"] == len(remote_bytes)
    assert dest.read_bytes() == remote_bytes
    assert [c[0] for c in calls] == ["HEAD", "GET"]

    calls.clear()
    second = ingest_month_local("yellow", 2024, 1, tmp_path, opener=opener)
    assert second["status"] == "SKIPPED"
    assert second["bytes"] == len(remote_bytes)
    assert [c[0] for c in calls] == ["HEAD"]

    # Pre-seeded sample Parquet file of different size is preserved when offline or online unless force=True.
    preseeded_sample = b"PAR1-small-sample-PAR1"
    dest.write_bytes(preseeded_sample)

    def offline_opener(req: urllib.request.Request, timeout: float | None = None) -> _FakeHttpResponse:
        del req, timeout
        raise urllib.error.URLError("offline")

    offline_res = ingest_month_local("yellow", 2024, 1, tmp_path, opener=offline_opener)
    assert offline_res["status"] == "SKIPPED"
    assert offline_res["bytes"] == len(preseeded_sample)
    assert dest.read_bytes() == preseeded_sample

    calls.clear()
    forced = ingest_month_local("yellow", 2024, 1, tmp_path, opener=opener, force=True)
    assert forced["status"] == "DOWNLOADED"
    assert dest.read_bytes() == remote_bytes
