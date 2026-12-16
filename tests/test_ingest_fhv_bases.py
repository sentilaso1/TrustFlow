"""Fake-HTTP and moto S3 tests for the FHV base reference ingestion."""

from __future__ import annotations

import io
import urllib.request
from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from moto import mock_aws

from ingest.fhv_bases import EXPECTED_HEADER, LAKE_KEY, SOURCE_URL, fetch_csv, upload

BUCKET = "trustflow-fhv-test-lake"
HEADER = ",".join(f'"{c}"' for c in EXPECTED_HEADER)
BODY = (
    '"B00001","ALPHA LLC","ALPHA CARS","2024","1","January","10","2","5"\n'
    '"B00002","BETA INC","","2024","1","January","20","","7"\n'
)


class _Resp:
    def __init__(self, body: bytes) -> None:
        self._buf = io.BytesIO(body)

    def read(self) -> bytes:
        return self._buf.read()


def _opener(body: str, seen: list[Any] | None = None) -> Any:
    def opener(req: urllib.request.Request, timeout: float | None = None) -> _Resp:
        if seen is not None:
            seen.append((req.full_url, req.get_header("User-agent"), timeout))
        return _Resp(body.encode("utf-8"))

    return opener


@pytest.fixture()
def s3_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(name, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


def test_fetch_csv_returns_bytes_and_sends_user_agent() -> None:
    seen: list[Any] = []
    payload = fetch_csv(opener=_opener(HEADER + "\n" + BODY, seen), timeout=5)
    assert payload.startswith(HEADER.encode())
    assert seen == [(SOURCE_URL, "trustflow-ingest", 5)]


def test_fetch_csv_rejects_header_mismatch() -> None:
    with pytest.raises(ValueError, match="header"):
        fetch_csv(opener=_opener('"a","b"\n"1","2"\n'))


def test_fetch_csv_rejects_empty_body() -> None:
    with pytest.raises(ValueError, match="no data rows"):
        fetch_csv(opener=_opener(HEADER + "\n"))


def test_upload_puts_object_at_lake_key(s3_client: Any) -> None:
    result = upload(BUCKET, s3_client, opener=_opener(HEADER + "\n" + BODY))
    assert result["key"] == LAKE_KEY
    assert result["rows"] == 2
    body = s3_client.get_object(Bucket=BUCKET, Key=LAKE_KEY)["Body"].read().decode()
    assert body.splitlines()[0] == HEADER
