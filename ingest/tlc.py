"""Streaming HTTP-to-S3 ingestion for monthly NYC TLC Parquet files."""

from __future__ import annotations

import argparse
import inspect
import json
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import boto3
from botocore.exceptions import ClientError

from contract.trip_contract import SERVICES

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
MIN_YEAR = 2009
MAX_YEAR = 2100
DEFAULT_HTTP_TIMEOUT_SECONDS = 60.0
_USER_AGENT = "trustflow-ingest/1.0"


def _validate_partition(service: str, year: int, month: int) -> None:
    if service not in SERVICES:
        raise ValueError(f"Unsupported service {service!r}; expected one of {SERVICES}.")
    if isinstance(year, bool) or not isinstance(year, int) or not (MIN_YEAR <= year <= MAX_YEAR):
        raise ValueError(f"Invalid year {year!r}; expected integer in {MIN_YEAR}..{MAX_YEAR}.")
    if isinstance(month, bool) or not isinstance(month, int) or not (1 <= month <= 12):
        raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")


def source_url(service: str, year: int, month: int) -> str:
    """Return the public NYC TLC CloudFront URL for a monthly Parquet file."""
    _validate_partition(service, year, month)
    return f"{TLC_BASE_URL}/{service}_tripdata_{year:04d}-{month:02d}.parquet"


def landing_key(service: str, year: int, month: int) -> str:
    """Return the partitioned S3 landing key for a monthly Parquet file."""
    _validate_partition(service, year, month)
    return (
        f"landing/service={service}/year={year:04d}/month={month:02d}/"
        f"{service}_tripdata_{year:04d}-{month:02d}.parquet"
    )


class _CountingReader:
    """File-like stream wrapper counting bytes read by S3 upload_fileobj."""

    def __init__(self, stream: Any) -> None:
        self._stream = stream
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        chunk: bytes = self._stream.read(size)
        self.bytes_read += len(chunk)
        return chunk


def _extract_content_length(headers: Mapping[str, Any] | None) -> int | None:
    if headers is None:
        return None
    for name, value in headers.items():
        if str(name).lower() == "content-length" and value is not None:
            text = str(value).strip()
            if text:
                return int(text)
    return None


def _close_quietly(resp: Any) -> None:
    close = getattr(resp, "close", None)
    if callable(close):
        close()


def _open_request(
    opener: Callable[..., Any],
    request: urllib.request.Request,
    timeout: float,
) -> Any:
    try:
        sig = inspect.signature(opener)
    except (TypeError, ValueError):
        return opener(request, timeout=timeout)

    params = sig.parameters
    accepts_timeout = "timeout" in params or any(
        param.kind == inspect.Parameter.VAR_KEYWORD for param in params.values()
    )
    if accepts_timeout:
        return opener(request, timeout=timeout)
    return opener(request)


def _existing_s3_size(s3: Any, bucket: str, key: str) -> int | None:
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        http_status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in {"404", "NoSuchKey", "NotFound"} or http_status == 404:
            return None
        raise
    return int(head["ContentLength"])


def ingest_month(
    service: str,
    year: int,
    month: int,
    bucket: str,
    *,
    s3_client: Any = None,
    opener: Callable[..., Any] = urllib.request.urlopen,
    force: bool = False,
    timeout: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Stream one monthly NYC TLC Parquet file into S3 with idempotent size check."""
    _validate_partition(service, year, month)
    if not bucket or not bucket.strip():
        raise ValueError("Target S3 bucket name must not be empty.")

    url = source_url(service, year, month)
    key = landing_key(service, year, month)
    s3 = s3_client if s3_client is not None else boto3.client("s3")

    head_req = urllib.request.Request(
        url,
        method="HEAD",
        headers={"User-Agent": _USER_AGENT},
    )
    head_resp = _open_request(opener, head_req, timeout)
    try:
        remote_size = _extract_content_length(getattr(head_resp, "headers", None))
    finally:
        _close_quietly(head_resp)

    if not force and remote_size is not None:
        existing_size = _existing_s3_size(s3, bucket, key)
        if existing_size == remote_size:
            return {
                "bytes": existing_size,
                "key": key,
                "status": "SKIPPED",
            }

    get_req = urllib.request.Request(
        url,
        method="GET",
        headers={"User-Agent": _USER_AGENT},
    )
    get_resp = _open_request(opener, get_req, timeout)
    try:
        reader = _CountingReader(get_resp)
        s3.upload_fileobj(reader, bucket, key)
    finally:
        _close_quietly(get_resp)

    return {
        "bytes": reader.bytes_read,
        "key": key,
        "status": "UPLOADED",
    }


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingest.tlc",
        description="Stream a monthly NYC TLC Parquet file into the S3 landing zone.",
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
        help=f"Four-digit partition year ({MIN_YEAR}..{MAX_YEAR}).",
    )
    parser.add_argument(
        "--month",
        required=True,
        type=int,
        help="Partition month in 1..12.",
    )
    parser.add_argument(
        "--bucket",
        required=True,
        help="Target S3 data lake bucket.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Upload and overwrite even when an object of the same size already exists.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ingesting a single monthly NYC TLC Parquet file."""
    args = _parse_args(argv)
    result = ingest_month(
        args.service,
        args.year,
        args.month,
        args.bucket,
        force=args.force,
    )
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
