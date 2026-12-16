"""Streaming HTTP-to-S3 and HTTP-to-local-lake ingestion for monthly NYC TLC Parquet files."""

from __future__ import annotations

import argparse
import inspect
import json
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from contract.trip_contract import SERVICES

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
MIN_YEAR = 2009
MAX_YEAR = 2100
DEFAULT_HTTP_TIMEOUT_SECONDS = 60.0
_STREAM_CHUNK_BYTES = 1024 * 1024
_PARQUET_MAGIC = b"PAR1"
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
    """Return the partitioned S3/lake landing key for a monthly Parquet file."""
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


def _fetch_remote_size(url: str, opener: Callable[..., Any], timeout: float) -> int | None:
    head_req = urllib.request.Request(
        url,
        method="HEAD",
        headers={"User-Agent": _USER_AGENT},
    )
    head_resp = _open_request(opener, head_req, timeout)
    try:
        return _extract_content_length(getattr(head_resp, "headers", None))
    finally:
        _close_quietly(head_resp)


def _existing_s3_size(s3: Any, bucket: str, key: str) -> int | None:
    from botocore.exceptions import ClientError

    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        http_status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in {"404", "NoSuchKey", "NotFound"} or http_status == 404:
            return None
        raise
    return int(head["ContentLength"])


def _has_parquet_envelope(path: Path) -> bool:
    """Return True when *path* is non-empty and carries leading and trailing PAR1 magic bytes."""
    try:
        size = path.stat().st_size
        if size < 12:
            return False
        with path.open("rb") as handle:
            head = handle.read(4)
            handle.seek(size - 4)
            tail = handle.read(4)
        return head == _PARQUET_MAGIC and tail == _PARQUET_MAGIC
    except OSError:
        return False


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

    if s3_client is None:
        import boto3

        s3 = boto3.client("s3")
    else:
        s3 = s3_client

    url = source_url(service, year, month)
    key = landing_key(service, year, month)
    remote_size = _fetch_remote_size(url, opener, timeout)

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


def ingest_month_local(
    service: str,
    year: int,
    month: int,
    lake_root: str | Path,
    *,
    opener: Callable[..., Any] = urllib.request.urlopen,
    force: bool = False,
    allow_preseeded: bool = True,
    timeout: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Download one monthly NYC TLC Parquet file into a local lake landing directory.

    Skips downloading when a file of the same remote Content-Length already exists, or when
    *allow_preseeded* is True and a valid Parquet file has already been staged at the target path.
    """
    _validate_partition(service, year, month)
    if not str(lake_root).strip():
        raise ValueError("Target local lake_root must not be empty.")

    root = Path(lake_root).resolve()
    key = landing_key(service, year, month)
    dest_path = root.joinpath(*key.split("/"))
    url = source_url(service, year, month)

    existing_size = int(dest_path.stat().st_size) if dest_path.is_file() else None
    existing_valid_parquet = existing_size is not None and _has_parquet_envelope(dest_path)

    remote_size: int | None = None
    if not force and existing_size is not None:
        try:
            remote_size = _fetch_remote_size(url, opener, timeout)
        except (urllib.error.URLError, OSError):
            if allow_preseeded and existing_valid_parquet:
                return {
                    "bytes": existing_size,
                    "key": key,
                    "path": str(dest_path),
                    "status": "SKIPPED",
                }
            raise

        if remote_size is not None and existing_size == remote_size:
            return {
                "bytes": existing_size,
                "key": key,
                "path": str(dest_path),
                "status": "SKIPPED",
            }
        if allow_preseeded and existing_valid_parquet:
            return {
                "bytes": existing_size,
                "key": key,
                "path": str(dest_path),
                "status": "SKIPPED",
            }
    else:
        remote_size = _fetch_remote_size(url, opener, timeout)

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.name}.part")
    bytes_written = 0

    get_req = urllib.request.Request(
        url,
        method="GET",
        headers={"User-Agent": _USER_AGENT},
    )
    get_resp = _open_request(opener, get_req, timeout)
    try:
        with tmp_path.open("wb") as handle:
            while chunk := get_resp.read(_STREAM_CHUNK_BYTES):
                handle.write(chunk)
                bytes_written += len(chunk)
        if remote_size is not None and bytes_written != remote_size:
            raise OSError(
                f"Incomplete download from {url}: expected {remote_size} bytes, got {bytes_written} bytes."
            )
        tmp_path.replace(dest_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    finally:
        _close_quietly(get_resp)

    return {
        "bytes": bytes_written,
        "key": key,
        "path": str(dest_path),
        "status": "DOWNLOADED",
    }


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingest.tlc",
        description="Stream a monthly NYC TLC Parquet file into the S3 or local landing zone.",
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
    dest = parser.add_mutually_exclusive_group(required=True)
    dest.add_argument(
        "--bucket",
        help="Target S3 data lake bucket.",
    )
    dest.add_argument(
        "--lake-root",
        type=Path,
        help="Target local data lake directory.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Download and overwrite even when an object of the same size already exists.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ingesting a single monthly NYC TLC Parquet file."""
    args = _parse_args(argv)
    if args.lake_root is not None:
        result = ingest_month_local(
            args.service,
            args.year,
            args.month,
            args.lake_root,
            force=args.force,
        )
    else:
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
