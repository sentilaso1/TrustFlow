"""AWS Lambda and local landing-check validation for monthly Parquet files."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import struct
import sys
import urllib.parse
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from contract.trip_contract import SERVICES, columns_for

try:
    from parquet_footer import parse_file_metadata, read_footer_bytes, to_spark_type
except ModuleNotFoundError:  # pragma: no cover
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from parquet_footer import parse_file_metadata, read_footer_bytes, to_spark_type

DEFAULT_MAX_OBJECT_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB
_HASH_CHUNK_BYTES = 1024 * 1024

_SERVICES_PATTERN = "|".join(re.escape(svc) for svc in SERVICES)
LANDING_KEY_RE = re.compile(
    rf"^landing/service=(?P<service>{_SERVICES_PATTERN})"
    r"/year=(?P<year>\d{4})"
    r"/month=(?P<month>0[1-9]|1[0-2])"
    r"/(?P=service)_tripdata_(?P=year)-(?P=month)\.parquet$"
)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

_s3: Any = None


def get_s3() -> Any:
    """Return the cached boto3 S3 client, creating it lazily on first use."""
    global _s3
    if _s3 is None:
        import boto3

        _s3 = boto3.client("s3")
    return _s3


def contract_version_for(service: str) -> str:
    """Compute a deterministic SHA-256 digest of sorted contract source columns."""
    sorted_cols = sorted(columns_for(service), key=lambda col: (col.name, col.spark_type))
    canonical = "\n".join(f"{col.name}:{col.spark_type}" for col in sorted_cols)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def parse_landing_key(key: str) -> tuple[str, int, int] | None:
    """Parse (service, year, month) from a landing S3 key, or return None if invalid."""
    match = LANDING_KEY_RE.match(key)
    if match is None:
        return None
    return (
        match.group("service"),
        int(match.group("year")),
        int(match.group("month")),
    )


def landing_key_for(service: str, year: int, month: int) -> str:
    """Build the lake-relative landing Parquet key for a (service, year, month) partition."""
    return (
        f"landing/service={service}/year={year:04d}/month={month:02d}/"
        f"{service}_tripdata_{year:04d}-{month:02d}.parquet"
    )


def manifest_key_for(service: str, year: int, month: int) -> str:
    """Build the S3 manifest key for a (service, year, month) partition."""
    return f"manifests/service={service}/year={year:04d}/month={month:02d}/manifest.json"


def _max_object_bytes() -> int:
    raw = os.environ.get("MAX_OBJECT_BYTES")
    if raw is None or not raw.strip():
        return DEFAULT_MAX_OBJECT_BYTES
    return int(raw)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def build_manifest(
    service: str,
    year: int,
    month: int,
    size: int,
    etag: str,
    get_range: Callable[[int, int], bytes],
    *,
    source_bucket: str = "local",
    source_key: str | None = None,
    max_bytes: int | None = None,
) -> dict[str, Any]:
    """Validate Parquet footer metadata against size limits and the service contract without boto3."""
    size_bytes = int(size)
    effective_max_bytes = _max_object_bytes() if max_bytes is None else int(max_bytes)
    effective_source_key = (
        source_key if source_key is not None else landing_key_for(service, int(year), int(month))
    )

    reasons: list[str] = []
    num_rows: int | None = None
    num_row_groups: int | None = None
    created_by: str | None = None
    columns_found: list[dict[str, str]] = []
    missing_columns: list[str] = []
    type_mismatches: list[dict[str, str]] = []
    extra_columns: list[str] = []

    if size_bytes == 0:
        reasons.append("object size is 0 bytes")
    elif size_bytes > effective_max_bytes:
        reasons.append(f"object size {size_bytes} exceeds MAX_OBJECT_BYTES ({effective_max_bytes})")
    else:
        try:
            footer = read_footer_bytes(get_range, size_bytes)
            meta = parse_file_metadata(footer)
            num_rows = int(meta["num_rows"])
            num_row_groups = int(meta["num_row_groups"])
            created_by = meta["created_by"]
            columns_found = [
                {"name": str(col["name"]), "spark_type": to_spark_type(col)}
                for col in meta["columns"]
            ]
        # A corrupt footer can surface as many low-level errors; every one of them means
        # "bad file" (REJECTED manifest), never "retry the Lambda".
        except (
            ValueError,
            IndexError,
            KeyError,
            TypeError,
            UnicodeDecodeError,
            struct.error,
            EOFError,
            OverflowError,
            RecursionError,
        ) as exc:
            reasons.append(f"invalid parquet footer: {type(exc).__name__}: {exc}")
        else:
            expected_cols = columns_for(service)
            expected_by_name = {col.name: col.spark_type for col in expected_cols}
            found_by_name = {col["name"]: col["spark_type"] for col in columns_found}

            missing_columns = [col.name for col in expected_cols if col.name not in found_by_name]
            type_mismatches = [
                {
                    "column": col.name,
                    "expected": col.spark_type,
                    "actual": found_by_name[col.name],
                }
                for col in expected_cols
                if col.name in found_by_name and found_by_name[col.name] != col.spark_type
            ]
            extra_columns = [
                col["name"] for col in columns_found if col["name"] not in expected_by_name
            ]

            if missing_columns:
                reasons.append(f"missing required columns: {', '.join(missing_columns)}")
            if type_mismatches:
                formatted = ", ".join(
                    f"{m['column']} (expected {m['expected']}, got {m['actual']})"
                    for m in type_mismatches
                )
                reasons.append(f"column type mismatches: {formatted}")

    status = "REJECTED" if reasons else "ACCEPTED"
    return {
        "checked_at": _utc_now_iso(),
        "columns_found": columns_found,
        "contract_version": contract_version_for(service),
        "created_by": created_by,
        "etag": str(etag),
        "extra_columns": extra_columns,
        "missing_columns": missing_columns,
        "month": int(month),
        "num_row_groups": num_row_groups,
        "num_rows": num_rows,
        "reasons": reasons,
        "service": service,
        "size_bytes": size_bytes,
        "source_bucket": source_bucket,
        "source_key": effective_source_key,
        "status": status,
        "type_mismatches": type_mismatches,
        "year": int(year),
    }


def local_file_range_reader(path: str | Path) -> Callable[[int, int], bytes]:
    """Build an inclusive byte-range reader callable over a local file."""
    file_path = Path(path)

    def get_range(start: int, end_inclusive: int) -> bytes:
        if start < 0 or end_inclusive < start:
            raise ValueError(f"Invalid byte range {start}..{end_inclusive} for {file_path}.")
        with file_path.open("rb") as handle:
            handle.seek(start)
            return handle.read(end_inclusive - start + 1)

    return get_range


def _md5_file(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as handle:
        while chunk := handle.read(_HASH_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def check_local_landing_file(
    lake_root: str | Path,
    service: str,
    year: int,
    month: int,
    *,
    max_bytes: int | None = None,
) -> dict[str, Any]:
    """Validate a landed Parquet file in a local lake directory and write its manifest JSON."""
    root = Path(lake_root).resolve()
    rel_landing = landing_key_for(service, year, month)
    parquet_path = root.joinpath(*rel_landing.split("/"))
    if not parquet_path.is_file():
        raise FileNotFoundError(f"Local landing Parquet file not found: {parquet_path}")

    size_bytes = int(parquet_path.stat().st_size)
    etag = _md5_file(parquet_path)
    manifest = build_manifest(
        service,
        year,
        month,
        size_bytes,
        etag,
        local_file_range_reader(parquet_path),
        source_bucket="local",
        source_key=rel_landing,
        max_bytes=max_bytes,
    )

    rel_manifest = manifest_key_for(service, year, month)
    manifest_path = root.joinpath(*rel_manifest.split("/"))
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    return manifest


def _check_object(
    s3: Any,
    *,
    source_bucket: str,
    source_key: str,
    service: str,
    year: int,
    month: int,
    max_bytes: int,
) -> dict[str, Any]:
    """Validate a landed S3 Parquet object against size rules and the service contract."""
    head = s3.head_object(Bucket=source_bucket, Key=source_key)
    size_bytes = int(head["ContentLength"])
    etag = str(head.get("ETag", "")).strip('"')

    def get_range(start: int, end_inclusive: int) -> bytes:
        resp = s3.get_object(
            Bucket=source_bucket,
            Key=source_key,
            Range=f"bytes={start}-{end_inclusive}",
        )
        body = resp["Body"]
        try:
            return bytes(body.read())
        finally:
            close = getattr(body, "close", None)
            if callable(close):
                close()

    return build_manifest(
        service,
        year,
        month,
        size_bytes,
        etag,
        get_range,
        source_bucket=source_bucket,
        source_key=source_key,
        max_bytes=max_bytes,
    )


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Process S3 ObjectCreated events for landed Parquet files and emit JSON manifests."""
    del context
    records = event.get("Records") or []
    max_bytes = _max_object_bytes()
    manifest_bucket_override = (os.environ.get("MANIFEST_BUCKET") or "").strip()

    manifests: list[dict[str, Any]] = []
    for record in records:
        event_name = record.get("eventName")
        if event_name is not None and "ObjectCreated" not in str(event_name):
            continue

        s3_info = record.get("s3") or {}
        source_bucket = (s3_info.get("bucket") or {}).get("name")
        raw_key = (s3_info.get("object") or {}).get("key")
        if not source_bucket or raw_key is None:
            continue

        source_key = urllib.parse.unquote_plus(str(raw_key))
        parsed = parse_landing_key(source_key)
        if parsed is None:
            logger.info(
                json.dumps(
                    {
                        "reason": "ignored_key_pattern",
                        "source_bucket": source_bucket,
                        "source_key": source_key,
                        "status": "IGNORED",
                    },
                    sort_keys=True,
                )
            )
            continue

        service, year, month = parsed
        s3 = get_s3()
        manifest = _check_object(
            s3,
            source_bucket=source_bucket,
            source_key=source_key,
            service=service,
            year=year,
            month=month,
            max_bytes=max_bytes,
        )

        target_bucket = manifest_bucket_override or source_bucket
        target_key = manifest_key_for(service, year, month)
        payload = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode("utf-8")
        s3.put_object(
            Bucket=target_bucket,
            Key=target_key,
            Body=payload,
            ContentType="application/json",
        )

        logger.info(
            json.dumps(
                {
                    "manifest_bucket": target_bucket,
                    "manifest_key": target_key,
                    "month": month,
                    "num_rows": manifest["num_rows"],
                    "reasons": manifest["reasons"],
                    "service": service,
                    "size_bytes": manifest["size_bytes"],
                    "source_bucket": source_bucket,
                    "source_key": source_key,
                    "status": manifest["status"],
                    "year": year,
                },
                sort_keys=True,
            )
        )
        manifests.append(manifest)

    return {"manifests": manifests}
