"""Ingest the NYC "FHV Base Aggregate Report" reference dataset into the data lake.

The report (NYC Open Data / Socrata dataset ``2v9c-2k7f``) holds one row per for-hire
vehicle base per month, including the base's registered name and DBA ("doing business
as") at the time of that filing. It is the history source for the ``dim_base`` SCD2.

Regional access note: the Socrata API answers HTTP 403 for requests coming from some
regions. It is reachable from AWS ``us-east-1`` (CloudShell, Lambda, Glue), so run the
upload from there when it fails locally; ``--out`` writes a local copy instead.

CLI::

    python -m ingest.fhv_bases --bucket NAME
    python -m ingest.fhv_bases --out data/reference/fhv_base_monthly.csv
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

SOURCE_URL = "https://data.cityofnewyork.us/resource/2v9c-2k7f.csv?$limit=1000000"
LAKE_KEY = "reference/fhv_base_monthly/fhv_base_monthly.csv"
EXPECTED_HEADER: tuple[str, ...] = (
    "base_license_number",
    "base_name",
    "dba",
    "year",
    "month",
    "month_name",
    "total_dispatched_trips",
    "total_dispatched_shared_trips",
    "unique_dispatched_vehicles",
)
DEFAULT_HTTP_TIMEOUT_SECONDS = 120.0
_USER_AGENT = "trustflow-ingest"


def validate_csv(payload: bytes) -> int:
    """Check the CSV header matches exactly and return the number of data rows."""
    text = payload.decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text, newline=""))
    header = next(reader, None)
    if header is None or tuple(header) != EXPECTED_HEADER:
        raise ValueError(f"Unexpected FHV base CSV header {header!r}; expected {list(EXPECTED_HEADER)!r}.")
    rows = sum(1 for row in reader if row)
    if rows <= 0:
        raise ValueError("FHV base CSV contains no data rows.")
    return rows


def fetch_csv(
    opener: Callable[..., Any] = urllib.request.urlopen,
    timeout: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
) -> bytes:
    """Download the full dataset as CSV bytes and validate header and row count."""
    request = urllib.request.Request(SOURCE_URL, headers={"User-Agent": _USER_AGENT})
    resp = opener(request, timeout=timeout)
    try:
        payload: bytes = resp.read()
    finally:
        close = getattr(resp, "close", None)
        if callable(close):
            close()
    validate_csv(payload)
    return payload


def upload(bucket: str, s3_client: Any = None, *, opener: Callable[..., Any] = urllib.request.urlopen) -> dict[str, Any]:
    """Fetch the dataset and upload it to ``reference/fhv_base_monthly/`` in *bucket*."""
    if not bucket or not bucket.strip():
        raise ValueError("Target S3 bucket name must not be empty.")
    payload = fetch_csv(opener=opener)
    if s3_client is None:
        import boto3

        s3_client = boto3.client("s3")
    s3_client.put_object(Bucket=bucket.strip(), Key=LAKE_KEY, Body=payload, ContentType="text/csv")
    return {"bucket": bucket.strip(), "key": LAKE_KEY, "bytes": len(payload), "rows": validate_csv(payload)}


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m ingest.fhv_bases",
        description="Download the NYC FHV Base Aggregate Report CSV to S3 or a local file.",
    )
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--bucket", help="Target S3 data lake bucket.")
    target.add_argument("--out", type=Path, help="Write the CSV to this local file instead of S3.")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    args = _parse_args(argv)
    if args.out is not None:
        payload = fetch_csv()
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_bytes(payload)
        result: dict[str, Any] = {"out": str(args.out), "bytes": len(payload), "rows": validate_csv(payload)}
    else:
        result = upload(args.bucket)
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
