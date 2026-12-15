"""Contract-driven monthly PySpark ETL job with manifest gating and post-write reconciliation."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession

from contract.trip_contract import SERVICES
from glue.storage import Storage
from glue.transform import ReconciliationError, validate

MIN_YEAR = 2009
MAX_YEAR = 2100


class ManifestNotReadyError(RuntimeError):
    """Raised when the landing manifest is missing, unreadable, or not ACCEPTED."""


@dataclass(frozen=True)
class JobArgs:
    """Validated runtime arguments for a single monthly Glue validation run."""

    service: str
    year: int
    month: int
    run_id: str

    def __post_init__(self) -> None:
        if self.service not in SERVICES:
            raise ValueError(f"Unsupported service {self.service!r}; expected one of {SERVICES}.")
        if isinstance(self.year, bool) or not isinstance(self.year, int) or not (MIN_YEAR <= self.year <= MAX_YEAR):
            raise ValueError(f"Invalid year {self.year!r}; expected integer in {MIN_YEAR}..{MAX_YEAR}.")
        if isinstance(self.month, bool) or not isinstance(self.month, int) or not (1 <= self.month <= 12):
            raise ValueError(f"Invalid month {self.month!r}; expected integer in 1..12.")
        if not isinstance(self.run_id, str) or not self.run_id.strip():
            raise ValueError("Invalid run_id; expected a non-empty string.")


def landing_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative landing Parquet path for (service, year, month)."""
    return (
        f"landing/service={service}/year={year:04d}/month={month:02d}/"
        f"{service}_tripdata_{year:04d}-{month:02d}.parquet"
    )


def manifest_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative manifest JSON path for (service, year, month)."""
    return f"manifests/service={service}/year={year:04d}/month={month:02d}/manifest.json"


def curated_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative curated month directory for (service, year, month)."""
    return f"curated/service={service}/year={year:04d}/month={month:02d}"


def quarantine_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative quarantine month directory for (service, year, month)."""
    return f"quarantine/service={service}/year={year:04d}/month={month:02d}"


def quality_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative single-line DQ report JSON path for (service, year, month)."""
    return f"quality/service={service}/year={year:04d}/month={month:02d}/dq_report.json"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _load_accepted_manifest(storage: Storage, args: JobArgs) -> tuple[dict[str, Any], int]:
    rel_manifest = manifest_rel_path(args.service, args.year, args.month)
    raw_text = storage.read_text(rel_manifest)
    if raw_text is None:
        raise ManifestNotReadyError(
            f"Landing manifest not found at {rel_manifest!r} for "
            f"service={args.service!r} ({args.year:04d}-{args.month:02d})."
        )

    try:
        manifest = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise ManifestNotReadyError(f"Invalid JSON in manifest at {rel_manifest!r}: {exc}") from exc

    if not isinstance(manifest, dict):
        raise ManifestNotReadyError(f"Manifest at {rel_manifest!r} must decode to a JSON object.")

    status = manifest.get("status")
    if status != "ACCEPTED":
        reasons = manifest.get("reasons")
        detail = f"; reasons={reasons}" if reasons else ""
        raise ManifestNotReadyError(
            f"Landing manifest at {rel_manifest!r} is not ready: "
            f"status={status!r} (expected 'ACCEPTED'){detail}."
        )

    raw_rows = manifest.get("num_rows")
    if isinstance(raw_rows, bool) or not isinstance(raw_rows, int) or raw_rows < 0:
        raise ManifestNotReadyError(
            f"Landing manifest at {rel_manifest!r} has invalid num_rows={raw_rows!r}; "
            "expected a non-negative integer."
        )
    return manifest, int(raw_rows)


def run(spark: SparkSession, storage: Storage, args: JobArgs) -> dict[str, Any]:
    """Execute one monthly contract ETL pass across landing, curated, quarantine, and quality."""
    started_at = _utc_now_iso()
    start_mono = time.monotonic()

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    manifest, expected_rows = _load_accepted_manifest(storage, args)

    in_rel = landing_rel_path(args.service, args.year, args.month)
    landing_df = spark.read.parquet(storage.uri(in_rel))

    result = validate(
        landing_df,
        args.service,
        args.year,
        args.month,
        expected_input_rows=expected_rows,
    )

    curated_uri = storage.uri(curated_rel_path(args.service, args.year, args.month))
    quarantine_uri = storage.uri(quarantine_rel_path(args.service, args.year, args.month))

    (
        result.accepted.repartition("pickup_date")
        .write.mode("overwrite")
        .option("compression", "zstd")
        .partitionBy("pickup_date")
        .parquet(curated_uri)
    )
    (
        result.rejected.write.mode("overwrite")
        .option("compression", "zstd")
        .parquet(quarantine_uri)
    )

    written_accepted = int(spark.read.schema(result.accepted.schema).parquet(curated_uri).count())
    written_rejected = int(spark.read.schema(result.rejected.schema).parquet(quarantine_uri).count())

    report_input = int(result.report["input_rows"])
    report_accepted = int(result.report["accepted_rows"])
    report_rejected = int(result.report["rejected_rows"])
    if (
        written_accepted + written_rejected != expected_rows
        or written_accepted + written_rejected != report_input
        or written_accepted != report_accepted
        or written_rejected != report_rejected
    ):
        raise ReconciliationError(
            f"Post-write reconciliation failed for service={args.service!r} "
            f"({args.year:04d}-{args.month:02d}): expected={expected_rows} "
            f"(accepted={report_accepted}, rejected={report_rejected}), "
            f"written={written_accepted + written_rejected} "
            f"(accepted={written_accepted}, rejected={written_rejected})."
        )

    finished_at = _utc_now_iso()
    duration_seconds = round(max(0.0, time.monotonic() - start_mono), 4)
    raw_etag = manifest.get("etag")
    source_etag = "" if raw_etag is None else str(raw_etag)
    source_key = str(manifest.get("source_key") or in_rel)

    report: dict[str, Any] = {
        **result.report,
        "written_accepted_rows": written_accepted,
        "written_rejected_rows": written_rejected,
        "run_id": args.run_id,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": duration_seconds,
        "source_key": source_key,
        "source_etag": source_etag,
    }
    storage.write_text(
        quality_rel_path(args.service, args.year, args.month),
        json.dumps(report, sort_keys=True) + "\n",
    )
    return report
