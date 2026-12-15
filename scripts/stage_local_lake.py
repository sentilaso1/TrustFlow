"""Dev helper for staging a local Parquet file and ACCEPTED manifest into a local lake root."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _md5_file(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def stage_local_lake(
    *,
    service: str,
    year: int,
    month: int,
    source: Path,
    lake_root: Path,
) -> dict[str, Any]:
    """Copy *source* Parquet into the landing layout under *lake_root* and emit an ACCEPTED manifest."""
    from glue.job import JobArgs, landing_rel_path, manifest_rel_path
    from glue.storage import LocalStorage

    JobArgs(service=service, year=year, month=month, run_id="stage-local")

    source_path = Path(source)
    if not source_path.exists():
        raise FileNotFoundError(f"Source Parquet path does not exist: {source_path}")

    storage = LocalStorage(lake_root)
    rel_landing = landing_rel_path(service, year, month)
    dest_path = Path(storage.uri(rel_landing))
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    if source_path.is_dir():
        pq.write_table(pq.read_table(source_path), dest_path)
    elif source_path.resolve() != dest_path.resolve():
        shutil.copy2(source_path, dest_path)

    meta = pq.read_metadata(dest_path)
    manifest: dict[str, Any] = {
        "checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "created_by": meta.created_by,
        "etag": _md5_file(dest_path),
        "extra_columns": [],
        "missing_columns": [],
        "month": int(month),
        "num_row_groups": int(meta.num_row_groups),
        "num_rows": int(meta.num_rows),
        "reasons": [],
        "service": service,
        "size_bytes": int(dest_path.stat().st_size),
        "source_bucket": "local",
        "source_key": rel_landing,
        "status": "ACCEPTED",
        "type_mismatches": [],
        "year": int(year),
    }

    rel_manifest = manifest_rel_path(service, year, month)
    storage.write_text(rel_manifest, json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    from contract.trip_contract import SERVICES

    parser = argparse.ArgumentParser(
        prog="python scripts/stage_local_lake.py",
        description="Copy a local Parquet file into landing/ and write an ACCEPTED manifest.",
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
        "--source",
        required=True,
        type=Path,
        help="Path to the source Parquet file.",
    )
    parser.add_argument(
        "--lake-root",
        required=True,
        type=Path,
        help="Local directory acting as the data lake root.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for staging a local Parquet file and ACCEPTED manifest."""
    parsed = _parse_args(argv)
    manifest = stage_local_lake(
        service=parsed.service,
        year=parsed.year,
        month=parsed.month,
        source=parsed.source,
        lake_root=parsed.lake_root,
    )
    print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
