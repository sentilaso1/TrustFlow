"""Generate a small deterministic curated lake fixture for dbt PostgreSQL CI runs."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

CURATED_ARROW_SCHEMA = pa.schema(
    [
        pa.field("service", pa.string()),
        pa.field("pickup_ts", pa.timestamp("us", tz="UTC")),
        pa.field("dropoff_ts", pa.timestamp("us", tz="UTC")),
        pa.field("pu_location_id", pa.int32()),
        pa.field("do_location_id", pa.int32()),
        pa.field("trip_distance_mi", pa.float64()),
        pa.field("fare_amount", pa.float64()),
        pa.field("tip_amount", pa.float64()),
        pa.field("total_amount", pa.float64()),
        pa.field("passenger_count", pa.int32()),
        pa.field("vendor_code", pa.string()),
        pa.field("payment_type", pa.int32()),
        pa.field("trip_key", pa.string()),
    ]
)

_YELLOW_PU_ZONES: tuple[int, ...] = (
    1,
    4,
    12,
    13,
    18,
    24,
    48,
    65,
    68,
    79,
    132,
    138,
    161,
    162,
    186,
    230,
    236,
    237,
    246,
    261,
)
_YELLOW_DO_ZONES: tuple[int, ...] = (
    13,
    25,
    48,
    65,
    68,
    79,
    90,
    100,
    107,
    132,
    138,
    142,
    161,
    163,
    170,
    186,
    230,
    236,
    239,
    262,
)
_YELLOW_VENDORS: tuple[str, ...] = ("1", "2", "6", "7")
_YELLOW_PAYMENT_TYPES: tuple[int, ...] = (0, 1, 2, 3, 4, 5, 6)
_YELLOW_DAYS: tuple[int, ...] = (6, 7, 15, 24)

_FHVHV_PU_ZONES: tuple[int, ...] = (7, 17, 33, 48, 61, 79, 132, 138, 161, 236)
_FHVHV_DO_ZONES: tuple[int, ...] = (14, 25, 42, 68, 80, 112, 138, 162, 230, 249)
_FHVHV_VENDORS: tuple[str, ...] = ("HV0002", "HV0003", "HV0004", "HV0005")
_FHVHV_DAYS: tuple[int, ...] = (6, 18)


def _compute_trip_key(row: dict[str, Any], idx: int) -> str:
    payload = "|".join(
        [
            str(row["service"]),
            row["pickup_ts"].isoformat(),
            row["dropoff_ts"].isoformat(),
            str(row["pu_location_id"]),
            str(row["do_location_id"]),
            str(row["vendor_code"]),
            f"{row['fare_amount']:.2f}",
            f"{row['total_amount']:.2f}",
            str(idx),
        ]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _build_yellow_rows(year: int, month: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for idx in range(20):
        day = _YELLOW_DAYS[idx % len(_YELLOW_DAYS)]
        pickup_ts = datetime(year, month, day, 8 + (idx % 10), (idx * 3) % 60, 0, tzinfo=timezone.utc)
        dropoff_ts = pickup_ts + timedelta(minutes=12 + (idx % 25))
        fare = round(11.0 + (idx * 1.5), 2)
        tip = round((idx % 5) * 1.25, 2)
        total = round(fare + tip + 3.5, 2)
        passenger_count = None if idx % 5 == 0 else (idx % 4) + 1
        row: dict[str, Any] = {
            "service": "yellow",
            "pickup_ts": pickup_ts,
            "dropoff_ts": dropoff_ts,
            "pu_location_id": _YELLOW_PU_ZONES[idx],
            "do_location_id": _YELLOW_DO_ZONES[idx],
            "trip_distance_mi": round(1.4 + (idx * 0.6), 2),
            "fare_amount": fare,
            "tip_amount": tip,
            "total_amount": total,
            "passenger_count": passenger_count,
            "vendor_code": _YELLOW_VENDORS[idx % len(_YELLOW_VENDORS)],
            "payment_type": _YELLOW_PAYMENT_TYPES[idx % len(_YELLOW_PAYMENT_TYPES)],
        }
        row["trip_key"] = _compute_trip_key(row, idx)
        rows.append(row)
    return rows


def _build_fhvhv_rows(year: int, month: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for idx in range(10):
        day = _FHVHV_DAYS[idx % len(_FHVHV_DAYS)]
        pickup_ts = datetime(year, month, day, 9 + idx, (idx * 5) % 60, 0, tzinfo=timezone.utc)
        dropoff_ts = pickup_ts + timedelta(minutes=15 + (idx * 2))
        fare = round(16.0 + (idx * 2.25), 2)
        tip = round((idx % 4) * 1.5, 2)
        total = round(fare + tip + 4.75, 2)
        row: dict[str, Any] = {
            "service": "fhvhv",
            "pickup_ts": pickup_ts,
            "dropoff_ts": dropoff_ts,
            "pu_location_id": _FHVHV_PU_ZONES[idx],
            "do_location_id": _FHVHV_DO_ZONES[idx],
            "trip_distance_mi": round(2.1 + (idx * 0.85), 2),
            "fare_amount": fare,
            "tip_amount": tip,
            "total_amount": total,
            "passenger_count": None,
            "vendor_code": _FHVHV_VENDORS[idx % len(_FHVHV_VENDORS)],
            "payment_type": None,
        }
        row["trip_key"] = _compute_trip_key(row, idx)
        rows.append(row)
    return rows


def _write_service_partition(
    lake_root: Path,
    service: str,
    year: int,
    month: int,
    rows: list[dict[str, Any]],
) -> None:
    from contract.trip_contract import CANONICAL_COLUMN_NAMES
    from glue.storage import LocalStorage
    from loader.load import curated_month_rel_path, quality_report_rel_path

    if tuple(CURATED_ARROW_SCHEMA.names) != (*CANONICAL_COLUMN_NAMES, "trip_key"):
        raise RuntimeError("CURATED_ARROW_SCHEMA does not match canonical contract column order.")

    storage = LocalStorage(lake_root)
    month_dir = Path(storage.uri(curated_month_rel_path(service, year, month)))
    month_dir.mkdir(parents=True, exist_ok=True)

    by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        date_str = row["pickup_ts"].date().isoformat()
        by_date[date_str].append(row)

    for date_str, part_rows in sorted(by_date.items()):
        part_dir = month_dir / f"pickup_date={date_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(part_rows, schema=CURATED_ARROW_SCHEMA)
        pq.write_table(table, part_dir / "part-00000.zstd.parquet", compression="zstd")

    (month_dir / "_SUCCESS").write_bytes(b"")

    dq_report = {
        "service": service,
        "year": year,
        "month": month,
        "input_rows": len(rows),
        "accepted_rows": len(rows),
        "rejected_rows": 0,
        "written_accepted_rows": len(rows),
        "written_rejected_rows": 0,
        "reconciled": True,
    }
    storage.write_text(
        quality_report_rel_path(service, year, month),
        json.dumps(dq_report, indent=2, sort_keys=True) + "\n",
    )


_FHV_HEADER: tuple[str, ...] = (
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
_MONTH_NAMES: tuple[str, ...] = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
)


def write_fhv_base_fixture(lake_root: Path, year: int = 2024) -> int:
    """Write a made-up reference CSV: 3 bases x 6 months, one of which renames itself in month 4."""
    import csv

    bases = (
        ("B90001", "FIXTURE RIDES LLC", "FIXTURE RIDES", None, None),
        ("B90002", "SAMPLE LIMOUSINE INC", "SAMPLE LIMO", "SAMPLE TRANSPORT GROUP LLC", None),
        ("B90003", "DEMO DISPATCH CORP", None, None, None),
    )
    out = lake_root / "reference" / "fhv_base_monthly" / "fhv_base_monthly.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with out.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, quoting=csv.QUOTE_ALL)
        writer.writerow(_FHV_HEADER)
        for b_idx, (lic, name, dba, new_name, new_dba) in enumerate(bases):
            for m_idx in range(6):
                renamed = new_name is not None and m_idx >= 3
                writer.writerow(
                    [
                        lic,
                        new_name if renamed else name,
                        new_dba if renamed else (dba or ""),
                        year,
                        m_idx + 1,
                        _MONTH_NAMES[m_idx],
                        1000 + b_idx * 500 + m_idx * 40,
                        50 + m_idx * 5,
                        20 + b_idx * 10 + m_idx,
                    ]
                )
                count += 1
    return count


def write_dbt_fixture(lake_root: Path, year: int = 2024, month: int = 1) -> dict[str, int]:
    """Write deterministic yellow (20 rows) and fhvhv (10 rows) curated lake fixtures."""
    yellow_rows = _build_yellow_rows(year, month)
    fhvhv_rows = _build_fhvhv_rows(year, month)
    _write_service_partition(lake_root, "yellow", year, month, yellow_rows)
    _write_service_partition(lake_root, "fhvhv", year, month, fhvhv_rows)
    write_fhv_base_fixture(lake_root, year)
    return {"yellow": len(yellow_rows), "fhvhv": len(fhvhv_rows)}


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python scripts/make_dbt_fixture.py",
        description="Write a tiny curated Parquet + DQ report lake fixture for dbt smoke tests.",
    )
    parser.add_argument(
        "--lake-root",
        required=True,
        type=Path,
        help="Destination directory for curated/ and quality/ lake files.",
    )
    parser.add_argument(
        "--year",
        default=2024,
        type=int,
        help="Four-digit fixture year (default: 2024).",
    )
    parser.add_argument(
        "--month",
        default=1,
        type=int,
        choices=range(1, 13),
        metavar="{1..12}",
        help="Fixture month in 1..12 (default: 1).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint creating the curated lake fixture and printing written row counts."""
    parsed = _parse_args(argv)
    counts = write_dbt_fixture(parsed.lake_root, year=parsed.year, month=parsed.month)
    print(json.dumps({"lake_root": str(parsed.lake_root), "rows": counts}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
