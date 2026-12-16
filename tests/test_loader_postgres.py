"""PostgreSQL integration smoke tests for idempotent monthly loads and rollback."""

from __future__ import annotations

import hashlib
import json
import os
import time
import uuid
from collections.abc import Iterator
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from contract.trip_contract import CANONICAL_COLUMN_NAMES
from glue.storage import LocalStorage
from loader.load import (
    LoadArgs,
    LoadReconciliationError,
    PostgresBackend,
    curated_month_rel_path,
    load_month,
    main,
    quality_report_rel_path,
    read_expected_rows,
)

PG_DSN = os.environ.get("PG_DSN", "").strip()

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(not PG_DSN, reason="PG_DSN environment variable is not set"),
]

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


def _curated_row(
    idx: int,
    pickup_ts: datetime,
    dropoff_ts: datetime,
    *,
    passenger_count: int | None = 1,
) -> dict[str, Any]:
    key_seed = f"yellow|{idx}|{pickup_ts.isoformat()}".encode("utf-8")
    return {
        "service": "yellow",
        "pickup_ts": pickup_ts,
        "dropoff_ts": dropoff_ts,
        "pu_location_id": 161,
        "do_location_id": 236,
        "trip_distance_mi": 2.5 + idx,
        "fare_amount": 14.0 + idx,
        "tip_amount": 2.0,
        "total_amount": 20.0 + idx,
        "passenger_count": passenger_count,
        "vendor_code": "2",
        "payment_type": 1,
        "trip_key": hashlib.sha256(key_seed).hexdigest(),
    }


def _build_curated_lake(lake_root: Path) -> LocalStorage:
    """Write 5 curated rows across 2 pickup_date Hive partitions plus dq_report.json."""
    assert tuple(CURATED_ARROW_SCHEMA.names) == (*CANONICAL_COLUMN_NAMES, "trip_key")

    storage = LocalStorage(lake_root)
    month_dir = Path(storage.uri(curated_month_rel_path("yellow", 2024, 1)))
    part_jan15 = month_dir / "pickup_date=2024-01-15"
    part_jan16 = month_dir / "pickup_date=2024-01-16"
    part_jan15.mkdir(parents=True, exist_ok=True)
    part_jan16.mkdir(parents=True, exist_ok=True)

    jan15_rows = [
        _curated_row(
            1,
            datetime(2024, 1, 15, 8, 0, 0, tzinfo=timezone.utc),
            datetime(2024, 1, 15, 8, 15, 0, tzinfo=timezone.utc),
        ),
        _curated_row(
            2,
            datetime(2024, 1, 15, 11, 30, 0, tzinfo=timezone.utc),
            datetime(2024, 1, 15, 11, 50, 0, tzinfo=timezone.utc),
            passenger_count=None,
        ),
        _curated_row(
            3,
            datetime(2024, 1, 15, 19, 5, 0, tzinfo=timezone.utc),
            datetime(2024, 1, 15, 19, 25, 0, tzinfo=timezone.utc),
        ),
    ]
    jan16_rows = [
        _curated_row(
            4,
            datetime(2024, 1, 16, 7, 10, 0, tzinfo=timezone.utc),
            datetime(2024, 1, 16, 7, 30, 0, tzinfo=timezone.utc),
        ),
        _curated_row(
            5,
            datetime(2024, 1, 16, 16, 40, 0, tzinfo=timezone.utc),
            datetime(2024, 1, 16, 17, 5, 0, tzinfo=timezone.utc),
        ),
    ]

    pq.write_table(
        pa.Table.from_pylist(jan15_rows, schema=CURATED_ARROW_SCHEMA),
        part_jan15 / "part-00000.zstd.parquet",
        compression="zstd",
    )
    pq.write_table(
        pa.Table.from_pylist(jan16_rows, schema=CURATED_ARROW_SCHEMA),
        part_jan16 / "part-00000.zstd.parquet",
        compression="zstd",
    )
    # Spark FileOutputCommitter writes a 0-byte _SUCCESS marker in the month directory.
    (month_dir / "_SUCCESS").write_bytes(b"")

    dq_payload = {
        "service": "yellow",
        "year": 2024,
        "month": 1,
        "input_rows": 6,
        "accepted_rows": 5,
        "rejected_rows": 1,
        "written_accepted_rows": 5,
        "written_rejected_rows": 1,
        "reconciled": True,
    }
    storage.write_text(
        quality_report_rel_path("yellow", 2024, 1),
        json.dumps(dq_payload, sort_keys=True) + "\n",
    )
    return storage


@pytest.fixture()
def isolated_pg_dsn(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Create an isolated temporary PostgreSQL database and drop it on teardown."""
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    admin_dsn = os.environ.get("PG_DSN", "").strip() or PG_DSN
    if not admin_dsn:
        pytest.skip("PG_DSN environment variable is not set")

    db_name = f"trustflow_test_{uuid.uuid4().hex[:8]}"
    test_dsn = make_conninfo(admin_dsn, dbname=db_name)

    with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
        admin_conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))

    try:
        monkeypatch.setenv("PG_DSN", test_dsn)
        yield test_dsn
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as admin_conn:
            for attempt in range(20):
                admin_conn.execute(
                    """
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = %s
                      AND pid <> pg_backend_pid()
                    """,
                    (db_name,),
                )
                try:
                    admin_conn.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(db_name)))
                    break
                except psycopg.errors.ObjectInUse:
                    if attempt == 19:
                        raise
                    time.sleep(0.05)


@pytest.mark.postgres
def test_postgres_idempotent_reload_and_reconciliation_rollback(
    isolated_pg_dsn: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import psycopg

    storage = _build_curated_lake(tmp_path)
    expected = read_expected_rows(storage, "yellow", 2024, 1)
    assert expected == 5

    backend = PostgresBackend(dsn=isolated_pg_dsn, lake_root=tmp_path)

    first = load_month(backend, LoadArgs("yellow", 2024, 1, "run-pg-001"), expected_rows=expected)
    assert first == {
        "service": "yellow",
        "year": 2024,
        "month": 1,
        "run_id": "run-pg-001",
        "expected_rows": 5,
        "rows_deleted": 0,
        "rows_loaded": 5,
        "status": "SUCCEEDED",
    }

    second = load_month(backend, LoadArgs("yellow", 2024, 1, "run-pg-002"), expected_rows=expected)
    assert second == {
        "service": "yellow",
        "year": 2024,
        "month": 1,
        "run_id": "run-pg-002",
        "expected_rows": 5,
        "rows_deleted": 5,
        "rows_loaded": 5,
        "status": "SUCCEEDED",
    }

    with psycopg.connect(isolated_pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM raw.trips")
            assert cur.fetchone() == (5,)

            cur.execute("SELECT pickup_date, COUNT(*) FROM raw.trips GROUP BY pickup_date ORDER BY pickup_date")
            assert cur.fetchall() == [
                (date(2024, 1, 15), 3),
                (date(2024, 1, 16), 2),
            ]

            cur.execute("SELECT DISTINCT load_run_id FROM raw.trips")
            assert cur.fetchall() == [("run-pg-002",)]

            cur.execute("SELECT run_id, status, rows_deleted, rows_loaded FROM raw.load_audit ORDER BY started_at")
            assert cur.fetchall() == [
                ("run-pg-001", "SUCCEEDED", 0, 5),
                ("run-pg-002", "SUCCEEDED", 5, 5),
            ]

    with pytest.raises(LoadReconciliationError, match="expected_rows=99, rows_loaded=5"):
        load_month(backend, LoadArgs("yellow", 2024, 1, "run-pg-bad"), expected_rows=99)

    with psycopg.connect(isolated_pg_dsn) as conn:
        with conn.cursor() as cur:
            # Rollback must preserve the previous good load untouched.
            cur.execute("SELECT COUNT(*) FROM raw.trips")
            assert cur.fetchone() == (5,)

            cur.execute("SELECT DISTINCT load_run_id FROM raw.trips")
            assert cur.fetchall() == [("run-pg-002",)]

            cur.execute(
                "SELECT run_id, expected_rows, rows_deleted, rows_loaded, status, error "
                "FROM raw.load_audit ORDER BY started_at, run_id"
            )
            audit_rows = cur.fetchall()
            assert len(audit_rows) == 3
            assert [row[4] for row in audit_rows] == ["SUCCEEDED", "SUCCEEDED", "FAILED"]
            failed_row = audit_rows[2]
            assert failed_row[0] == "run-pg-bad"
            assert failed_row[1] == 99
            assert failed_row[2] == 5
            assert failed_row[3] == 5
            assert failed_row[5] is not None and "expected_rows=99" in failed_row[5]

    exit_code = main(
        [
            "--backend",
            "postgres",
            "--service",
            "yellow",
            "--year",
            "2024",
            "--month",
            "1",
            "--lake-root",
            str(tmp_path),
            "--run-id",
            "run-pg-cli",
        ]
    )
    assert exit_code == 0
    cli_payload = json.loads(capsys.readouterr().out)
    assert cli_payload["run_id"] == "run-pg-cli"
    assert cli_payload["rows_loaded"] == 5
    assert cli_payload["status"] == "SUCCEEDED"

    with psycopg.connect(isolated_pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            db_row = cur.fetchone()
            assert db_row is not None and db_row[0].startswith("trustflow_test_")

            cur.execute("SELECT DISTINCT load_run_id FROM raw.trips")
            assert cur.fetchall() == [("run-pg-cli",)]
