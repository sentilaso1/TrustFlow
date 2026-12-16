"""Tests for the FHV base reference loader (SQL rendering and Postgres full replace)."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest

from loader.load import (
    PostgresBackend,
    load_reference_bases,
    read_fhv_bases_csv,
    redshift_fhv_bases_batch_sql,
)
from loader.schema import fhv_bases_ddl

CSV_TEXT = (
    '"base_license_number","base_name","dba","year","month","month_name",'
    '"total_dispatched_trips","total_dispatched_shared_trips","unique_dispatched_vehicles"\n'
    '"T00001","ALPHA LLC","ALPHA","2024","1","January","10","2","5"\n'
    '"T00001","ALPHA LLC","","2024","2","February","12","","6"\n'
)


def test_read_csv_maps_empty_to_null(tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    path.write_text(CSV_TEXT, encoding="utf-8")
    rows = read_fhv_bases_csv(path)
    assert rows[0] == ("T00001", "ALPHA LLC", "ALPHA", 2024, 1, 10, 2, 5)
    assert rows[1][2] is None and rows[1][6] is None


def test_ddl_dialects() -> None:
    assert "PRIMARY KEY (base_license_number, report_year, report_month)" in fhv_bases_ddl("postgres")
    assert "DISTSTYLE ALL" not in fhv_bases_ddl("postgres")
    assert "DISTSTYLE ALL\nSORTKEY(base_license_number, report_year, report_month)" in fhv_bases_ddl("redshift")


def test_redshift_batch_copies_reference_csv() -> None:
    sqls = redshift_fhv_bases_batch_sql("run-1", "my-lake", "arn:aws:iam::0:role/r", datetime(2024, 1, 1))
    copy_sql = next(s for s in sqls if s.startswith("COPY"))
    assert "'s3://my-lake/reference/fhv_base_monthly/fhv_base_monthly.csv'" in copy_sql
    assert "CSV IGNOREHEADER 1 EMPTYASNULL" in copy_sql
    assert any(s == "DELETE FROM \"raw\".fhv_base_monthly" for s in sqls)


@pytest.mark.postgres
def test_postgres_full_replace_is_idempotent(isolated_pg_dsn: str, tmp_path: Path) -> None:
    path = tmp_path / "f.csv"
    path.write_text(CSV_TEXT, encoding="utf-8")
    backend = PostgresBackend(isolated_pg_dsn, tmp_path)
    first = load_reference_bases(backend, "test-run-1", path)
    second = load_reference_bases(backend, "test-run-2", path)
    assert first["rows_loaded"] == 2 and first["rows_deleted"] == 0
    assert second["rows_loaded"] == 2 and second["rows_deleted"] == 2
