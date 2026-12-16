"""Unit tests for contract-driven warehouse DDL, Redshift SQL generation, and Data API flow."""

from __future__ import annotations

import ast
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

import loader
from contract.trip_contract import CANONICAL_COLUMN_NAMES, CANONICAL_COLUMNS
from glue.storage import LocalStorage
from loader.load import (
    LoadArgs,
    LoadReconciliationError,
    RedshiftDataApiBackend,
    RedshiftDataApiError,
    load_month,
    quality_report_rel_path,
    read_expected_rows,
    redshift_load_batch_sql,
)
from loader.schema import (
    AUDIT_COLUMN_NAMES,
    CURATED_STAGE_COLUMN_NAMES,
    TRIPS_COLUMN_NAMES,
    ddl_statements,
)

TEST_BUCKET = "trustflow-test-lake"
TEST_ROLE_ARN = "arn:aws:iam::role-placeholder:role/trustflow-redshift-copy"


class FakeRedshiftDataClient:
    """In-memory fake for boto3 redshift-data recording calls and returning canned responses."""

    def __init__(
        self,
        *,
        rows_deleted: int = 0,
        rows_loaded: int = 5,
        poll_statuses: tuple[str, ...] = ("STARTED", "FINISHED"),
        error_message: str | None = None,
    ) -> None:
        self.rows_deleted = rows_deleted
        self.rows_loaded = rows_loaded
        self.poll_statuses = list(poll_statuses)
        self.error_message = error_message
        self.batch_calls: list[dict[str, Any]] = []
        self.describe_calls: list[str] = []
        self.result_calls: list[str] = []
        self._batches: dict[str, list[str]] = {}
        self._poll_counts: dict[str, int] = {}

    def batch_execute_statement(
        self,
        *,
        WorkgroupName: str,
        Database: str,
        Sqls: list[str],
    ) -> dict[str, Any]:
        batch_num = len(self.batch_calls) + 1
        statement_id = f"batch-{batch_num}"
        call = {
            "Id": statement_id,
            "WorkgroupName": WorkgroupName,
            "Database": Database,
            "Sqls": list(Sqls),
        }
        self.batch_calls.append(call)
        self._batches[statement_id] = list(Sqls)
        self._poll_counts[statement_id] = 0
        return {"Id": statement_id}

    def describe_statement(self, *, Id: str) -> dict[str, Any]:
        self.describe_calls.append(Id)
        sqls = self._batches[Id]
        idx = self._poll_counts[Id]
        self._poll_counts[Id] = idx + 1

        # Only apply custom poll progression / failure to the primary load batch (batch-1).
        if Id == "batch-1":
            status = self.poll_statuses[min(idx, len(self.poll_statuses) - 1)]
        else:
            status = "FINISHED"

        resp: dict[str, Any] = {
            "Id": Id,
            "Status": status,
            "HasResultSet": False,
        }
        if status in {"FAILED", "ABORTED"} and self.error_message:
            resp["Error"] = self.error_message
        if status == "FINISHED":
            resp["SubStatements"] = [
                {
                    "Id": f"{Id}:{sub_idx}",
                    "Status": "FINISHED",
                    "HasResultSet": sub_idx == len(sqls),
                }
                for sub_idx in range(1, len(sqls) + 1)
            ]
        return resp

    def get_statement_result(self, *, Id: str) -> dict[str, Any]:
        self.result_calls.append(Id)
        return {
            "ColumnMetadata": [
                {"name": "rows_deleted"},
                {"name": "rows_loaded"},
            ],
            "Records": [
                [
                    {"longValue": self.rows_deleted},
                    {"longValue": self.rows_loaded},
                ]
            ],
            "TotalNumRows": 1,
        }


def test_loader_init_has_docstring_only_no_eager_imports() -> None:
    init_path = Path(loader.__file__)
    tree = ast.parse(init_path.read_text(encoding="utf-8"))
    assert ast.get_docstring(tree)
    assert len(tree.body) == 1
    assert isinstance(tree.body[0], ast.Expr)


def test_contract_ddl_columns_and_dialect_differences() -> None:
    expected_types = {
        "service": "VARCHAR(8)",
        "pickup_ts": "TIMESTAMP",
        "dropoff_ts": "TIMESTAMP",
        "pu_location_id": "INTEGER",
        "do_location_id": "INTEGER",
        "trip_distance_mi": "DOUBLE PRECISION",
        "fare_amount": "DOUBLE PRECISION",
        "tip_amount": "DOUBLE PRECISION",
        "total_amount": "DOUBLE PRECISION",
        "passenger_count": "INTEGER",
        "vendor_code": "VARCHAR(16)",
        "payment_type": "INTEGER",
    }
    assert set(expected_types) == {col.name for col in CANONICAL_COLUMNS}

    for dialect in ("postgres", "redshift"):
        stmts = ddl_statements(dialect)
        assert len(stmts) == 3
        schema_sql, trips_sql, audit_sql = stmts

        assert schema_sql == "CREATE SCHEMA IF NOT EXISTS \"raw\""
        assert "CREATE TABLE IF NOT EXISTS \"raw\".trips" in trips_sql
        assert "trip_key VARCHAR(64) NOT NULL" in trips_sql
        assert "pickup_date DATE NOT NULL" in trips_sql
        assert "source_year SMALLINT NOT NULL" in trips_sql
        assert "source_month SMALLINT NOT NULL" in trips_sql
        assert "load_run_id VARCHAR(64) NOT NULL" in trips_sql
        assert "loaded_at TIMESTAMP NOT NULL" in trips_sql

        for col_name, sql_type in expected_types.items():
            assert f"{col_name} {sql_type}" in trips_sql

        assert "CREATE TABLE IF NOT EXISTS \"raw\".load_audit" in audit_sql
        for audit_col in AUDIT_COLUMN_NAMES:
            assert audit_col in audit_sql
        assert "error VARCHAR(2000) NULL" in audit_sql

    pg_trips_sql = ddl_statements("postgres")[1]
    assert "PRIMARY KEY (trip_key)" in pg_trips_sql
    assert "DISTKEY" not in pg_trips_sql
    assert "SORTKEY" not in pg_trips_sql

    rs_trips_sql = ddl_statements("redshift")[1]
    assert "PRIMARY KEY (trip_key)" in rs_trips_sql
    assert "DISTKEY(trip_key)" in rs_trips_sql
    assert "SORTKEY(service, pickup_date)" in rs_trips_sql

    with pytest.raises(ValueError, match="Unsupported dialect"):
        ddl_statements("snowflake")


def test_redshift_batch_sql_for_yellow_2024_01() -> None:
    args = LoadArgs(service="yellow", year=2024, month=1, run_id="run-yellow-202401")
    started = datetime(2024, 2, 1, 3, 4, 5, tzinfo=timezone.utc)
    sqls = redshift_load_batch_sql(
        args=args,
        expected_rows=42,
        s3_bucket=TEST_BUCKET,
        iam_role_arn=TEST_ROLE_ARN,
        started_at=started,
    )

    stage_sql = next(stmt for stmt in sqls if "CREATE TEMP TABLE stage_trips" in stmt)
    for col_name in (*CANONICAL_COLUMN_NAMES, "trip_key"):
        assert col_name in stage_sql
    assert "pickup_date" not in stage_sql
    assert CURATED_STAGE_COLUMN_NAMES == (*CANONICAL_COLUMN_NAMES, "trip_key")

    copy_sql = next(stmt for stmt in sqls if stmt.startswith("COPY "))
    assert f"'s3://{TEST_BUCKET}/curated/service=yellow/year=2024/month=01/'" in copy_sql
    assert f"IAM_ROLE '{TEST_ROLE_ARN}'" in copy_sql
    assert "FORMAT AS PARQUET" in copy_sql

    delete_sql = next(stmt for stmt in sqls if stmt.startswith("DELETE FROM \"raw\".trips"))
    assert "service = 'yellow'" in delete_sql
    assert "source_year = 2024" in delete_sql
    assert "source_month = 1" in delete_sql

    insert_sql = next(stmt for stmt in sqls if stmt.startswith("INSERT INTO \"raw\".trips"))
    assert "DATE(pickup_ts) AS pickup_date" in insert_sql
    for trip_col in TRIPS_COLUMN_NAMES:
        assert trip_col in insert_sql


def test_redshift_backend_success_path_with_fake_client() -> None:
    fake = FakeRedshiftDataClient(
        rows_deleted=5,
        rows_loaded=12,
        poll_statuses=("STARTED", "FINISHED"),
    )
    backend = RedshiftDataApiBackend(
        workgroup="trustflow",
        database="dev",
        iam_role_arn=TEST_ROLE_ARN,
        s3_bucket=TEST_BUCKET,
        client=fake,
        poll_interval_seconds=0.0,
    )
    args = LoadArgs(service="yellow", year=2024, month=1, run_id="run-rs-ok")

    result = load_month(backend, args, expected_rows=12)

    assert result == {
        "service": "yellow",
        "year": 2024,
        "month": 1,
        "run_id": "run-rs-ok",
        "expected_rows": 12,
        "rows_deleted": 5,
        "rows_loaded": 12,
        "status": "SUCCEEDED",
    }
    assert len(fake.batch_calls) == 1
    assert fake.batch_calls[0]["WorkgroupName"] == "trustflow"
    assert fake.batch_calls[0]["Database"] == "dev"
    assert fake.describe_calls == ["batch-1", "batch-1"]
    assert fake.result_calls == [f"batch-1:{len(fake.batch_calls[0]['Sqls'])}"]


def test_redshift_backend_mismatch_runs_compensating_delete_and_failed_audit() -> None:
    fake = FakeRedshiftDataClient(
        rows_deleted=4,
        rows_loaded=9,
        poll_statuses=("FINISHED",),
    )
    backend = RedshiftDataApiBackend(
        workgroup="trustflow",
        database="dev",
        iam_role_arn=TEST_ROLE_ARN,
        s3_bucket=TEST_BUCKET,
        client=fake,
        poll_interval_seconds=0.0,
    )
    args = LoadArgs(service="yellow", year=2024, month=1, run_id="run-rs-mismatch")

    with pytest.raises(LoadReconciliationError, match="expected_rows=12, rows_loaded=9"):
        load_month(backend, args, expected_rows=12)

    assert len(fake.batch_calls) == 2
    comp_sqls = fake.batch_calls[1]["Sqls"]
    assert any(
        "DELETE FROM \"raw\".trips" in stmt
        and "service = 'yellow'" in stmt
        and "source_year = 2024" in stmt
        and "source_month = 1" in stmt
        for stmt in comp_sqls
    )
    assert any("DELETE FROM \"raw\".load_audit" in stmt and "run_id = 'run-rs-mismatch'" in stmt for stmt in comp_sqls)
    assert any(
        "INSERT INTO \"raw\".load_audit" in stmt
        and "'FAILED'" in stmt
        and "expected_rows=12, rows_loaded=9" in stmt
        for stmt in comp_sqls
    )


def test_redshift_backend_failed_statement_records_failed_audit_and_raises() -> None:
    fake = FakeRedshiftDataClient(
        poll_statuses=("FAILED",),
        error_message="COPY failed: AccessDenied",
    )
    backend = RedshiftDataApiBackend(
        workgroup="trustflow",
        database="dev",
        iam_role_arn=TEST_ROLE_ARN,
        s3_bucket=TEST_BUCKET,
        client=fake,
        poll_interval_seconds=0.0,
    )
    args = LoadArgs(service="fhvhv", year=2024, month=2, run_id="run-rs-fail")

    with pytest.raises(RedshiftDataApiError, match="AccessDenied"):
        load_month(backend, args, expected_rows=10)

    assert len(fake.batch_calls) == 2
    audit_batch = fake.batch_calls[1]["Sqls"]
    assert any("INSERT INTO \"raw\".load_audit" in stmt and "'FAILED'" in stmt for stmt in audit_batch)


def test_read_expected_rows_and_load_args_validation(tmp_path: Path) -> None:
    storage = LocalStorage(tmp_path)
    with pytest.raises(FileNotFoundError, match="not found"):
        read_expected_rows(storage, "yellow", 2024, 1)

    rel_dq = quality_report_rel_path("yellow", 2024, 1)
    storage.write_text(rel_dq, json.dumps({"written_accepted_rows": 17}) + "\n")
    assert read_expected_rows(storage, "yellow", 2024, 1) == 17

    storage.write_text(rel_dq, json.dumps({"accepted_rows": 17}) + "\n")
    with pytest.raises(ValueError, match="written_accepted_rows"):
        read_expected_rows(storage, "yellow", 2024, 1)

    with pytest.raises(ValueError, match="service"):
        LoadArgs("green", 2024, 1, "run-1")
    with pytest.raises(ValueError, match="month"):
        LoadArgs("yellow", 2024, 13, "run-1")
    with pytest.raises(ValueError, match="run_id"):
        LoadArgs("yellow", 2024, 1, "  ")
