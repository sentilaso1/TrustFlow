"""Unit and PostgreSQL integration tests for ops schema DDL, loader.ops.record_run, and history backfill."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from loader.ops import (
    build_postgres_ops_statements,
    build_redshift_ops_batch_sql,
    extract_ops_rows,
    record_run,
)
from loader.schema import (
    PIPELINE_RUNS_COLUMN_NAMES,
    REJECTIONS_COLUMN_NAMES,
    SERVICE_RUNS_COLUMN_NAMES,
    ops_ddl_statements,
    pipeline_runs_ddl,
    rejections_ddl,
    service_runs_ddl,
)
from scripts.backfill_ops_history import backfill_ops_history


def _sample_summary(dag_run_id: str = "manual_2024_01", *, accepted_yellow: int = 980) -> dict[str, Any]:
    rejected_yellow = 1000 - accepted_yellow
    rate_yellow = round(accepted_yellow / 1000, 6)
    total_acc = accepted_yellow + 1950
    total_rej = rejected_yellow + 50
    return {
        "dag_id": "trustflow_monthly",
        "dag_run_id": dag_run_id,
        "duration_seconds": 185.25,
        "finished_at": "2026-12-16T13:16:14.500000Z",
        "month": 1,
        "per_service": {
            "yellow": {
                "accept_rate": rate_yellow,
                "accepted_rows": accepted_yellow,
                "fct_trips_rows": accepted_yellow,
                "ingest_bytes": 1024,
                "ingest_status": "SKIPPED",
                "input_rows": 1000,
                "reconciled": True,
                "rejected_rows": rejected_yellow,
                "rows_loaded": accepted_yellow,
                "transform_duration_seconds": 28.5,
            },
            "fhvhv": {
                "accept_rate": 0.975,
                "accepted_rows": 1950,
                "fct_trips_rows": 1950,
                "ingest_bytes": 4096,
                "ingest_status": "DOWNLOADED",
                "input_rows": 2000,
                "reconciled": True,
                "rejected_rows": 50,
                "rows_loaded": 1950,
                "transform_duration_seconds": 61.25,
            },
        },
        "reconciled": True,
        "services": ["yellow", "fhvhv"],
        "stage_timings_seconds": {
            "dbt_build_seconds": 40.0,
            "ingest_seconds": 2.5,
            "load_seconds": 52.0,
            "reconcile_marts_seconds": 1.0,
            "total_seconds": 185.25,
            "transform_seconds": 89.75,
        },
        "started_at": "2026-12-16T13:13:09.250000Z",
        "status": "SUCCEEDED",
        "target": "local",
        "totals": {
            "accept_rate": round(total_acc / 3000, 6),
            "accepted_rows": total_acc,
            "fct_trips_rows": total_acc,
            "ingest_bytes": 5120,
            "input_rows": 3000,
            "rejected_rows": total_rej,
            "rows_loaded": total_acc,
        },
        "year": 2024,
    }


def _sample_dq_reports(*, fare_rejections: int = 15) -> dict[str, dict[str, Any]]:
    return {
        "yellow": {
            "accept_rate": 0.98,
            "accepted_rows": 980,
            "duration_seconds": 28.5,
            "input_rows": 1000,
            "month": 1,
            "reconciled": True,
            "rejected_rows": fare_rejections + 5,
            "rejections_by_rule": {
                "dropoff_after_pickup": 5,
                "fare_amount_range": fare_rejections,
                "pickup_ts_not_null": 0,
            },
            "service": "yellow",
            "written_accepted_rows": 980,
            "written_rejected_rows": fare_rejections + 5,
            "year": 2024,
        },
        "fhvhv": {
            "accept_rate": 0.975,
            "accepted_rows": 1950,
            "duration_seconds": 61.25,
            "input_rows": 2000,
            "month": 1,
            "reconciled": True,
            "rejected_rows": 50,
            "rejections_by_rule": {
                "dropoff_after_pickup": 30,
                "trip_distance_mi_range": 20,
            },
            "service": "fhvhv",
            "written_accepted_rows": 1950,
            "written_rejected_rows": 50,
            "year": 2024,
        },
    }


def test_ops_schema_ddl_postgres_and_redshift() -> None:
    assert PIPELINE_RUNS_COLUMN_NAMES == (
        "dag_run_id",
        "dag_id",
        "target",
        "year",
        "month",
        "status",
        "started_at",
        "finished_at",
        "duration_seconds",
        "ingest_seconds",
        "transform_seconds",
        "load_seconds",
        "dbt_build_seconds",
        "reconcile_seconds",
        "total_input_rows",
        "total_accepted_rows",
        "total_rejected_rows",
        "accept_rate",
        "reconciled",
        "recorded_at",
    )
    assert SERVICE_RUNS_COLUMN_NAMES == (
        "dag_run_id",
        "service",
        "input_rows",
        "accepted_rows",
        "rejected_rows",
        "accept_rate",
        "rows_loaded",
        "fct_trips_rows",
        "transform_seconds",
        "reconciled",
    )
    assert REJECTIONS_COLUMN_NAMES == (
        "dag_run_id",
        "service",
        "year",
        "month",
        "rejection_rule",
        "rows",
    )

    pg_stmts = ops_ddl_statements("postgres")
    assert pg_stmts[0] == "CREATE SCHEMA IF NOT EXISTS ops"
    assert "PRIMARY KEY (dag_run_id)" in pipeline_runs_ddl("postgres")
    assert "PRIMARY KEY (dag_run_id, service)" in service_runs_ddl("postgres")
    assert "PRIMARY KEY (dag_run_id, service, rejection_rule)" in rejections_ddl("postgres")
    assert "DISTSTYLE" not in pipeline_runs_ddl("postgres")

    rs_stmts = ops_ddl_statements("redshift")
    assert len(rs_stmts) == 4
    assert "DISTSTYLE ALL" in rs_stmts[1]
    assert "DISTSTYLE ALL" in rs_stmts[2]
    assert "DISTSTYLE ALL" in rs_stmts[3]


def test_ops_sql_builders_and_redshift_backend_dispatch() -> None:
    recorded = datetime(2026, 12, 16, 14, 0, 0, tzinfo=timezone.utc)
    summary = _sample_summary(dag_run_id="run'with'quote_01")
    dq_reports = _sample_dq_reports()

    rows = extract_ops_rows(summary, dq_reports, recorded_at=recorded)
    assert rows.dag_run_id == "run'with'quote_01"
    assert len(rows.pipeline_run) == len(PIPELINE_RUNS_COLUMN_NAMES)
    assert len(rows.service_runs) == 2
    assert len(rows.rejections) == 5

    pg_templates = build_postgres_ops_statements()
    assert pg_templates["delete_pipeline_runs"] == "DELETE FROM ops.pipeline_runs WHERE dag_run_id = %s"
    assert "INSERT INTO ops.pipeline_runs" in pg_templates["insert_pipeline_runs"]
    assert "INSERT INTO ops.service_runs" in pg_templates["insert_service_runs"]
    assert "INSERT INTO ops.rejections" in pg_templates["insert_rejections"]

    captured_batches: list[list[str]] = []

    class _FakeRedshiftBackend:
        def _execute_batch(self, sqls: list[str]) -> tuple[str, dict[str, Any]]:
            captured_batches.append(sqls)
            return "stmt-1", {"Status": "FINISHED"}

    result = record_run(_FakeRedshiftBackend(), summary, dq_reports, recorded_at=recorded)
    assert result == {
        "dag_run_id": "run'with'quote_01",
        "pipeline_runs": 1,
        "rejections": 5,
        "service_runs": 2,
    }
    assert len(captured_batches) == 1
    batch = captured_batches[0]
    assert batch == build_redshift_ops_batch_sql(summary, dq_reports, recorded_at=recorded)
    assert batch[:4] == ops_ddl_statements("redshift")
    # Single quotes in dag_run_id must be doubled in every DELETE and INSERT statement.
    assert "WHERE dag_run_id = 'run''with''quote_01'" in batch[4]
    assert "WHERE dag_run_id = 'run''with''quote_01'" in batch[5]
    assert "WHERE dag_run_id = 'run''with''quote_01'" in batch[6]
    assert "'run''with''quote_01'" in batch[7]
    assert "TRUE" in batch[7]
    assert "TIMESTAMP '2026-12-16 14:00:00.000000'" in batch[7]
    assert "'fare_amount_range', 15" in batch[9]


@pytest.mark.postgres
def test_record_run_and_backfill_ops_history_postgres_idempotent(
    isolated_pg_dsn: str,
    tmp_path: Path,
) -> None:
    import psycopg

    summary_v1 = _sample_summary("manual_2024_01", accepted_yellow=980)
    dq_v1 = _sample_dq_reports(fare_rejections=15)

    first = record_run(isolated_pg_dsn, summary_v1, dq_v1)
    assert first == {
        "dag_run_id": "manual_2024_01",
        "pipeline_runs": 1,
        "rejections": 5,
        "service_runs": 2,
    }

    # Upserting the same dag_run_id with updated metrics must replace existing rows atomically.
    summary_v2 = _sample_summary("manual_2024_01", accepted_yellow=990)
    dq_v2 = _sample_dq_reports(fare_rejections=5)
    second = record_run(isolated_pg_dsn, summary_v2, dq_v2)
    assert second["pipeline_runs"] == 1

    with psycopg.connect(isolated_pg_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT total_input_rows, total_accepted_rows, total_rejected_rows, reconcile_seconds, reconciled "
            "FROM ops.pipeline_runs WHERE dag_run_id = %s",
            ("manual_2024_01",),
        )
        assert cur.fetchone() == (3000, 2940, 60, 1.0, True)

        cur.execute(
            "SELECT service, accepted_rows, rejected_rows, rows_loaded, fct_trips_rows "
            "FROM ops.service_runs WHERE dag_run_id = %s ORDER BY service",
            ("manual_2024_01",),
        )
        assert cur.fetchall() == [
            ("fhvhv", 1950, 50, 1950, 1950),
            ("yellow", 990, 10, 990, 990),
        ]

        cur.execute(
            "SELECT rows FROM ops.rejections "
            "WHERE dag_run_id = %s AND service = 'yellow' AND rejection_rule = 'fare_amount_range'",
            ("manual_2024_01",),
        )
        assert cur.fetchone() == (5,)

    # Seed a lake tree and verify backfill_ops_history scans and records runs idempotently.
    run_file = tmp_path / "runs" / "year=2024" / "month=02" / "run_summary.json"
    run_file.parent.mkdir(parents=True, exist_ok=True)
    feb_summary = _sample_summary("manual_2024_02", accepted_yellow=970)
    feb_summary["month"] = 2
    run_file.write_text(json.dumps(feb_summary) + "\n", encoding="utf-8")

    # Backfill summary JSON under runs/ should be ignored by backfill_ops_history.
    (tmp_path / "runs" / "backfill_20261216T000000Z.json").write_text(
        json.dumps({"dag_id": "trustflow_backfill_2024", "months": [1, 2]}) + "\n",
        encoding="utf-8",
    )

    for svc, report in _sample_dq_reports(fare_rejections=25).items():
        dq_file = tmp_path / "quality" / f"service={svc}" / "year=2024" / "month=02" / "dq_report.json"
        dq_file.parent.mkdir(parents=True, exist_ok=True)
        feb_report = {**report, "month": 2}
        dq_file.write_text(json.dumps(feb_report) + "\n", encoding="utf-8")

    backfill_res = backfill_ops_history(tmp_path, isolated_pg_dsn)
    assert backfill_res["runs_found"] == 1
    assert backfill_res["runs_recorded"] == 1
    assert backfill_res["service_runs_recorded"] == 2
    assert backfill_res["rejections_recorded"] == 5

    # Running backfill a second time must keep exact row counts without duplicates.
    backfill_ops_history(tmp_path, isolated_pg_dsn)

    with psycopg.connect(isolated_pg_dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM ops.pipeline_runs")
        assert cur.fetchone() == (2,)
        cur.execute("SELECT COUNT(*) FROM ops.service_runs")
        assert cur.fetchone() == (4,)
        cur.execute("SELECT COUNT(*) FROM ops.rejections")
        assert cur.fetchone() == (10,)
