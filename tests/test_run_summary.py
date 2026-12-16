"""Pure-Python unit tests for Airflow shared run-summary writers, target resolvers, and dbt runner."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
DAGS_DIR = REPO_ROOT / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from trustflow_common.dbt_runner import DbtCommandError, run_dbt  # noqa: E402
from trustflow_common.paths import (  # noqa: E402
    LocalTextStore,
    backfill_summary_rel_path,
    monthly_run_summary_rel_path,
)
from trustflow_common.run_summary import (  # noqa: E402
    build_backfill_summary,
    build_monthly_run_summary,
    write_backfill_summary,
    write_monthly_run_summary,
)
from trustflow_common.targets import (  # noqa: E402
    log_failure_callback,
    resolve_glue_capacity,
    resolve_run_dbt,
    resolve_services,
    resolve_year_month,
    service_selector_token,
    validate_target,
)


def test_monthly_run_summary_builder_and_writer(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = LocalTextStore(tmp_path)
    summary = build_monthly_run_summary(
        dag_run_id="manual__2024-01",
        target="local",
        year=2024,
        month=1,
        started_at="2026-12-16T10:00:00Z",
        finished_at="2026-12-16T10:02:30Z",
        services=["yellow", "fhvhv"],
        dq_reports={
            "yellow": {
                "input_rows": 1000,
                "accepted_rows": 980,
                "rejected_rows": 20,
                "written_accepted_rows": 980,
                "written_rejected_rows": 20,
                "accept_rate": 0.98,
                "duration_seconds": 42.5,
            },
            "fhvhv": {
                "input_rows": 3000,
                "accepted_rows": 2940,
                "rejected_rows": 60,
                "written_accepted_rows": 2940,
                "written_rejected_rows": 60,
                "accept_rate": 0.98,
                "duration_seconds": 68.0,
            },
        },
        ingest_by_service={
            "yellow": {"bytes": 10240, "status": "SKIPPED"},
            "fhvhv": {"bytes": 40960, "status": "DOWNLOADED"},
        },
        load_by_service={
            "yellow": {"rows_loaded": 980},
            "fhvhv": {"rows_loaded": 2940},
        },
        reconcile_by_service={
            "yellow": {"audit_rows_loaded": 980, "fct_trips_rows": 980, "reconciled": True},
            "fhvhv": {"audit_rows_loaded": 2940, "fct_trips_rows": 2940, "reconciled": True},
        },
        stage_timings_seconds={
            "ingest_seconds": 3.2,
            "transform_seconds": 110.5,
            "load_seconds": 8.4,
            "dbt_build_seconds": 12.1,
            "reconcile_marts_seconds": 0.3,
        },
    )

    test_logger = logging.getLogger("test.monthly.summary")
    with caplog.at_level(logging.INFO, logger="test.monthly.summary"):
        rel_path, line = write_monthly_run_summary(store, summary, log=test_logger)

    assert rel_path == "runs/year=2024/month=01/run_summary.json"
    assert rel_path == monthly_run_summary_rel_path(2024, 1)
    assert "\n" not in line

    raw_file = store.read_text(rel_path)
    assert raw_file == line + "\n"

    decoded = json.loads(raw_file)
    assert decoded["dag_id"] == "trustflow_monthly"
    assert decoded["duration_seconds"] == 150.0
    assert decoded["reconciled"] is True
    assert decoded["totals"] == {
        "accept_rate": 0.98,
        "accepted_rows": 3920,
        "fct_trips_rows": 3920,
        "ingest_bytes": 51200,
        "input_rows": 4000,
        "rejected_rows": 80,
        "rows_loaded": 3920,
    }
    assert decoded["per_service"]["yellow"]["rows_loaded"] == 980
    assert decoded["per_service"]["fhvhv"]["fct_trips_rows"] == 2940
    assert any(rec.getMessage() == line for rec in caplog.records)


def test_backfill_summary_builder_and_writer(tmp_path: Path) -> None:
    store = LocalTextStore(tmp_path)
    summary = build_backfill_summary(
        dag_run_id="backfill__2024",
        target="aws",
        year=2024,
        months=list(range(1, 13)),
        services=["yellow", "fhvhv"],
        started_at="2026-12-16T12:00:00Z",
        finished_at="2026-12-16T13:15:00Z",
        max_active_months=2,
    )
    rel_path, line = write_backfill_summary(store, summary, ts_slug="20261216T120000Z")

    assert rel_path == "runs/backfill_20261216T120000Z.json"
    assert rel_path == backfill_summary_rel_path("20261216T120000Z")
    assert "\n" not in line
    persisted = json.loads(store.read_text(rel_path) or "")
    assert persisted["duration_seconds"] == 4500.0
    assert persisted["months_count"] == 12
    assert persisted["max_active_months"] == 2


def test_target_and_partition_resolvers_and_failure_callback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    assert validate_target("local") == "local"
    assert validate_target("AWS") == "aws"
    with pytest.raises(ValueError):
        validate_target("gcp")

    assert resolve_services("both") == ["yellow", "fhvhv"]
    assert resolve_services(["fhvhv", "yellow"]) == ["yellow", "fhvhv"]
    assert resolve_services("fhvhv") == ["fhvhv"]
    assert service_selector_token(["yellow", "fhvhv"]) == "both"
    assert service_selector_token(["yellow"]) == "yellow"

    fallback = datetime(2024, 7, 1, tzinfo=timezone.utc)
    assert resolve_year_month({}, {}, fallback) == (2024, 7)
    assert resolve_year_month({"year": 2024, "month": 3}, {"month": 11}, fallback) == (2024, 11)

    with caplog.at_level(logging.ERROR):
        log_failure_callback({"exception": RuntimeError("boom")})
    logged = json.loads(caplog.records[-1].getMessage())
    assert logged["event"] == "airflow_task_failure"
    assert logged["exception"] == "boom"


def test_run_dbt_streams_output_and_raises_on_nonzero_exit(tmp_path: Path) -> None:
    fake_dbt = tmp_path / "fake_dbt.py"
    fake_dbt.write_text(
        "import sys\n"
        "print('Running model fct_trips')\n"
        "if 'fail' in sys.argv:\n"
        "    print('Compilation Error in fct_trips')\n"
        "    sys.exit(2)\n"
        "print('Completed successfully')\n",
        encoding="utf-8",
    )

    wrapper = tmp_path / ("fake_dbt.cmd" if sys.platform == "win32" else "fake_dbt.sh")
    if sys.platform == "win32":
        wrapper.write_text(f'@"{sys.executable}" "{fake_dbt}" %*\r\n', encoding="utf-8")
    else:
        wrapper.write_text(f'#!/usr/bin/env sh\nexec "{sys.executable}" "{fake_dbt}" "$@"\n', encoding="utf-8")
        wrapper.chmod(0o755)

    lines = run_dbt(
        ["build"],
        target="postgres",
        project_dir=tmp_path,
        profiles_dir=tmp_path,
        dbt_bin=str(wrapper),
    )
    assert any("Running model fct_trips" in ln for ln in lines)
    assert any("Completed successfully" in ln for ln in lines)

    with pytest.raises(DbtCommandError, match="Compilation Error in fct_trips"):
        run_dbt(
            ["build", "fail"],
            target="postgres",
            project_dir=tmp_path,
            profiles_dir=tmp_path,
            dbt_bin=str(wrapper),
        )


def test_resolve_glue_capacity_defaults_and_overrides() -> None:
    assert resolve_glue_capacity(["yellow", "fhvhv"]) == {
        "yellow": {"workers": 2, "timeout_minutes": 15},
        "fhvhv": {"workers": 6, "timeout_minutes": 20},
    }
    assert resolve_glue_capacity(["fhvhv"], {"fhvhv": 10}, {"fhvhv": 30}) == {
        "fhvhv": {"workers": 10, "timeout_minutes": 30},
    }
    assert resolve_glue_capacity(["yellow"], {"yellow": 4})["yellow"] == {
        "workers": 4,
        "timeout_minutes": 15,
    }


@pytest.mark.parametrize(
    ("workers", "timeouts"),
    [
        ({"yellow": 1}, None),
        ({"yellow": 11}, None),
        ({"yellow": "4"}, None),
        ({"yellow": True}, None),
        ({"green": 4}, None),
        (None, {"yellow": 4}),
        (None, {"fhvhv": 31}),
        (None, {"bogus": 10}),
        ([2, 3], None),
    ],
)
def test_resolve_glue_capacity_rejects_bad_values(workers: object, timeouts: object) -> None:
    with pytest.raises(ValueError):
        resolve_glue_capacity(["yellow", "fhvhv"], workers, timeouts)


def test_resolve_run_dbt() -> None:
    assert resolve_run_dbt(None) is True
    assert resolve_run_dbt(False) is False
    with pytest.raises(ValueError):
        resolve_run_dbt("false")


def test_monthly_summary_with_dbt_skipped_is_not_reconciled() -> None:
    summary = build_monthly_run_summary(
        dag_run_id="backfill_2024_01",
        target="aws",
        year=2024,
        month=1,
        started_at="2026-12-16T10:00:00Z",
        finished_at="2026-12-16T10:05:00Z",
        services=["yellow"],
        dq_reports={"yellow": {"input_rows": 100, "accepted_rows": 90, "rejected_rows": 10}},
        load_by_service={"yellow": {"rows_loaded": 90}},
        dbt_skipped=True,
    )
    assert summary["dbt_skipped"] is True
    assert summary["reconciled"] is False
    assert summary["per_service"]["yellow"]["reconciled"] is False
    assert summary["per_service"]["yellow"]["rows_loaded"] == 90
    assert summary["totals"]["fct_trips_rows"] == 0

    normal = build_monthly_run_summary(
        dag_run_id="x",
        target="aws",
        year=2024,
        month=1,
        started_at="2026-12-16T10:00:00Z",
        finished_at="2026-12-16T10:05:00Z",
        services=["yellow"],
        dq_reports={"yellow": {"input_rows": 100, "accepted_rows": 90, "rejected_rows": 10}},
    )
    assert normal["dbt_skipped"] is False
    assert normal["reconciled"] is True


def test_backfill_summary_optional_stage_fields() -> None:
    base = dict(
        dag_run_id="b",
        target="aws",
        year=2024,
        months=[1, 2],
        services=["yellow"],
        started_at="2026-12-16T12:00:00Z",
        finished_at="2026-12-16T13:00:00Z",
    )
    legacy = build_backfill_summary(**base)
    assert "stage_timings_seconds" not in legacy
    assert "total_rows_reconciled" not in legacy

    full = build_backfill_summary(
        **base,
        max_active_months=3,
        stage_timings_seconds={"months_seconds": 2400, "dbt_seconds": 900, "reconcile_seconds": 30},
        total_rows_reconciled=123,
    )
    assert full["max_active_months"] == 3
    assert full["stage_timings_seconds"] == {
        "months_seconds": 2400.0,
        "dbt_seconds": 900.0,
        "reconcile_seconds": 30.0,
    }
    assert full["total_rows_reconciled"] == 123
