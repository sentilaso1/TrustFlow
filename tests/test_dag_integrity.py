"""Airflow 3 DagBag integrity, structure, import-isolation, and parse-speed tests."""

from __future__ import annotations

import ast
import importlib.util
import os
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
DAGS_DIR = REPO_ROOT / "dags"

HAS_AIRFLOW = importlib.util.find_spec("airflow") is not None
REQUIRE_AIRFLOW = os.environ.get("TRUSTFLOW_REQUIRE_AIRFLOW", "").strip() == "1"

if REQUIRE_AIRFLOW and not HAS_AIRFLOW:
    raise RuntimeError("TRUSTFLOW_REQUIRE_AIRFLOW=1 is set, but apache-airflow is not installed.")

pytestmark = [
    pytest.mark.airflow,
    pytest.mark.skipif(not HAS_AIRFLOW, reason="apache-airflow is not installed"),
]

EXPECTED_DAG_IDS = frozenset(
    {
        "trustflow_monthly",
        "trustflow_reference",
        "trustflow_backfill_2024",
    }
)

EXPECTED_MONTHLY_TASKS = frozenset(
    {
        "resolve_run",
        "resolve_services",
        "resolve_local_services",
        "resolve_aws_services",
        "resolve_aws_manifest_kwargs",
        "resolve_aws_glue_kwargs",
        "ingest",
        "landing_check",
        "wait_manifest",
        "check_manifest",
        "transform_local",
        "transform_glue",
        "load",
        "dbt_build",
        "reconcile_marts",
        "publish_run_summary",
    }
)

DEPRECATED_AIRFLOW2_PREFIXES = (
    "airflow.decorators",
    "airflow.datasets",
    "airflow.operators.python",
    "airflow.operators.bash",
    "airflow.operators.empty",
    "airflow.operators.dummy",
    "airflow.operators.trigger_dagrun",
    "airflow.utils.dates",
)


def _get_dagbag_class() -> Any:
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:
        from airflow.models.dagbag import DagBag
    return DagBag


def _load_dagbag() -> Any:
    dag_bag_cls = _get_dagbag_class()
    try:
        return dag_bag_cls(dag_folder=str(DAGS_DIR), include_examples=False)
    except TypeError:
        # Airflow 3.x DagBag no longer accepts include_examples.
        return dag_bag_cls(dag_folder=str(DAGS_DIR))


def test_no_deprecated_airflow2_imports_in_dag_files() -> None:
    py_files = sorted(p for p in DAGS_DIR.rglob("*.py") if "__pycache__" not in p.parts)
    assert py_files, f"No Python files found under {DAGS_DIR}"

    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            modules: list[str] = []
            if isinstance(node, ast.Import):
                modules.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                modules.append(node.module)
                if node.module == "airflow.models":
                    imported_names = {alias.name for alias in node.names}
                    assert "Variable" not in imported_names, (
                        f"{py_file} imports deprecated airflow.models.Variable; use airflow.sdk.Variable."
                    )
                    assert "DAG" not in imported_names, (
                        f"{py_file} imports airflow.models.DAG; use airflow.sdk.dag."
                    )

            for mod in modules:
                for forbidden in DEPRECATED_AIRFLOW2_PREFIXES:
                    assert not (mod == forbidden or mod.startswith(forbidden + ".")), (
                        f"{py_file} uses deprecated Airflow 2 import {mod!r}."
                    )


def test_dagbag_has_no_import_errors_and_parses_offline_under_5s(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airflow.sdk import Variable

    def _forbid_network(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise AssertionError("DAG module attempted HTTP network access at import time.")

    def _forbid_variable_get(*args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise AssertionError("DAG module attempted Variable.get at import time.")

    for cached in [name for name in sys.modules if name.startswith("trustflow_")]:
        sys.modules.pop(cached, None)

    monkeypatch.setattr(urllib.request, "urlopen", _forbid_network)
    monkeypatch.setattr(Variable, "get", _forbid_variable_get)

    t0 = time.perf_counter()
    dag_bag = _load_dagbag()
    parse_seconds = time.perf_counter() - t0

    assert dag_bag.import_errors == {}, f"DagBag import errors: {dag_bag.import_errors}"
    assert parse_seconds < 5.0, f"DagBag parse took {parse_seconds:.2f}s (expected < 5.0s)"
    assert EXPECTED_DAG_IDS.issubset(dag_bag.dags.keys())


def test_trustflow_monthly_dag_configuration_tasks_and_asset_outlet() -> None:
    dag_bag = _load_dagbag()
    assert dag_bag.import_errors == {}

    dag = dag_bag.dags["trustflow_monthly"]
    assert set(dag.task_ids) == EXPECTED_MONTHLY_TASKS
    assert dag.catchup is False
    assert dag.max_active_runs == 2
    assert dag.max_active_tasks == 4
    assert dag.default_args["retries"] >= 2

    for task_obj in dag.tasks:
        retries = getattr(task_obj, "retries", None)
        if retries is None and hasattr(task_obj, "partial_kwargs"):
            retries = task_obj.partial_kwargs.get("retries")
        assert retries is not None and int(retries) >= 2, (
            f"Task {task_obj.task_id!r} has retries={retries!r}, expected >= 2."
        )

    dbt_task = dag.get_task("dbt_build")
    outlet_uris = {getattr(outlet, "uri", None) or getattr(outlet, "name", None) for outlet in dbt_task.outlets}
    assert "trustflow://marts/fct_trips" in outlet_uris

    load_task = dag.get_task("load")
    assert {"transform_local", "transform_glue"}.issubset(load_task.upstream_task_ids)
    assert "dbt_build" in load_task.downstream_task_ids
    assert "reconcile_marts" in dbt_task.downstream_task_ids
    assert "publish_run_summary" in dag.get_task("reconcile_marts").downstream_task_ids


def test_reference_and_backfill_dags_structure() -> None:
    dag_bag = _load_dagbag()
    assert dag_bag.import_errors == {}

    ref_dag = dag_bag.dags["trustflow_reference"]
    assert ref_dag.catchup is False
    assert {
        "resolve_target",
        "seed_and_snapshot",
        "prepare_fhv_bases",
        "load_fhv_bases",
        "dbt_build_fhv_bases",
    }.issubset(ref_dag.task_ids)

    backfill_dag = dag_bag.dags["trustflow_backfill_2024"]
    assert backfill_dag.catchup is False
    assert getattr(backfill_dag, "schedule", None) is None
    assert set(backfill_dag.task_ids) == {
        "prepare_backfill",
        "build_trigger_kwargs",
        "trigger_monthly",
        "record_backfill_summary",
    }
