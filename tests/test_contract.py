"""Pure-Python unit tests for the NYC TLC trip data contract (no PySpark)."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pytest

from contract import __main__ as contract_cli
from contract import trip_contract
from contract.__main__ import main
from contract.trip_contract import (
    CANONICAL_COLUMN_NAMES,
    CANONICAL_COLUMNS,
    DEFAULT_DICTIONARY_PATH,
    REPO_ROOT,
    RULE_KINDS,
    RULES,
    SENSITIVITY_LEVELS,
    SERVICES,
    SURROGATE_COLUMNS,
    TRIP_KEY_COLUMNS,
    columns_for,
    mappings_for,
    render_data_dictionary,
    rule_ids,
    rules_for,
)


def test_contract_module_does_not_import_pyspark() -> None:
    for module in (trip_contract, contract_cli):
        source = Path(module.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        imported_roots: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported_roots.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported_roots.add(node.module.split(".")[0])
        assert "pyspark" not in imported_roots


def test_rule_ids_are_unique_and_ordered() -> None:
    ids = rule_ids()
    assert len(ids) == len(RULES)
    assert len(ids) == len(set(ids))

    for service in SERVICES:
        svc_rules = rules_for(service)
        svc_ids = rule_ids(service)
        assert svc_ids == tuple(r.rule_id for r in svc_rules)
        assert len(svc_ids) == len(set(svc_ids))
        indices = [ids.index(rid) for rid in svc_ids]
        assert indices == sorted(indices)


def test_every_rule_references_canonical_columns_and_valid_kind() -> None:
    canonical_set = set(CANONICAL_COLUMN_NAMES)
    for rule in RULES:
        assert rule.kind in RULE_KINDS
        assert len(rule.columns) >= 1
        assert rule.column in canonical_set
        for col_name in rule.columns:
            assert col_name in canonical_set
        assert set(rule.services).issubset(set(SERVICES))


def test_canonical_and_source_columns_have_valid_sensitivity_labels() -> None:
    assert len(CANONICAL_COLUMNS) == 12
    for col in CANONICAL_COLUMNS:
        assert col.sensitivity in SENSITIVITY_LEVELS
        assert col.description

    for col in SURROGATE_COLUMNS:
        assert col.sensitivity in SENSITIVITY_LEVELS

    assert set(TRIP_KEY_COLUMNS).issubset(set(CANONICAL_COLUMN_NAMES))

    assert len(columns_for("yellow")) == 19
    assert len(columns_for("fhvhv")) == 24
    fhvhv_by_name = {c.name: c for c in columns_for("fhvhv")}
    assert fhvhv_by_name["driver_pay"].sensitivity == "confidential"

    for service in SERVICES:
        source_names = {c.name for c in columns_for(service)}
        for src in columns_for(service):
            assert src.sensitivity in SENSITIVITY_LEVELS
        mappings = mappings_for(service)
        assert tuple(m.canonical for m in mappings) == CANONICAL_COLUMN_NAMES
        for mapping in mappings:
            assert set(mapping.source_columns).issubset(source_names)

    with pytest.raises(ValueError):
        columns_for("green")
    with pytest.raises(ValueError):
        rules_for("green")


def test_render_data_dictionary_is_deterministic() -> None:
    rendered_a = render_data_dictionary()
    rendered_b = render_data_dictionary()
    assert rendered_a == rendered_b
    assert rendered_a.endswith("\n")
    assert "`trip_key`" in rendered_a
    for col_name in CANONICAL_COLUMN_NAMES:
        assert f"`{col_name}`" in rendered_a
    for rid in rule_ids():
        assert f"`{rid}`" in rendered_a


def test_cli_check_passes_on_committed_file_and_fails_on_modified_copy(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert DEFAULT_DICTIONARY_PATH.is_file(), (
        f"Expected generated dictionary at {DEFAULT_DICTIONARY_PATH}; "
        "run `python -m contract`."
    )
    assert main(["--check", "--output", str(DEFAULT_DICTIONARY_PATH)]) == 0

    proc = subprocess.run(
        [sys.executable, "-m", "contract", "--check"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0
    assert "RuntimeWarning" not in proc.stderr

    copy_path = tmp_path / "DATA_DICTIONARY.md"
    assert main(["--check", "--output", str(copy_path)]) == 1

    assert main(["--output", str(copy_path)]) == 0
    assert main(["--check", "--output", str(copy_path)]) == 0

    copy_path.write_text(
        copy_path.read_text(encoding="utf-8") + "\n<!-- modified -->\n",
        encoding="utf-8",
        newline="\n",
    )
    capsys.readouterr()
    assert main(["--check", "--output", str(copy_path)]) == 1
    captured = capsys.readouterr()
    assert "out of sync" in captured.err
