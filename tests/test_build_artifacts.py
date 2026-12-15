"""Unit tests for deterministic Glue library and entrypoint artifact packaging."""

from __future__ import annotations

import zipfile
from pathlib import Path

from scripts.build_glue_artifacts import build_glue_artifacts


def test_build_glue_artifacts_contents_and_entry_exclusion(tmp_path: Path) -> None:
    out_dir = tmp_path / "dist" / "glue"
    zip_path, entry_path = build_glue_artifacts(out_dir)

    assert zip_path == out_dir / "trustflow_lib.zip"
    assert entry_path == out_dir / "glue_entry.py"
    assert zip_path.is_file()
    assert entry_path.is_file()
    assert "getResolvedOptions" in entry_path.read_text(encoding="utf-8")

    with zipfile.ZipFile(zip_path, mode="r") as zf:
        names = zf.namelist()

    assert "contract/trip_contract.py" in names
    assert "contract/__init__.py" in names
    assert "glue/job.py" in names
    assert "glue/storage.py" in names
    assert "glue/transform.py" in names
    assert "glue/__init__.py" in names

    assert "glue_entry.py" not in names
    assert "glue/glue_entry.py" not in names
    assert all("glue_entry.py" not in name for name in names)
    assert all("__pycache__" not in name and not name.endswith(".pyc") for name in names)
    assert names == sorted(names)


def test_build_glue_artifacts_yields_identical_bytes_across_runs(tmp_path: Path) -> None:
    zip_1, entry_1 = build_glue_artifacts(tmp_path / "run_1")
    zip_2, entry_2 = build_glue_artifacts(tmp_path / "run_2")

    assert zip_1.read_bytes() == zip_2.read_bytes()
    assert entry_1.read_bytes() == entry_2.read_bytes()
