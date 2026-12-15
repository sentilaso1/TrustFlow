"""Build deterministic AWS Glue deployment artifacts under dist/glue/."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import zipfile
from collections.abc import Sequence
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT_DIR = REPO_ROOT / "dist" / "glue"
FIXED_ZIP_TIMESTAMP = (2024, 1, 1, 0, 0, 0)
EXCLUDED_GLUE_FILES = frozenset({"glue_entry.py"})


def _collect_library_sources(repo_root: Path) -> list[tuple[str, Path]]:
    """Collect sorted (arcname, path) pairs for contract/*.py and glue/*.py (excluding glue_entry.py)."""
    entries: list[tuple[str, Path]] = []

    for pkg_name in ("contract", "glue"):
        pkg_dir = repo_root / pkg_name
        if not pkg_dir.is_dir():
            raise FileNotFoundError(f"Expected package directory does not exist: {pkg_dir}")

        for py_file in pkg_dir.rglob("*.py"):
            if "__pycache__" in py_file.parts:
                continue
            if pkg_name == "glue" and py_file.name in EXCLUDED_GLUE_FILES:
                continue
            arcname = py_file.relative_to(repo_root).as_posix()
            entries.append((arcname, py_file))

    entries.sort(key=lambda item: item[0])
    return entries


def build_glue_artifacts(
    out_dir: Path = DEFAULT_OUT_DIR,
    *,
    repo_root: Path = REPO_ROOT,
) -> tuple[Path, Path]:
    """Package trustflow_lib.zip and copy glue_entry.py into *out_dir* deterministically."""
    root = Path(repo_root)
    target_dir = Path(out_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    zip_path = target_dir / "trustflow_lib.zip"
    entry_src = root / "glue" / "glue_entry.py"
    if not entry_src.is_file():
        raise FileNotFoundError(f"Glue entrypoint script not found: {entry_src}")
    entry_dst = target_dir / "glue_entry.py"

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for arcname, src_path in _collect_library_sources(root):
            payload = src_path.read_bytes().replace(b"\r\n", b"\n")
            info = zipfile.ZipInfo(filename=arcname, date_time=FIXED_ZIP_TIMESTAMP)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            info.flag_bits = 0
            zf.writestr(info, payload, compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)

    zip_bytes = buf.getvalue()
    zip_path.write_bytes(zip_bytes)

    entry_bytes = entry_src.read_bytes().replace(b"\r\n", b"\n")
    entry_dst.write_bytes(entry_bytes)
    return zip_path, entry_dst


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python scripts/build_glue_artifacts.py",
        description="Build dist/glue/trustflow_lib.zip and dist/glue/glue_entry.py deterministically.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_OUT_DIR,
        help="Output directory for packaged Glue artifacts (defaults to dist/glue).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building deterministic Glue artifacts."""
    parsed = _parse_args(argv)
    zip_path, entry_dst = build_glue_artifacts(parsed.out_dir)
    summary = {
        "glue_entry": str(entry_dst),
        "glue_entry_sha256": hashlib.sha256(entry_dst.read_bytes()).hexdigest(),
        "lib_zip": str(zip_path),
        "lib_zip_sha256": hashlib.sha256(zip_path.read_bytes()).hexdigest(),
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
