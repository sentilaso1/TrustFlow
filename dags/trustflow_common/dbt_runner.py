"""Subprocess helper that runs dbt in its isolated venv, streams output, and fails on non-zero exit."""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path

from .paths import dbt_project_dir, resolve_repo_root

DEFAULT_DBT_VENV_BIN = Path("/home/airflow/dbt-venv/bin/dbt")
DEFAULT_DBT_TARGET_PATH = "/tmp/trustflow-dbt-target"
DEFAULT_DBT_LOG_PATH = "/tmp/trustflow-dbt-logs"
_TAIL_LINES_ON_FAILURE = 30

logger = logging.getLogger(__name__)


class DbtCommandError(RuntimeError):
    """Raised when a dbt CLI invocation exits with a non-zero return code."""


def resolve_dbt_executable() -> str:
    """Locate the dbt CLI binary, preferring DBT_BIN and /home/airflow/dbt-venv/bin/dbt."""
    env_bin = os.environ.get("DBT_BIN", "").strip()
    if env_bin:
        return env_bin

    if DEFAULT_DBT_VENV_BIN.is_file():
        return str(DEFAULT_DBT_VENV_BIN)

    repo_root = resolve_repo_root()
    for rel_candidate in (".venv-dbt/bin/dbt", ".venv-dbt/Scripts/dbt.exe", ".venv-dbt/Scripts/dbt"):
        candidate = repo_root / rel_candidate
        if candidate.is_file():
            return str(candidate)

    found = shutil.which("dbt")
    if found:
        return found

    raise FileNotFoundError(
        "dbt executable not found; set DBT_BIN or install dbt in /home/airflow/dbt-venv."
    )


def run_dbt(
    subcommand_args: Sequence[str],
    *,
    target: str,
    project_dir: str | Path | None = None,
    profiles_dir: str | Path | None = None,
    dbt_bin: str | None = None,
    extra_env: Mapping[str, str] | None = None,
    log: logging.Logger | None = None,
) -> list[str]:
    """Run a dbt command, streaming combined stdout/stderr to logs and raising on non-zero exit."""
    if not subcommand_args:
        raise ValueError("subcommand_args must contain at least the dbt subcommand (e.g. ['build']).")
    cleaned_target = str(target).strip()
    if not cleaned_target:
        raise ValueError("dbt target must not be empty.")

    executable = dbt_bin.strip() if dbt_bin and dbt_bin.strip() else resolve_dbt_executable()
    proj_path = Path(project_dir).resolve() if project_dir is not None else dbt_project_dir()
    prof_path = Path(profiles_dir).resolve() if profiles_dir is not None else proj_path
    target_path = os.environ.get("DBT_TARGET_PATH", DEFAULT_DBT_TARGET_PATH).strip() or DEFAULT_DBT_TARGET_PATH
    log_path = os.environ.get("DBT_LOG_PATH", DEFAULT_DBT_LOG_PATH).strip() or DEFAULT_DBT_LOG_PATH

    cmd: list[str] = [
        executable,
        *(str(arg) for arg in subcommand_args),
        "--target",
        cleaned_target,
        "--project-dir",
        str(proj_path),
        "--profiles-dir",
        str(prof_path),
        "--target-path",
        target_path,
        "--log-path",
        log_path,
    ]

    env = os.environ.copy()
    if extra_env:
        env.update({str(k): str(v) for k, v in extra_env.items()})

    active_logger = log if log is not None else logger
    active_logger.info("Executing dbt command: %s", " ".join(cmd))

    lines: list[str] = []
    with subprocess.Popen(
        cmd,
        cwd=str(proj_path),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    ) as proc:
        assert proc.stdout is not None
        for raw_line in proc.stdout:
            stripped = raw_line.rstrip("\r\n")
            lines.append(stripped)
            active_logger.info("[dbt] %s", stripped)
        return_code = proc.wait()

    if return_code != 0:
        tail = "\n".join(lines[-_TAIL_LINES_ON_FAILURE:])
        raise DbtCommandError(
            f"dbt command exited with status {return_code}: {' '.join(cmd)}"
            + (f"\nLast output lines:\n{tail}" if tail else "")
        )

    return lines
