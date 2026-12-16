"""Lake-relative path builders and lightweight text storage backends without PySpark imports."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

DEFAULT_LOCAL_LAKE_ROOT = Path("/opt/trustflow/lake")
DEFAULT_CONTAINER_REPO_ROOT = Path("/opt/trustflow")
FHV_BASES_REL_PATH = "reference/fhv_base_monthly/fhv_base_monthly.csv"


def resolve_repo_root() -> Path:
    """Locate the repository root across local checkouts and container mounts."""
    env_root = os.environ.get("TRUSTFLOW_REPO_ROOT", "").strip()
    if env_root:
        return Path(env_root).resolve()

    candidate = Path(__file__).resolve().parents[2]
    if (candidate / "dbt" / "dbt_project.yml").is_file():
        return candidate
    if (DEFAULT_CONTAINER_REPO_ROOT / "dbt" / "dbt_project.yml").is_file():
        return DEFAULT_CONTAINER_REPO_ROOT
    return candidate


def dbt_project_dir() -> Path:
    """Return the dbt project directory inside the repository."""
    return resolve_repo_root() / "dbt"


def normalize_rel_path(rel_path: str) -> str:
    """Normalise a lake-relative POSIX path and reject empty or parent-traversal segments."""
    raw = rel_path.replace("\\", "/").strip()
    parts = [part for part in raw.split("/") if part and part != "."]
    if not parts:
        raise ValueError(f"Relative lake path must not be empty: {rel_path!r}")
    if ".." in parts:
        raise ValueError(f"Relative lake path must not contain '..': {rel_path!r}")
    return "/".join(parts)


def landing_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative landing Parquet path for (service, year, month)."""
    return (
        f"landing/service={service}/year={int(year):04d}/month={int(month):02d}/"
        f"{service}_tripdata_{int(year):04d}-{int(month):02d}.parquet"
    )


def manifest_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative landing manifest JSON path for (service, year, month)."""
    return f"manifests/service={service}/year={int(year):04d}/month={int(month):02d}/manifest.json"


def curated_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative curated directory for (service, year, month)."""
    return f"curated/service={service}/year={int(year):04d}/month={int(month):02d}"


def quarantine_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative quarantine directory for (service, year, month)."""
    return f"quarantine/service={service}/year={int(year):04d}/month={int(month):02d}"


def quality_rel_path(service: str, year: int, month: int) -> str:
    """Return the lake-relative DQ report JSON path for (service, year, month)."""
    return f"quality/service={service}/year={int(year):04d}/month={int(month):02d}/dq_report.json"


def monthly_run_summary_rel_path(year: int, month: int) -> str:
    """Return the lake-relative monthly run summary path under runs/."""
    y = int(year)
    m = int(month)
    if not (1 <= m <= 12):
        raise ValueError(f"Invalid month {month!r}; expected integer in 1..12.")
    return f"runs/year={y:04d}/month={m:02d}/run_summary.json"


def backfill_summary_rel_path(ts_slug: str) -> str:
    """Return the lake-relative backfill summary path under runs/."""
    cleaned = str(ts_slug).strip()
    if not cleaned or "/" in cleaned or "\\" in cleaned or ".." in cleaned:
        raise ValueError(f"Invalid backfill timestamp slug: {ts_slug!r}")
    return f"runs/backfill_{cleaned}.json"


@runtime_checkable
class TextStore(Protocol):
    """Minimal UTF-8 text store over a local lake directory or S3 bucket."""

    def read_text(self, rel_path: str) -> str | None:
        """Read UTF-8 text at *rel_path*, returning None when missing."""
        ...

    def write_text(self, rel_path: str, text: str) -> None:
        """Write UTF-8 *text* to *rel_path*, creating parent directories as needed."""
        ...


class LocalTextStore:
    """Filesystem-backed lake text store rooted at a local directory."""

    def __init__(self, root: str | Path) -> None:
        if not str(root).strip():
            raise ValueError("LocalTextStore root path must not be empty.")
        self.root: Path = Path(root).resolve()

    def resolve(self, rel_path: str) -> Path:
        norm = normalize_rel_path(rel_path)
        return self.root.joinpath(*norm.split("/"))

    def read_text(self, rel_path: str) -> str | None:
        target = self.resolve(rel_path)
        try:
            return target.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None

    def write_text(self, rel_path: str, text: str) -> None:
        target = self.resolve(rel_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8", newline="\n")


class S3TextStore:
    """S3-backed lake text store with lazy boto3 client creation."""

    def __init__(self, bucket: str, s3_client: Any = None) -> None:
        cleaned = bucket.strip() if isinstance(bucket, str) else ""
        if not cleaned or "/" in cleaned:
            raise ValueError(f"Invalid S3 bucket name: {bucket!r}")
        self.bucket: str = cleaned
        self._s3_client: Any = s3_client

    def _client(self) -> Any:
        if self._s3_client is None:
            import boto3

            self._s3_client = boto3.client("s3")
        return self._s3_client

    def read_text(self, rel_path: str) -> str | None:
        key = normalize_rel_path(rel_path)
        try:
            resp = self._client().get_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            response = getattr(exc, "response", None)
            if isinstance(response, dict):
                code = str(response.get("Error", {}).get("Code", ""))
                http_status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                if code in {"404", "NoSuchKey", "NotFound"} or http_status == 404:
                    return None
            raise

        body = resp["Body"]
        try:
            raw: bytes = body.read()
        finally:
            close = getattr(body, "close", None)
            if callable(close):
                close()
        return raw.decode("utf-8")

    def write_text(self, rel_path: str, text: str) -> None:
        key = normalize_rel_path(rel_path)
        content_type = "application/json" if key.endswith(".json") else "text/plain; charset=utf-8"
        self._client().put_object(
            Bucket=self.bucket,
            Key=key,
            Body=text.encode("utf-8"),
            ContentType=content_type,
        )
