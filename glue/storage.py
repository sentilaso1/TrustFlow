"""Minimal storage protocol and local/S3 backends for TrustFlow Glue ETL jobs."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol, runtime_checkable


def _normalize_rel_path(rel_path: str) -> str:
    """Normalise a lake-relative POSIX path and reject empty or parent-traversal segments."""
    raw = rel_path.replace("\\", "/").strip()
    parts = [part for part in raw.split("/") if part and part != "."]
    if not parts:
        raise ValueError(f"Relative lake path must not be empty: {rel_path!r}")
    if ".." in parts:
        raise ValueError(f"Relative lake path must not contain '..': {rel_path!r}")
    return "/".join(parts)


@runtime_checkable
class Storage(Protocol):
    """Storage abstraction over a local lake directory or an S3 data-lake bucket."""

    def read_text(self, rel_path: str) -> str | None:
        """Read UTF-8 text from *rel_path*, returning None if missing."""
        ...

    def write_text(self, rel_path: str, text: str) -> None:
        """Write UTF-8 *text* to *rel_path*, creating or overwriting it."""
        ...

    def uri(self, rel_path: str) -> str:
        """Return the URI or absolute path used by Spark to read or write *rel_path*."""
        ...


class LocalStorage:
    """Filesystem-backed lake storage rooted at a local directory."""

    def __init__(self, root: str | Path) -> None:
        if not str(root).strip():
            raise ValueError("LocalStorage root path must not be empty.")
        self.root: Path = Path(root).resolve()

    def _resolve(self, rel_path: str) -> Path:
        norm = _normalize_rel_path(rel_path)
        return self.root.joinpath(*norm.split("/"))

    def read_text(self, rel_path: str) -> str | None:
        target = self._resolve(rel_path)
        try:
            return target.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None

    def write_text(self, rel_path: str, text: str) -> None:
        target = self._resolve(rel_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8", newline="\n")

    def uri(self, rel_path: str) -> str:
        return str(self._resolve(rel_path))


class S3Storage:
    """S3-backed lake storage with lazy boto3 client creation."""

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
        key = _normalize_rel_path(rel_path)
        client = self._client()
        try:
            resp = client.get_object(Bucket=self.bucket, Key=key)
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
        key = _normalize_rel_path(rel_path)
        content_type = "application/json" if key.endswith(".json") else "text/plain; charset=utf-8"
        self._client().put_object(
            Bucket=self.bucket,
            Key=key,
            Body=text.encode("utf-8"),
            ContentType=content_type,
        )

    def uri(self, rel_path: str) -> str:
        key = _normalize_rel_path(rel_path)
        return f"s3://{self.bucket}/{key}"
