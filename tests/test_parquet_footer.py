"""Unit tests for the pure-stdlib Parquet footer and Thrift Compact Protocol reader."""

from __future__ import annotations

import sys
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from contract.trip_contract import SERVICES, columns_for

REPO_ROOT = Path(__file__).resolve().parent.parent
LANDING_CHECK_DIR = REPO_ROOT / "lambda" / "landing_check"
if str(LANDING_CHECK_DIR) not in sys.path:
    sys.path.insert(0, str(LANDING_CHECK_DIR))

import parquet_footer  # noqa: E402


def _arrow_field_and_values(name: str, spark_type: str, num_rows: int) -> tuple[pa.Field, pa.Array]:
    if spark_type == "INT":
        dtype = pa.int32()
        values: list[Any] = [idx + 1 for idx in range(num_rows)]
    elif spark_type == "BIGINT":
        dtype = pa.int64()
        values = [(idx + 1) * 10 for idx in range(num_rows)]
    elif spark_type == "DOUBLE":
        dtype = pa.float64()
        values = [float(idx) + 0.5 for idx in range(num_rows)]
    elif spark_type == "STRING":
        dtype = pa.string()
        values = [f"val_{idx}" for idx in range(num_rows)]
    elif spark_type == "TIMESTAMP":
        dtype = pa.timestamp("us")
        values = [datetime(2024, 1, idx + 1, 12, 30, 0) for idx in range(num_rows)]
    else:
        raise AssertionError(f"Unexpected contract spark_type: {spark_type}")

    return pa.field(name, dtype), pa.array(values, type=dtype)


def _write_contract_parquet(
    path: Path,
    service: str,
    *,
    num_rows: int = 3,
    metadata: dict[str, str] | None = None,
) -> Path:
    fields: list[pa.Field] = []
    arrays: list[pa.Array] = []
    for col in columns_for(service):
        field, arr = _arrow_field_and_values(col.name, col.spark_type, num_rows)
        fields.append(field)
        arrays.append(arr)

    encoded_meta = (
        {k.encode("utf-8"): v.encode("utf-8") for k, v in metadata.items()}
        if metadata is not None
        else None
    )
    schema = pa.schema(fields, metadata=encoded_meta)
    table = pa.Table.from_arrays(arrays, schema=schema)
    pq.write_table(table, path)
    return path


def _local_range_reader(path: Path) -> tuple[int, Callable[[int, int], bytes]]:
    size = path.stat().st_size

    def get_range(start: int, end_inclusive: int) -> bytes:
        assert 0 <= start <= end_inclusive < size
        with path.open("rb") as fh:
            fh.seek(start)
            return fh.read(end_inclusive - start + 1)

    return size, get_range


@pytest.mark.parametrize("service", SERVICES)
def test_parse_contract_schemas_matches_declared_columns_and_types(
    tmp_path: Path,
    service: str,
) -> None:
    parquet_path = _write_contract_parquet(tmp_path / f"{service}.parquet", service, num_rows=3)
    size, get_range = _local_range_reader(parquet_path)

    footer = parquet_footer.read_footer_bytes(get_range, size)
    meta = parquet_footer.parse_file_metadata(footer)

    assert meta["num_rows"] == 3
    assert meta["num_row_groups"] >= 1
    assert isinstance(meta["created_by"], str) and meta["created_by"]

    expected = [(col.name, col.spark_type) for col in columns_for(service)]
    actual = [(col["name"], parquet_footer.to_spark_type(col)) for col in meta["columns"]]
    assert actual == expected


def test_footer_with_key_value_metadata_parses_cleanly(tmp_path: Path) -> None:
    parquet_path = _write_contract_parquet(
        tmp_path / "with_kv_meta.parquet",
        "yellow",
        num_rows=3,
        metadata={"pipeline": "trustflow", "custom_note": "extra-kv-metadata"},
    )
    pq_meta = pq.read_metadata(parquet_path)
    assert pq_meta.metadata is not None
    assert b"pipeline" in pq_meta.metadata

    size, get_range = _local_range_reader(parquet_path)
    footer = parquet_footer.read_footer_bytes(get_range, size)
    parsed = parquet_footer.parse_file_metadata(footer)

    assert parsed["num_rows"] == 3
    assert len(parsed["columns"]) == len(columns_for("yellow"))


def test_nested_group_columns_do_not_leak_children_into_top_level_leaves(tmp_path: Path) -> None:
    table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "nested": pa.array([{"a": 10, "b": "x"}, {"a": 20, "b": "y"}]),
            "flag": pa.array([True, False], type=pa.bool_()),
            "score": pa.array([1.25, 2.5], type=pa.float32()),
        }
    )
    parquet_path = tmp_path / "nested.parquet"
    pq.write_table(table, parquet_path)

    size, get_range = _local_range_reader(parquet_path)
    meta = parquet_footer.parse_file_metadata(parquet_footer.read_footer_bytes(get_range, size))

    mapped = [(col["name"], parquet_footer.to_spark_type(col)) for col in meta["columns"]]
    assert mapped == [("id", "INT"), ("flag", "BOOLEAN"), ("score", "FLOAT")]


def test_bad_magic_and_truncated_files_raise_value_error(tmp_path: Path) -> None:
    valid_path = _write_contract_parquet(tmp_path / "valid.parquet", "yellow", num_rows=3)
    raw = bytearray(valid_path.read_bytes())
    raw[-4:] = b"NOPE"

    bad_magic_path = tmp_path / "bad_magic.parquet"
    bad_magic_path.write_bytes(bytes(raw))
    size, get_range = _local_range_reader(bad_magic_path)

    with pytest.raises(ValueError, match="magic"):
        parquet_footer.read_footer_bytes(get_range, size)

    tiny_path = tmp_path / "tiny.parquet"
    tiny_path.write_bytes(b"PAR1")
    tiny_size, tiny_get_range = _local_range_reader(tiny_path)
    with pytest.raises(ValueError, match="too small"):
        parquet_footer.read_footer_bytes(tiny_get_range, tiny_size)
