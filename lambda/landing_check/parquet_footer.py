"""Pure-stdlib Parquet footer reader and minimal Thrift Compact Protocol decoder."""

from __future__ import annotations

import struct
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

PARQUET_MAGIC = b"PAR1"
MAX_FOOTER_BYTES = 64 * 1024 * 1024
_MAX_THRIFT_DEPTH = 64

# Thrift Compact Protocol wire type codes.
_CT_STOP = 0x00
_CT_BOOLEAN_TRUE = 0x01
_CT_BOOLEAN_FALSE = 0x02
_CT_BYTE = 0x03
_CT_I16 = 0x04
_CT_I32 = 0x05
_CT_I64 = 0x06
_CT_DOUBLE = 0x07
_CT_BINARY = 0x08
_CT_LIST = 0x09
_CT_SET = 0x0A
_CT_MAP = 0x0B
_CT_STRUCT = 0x0C
_CT_UUID = 0x0D

# Parquet physical Type enum values from parquet.thrift.
_PHYSICAL_TYPES: dict[int, str] = {
    0: "BOOLEAN",
    1: "INT32",
    2: "INT64",
    3: "INT96",
    4: "FLOAT",
    5: "DOUBLE",
    6: "BYTE_ARRAY",
    7: "FIXED_LEN_BYTE_ARRAY",
}

# Legacy ConvertedType values used as fallback when logicalType is absent.
_CONVERTED_TYPES: dict[int, str] = {
    0: "STRING",  # UTF8
    9: "TIMESTAMP",  # TIMESTAMP_MILLIS
    10: "TIMESTAMP",  # TIMESTAMP_MICROS
}

# LogicalType union field IDs in parquet.thrift.
_LOGICAL_STRING_FIELD = 1
_LOGICAL_TIMESTAMP_FIELD = 8


@dataclass(frozen=True)
class _SchemaElement:
    name: str
    physical_type: str | None
    num_children: int | None
    logical: str | None


def read_footer_bytes(get_range: Callable[[int, int], bytes], size: int) -> bytes:
    """Read raw Parquet FileMetaData Thrift bytes using ranged byte reads.

    *get_range(start, end_inclusive)* must return the exact slice for 0-based
    inclusive byte offsets within an object of total *size* bytes.
    """
    if size < 8:
        raise ValueError(f"Object too small to contain a Parquet footer: {size} bytes.")

    tail = get_range(size - 8, size - 1)
    if len(tail) != 8:
        raise ValueError(f"Expected 8 trailing bytes, got {len(tail)}.")

    if tail[4:8] != PARQUET_MAGIC:
        raise ValueError(f"Invalid Parquet trailing magic: {tail[4:8]!r}.")

    (footer_len,) = struct.unpack("<I", tail[0:4])
    if footer_len <= 0 or footer_len > size - 8:
        raise ValueError(f"Invalid Parquet footer length {footer_len} for object size {size}.")
    if footer_len > MAX_FOOTER_BYTES:
        raise ValueError(f"Parquet footer length {footer_len} exceeds safety limit {MAX_FOOTER_BYTES}.")

    footer_start = size - 8 - footer_len
    footer_end = size - 9
    footer = get_range(footer_start, footer_end)
    if len(footer) != footer_len:
        raise ValueError(f"Expected {footer_len} footer bytes, got {len(footer)}.")
    return footer


class _CompactReader:
    """Minimal decoder for Apache Thrift Compact Protocol buffers."""

    def __init__(self, buf: bytes) -> None:
        self._buf = memoryview(buf)
        self._len = len(buf)
        self._pos = 0

    def read_byte(self) -> int:
        if self._pos >= self._len:
            raise ValueError("Unexpected end of Thrift Compact Protocol stream.")
        b = self._buf[self._pos]
        self._pos += 1
        return b

    def advance(self, count: int) -> None:
        if count < 0 or self._pos + count > self._len:
            raise ValueError("Unexpected end of Thrift Compact Protocol stream.")
        self._pos += count

    def read_bytes(self, count: int) -> bytes:
        if count < 0 or self._pos + count > self._len:
            raise ValueError("Unexpected end of Thrift Compact Protocol stream.")
        start = self._pos
        self._pos += count
        return bytes(self._buf[start : self._pos])

    def read_uvarint(self) -> int:
        result = 0
        shift = 0
        while True:
            if shift >= 70:
                raise ValueError("Malformed varint in Thrift Compact Protocol stream.")
            b = self.read_byte()
            result |= (b & 0x7F) << shift
            if (b & 0x80) == 0:
                return result
            shift += 7

    def read_zigzag(self) -> int:
        u = self.read_uvarint()
        return (u >> 1) ^ -(u & 1)

    def read_string(self) -> str:
        length = self.read_uvarint()
        raw = self.read_bytes(length)
        return raw.decode("utf-8", errors="replace")

    def read_field_header(self, last_field_id: int) -> tuple[int, int]:
        """Return (compact_type, field_id), or (_CT_STOP, 0) at end of struct."""
        header = self.read_byte()
        if header == _CT_STOP:
            return _CT_STOP, 0
        compact_type = header & 0x0F
        delta = (header >> 4) & 0x0F
        if delta == 0:
            field_id = self.read_zigzag()
        else:
            field_id = last_field_id + delta
        return compact_type, field_id

    def read_list_header(self) -> tuple[int, int]:
        """Return (elem_compact_type, count) for a list or set."""
        header = self.read_byte()
        elem_type = header & 0x0F
        size = (header >> 4) & 0x0F
        if size == 0x0F:
            size = self.read_uvarint()
        return elem_type, size

    def skip_value(self, compact_type: int, *, in_container: bool = False, depth: int = 0) -> None:
        """Skip an arbitrary Thrift Compact Protocol value."""
        if depth > _MAX_THRIFT_DEPTH:
            raise ValueError("Thrift Compact Protocol nesting exceeds maximum depth.")

        if compact_type in (_CT_BOOLEAN_TRUE, _CT_BOOLEAN_FALSE):
            if in_container:
                self.advance(1)
            return
        if compact_type == _CT_BYTE:
            self.advance(1)
            return
        if compact_type in (_CT_I16, _CT_I32, _CT_I64):
            self.read_uvarint()
            return
        if compact_type == _CT_DOUBLE:
            self.advance(8)
            return
        if compact_type == _CT_BINARY:
            length = self.read_uvarint()
            self.advance(length)
            return
        if compact_type in (_CT_LIST, _CT_SET):
            elem_type, size = self.read_list_header()
            for _ in range(size):
                self.skip_value(elem_type, in_container=True, depth=depth + 1)
            return
        if compact_type == _CT_MAP:
            size = self.read_uvarint()
            if size == 0:
                return
            kv_types = self.read_byte()
            key_type = (kv_types >> 4) & 0x0F
            val_type = kv_types & 0x0F
            for _ in range(size):
                self.skip_value(key_type, in_container=True, depth=depth + 1)
                self.skip_value(val_type, in_container=True, depth=depth + 1)
            return
        if compact_type == _CT_STRUCT:
            last_id = 0
            while True:
                ftype, field_id = self.read_field_header(last_id)
                if ftype == _CT_STOP:
                    return
                last_id = field_id
                self.skip_value(ftype, in_container=False, depth=depth + 1)
        if compact_type == _CT_UUID:
            self.advance(16)
            return
        raise ValueError(f"Unknown Thrift Compact Protocol type code: {compact_type}.")


def _read_logical_type(reader: _CompactReader) -> str | None:
    """Parse Parquet LogicalType union struct, detecting STRING (1) and TIMESTAMP (8)."""
    detected: str | None = None
    last_id = 0
    while True:
        ftype, field_id = reader.read_field_header(last_id)
        if ftype == _CT_STOP:
            return detected
        last_id = field_id
        if field_id == _LOGICAL_STRING_FIELD:
            detected = "STRING"
        elif field_id == _LOGICAL_TIMESTAMP_FIELD:
            detected = "TIMESTAMP"
        reader.skip_value(ftype)


def _read_schema_element(reader: _CompactReader) -> _SchemaElement:
    """Decode one Parquet SchemaElement struct."""
    physical_type: str | None = None
    name: str | None = None
    num_children: int | None = None
    converted_logical: str | None = None
    logical_type: str | None = None
    has_logical_struct = False

    last_id = 0
    while True:
        ftype, field_id = reader.read_field_header(last_id)
        if ftype == _CT_STOP:
            break
        last_id = field_id

        if field_id == 1 and ftype == _CT_I32:
            type_code = reader.read_zigzag()
            if type_code not in _PHYSICAL_TYPES:
                raise ValueError(f"Unknown Parquet physical type enum value: {type_code}.")
            physical_type = _PHYSICAL_TYPES[type_code]
        elif field_id == 4 and ftype == _CT_BINARY:
            name = reader.read_string()
        elif field_id == 5 and ftype == _CT_I32:
            num_children = reader.read_zigzag()
        elif field_id == 6 and ftype == _CT_I32:
            converted_code = reader.read_zigzag()
            converted_logical = _CONVERTED_TYPES.get(converted_code)
        elif field_id == 10 and ftype == _CT_STRUCT:
            has_logical_struct = True
            logical_type = _read_logical_type(reader)
        else:
            reader.skip_value(ftype)

    if name is None:
        raise ValueError("Parquet SchemaElement is missing required field 'name'.")

    logical = logical_type if has_logical_struct else converted_logical
    return _SchemaElement(
        name=name,
        physical_type=physical_type,
        num_children=num_children,
        logical=logical,
    )


def _extract_top_level_leaf_columns(elements: list[_SchemaElement]) -> list[dict[str, Any]]:
    """Extract top-level leaf columns from the flattened depth-first Parquet schema list."""
    if not elements:
        return []

    root = elements[0]
    columns: list[dict[str, Any]] = []

    if root.num_children is None:
        for elem in elements[1:]:
            if elem.physical_type is not None and not elem.num_children:
                columns.append(
                    {
                        "name": elem.name,
                        "physical_type": elem.physical_type,
                        "logical": elem.logical,
                    }
                )
        return columns

    if root.num_children <= 0:
        return []

    remaining_stack: list[int] = [root.num_children]
    for elem in elements[1:]:
        if not remaining_stack:
            break
        depth = len(remaining_stack)
        remaining_stack[-1] -= 1

        is_group = elem.num_children is not None and elem.num_children > 0
        if depth == 1 and not is_group and elem.physical_type is not None:
            columns.append(
                {
                    "name": elem.name,
                    "physical_type": elem.physical_type,
                    "logical": elem.logical,
                }
            )

        if is_group and elem.num_children is not None:
            remaining_stack.append(elem.num_children)

        while remaining_stack and remaining_stack[-1] <= 0:
            remaining_stack.pop()

    return columns


def parse_file_metadata(footer: bytes) -> dict[str, Any]:
    """Decode Parquet FileMetaData Thrift bytes into row counts and top-level leaf columns."""
    reader = _CompactReader(footer)
    version: int | None = None
    schema_elements: list[_SchemaElement] = []
    num_rows: int | None = None
    num_row_groups = 0
    created_by: str | None = None

    last_id = 0
    while True:
        ftype, field_id = reader.read_field_header(last_id)
        if ftype == _CT_STOP:
            break
        last_id = field_id

        if field_id == 1 and ftype == _CT_I32:
            version = reader.read_zigzag()
        elif field_id == 2 and ftype == _CT_LIST:
            elem_type, count = reader.read_list_header()
            if count > 0 and elem_type != _CT_STRUCT:
                raise ValueError(f"Expected STRUCT elements in Parquet schema list, got {elem_type}.")
            schema_elements = [_read_schema_element(reader) for _ in range(count)]
        elif field_id == 3 and ftype == _CT_I64:
            num_rows = reader.read_zigzag()
        elif field_id == 4 and ftype == _CT_LIST:
            elem_type, num_row_groups = reader.read_list_header()
            for _ in range(num_row_groups):
                reader.skip_value(elem_type, in_container=True)
        elif field_id == 6 and ftype == _CT_BINARY:
            created_by = reader.read_string()
        else:
            reader.skip_value(ftype)

    if version is None or num_rows is None or not schema_elements:
        raise ValueError("Incomplete Parquet FileMetaData in footer.")

    return {
        "num_rows": num_rows,
        "num_row_groups": num_row_groups,
        "created_by": created_by,
        "columns": _extract_top_level_leaf_columns(schema_elements),
    }


def to_spark_type(col: Mapping[str, Any]) -> str:
    """Map a parsed Parquet column dict to its contract Spark SQL type."""
    physical = col["physical_type"]
    logical = col.get("logical")

    if physical == "INT32":
        return "INT"
    if physical == "INT64":
        if logical == "TIMESTAMP":
            return "TIMESTAMP"
        return "BIGINT"
    if physical == "DOUBLE":
        return "DOUBLE"
    if physical == "FLOAT":
        return "FLOAT"
    if physical == "BYTE_ARRAY":
        return "STRING"
    if physical == "BOOLEAN":
        return "BOOLEAN"
    if physical == "INT96":
        return "TIMESTAMP"
    if physical == "FIXED_LEN_BYTE_ARRAY":
        return "BINARY"
    raise ValueError(f"Unsupported Parquet physical type: {physical!r}.")
