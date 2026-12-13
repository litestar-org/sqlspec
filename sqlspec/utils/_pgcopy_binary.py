"""Compiled PostgreSQL COPY BINARY row interleaving and binary wire writer.

Provides a MyPyC-ready wire-format writer backed by ``librt.strings.BytesWriter``
with a byte-identical ``bytearray`` fallback when ``librt`` is unavailable.
"""

import json
import struct
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Final, final

from mypy_extensions import mypyc_attr

if TYPE_CHECKING:
    from librt.strings import BytesWriter as _LibrtBytesWriter

try:
    from librt.strings import BytesWriter
except ImportError:
    BytesWriter = None  # type: ignore[assignment,misc]

__all__ = (
    "PG_BINARY_NULL_MARKER",
    "PG_JSONB_VERSION_BYTE",
    "PgCopyBinaryWriter",
    "PgCopyColumn",
    "PgCopyFallbackColumn",
    "PgCopyFixedColumn",
    "PgCopyVarlenColumn",
    "encode_pg_binary_rows",
)

PG_BINARY_NULL_MARKER: Final[bytes] = b"\xff\xff\xff\xff"
PG_JSONB_VERSION_BYTE: Final[int] = 1
_PACK_I16_BE: Final[Callable[[int], bytes]] = struct.Struct(">h").pack
_PACK_I32_BE: Final[Callable[[int], bytes]] = struct.Struct(">i").pack


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PgCopyFixedColumn:
    """Descriptor for a pre-packed fixed-stride PostgreSQL COPY BINARY column."""

    __slots__ = ("data", "null_mask", "stride")

    def __init__(self, data: bytes, stride: int, null_mask: "bytes | None" = None) -> None:
        self.data: Final[bytes] = data
        self.stride: Final[int] = stride
        self.null_mask: Final[bytes | None] = null_mask


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PgCopyVarlenColumn:
    """Descriptor for a variable-length or variable-dimension PostgreSQL COPY BINARY column."""

    __slots__ = ("data", "header_stride", "headers", "is_jsonb", "null_mask", "offsets")

    def __init__(
        self,
        headers: bytes,
        header_stride: int,
        offsets: "list[int]",
        data: bytes,
        *,
        null_mask: "bytes | None" = None,
        is_jsonb: bool = False,
    ) -> None:
        self.headers: Final[bytes] = headers
        self.header_stride: Final[int] = header_stride
        self.offsets: Final[list[int]] = offsets
        self.data: Final[bytes] = data
        self.null_mask: Final[bytes | None] = null_mask
        self.is_jsonb: Final[bool] = is_jsonb


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PgCopyFallbackColumn:
    """Descriptor for a Python-object fallback PostgreSQL COPY BINARY column."""

    __slots__ = ("is_jsonb", "json_encoder", "values")

    def __init__(
        self, values: "list[Any]", *, json_encoder: "Callable[[Any], bytes] | None" = None, is_jsonb: bool = False
    ) -> None:
        self.values: Final[list[Any]] = values
        self.json_encoder: Final[Callable[[Any], bytes]] = (
            json_encoder if json_encoder is not None else _default_json_bytes_encoder
        )
        self.is_jsonb: Final[bool] = is_jsonb


PgCopyColumn = PgCopyFixedColumn | PgCopyVarlenColumn | PgCopyFallbackColumn


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PgCopyBinaryWriter:
    """PostgreSQL COPY BINARY wire-format writer with ``BytesWriter`` and ``bytearray`` backends."""

    __slots__ = ("_buffer", "_writer")

    def __init__(self, *, _use_librt: bool = True) -> None:
        if _use_librt and BytesWriter is not None:
            self._writer: _LibrtBytesWriter | None = BytesWriter()
            self._buffer: bytearray | None = None
        else:
            self._writer = None
            self._buffer = bytearray()

    @property
    def uses_librt(self) -> bool:
        """Return whether this writer writes through ``librt.strings.BytesWriter``."""
        return self._writer is not None

    def write_raw(self, data: "bytes | bytearray | memoryview") -> None:
        """Append pre-encoded wire bytes, converting non-``bytes`` buffers before ``BytesWriter.write``."""
        writer = self._writer
        if writer is not None:
            writer.write(_to_exact_bytes(data))
        elif self._buffer is not None:
            self._buffer.extend(data)

    def append_byte(self, byte_value: int) -> None:
        """Append a single unsigned byte (``0..255``) using ``BytesWriter.append`` or ``bytearray.append``."""
        writer = self._writer
        if writer is not None:
            writer.append(byte_value)
        elif self._buffer is not None:
            self._buffer.append(byte_value)

    def write_row_header(self, num_columns: int) -> None:
        """Write the 2-byte big-endian PostgreSQL COPY BINARY column count header (``>h``)."""
        self.write_raw(_PACK_I16_BE(num_columns))

    def write_null(self) -> None:
        """Write the 4-byte big-endian PostgreSQL COPY BINARY ``NULL`` marker (``-1`` as ``>i``)."""
        self.write_raw(PG_BINARY_NULL_MARKER)

    def write_field(self, payload: "bytes | bytearray | memoryview") -> None:
        """Write a 4-byte big-endian length prefix (``>i``) followed by raw field payload bytes."""
        raw = _to_exact_bytes(payload)
        writer = self._writer
        if writer is not None:
            writer.write(_PACK_I32_BE(len(raw)))
            if raw:
                writer.write(raw)
        elif self._buffer is not None:
            self._buffer.extend(_PACK_I32_BE(len(raw)))
            if raw:
                self._buffer.extend(raw)

    def write_jsonb_field(self, payload: "bytes | bytearray | memoryview") -> None:
        """Write a JSONB field with length prefix (``len + 1`` as ``>i``), version byte ``0x01``, and UTF-8 bytes."""
        raw = _to_exact_bytes(payload)
        writer = self._writer
        if writer is not None:
            writer.write(_PACK_I32_BE(len(raw) + 1))
            writer.append(PG_JSONB_VERSION_BYTE)
            if raw:
                writer.write(raw)
        elif self._buffer is not None:
            self._buffer.extend(_PACK_I32_BE(len(raw) + 1))
            self._buffer.append(PG_JSONB_VERSION_BYTE)
            if raw:
                self._buffer.extend(raw)

    def write_rows(self, num_rows: int, columns: "Sequence[PgCopyColumn]") -> None:
        """Interleave ``num_rows`` rows across ``columns`` into this writer."""
        if num_rows <= 0 or not columns:
            return
        col_list = columns if isinstance(columns, list) else list(columns)
        writer = self._writer
        if writer is not None:
            _write_rows_librt(writer, num_rows, col_list)
        elif self._buffer is not None:
            _write_rows_bytearray(self._buffer, num_rows, col_list)

    def getvalue(self) -> bytes:
        """Return the assembled PostgreSQL COPY BINARY payload bytes."""
        writer = self._writer
        if writer is not None:
            return writer.getvalue()
        if self._buffer is not None:
            return bytes(self._buffer)
        return b""


def encode_pg_binary_rows(num_rows: int, columns: "Sequence[PgCopyColumn]", *, _use_librt: bool = True) -> bytes:
    """Interleave pre-extracted PostgreSQL COPY BINARY column descriptors into row-major wire bytes."""
    if num_rows <= 0 or not columns:
        return b""
    writer = PgCopyBinaryWriter(_use_librt=_use_librt)
    writer.write_rows(num_rows, columns)
    return writer.getvalue()


def _to_exact_bytes(data: "bytes | bytearray | memoryview") -> bytes:
    if isinstance(data, bytes) and type(data) is bytes:
        return data
    return bytes(data)


def _default_json_bytes_encoder(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def _encode_fallback_value(val: Any, json_encoder: "Callable[[Any], bytes]") -> bytes:
    if isinstance(val, bytes) and type(val) is bytes:
        return val
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val)
    if isinstance(val, str):
        return val.encode("utf-8")
    if isinstance(val, (dict, list, tuple)):
        encoded = json_encoder(val)
        return _to_exact_bytes(encoded)
    return str(val).encode("utf-8")


def _write_rows_librt(writer: "_LibrtBytesWriter", num_rows: int, columns: "list[PgCopyColumn]") -> None:
    row_header = _PACK_I16_BE(len(columns))
    null_marker = PG_BINARY_NULL_MARKER
    jsonb_version = PG_JSONB_VERSION_BYTE
    pack_i32 = _PACK_I32_BE
    for row_idx in range(num_rows):
        writer.write(row_header)
        for col in columns:
            if isinstance(col, PgCopyFixedColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    writer.write(null_marker)
                else:
                    stride = col.stride
                    start = row_idx * stride
                    writer.write(col.data[start : start + stride])
            elif isinstance(col, PgCopyVarlenColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    writer.write(null_marker)
                else:
                    header_stride = col.header_stride
                    hdr_start = row_idx * header_stride
                    writer.write(col.headers[hdr_start : hdr_start + header_stride])
                    if col.is_jsonb:
                        writer.append(jsonb_version)
                    start = col.offsets[row_idx]
                    end = col.offsets[row_idx + 1]
                    if end > start:
                        writer.write(col.data[start:end])
            else:
                val = col.values[row_idx]
                if val is None:
                    writer.write(null_marker)
                else:
                    raw = _encode_fallback_value(val, col.json_encoder)
                    if col.is_jsonb:
                        writer.write(pack_i32(len(raw) + 1))
                        writer.append(jsonb_version)
                    else:
                        writer.write(pack_i32(len(raw)))
                    if raw:
                        writer.write(raw)


def _write_rows_bytearray(buffer: bytearray, num_rows: int, columns: "list[PgCopyColumn]") -> None:
    row_header = _PACK_I16_BE(len(columns))
    null_marker = PG_BINARY_NULL_MARKER
    jsonb_version = PG_JSONB_VERSION_BYTE
    pack_i32 = _PACK_I32_BE
    for row_idx in range(num_rows):
        buffer.extend(row_header)
        for col in columns:
            if isinstance(col, PgCopyFixedColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    buffer.extend(null_marker)
                else:
                    stride = col.stride
                    start = row_idx * stride
                    buffer.extend(col.data[start : start + stride])
            elif isinstance(col, PgCopyVarlenColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    buffer.extend(null_marker)
                else:
                    header_stride = col.header_stride
                    hdr_start = row_idx * header_stride
                    buffer.extend(col.headers[hdr_start : hdr_start + header_stride])
                    if col.is_jsonb:
                        buffer.append(jsonb_version)
                    start = col.offsets[row_idx]
                    end = col.offsets[row_idx + 1]
                    if end > start:
                        buffer.extend(col.data[start:end])
            else:
                val = col.values[row_idx]
                if val is None:
                    buffer.extend(null_marker)
                else:
                    raw = _encode_fallback_value(val, col.json_encoder)
                    if col.is_jsonb:
                        buffer.extend(pack_i32(len(raw) + 1))
                        buffer.append(jsonb_version)
                    else:
                        buffer.extend(pack_i32(len(raw)))
                    if raw:
                        buffer.extend(raw)
