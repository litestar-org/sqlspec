"""Compiled row-major binary wire framing and column interleaving writer.

Provides a MyPyC-ready wire-format writer backed by ``librt.strings.BytesWriter``
with a byte-identical ``bytearray`` fallback when ``librt`` is unavailable.
"""

import struct
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Final, final

from mypy_extensions import i16, i32, mypyc_attr

from sqlspec.utils.serializers import _json as _serializers_json

if TYPE_CHECKING:
    from librt.strings import BytesWriter as _LibrtBytesWriter

try:
    from librt.strings import BytesWriter, write_i16_be, write_i32_be
except ImportError:
    BytesWriter = None  # type: ignore[assignment,misc]
    write_i16_be = None  # type: ignore[assignment]
    write_i32_be = None  # type: ignore[assignment]

__all__ = (
    "BINARY_NULL_MARKER",
    "BinaryRowWriter",
    "FallbackWireColumn",
    "FixedWireColumn",
    "VarlenWireColumn",
    "WireColumn",
    "encode_binary_rows",
)

BINARY_NULL_MARKER: Final[bytes] = b"\xff\xff\xff\xff"
_I16_MIN: Final[int] = -32768
_I16_MAX: Final[int] = 32767
_I32_MAX: Final[int] = 2_147_483_647
_BYTE_MAX: Final[int] = 255
_PACK_I16_BE: Final[Callable[[int], bytes]] = struct.Struct(">h").pack
_PACK_I32_BE: Final[Callable[[int], bytes]] = struct.Struct(">i").pack


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class FixedWireColumn:
    """Descriptor for a pre-packed fixed-stride binary wire column."""

    __slots__ = ("data", "null_mask", "stride")

    def __init__(self, data: bytes, stride: int, null_mask: "bytes | None" = None) -> None:
        self.data: Final[bytes] = data
        self.stride: Final[int] = stride
        self.null_mask: Final[bytes | None] = null_mask


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class VarlenWireColumn:
    """Descriptor for a variable-length or variable-dimension binary wire column."""

    __slots__ = ("data", "header_stride", "headers", "null_mask", "offsets", "prefix_byte")

    def __init__(
        self,
        headers: bytes,
        header_stride: int,
        offsets: "list[int]",
        data: bytes,
        *,
        null_mask: "bytes | None" = None,
        prefix_byte: int = -1,
    ) -> None:
        _validate_prefix_byte(prefix_byte)
        self.headers: Final[bytes] = headers
        self.header_stride: Final[int] = header_stride
        self.offsets: Final[list[int]] = offsets
        self.data: Final[bytes] = data
        self.null_mask: Final[bytes | None] = null_mask
        self.prefix_byte: Final[int] = prefix_byte


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class FallbackWireColumn:
    """Descriptor for a Python-object fallback binary wire column."""

    __slots__ = ("json_encoder", "prefix_byte", "values")

    def __init__(
        self, values: "list[Any]", *, json_encoder: "Callable[[Any], bytes] | None" = None, prefix_byte: int = -1
    ) -> None:
        _validate_prefix_byte(prefix_byte)
        self.values: Final[list[Any]] = values
        self.json_encoder: Final[Callable[[Any], bytes]] = (
            json_encoder if json_encoder is not None else _default_json_bytes_encoder
        )
        self.prefix_byte: Final[int] = prefix_byte


WireColumn = FixedWireColumn | VarlenWireColumn | FallbackWireColumn


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class BinaryRowWriter:
    """Big-endian binary row-frame writer with ``BytesWriter`` and ``bytearray`` backends."""

    __slots__ = ("_buffer", "_writer")

    def __init__(self, *, _use_librt: bool = True) -> None:
        if _use_librt and BytesWriter is not None and write_i16_be is not None and write_i32_be is not None:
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
        """Append pre-encoded wire bytes, copying only ``memoryview`` or buffer subclasses."""
        writer = self._writer
        if writer is not None:
            writer.write(_to_librt_buffer(data))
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
        """Write the 2-byte big-endian column count header (``>h``)."""
        if not _I16_MIN <= num_columns <= _I16_MAX:
            msg = f"Column count out of range for signed 16-bit header: {num_columns}"
            raise ValueError(msg)
        writer = self._writer
        if writer is not None:
            if write_i16_be is None:
                msg = "librt.strings.write_i16_be is unavailable"
                raise RuntimeError(msg)
            write_i16_be(writer, i16(num_columns))
        elif self._buffer is not None:
            self._buffer.extend(_PACK_I16_BE(num_columns))

    def write_null(self) -> None:
        """Write the 4-byte big-endian ``NULL`` marker (``-1`` as ``>i``)."""
        writer = self._writer
        if writer is not None:
            if write_i32_be is None:
                msg = "librt.strings.write_i32_be is unavailable"
                raise RuntimeError(msg)
            write_i32_be(writer, i32(-1))
        elif self._buffer is not None:
            self._buffer.extend(BINARY_NULL_MARKER)

    def write_field(self, payload: "bytes | bytearray | memoryview") -> None:
        """Write a 4-byte big-endian length prefix (``>i``) followed by raw field payload bytes."""
        self.write_prefixed_field(payload, -1)

    def write_prefixed_field(self, payload: "bytes | bytearray | memoryview", prefix_byte: int = -1) -> None:
        """Write a length-prefixed field with an optional leading single-byte format tag."""
        _validate_prefix_byte(prefix_byte)
        has_prefix = prefix_byte >= 0
        raw_len = len(payload) + (1 if has_prefix else 0)
        _validate_i32_length(raw_len)
        writer = self._writer
        if writer is not None:
            if write_i32_be is None:
                msg = "librt.strings.write_i32_be is unavailable"
                raise RuntimeError(msg)
            raw = _to_librt_buffer(payload)
            write_i32_be(writer, i32(raw_len))
            if has_prefix:
                writer.append(prefix_byte)
            if raw:
                writer.write(raw)
        elif self._buffer is not None:
            self._buffer.extend(_PACK_I32_BE(raw_len))
            if has_prefix:
                self._buffer.append(prefix_byte)
            if payload:
                self._buffer.extend(payload)

    def write_rows(self, num_rows: int, columns: "Sequence[WireColumn]") -> None:
        """Interleave ``num_rows`` rows across ``columns`` into this writer."""
        if num_rows <= 0 or not columns:
            return
        col_list = columns if isinstance(columns, list) else list(columns)
        col_count = len(col_list)
        if not _I16_MIN <= col_count <= _I16_MAX:
            msg = f"Column count out of range for signed 16-bit header: {col_count}"
            raise ValueError(msg)
        writer = self._writer
        if writer is not None:
            _write_rows_librt(writer, num_rows, col_list)
        elif self._buffer is not None:
            _write_rows_bytearray(self._buffer, num_rows, col_list)

    def getvalue(self) -> bytes:
        """Return the assembled binary wire payload bytes."""
        writer = self._writer
        if writer is not None:
            return writer.getvalue()
        if self._buffer is not None:
            return bytes(self._buffer)
        return b""


def encode_binary_rows(num_rows: int, columns: "Sequence[WireColumn]", *, _use_librt: bool = True) -> bytes:
    """Interleave pre-extracted wire column descriptors into row-major big-endian bytes."""
    if num_rows <= 0 or not columns:
        return b""
    writer = BinaryRowWriter(_use_librt=_use_librt)
    writer.write_rows(num_rows, columns)
    return writer.getvalue()


def _validate_prefix_byte(prefix_byte: int) -> None:
    if prefix_byte != -1 and not 0 <= prefix_byte <= _BYTE_MAX:
        msg = f"prefix_byte must be -1 or in range 0..{_BYTE_MAX}: {prefix_byte}"
        raise ValueError(msg)


def _validate_i32_length(length: int) -> None:
    if not 0 <= length <= _I32_MAX:
        msg = f"Field length out of range for signed 32-bit header: {length}"
        raise ValueError(msg)


def _to_librt_buffer(data: "bytes | bytearray | memoryview") -> "bytes | bytearray":
    exact_type = type(data)
    if exact_type is bytes or exact_type is bytearray:
        return data  # type: ignore[return-value]
    return bytes(data)


def _default_json_bytes_encoder(value: Any) -> bytes:
    encoded: Any = _serializers_json.to_json(value, as_bytes=True)
    return encoded if type(encoded) is bytes else bytes(encoded)


def _encode_fallback_value(val: Any, json_encoder: "Callable[[Any], bytes]") -> bytes:
    if type(val) is bytes:
        return val
    if isinstance(val, (bytes, bytearray, memoryview)):
        return bytes(val)
    if isinstance(val, str):
        return val.encode("utf-8")
    if isinstance(val, (dict, list, tuple)):
        encoded = json_encoder(val)
        return encoded if type(encoded) is bytes else bytes(encoded)
    return str(val).encode("utf-8")


def _write_rows_librt(writer: "_LibrtBytesWriter", num_rows: int, columns: "list[WireColumn]") -> None:
    if write_i16_be is None or write_i32_be is None:
        msg = "librt.strings integer writers are unavailable"
        raise RuntimeError(msg)
    col_count = i16(len(columns))
    for row_idx in range(num_rows):
        write_i16_be(writer, col_count)
        for col in columns:
            if isinstance(col, FixedWireColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    write_i32_be(writer, i32(-1))
                else:
                    stride = col.stride
                    start = row_idx * stride
                    writer.write(col.data[start : start + stride])
            elif isinstance(col, VarlenWireColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    write_i32_be(writer, i32(-1))
                else:
                    header_stride = col.header_stride
                    hdr_start = row_idx * header_stride
                    writer.write(col.headers[hdr_start : hdr_start + header_stride])
                    if col.prefix_byte >= 0:
                        writer.append(col.prefix_byte)
                    start = col.offsets[row_idx]
                    end = col.offsets[row_idx + 1]
                    if end > start:
                        writer.write(col.data[start:end])
            else:
                val = col.values[row_idx]
                if val is None:
                    write_i32_be(writer, i32(-1))
                else:
                    raw = _encode_fallback_value(val, col.json_encoder)
                    has_prefix = col.prefix_byte >= 0
                    field_len = len(raw) + (1 if has_prefix else 0)
                    _validate_i32_length(field_len)
                    write_i32_be(writer, i32(field_len))
                    if has_prefix:
                        writer.append(col.prefix_byte)
                    if raw:
                        writer.write(raw)


def _write_rows_bytearray(buffer: bytearray, num_rows: int, columns: "list[WireColumn]") -> None:
    row_header = _PACK_I16_BE(len(columns))
    for row_idx in range(num_rows):
        buffer.extend(row_header)
        for col in columns:
            if isinstance(col, FixedWireColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    buffer.extend(BINARY_NULL_MARKER)
                else:
                    stride = col.stride
                    start = row_idx * stride
                    buffer.extend(col.data[start : start + stride])
            elif isinstance(col, VarlenWireColumn):
                null_mask = col.null_mask
                if null_mask is not None and null_mask[row_idx]:
                    buffer.extend(BINARY_NULL_MARKER)
                else:
                    header_stride = col.header_stride
                    hdr_start = row_idx * header_stride
                    buffer.extend(col.headers[hdr_start : hdr_start + header_stride])
                    if col.prefix_byte >= 0:
                        buffer.append(col.prefix_byte)
                    start = col.offsets[row_idx]
                    end = col.offsets[row_idx + 1]
                    if end > start:
                        buffer.extend(col.data[start:end])
            else:
                val = col.values[row_idx]
                if val is None:
                    buffer.extend(BINARY_NULL_MARKER)
                else:
                    raw = _encode_fallback_value(val, col.json_encoder)
                    has_prefix = col.prefix_byte >= 0
                    field_len = len(raw) + (1 if has_prefix else 0)
                    _validate_i32_length(field_len)
                    buffer.extend(_PACK_I32_BE(field_len))
                    if has_prefix:
                        buffer.append(col.prefix_byte)
                    if raw:
                        buffer.extend(raw)
