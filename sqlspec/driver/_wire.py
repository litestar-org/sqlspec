"""Compiled row-major binary wire framing and column interleaving writer.

Provides a MyPyC-ready wire-format writer backed by ``librt.strings.BytesWriter``
with a byte-identical ``bytearray`` fallback when ``librt`` is unavailable.
"""

import struct
from collections.abc import Callable, Sequence
from importlib.machinery import EXTENSION_SUFFIXES
from typing import TYPE_CHECKING, Any, Final, NoReturn, cast, final

from mypy_extensions import i16, i32, i64, mypyc_attr

from sqlspec.utils.serializers import _json as _serializers_json

if TYPE_CHECKING:
    from librt.strings import (
        BytesWriter,
        read_i16_le,
        read_i32_le,
        read_i64_le,
        write_i16_be,
        write_i16_le,
        write_i32_be,
        write_i32_le,
        write_i64_le,
    )
    from librt.vecs import vec

try:
    from librt.strings import (
        BytesWriter,
        read_i16_le,
        read_i32_le,
        read_i64_le,
        write_i16_be,
        write_i16_le,
        write_i32_be,
        write_i32_le,
        write_i64_le,
    )

    _HAS_LIBRT_STRINGS = True
except ImportError:
    _HAS_LIBRT_STRINGS = False

try:
    from librt.vecs import vec

    _VEC_I32_TYPE: Any = type(vec[i32]())
    _VEC_I64_TYPE: Any = type(vec[i64]())
    _HAS_LIBRT_VECS = True
except ImportError:
    _VEC_I32_TYPE = None
    _VEC_I64_TYPE = None
    _HAS_LIBRT_VECS = False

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
_EMPTY_BYTES: Final[bytes] = b""
_EMPTY_INT_LIST: Final[list[int]] = []
_EMPTY_ANY_LIST: Final[list[Any]] = []
_I16_MIN: Final[int] = -32768
_I16_MAX: Final[int] = 32767
_I32_MAX: Final[int] = 2_147_483_647
_BYTE_MAX: Final[int] = 255
_LE_COPY_THRESHOLD: Final[i64] = 128
_STRIDE_4: Final[i64] = 4
_STRIDE_5: Final[i64] = 5
_STRIDE_6: Final[i64] = 6
_STRIDE_8: Final[i64] = 8
_STRIDE_12: Final[i64] = 12
_COPY_CHUNK_8: Final[i64] = 8
_COPY_CHUNK_4: Final[i64] = 4
_COPY_CHUNK_2: Final[i64] = 2
_TWO_COLUMNS: Final[int] = 2
_COLWISE_CHUNK_ROWS: Final[int] = 65_536
_PACK_I16_BE: Final[Callable[[int], bytes]] = struct.Struct(">h").pack
_PACK_I32_BE: Final[Callable[[int], bytes]] = struct.Struct(">i").pack
_PACK_I32_U8_BE: Final[Callable[[int, int], bytes]] = struct.Struct(">iB").pack
_USE_NATIVE_WIRE: bool = (__file__ or "").endswith(tuple(EXTENSION_SUFFIXES))

_KIND_FIXED_8: Final[i64] = 1
_KIND_FIXED_8_NULL: Final[i64] = 2
_KIND_FIXED_12: Final[i64] = 3
_KIND_FIXED_12_NULL: Final[i64] = 4
_KIND_FIXED_4: Final[i64] = 5
_KIND_FIXED_5: Final[i64] = 6
_KIND_FIXED_6: Final[i64] = 7
_KIND_FIXED_GEN: Final[i64] = 8
_KIND_VAR_I32_INLINE: Final[i64] = 9
_KIND_VAR_I32_INLINE_FULL: Final[i64] = 10
_KIND_VAR_I64_INLINE: Final[i64] = 11
_KIND_VAR_I64_INLINE_FULL: Final[i64] = 12
_KIND_VAR_LIST_INLINE: Final[i64] = 13
_KIND_VAR_I32_HDR: Final[i64] = 14
_KIND_VAR_I64_HDR: Final[i64] = 15
_KIND_VAR_LIST_HDR: Final[i64] = 16
_KIND_FALLBACK: Final[i64] = 17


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
    """Descriptor for a variable-length or variable-dimension binary wire column.

    Supports width-matched ``librt.vecs.vec[i32]``, ``librt.vecs.vec[i64]``, and
    pure-Python ``list[int]`` offset sequences. Passing an empty ``headers`` buffer
    selects inline 4-byte big-endian length header generation directly from cell
    offsets and optional ``prefix_byte``.
    """

    __slots__ = ("data", "header_stride", "headers", "null_mask", "offsets", "prefix_byte")

    def __init__(
        self,
        headers: bytes,
        header_stride: int,
        offsets: "vec[i32] | vec[i64] | list[int]",
        data: bytes,
        *,
        null_mask: "bytes | None" = None,
        prefix_byte: int = -1,
    ) -> None:
        _validate_prefix_byte(prefix_byte)
        self.headers: Final[bytes] = headers
        self.header_stride: Final[int] = header_stride
        self.offsets: Final[vec[i32] | vec[i64] | list[int]] = offsets
        self.data: Final[bytes] = data
        self.null_mask: Final[bytes | None] = null_mask
        self.prefix_byte: Final[int] = prefix_byte


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class FallbackWireColumn:
    """Descriptor for a Python-object fallback binary wire column."""

    __slots__ = ("json_encoder", "prefix_byte", "values")

    def __init__(
        self,
        values: "list[Any]",
        *,
        json_encoder: "Callable[[Any], bytes | bytearray | memoryview] | None" = None,
        prefix_byte: int = -1,
    ) -> None:
        _validate_prefix_byte(prefix_byte)
        self.values: Final[list[Any]] = values
        self.json_encoder: Final[Callable[[Any], bytes | bytearray | memoryview]] = (
            json_encoder if json_encoder is not None else _default_json_bytes_encoder
        )
        self.prefix_byte: Final[int] = prefix_byte


WireColumn = FixedWireColumn | VarlenWireColumn | FallbackWireColumn


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _LibrtColPlan:
    """Hoisted column descriptor with unboxed native slots for the librt row loop."""

    __slots__ = (
        "data",
        "has_nulls",
        "has_prefix",
        "header_stride",
        "headers",
        "json_encoder",
        "kind",
        "null_mask",
        "offsets_i32",
        "offsets_i64",
        "offsets_list",
        "prefix_byte",
        "stride",
        "values",
    )

    def __init__(
        self,
        kind: i64,
        offsets_i32: "vec[i32]",
        offsets_i64: "vec[i64]",
        *,
        data: bytes = _EMPTY_BYTES,
        headers: bytes = _EMPTY_BYTES,
        null_mask: bytes = _EMPTY_BYTES,
        has_nulls: bool = False,
        stride: i64 = 0,
        header_stride: i64 = 0,
        prefix_byte: i64 = -1,
        offsets_list: "list[int]" = _EMPTY_INT_LIST,
        values: "list[Any]" = _EMPTY_ANY_LIST,
        json_encoder: "Callable[[Any], bytes | bytearray | memoryview] | None" = None,
    ) -> None:
        self.kind: Final[i64] = kind
        self.data: Final[bytes] = data
        self.headers: Final[bytes] = headers
        self.null_mask: Final[bytes] = null_mask
        self.has_nulls: Final[bool] = has_nulls
        self.stride: Final[i64] = stride
        self.header_stride: Final[i64] = header_stride
        self.prefix_byte: Final[i64] = prefix_byte
        self.has_prefix: Final[bool] = prefix_byte >= 0
        self.offsets_i32: Final[vec[i32]] = offsets_i32
        self.offsets_i64: Final[vec[i64]] = offsets_i64
        self.offsets_list: Final[list[int]] = offsets_list
        self.values: Final[list[Any]] = values
        self.json_encoder: Final[Callable[[Any], bytes | bytearray | memoryview]] = (
            json_encoder if json_encoder is not None else _default_json_bytes_encoder
        )


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class BinaryRowWriter:
    """Big-endian binary row-frame writer with ``BytesWriter`` and ``bytearray`` backends."""

    __slots__ = ("_buffer", "_writer")

    def __init__(self, *, _use_librt: bool = True) -> None:
        if _use_librt and _HAS_LIBRT_STRINGS:
            self._writer: BytesWriter | None = BytesWriter()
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
            write_i16_be(writer, i16(num_columns))
        elif self._buffer is not None:
            self._buffer.extend(_PACK_I16_BE(num_columns))

    def write_null(self) -> None:
        """Write the 4-byte big-endian ``NULL`` marker (``-1`` as ``>i``)."""
        writer = self._writer
        if writer is not None:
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
        if raw_len > _I32_MAX:
            _raise_i32_length_error(raw_len)
        writer = self._writer
        if writer is not None:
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
            if _USE_NATIVE_WIRE and _HAS_LIBRT_VECS:
                _write_rows_librt(writer, num_rows, col_list)
            else:
                writer.write(_encode_rows_colwise(num_rows, col_list))
        elif self._buffer is not None:
            self._buffer.extend(_encode_rows_colwise(num_rows, col_list))

    def getvalue(self) -> bytes:
        """Return the assembled binary wire payload bytes."""
        writer = self._writer
        if writer is not None:
            return writer.getvalue()
        if self._buffer is not None:
            return bytes(self._buffer)
        return b""


def encode_binary_rows(num_rows: int, columns: "Sequence[WireColumn]", *, _use_librt: bool = True) -> bytes:
    """Interleave pre-extracted wire column descriptors into row-major big-endian bytes.

    Uses the unboxed ``librt`` row loop only when this module is compiled and
    ``librt`` is available. Interpreted builds and ``_use_librt=False`` use
    column-wise ``bytes`` interleaving to avoid per-cell Python helper calls.
    """
    if num_rows <= 0 or not columns:
        return b""
    if _use_librt and _USE_NATIVE_WIRE and _HAS_LIBRT_STRINGS and _HAS_LIBRT_VECS:
        writer = BinaryRowWriter(_use_librt=True)
        writer.write_rows(num_rows, columns)
        return writer.getvalue()
    col_list = columns if isinstance(columns, list) else list(columns)
    col_count = len(col_list)
    if not _I16_MIN <= col_count <= _I16_MAX:
        msg = f"Column count out of range for signed 16-bit header: {col_count}"
        raise ValueError(msg)
    return _encode_rows_colwise(num_rows, col_list)


def _validate_prefix_byte(prefix_byte: int) -> None:
    if prefix_byte != -1 and not 0 <= prefix_byte <= _BYTE_MAX:
        msg = f"prefix_byte must be -1 or in range 0..{_BYTE_MAX}: {prefix_byte}"
        raise ValueError(msg)


def _raise_i32_length_error(length: int) -> NoReturn:
    msg = f"Field length out of range for signed 32-bit header: {length}"
    raise ValueError(msg)


def _to_librt_buffer(data: "bytes | bytearray | memoryview") -> "bytes | bytearray":
    exact_type = type(data)
    if exact_type is bytes:
        return cast("bytes", data)
    if exact_type is bytearray:
        return cast("bytearray", data)
    return bytes(data)


def _default_json_bytes_encoder(value: Any) -> bytes:
    encoded: Any = _serializers_json.to_json(value, as_bytes=True)
    return encoded if type(encoded) is bytes else bytes(encoded)


def _encode_fallback_value(val: Any, json_encoder: "Callable[[Any], bytes | bytearray | memoryview]") -> bytes:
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


def _copy_bytes_librt(writer: "BytesWriter", data: bytes, start: i64, length: i64) -> None:
    """Copy a raw byte span into ``BytesWriter`` using unboxed LE loads for small payloads.

    Reading and writing in little-endian order preserves the exact in-memory byte
    sequence verbatim (including pre-packed big-endian PostgreSQL wire fields)
    while avoiding per-cell ``PyBytesObject`` slice allocations up to
    ``_LE_COPY_THRESHOLD`` bytes.
    """
    if length == _COPY_CHUNK_8:
        write_i64_le(writer, read_i64_le(data, start))
        return
    if length == _COPY_CHUNK_4:
        write_i32_le(writer, read_i32_le(data, start))
        return
    if length <= 0:
        return
    if length > _LE_COPY_THRESHOLD:
        writer.write(data[start : start + length])
        return
    pos: i64 = start
    end: i64 = start + length
    while pos + _COPY_CHUNK_8 <= end:
        write_i64_le(writer, read_i64_le(data, pos))
        pos += _COPY_CHUNK_8
    if pos + _COPY_CHUNK_4 <= end:
        write_i32_le(writer, read_i32_le(data, pos))
        pos += _COPY_CHUNK_4
    if pos + _COPY_CHUNK_2 <= end:
        write_i16_le(writer, read_i16_le(data, pos))
        pos += _COPY_CHUNK_2
    if pos < end:
        writer.append(data[pos])


def _write_varlen_header_librt(writer: "BytesWriter", headers: bytes, header_stride: i64, row_idx: i64) -> None:
    if header_stride == _STRIDE_4:
        write_i32_le(writer, read_i32_le(headers, row_idx * _STRIDE_4))
        return
    if header_stride == _STRIDE_8:
        write_i64_le(writer, read_i64_le(headers, row_idx * _STRIDE_8))
        return
    if header_stride > 0:
        _copy_bytes_librt(writer, headers, row_idx * header_stride, header_stride)


def _write_varlen_inline_payload_librt(
    writer: "BytesWriter", data: bytes, start: i64, end: i64, prefix_byte: i64, i32_max: i64
) -> None:
    length: i64 = end - start
    if prefix_byte >= 0:
        field_len: i64 = length + 1
        if field_len > i32_max:
            _raise_i32_length_error(field_len)
        write_i32_be(writer, i32(field_len))
        writer.append(prefix_byte)
    else:
        if length > i32_max:
            _raise_i32_length_error(length)
        write_i32_be(writer, i32(length))
    if length == _COPY_CHUNK_8:
        write_i64_le(writer, read_i64_le(data, start))
    elif length == _COPY_CHUNK_4:
        write_i32_le(writer, read_i32_le(data, start))
    elif length > 0:
        _copy_bytes_librt(writer, data, start, length)


def _build_librt_plan(col: WireColumn, empty_i32: "vec[i32]", empty_i64: "vec[i64]") -> _LibrtColPlan:
    if isinstance(col, FixedWireColumn):
        stride: i64 = col.stride
        nm = col.null_mask
        has_nulls = nm is not None
        if stride == _STRIDE_8:
            kind: i64 = _KIND_FIXED_8_NULL if has_nulls else _KIND_FIXED_8
        elif stride == _STRIDE_12:
            kind = _KIND_FIXED_12_NULL if has_nulls else _KIND_FIXED_12
        elif stride == _STRIDE_4:
            kind = _KIND_FIXED_4
        elif stride == _STRIDE_5:
            kind = _KIND_FIXED_5
        elif stride == _STRIDE_6:
            kind = _KIND_FIXED_6
        else:
            kind = _KIND_FIXED_GEN
        return _LibrtColPlan(
            kind,
            empty_i32,
            empty_i64,
            data=col.data,
            null_mask=nm if nm is not None else _EMPTY_BYTES,
            has_nulls=has_nulls,
            stride=stride,
        )
    if isinstance(col, VarlenWireColumn):
        nm = col.null_mask
        has_nulls = nm is not None
        prefix_byte: i64 = col.prefix_byte
        inline_hdr = len(col.headers) == 0
        is_simple = not has_nulls and prefix_byte < 0
        offsets = col.offsets
        o32 = empty_i32
        o64 = empty_i64
        olist = _EMPTY_INT_LIST
        if isinstance(offsets, list):
            olist = offsets
            kind = _KIND_VAR_LIST_INLINE if inline_hdr else _KIND_VAR_LIST_HDR
        elif type(offsets) is _VEC_I32_TYPE:
            o32 = cast("vec[i32]", offsets)
            kind = (
                (_KIND_VAR_I32_INLINE if is_simple else _KIND_VAR_I32_INLINE_FULL) if inline_hdr else _KIND_VAR_I32_HDR
            )
        elif type(offsets) is _VEC_I64_TYPE:
            o64 = cast("vec[i64]", offsets)
            kind = (
                (_KIND_VAR_I64_INLINE if is_simple else _KIND_VAR_I64_INLINE_FULL) if inline_hdr else _KIND_VAR_I64_HDR
            )
        else:
            olist = [int(v) for v in offsets]
            kind = _KIND_VAR_LIST_INLINE if inline_hdr else _KIND_VAR_LIST_HDR
        return _LibrtColPlan(
            kind,
            o32,
            o64,
            data=col.data,
            headers=col.headers,
            null_mask=nm if nm is not None else _EMPTY_BYTES,
            has_nulls=has_nulls,
            header_stride=col.header_stride,
            prefix_byte=prefix_byte,
            offsets_list=olist,
        )
    return _LibrtColPlan(
        _KIND_FALLBACK,
        empty_i32,
        empty_i64,
        prefix_byte=col.prefix_byte,
        values=col.values,
        json_encoder=col.json_encoder,
    )


def _write_2col_fixed_varlen_i32(
    writer: "BytesWriter",
    n_rows: i64,
    data0: bytes,
    stride0: i64,
    null_mask0: "bytes | None",
    data1: bytes,
    offsets1: "vec[i32]",
    null_mask1: "bytes | None",
    prefix1: i64,
    i32_max: i64,
) -> None:
    """Emit a 2-column ``(Fixed, Varlen[vec[i32]])`` batch with all buffers hoisted in registers."""
    col_count: i16 = i16(_TWO_COLUMNS)
    row_idx: i64 = 0
    while row_idx < n_rows:
        write_i16_be(writer, col_count)
        if null_mask0 is not None and null_mask0[row_idx] != 0:
            write_i32_be(writer, i32(-1))
        elif stride0 == _STRIDE_12:
            s0: i64 = row_idx * _STRIDE_12
            write_i64_le(writer, read_i64_le(data0, s0))
            write_i32_le(writer, read_i32_le(data0, s0 + _COPY_CHUNK_8))
        elif stride0 == _STRIDE_8:
            write_i64_le(writer, read_i64_le(data0, row_idx * _STRIDE_8))
        else:
            write_i32_le(writer, read_i32_le(data0, row_idx * _STRIDE_4))

        if null_mask1 is not None and null_mask1[row_idx] != 0:
            write_i32_be(writer, i32(-1))
        else:
            start: i64 = i64(offsets1[row_idx])
            end: i64 = i64(offsets1[row_idx + 1])
            length: i64 = end - start
            if prefix1 >= 0:
                field_len: i64 = length + 1
                if field_len > i32_max:
                    _raise_i32_length_error(field_len)
                write_i32_be(writer, i32(field_len))
                writer.append(prefix1)
            else:
                if length > i32_max:
                    _raise_i32_length_error(length)
                write_i32_be(writer, i32(length))
            if length == _COPY_CHUNK_8:
                write_i64_le(writer, read_i64_le(data1, start))
            elif length == _COPY_CHUNK_4:
                write_i32_le(writer, read_i32_le(data1, start))
            elif length > 0:
                _copy_bytes_librt(writer, data1, start, length)
        row_idx += 1


def _write_2col_fixed_varlen_i64(
    writer: "BytesWriter",
    n_rows: i64,
    data0: bytes,
    stride0: i64,
    null_mask0: "bytes | None",
    data1: bytes,
    offsets1: "vec[i64]",
    null_mask1: "bytes | None",
    prefix1: i64,
    i32_max: i64,
) -> None:
    """Emit a 2-column ``(Fixed, Varlen[vec[i64]])`` batch with all buffers hoisted in registers."""
    col_count: i16 = i16(_TWO_COLUMNS)
    row_idx: i64 = 0
    while row_idx < n_rows:
        write_i16_be(writer, col_count)
        if null_mask0 is not None and null_mask0[row_idx] != 0:
            write_i32_be(writer, i32(-1))
        elif stride0 == _STRIDE_12:
            s0: i64 = row_idx * _STRIDE_12
            write_i64_le(writer, read_i64_le(data0, s0))
            write_i32_le(writer, read_i32_le(data0, s0 + _COPY_CHUNK_8))
        elif stride0 == _STRIDE_8:
            write_i64_le(writer, read_i64_le(data0, row_idx * _STRIDE_8))
        else:
            write_i32_le(writer, read_i32_le(data0, row_idx * _STRIDE_4))

        if null_mask1 is not None and null_mask1[row_idx] != 0:
            write_i32_be(writer, i32(-1))
        else:
            start: i64 = offsets1[row_idx]
            end: i64 = offsets1[row_idx + 1]
            length: i64 = end - start
            if prefix1 >= 0:
                field_len: i64 = length + 1
                if field_len > i32_max:
                    _raise_i32_length_error(field_len)
                write_i32_be(writer, i32(field_len))
                writer.append(prefix1)
            else:
                if length > i32_max:
                    _raise_i32_length_error(length)
                write_i32_be(writer, i32(length))
            if length == _COPY_CHUNK_8:
                write_i64_le(writer, read_i64_le(data1, start))
            elif length == _COPY_CHUNK_4:
                write_i32_le(writer, read_i32_le(data1, start))
            elif length > 0:
                _copy_bytes_librt(writer, data1, start, length)
        row_idx += 1


def _write_plan_other_librt(writer: "BytesWriter", plan: _LibrtColPlan, row_idx: i64, i32_max: i64) -> None:
    """Emit less common column plan kinds outside the hot loop to keep the main loop compact."""
    kind: i64 = plan.kind
    if kind == _KIND_FALLBACK:
        val = plan.values[row_idx]
        if val is None:
            write_i32_be(writer, i32(-1))
            return
        raw = _encode_fallback_value(val, plan.json_encoder)
        prefix_byte: i64 = plan.prefix_byte
        has_prefix = prefix_byte >= 0
        field_len: i64 = len(raw) + (1 if has_prefix else 0)
        if field_len > i32_max:
            _raise_i32_length_error(field_len)
        write_i32_be(writer, i32(field_len))
        if has_prefix:
            writer.append(prefix_byte)
        if raw:
            writer.write(raw)
        return

    if plan.has_nulls and plan.null_mask[row_idx] != 0:
        write_i32_be(writer, i32(-1))
        return

    if kind == _KIND_FIXED_4:
        write_i32_le(writer, read_i32_le(plan.data, row_idx * _STRIDE_4))
        return
    if kind == _KIND_FIXED_5:
        start: i64 = row_idx * _STRIDE_5
        data = plan.data
        write_i32_le(writer, read_i32_le(data, start))
        writer.append(data[start + _STRIDE_4])
        return
    if kind == _KIND_FIXED_6:
        start = row_idx * _STRIDE_6
        data = plan.data
        write_i32_le(writer, read_i32_le(data, start))
        write_i16_le(writer, read_i16_le(data, start + _STRIDE_4))
        return
    if kind == _KIND_FIXED_GEN:
        stride: i64 = plan.stride
        if stride > 0:
            _copy_bytes_librt(writer, plan.data, row_idx * stride, stride)
        return
    if kind == _KIND_VAR_LIST_INLINE:
        olist = plan.offsets_list
        start = olist[row_idx]
        end: i64 = olist[row_idx + 1]
        _write_varlen_inline_payload_librt(writer, plan.data, start, end, plan.prefix_byte, i32_max)
        return

    _write_varlen_header_librt(writer, plan.headers, plan.header_stride, row_idx)
    if plan.has_prefix:
        writer.append(plan.prefix_byte)
    if kind == _KIND_VAR_I32_HDR:
        o32 = plan.offsets_i32
        start = i64(o32[row_idx])
        end = i64(o32[row_idx + 1])
    elif kind == _KIND_VAR_I64_HDR:
        o64 = plan.offsets_i64
        start = o64[row_idx]
        end = o64[row_idx + 1]
    else:
        olist = plan.offsets_list
        start = olist[row_idx]
        end = olist[row_idx + 1]
    length: i64 = end - start
    if length > 0:
        _copy_bytes_librt(writer, plan.data, start, length)


def _try_write_rows_librt_2col(
    writer: "BytesWriter", n_rows: i64, col0: WireColumn, col1: WireColumn, i32_max: i64
) -> bool:
    if (
        isinstance(col0, FixedWireColumn)
        and col0.stride in (_STRIDE_4, _STRIDE_8, _STRIDE_12)
        and isinstance(col1, VarlenWireColumn)
        and len(col1.headers) == 0
    ):
        offsets_type = type(col1.offsets)
        if offsets_type is _VEC_I32_TYPE:
            _write_2col_fixed_varlen_i32(
                writer,
                n_rows,
                col0.data,
                col0.stride,
                col0.null_mask,
                col1.data,
                cast("vec[i32]", col1.offsets),
                col1.null_mask,
                col1.prefix_byte,
                i32_max,
            )
            return True
        if offsets_type is _VEC_I64_TYPE:
            _write_2col_fixed_varlen_i64(
                writer,
                n_rows,
                col0.data,
                col0.stride,
                col0.null_mask,
                col1.data,
                cast("vec[i64]", col1.offsets),
                col1.null_mask,
                col1.prefix_byte,
                i32_max,
            )
            return True
    return False


def _write_rows_librt(writer: "BytesWriter", num_rows: int, columns: "list[WireColumn]") -> None:
    n_rows: i64 = num_rows
    i32_max: i64 = _I32_MAX
    if len(columns) == _TWO_COLUMNS and _try_write_rows_librt_2col(writer, n_rows, columns[0], columns[1], i32_max):
        return

    empty_i32: vec[i32] = vec[i32]()
    empty_i64: vec[i64] = vec[i64]()
    plans: list[_LibrtColPlan] = [_build_librt_plan(col, empty_i32, empty_i64) for col in columns]
    col_count: i16 = i16(len(plans))
    row_idx: i64 = 0
    while row_idx < n_rows:
        write_i16_be(writer, col_count)
        for plan in plans:
            kind: i64 = plan.kind
            if kind == _KIND_FIXED_12:
                start: i64 = row_idx * _STRIDE_12
                data = plan.data
                write_i64_le(writer, read_i64_le(data, start))
                write_i32_le(writer, read_i32_le(data, start + _COPY_CHUNK_8))
            elif kind == _KIND_FIXED_8:
                write_i64_le(writer, read_i64_le(plan.data, row_idx * _STRIDE_8))
            elif kind == _KIND_VAR_I32_INLINE:
                o32 = plan.offsets_i32
                start = i64(o32[row_idx])
                end: i64 = i64(o32[row_idx + 1])
                length: i64 = end - start
                if length > i32_max:
                    _raise_i32_length_error(length)
                write_i32_be(writer, i32(length))
                if length == _COPY_CHUNK_8:
                    write_i64_le(writer, read_i64_le(plan.data, start))
                elif length == _COPY_CHUNK_4:
                    write_i32_le(writer, read_i32_le(plan.data, start))
                elif length > 0:
                    _copy_bytes_librt(writer, plan.data, start, length)
            elif kind == _KIND_VAR_I64_INLINE:
                o64 = plan.offsets_i64
                start = o64[row_idx]
                end = o64[row_idx + 1]
                length = end - start
                if length > i32_max:
                    _raise_i32_length_error(length)
                write_i32_be(writer, i32(length))
                if length == _COPY_CHUNK_8:
                    write_i64_le(writer, read_i64_le(plan.data, start))
                elif length == _COPY_CHUNK_4:
                    write_i32_le(writer, read_i32_le(plan.data, start))
                elif length > 0:
                    _copy_bytes_librt(writer, plan.data, start, length)
            elif kind == _KIND_FIXED_12_NULL:
                if plan.null_mask[row_idx] != 0:
                    write_i32_be(writer, i32(-1))
                else:
                    start = row_idx * _STRIDE_12
                    data = plan.data
                    write_i64_le(writer, read_i64_le(data, start))
                    write_i32_le(writer, read_i32_le(data, start + _COPY_CHUNK_8))
            elif kind == _KIND_FIXED_8_NULL:
                if plan.null_mask[row_idx] != 0:
                    write_i32_be(writer, i32(-1))
                else:
                    write_i64_le(writer, read_i64_le(plan.data, row_idx * _STRIDE_8))
            elif kind == _KIND_VAR_I32_INLINE_FULL:
                if plan.has_nulls and plan.null_mask[row_idx] != 0:
                    write_i32_be(writer, i32(-1))
                else:
                    o32 = plan.offsets_i32
                    _write_varlen_inline_payload_librt(
                        writer, plan.data, i64(o32[row_idx]), i64(o32[row_idx + 1]), plan.prefix_byte, i32_max
                    )
            elif kind == _KIND_VAR_I64_INLINE_FULL:
                if plan.has_nulls and plan.null_mask[row_idx] != 0:
                    write_i32_be(writer, i32(-1))
                else:
                    o64 = plan.offsets_i64
                    _write_varlen_inline_payload_librt(
                        writer, plan.data, o64[row_idx], o64[row_idx + 1], plan.prefix_byte, i32_max
                    )
            else:
                _write_plan_other_librt(writer, plan, row_idx, i32_max)
        row_idx += 1


def _append_varlen_inline_lanes(
    lanes: "list[list[bytes]]",
    data: bytes,
    starts: "list[int]",
    ends: "list[int]",
    null_mask: "bytes | None",
    prefix_byte: int,
    row_start: int,
    row_end: int,
    i32_max: int,
) -> None:
    """Append length-header and payload lanes for a varlen column with inline headers."""
    has_prefix = prefix_byte >= 0
    max_payload = i32_max - 1 if has_prefix else i32_max
    lengths = [end - start for start, end in zip(starts, ends, strict=False)]
    if max(lengths) > max_payload:
        for offset_idx, length in enumerate(lengths):
            if length > max_payload and (null_mask is None or not null_mask[row_start + offset_idx]):
                _raise_i32_length_error(length + (1 if has_prefix else 0))
    pack_i32 = _PACK_I32_BE
    pack_i32_u8 = _PACK_I32_U8_BE
    if null_mask is None:
        if has_prefix:
            lanes.append([pack_i32_u8(length + 1, prefix_byte) for length in lengths])
        else:
            lanes.append([pack_i32(length) for length in lengths])
        lanes.append([data[start:end] for start, end in zip(starts, ends, strict=False)])
        return
    if len(null_mask) < row_end:
        _ = null_mask[row_end - 1]
    count = row_end - row_start
    mask_slice = null_mask if row_start == 0 and len(null_mask) == count else null_mask[row_start:row_end]
    null_marker = BINARY_NULL_MARKER
    if has_prefix:
        lanes.append([
            null_marker if is_null else pack_i32_u8(length + 1, prefix_byte)
            for is_null, length in zip(mask_slice, lengths, strict=False)
        ])
    else:
        lanes.append([
            null_marker if is_null else pack_i32(length) for is_null, length in zip(mask_slice, lengths, strict=False)
        ])
    lanes.append([
        _EMPTY_BYTES if is_null else data[start:end]
        for is_null, start, end in zip(mask_slice, starts, ends, strict=False)
    ])


def _append_varlen_lanes(
    lanes: "list[list[bytes]]", col: VarlenWireColumn, row_start: int, row_end: int, i32_max: int
) -> None:
    """Append header, optional prefix, and payload lanes for one ``VarlenWireColumn``."""
    offsets = col.offsets
    if isinstance(offsets, list):
        if len(offsets) <= row_end:
            _ = offsets[row_end]
        starts = offsets if row_start == 0 and len(offsets) == row_end + 1 else offsets[row_start:row_end]
        ends = offsets[row_start + 1 : row_end + 1]
    else:
        if len(offsets) <= row_end:
            _ = offsets[row_end]
        chunk_offsets = [int(offsets[i]) for i in range(row_start, row_end + 1)]
        starts = chunk_offsets[:-1]
        ends = chunk_offsets[1:]
    data = col.data
    null_mask = col.null_mask
    prefix_byte = col.prefix_byte
    headers = col.headers
    if len(headers) == 0:
        _append_varlen_inline_lanes(lanes, data, starts, ends, null_mask, prefix_byte, row_start, row_end, i32_max)
        return
    header_stride = col.header_stride
    count = row_end - row_start
    prefix_bytes = bytes((prefix_byte,)) if prefix_byte >= 0 else _EMPTY_BYTES
    if null_mask is None:
        if header_stride > 0:
            lanes.append([
                headers[pos : pos + header_stride]
                for pos in range(row_start * header_stride, row_end * header_stride, header_stride)
            ])
        if prefix_byte >= 0:
            lanes.append([prefix_bytes] * count)
        lanes.append([data[start:end] for start, end in zip(starts, ends, strict=False)])
        return
    if len(null_mask) < row_end:
        _ = null_mask[row_end - 1]
    mask_slice = null_mask if row_start == 0 and len(null_mask) == count else null_mask[row_start:row_end]
    null_marker = BINARY_NULL_MARKER
    if header_stride > 0:
        lanes.append([
            null_marker
            if null_mask[row_idx]
            else headers[row_idx * header_stride : row_idx * header_stride + header_stride]
            for row_idx in range(row_start, row_end)
        ])
    else:
        lanes.append([null_marker if is_null else _EMPTY_BYTES for is_null in mask_slice])
    if prefix_byte >= 0:
        lanes.append([_EMPTY_BYTES if is_null else prefix_bytes for is_null in mask_slice])
    lanes.append([
        _EMPTY_BYTES if is_null else data[start:end]
        for is_null, start, end in zip(mask_slice, starts, ends, strict=False)
    ])


def _build_fallback_lane(col: FallbackWireColumn, row_start: int, row_end: int, i32_max: int) -> "list[bytes]":
    """Encode a row slice of a ``FallbackWireColumn`` into length-prefixed field bytes."""
    values = col.values
    json_encoder = col.json_encoder
    prefix_byte = col.prefix_byte
    has_prefix = prefix_byte >= 0
    pack_i32 = _PACK_I32_BE
    pack_i32_u8 = _PACK_I32_U8_BE
    null_marker = BINARY_NULL_MARKER
    lane: list[bytes] = []
    for row_idx in range(row_start, row_end):
        val = values[row_idx]
        if val is None:
            lane.append(null_marker)
            continue
        raw = _encode_fallback_value(val, json_encoder)
        field_len = len(raw) + (1 if has_prefix else 0)
        if field_len > i32_max:
            _raise_i32_length_error(field_len)
        header = pack_i32_u8(field_len, prefix_byte) if has_prefix else pack_i32(field_len)
        lane.append(header + raw if raw else header)
    return lane


def _encode_rows_colwise_range(row_start: int, row_end: int, columns: "list[WireColumn]") -> bytes:
    """Interleave ``[row_start, row_end)`` using column-wise slicing and a single ``bytes.join``."""
    lanes: list[list[bytes]] = []
    null_marker = BINARY_NULL_MARKER
    i32_max = _I32_MAX
    for col in columns:
        if isinstance(col, FixedWireColumn):
            data = col.data
            stride = col.stride
            null_mask = col.null_mask
            if null_mask is None:
                if stride > 0:
                    lanes.append([
                        data[pos : pos + stride] for pos in range(row_start * stride, row_end * stride, stride)
                    ])
            elif stride > 0:
                lanes.append([
                    null_marker if null_mask[row_idx] else data[row_idx * stride : row_idx * stride + stride]
                    for row_idx in range(row_start, row_end)
                ])
            else:
                lanes.append([
                    null_marker if null_mask[row_idx] else _EMPTY_BYTES for row_idx in range(row_start, row_end)
                ])
        elif isinstance(col, VarlenWireColumn):
            _append_varlen_lanes(lanes, col, row_start, row_end, i32_max)
        else:
            lanes.append(_build_fallback_lane(col, row_start, row_end, i32_max))
    count = row_end - row_start
    row_header = _PACK_I16_BE(len(columns))
    if not lanes:
        return row_header * count
    width = len(lanes) + 1
    parts = [row_header] * (count * width)
    for lane_idx, lane in enumerate(lanes, 1):
        parts[lane_idx::width] = lane
    return b"".join(parts)


def _encode_rows_colwise(num_rows: int, columns: "list[WireColumn]") -> bytes:
    """Encode ``num_rows`` in bounded chunks using column-wise ``bytes`` interleaving."""
    if num_rows <= _COLWISE_CHUNK_ROWS:
        return _encode_rows_colwise_range(0, num_rows, columns)
    chunks = [
        _encode_rows_colwise_range(start, min(start + _COLWISE_CHUNK_ROWS, num_rows), columns)
        for start in range(0, num_rows, _COLWISE_CHUNK_ROWS)
    ]
    return b"".join(chunks)
