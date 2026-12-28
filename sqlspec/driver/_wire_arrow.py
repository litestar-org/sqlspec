"""PostgreSQL COPY BINARY Arrow framing helpers.

Kept interpreted outside the MyPyC build because this module touches PyArrow
and NumPy buffers directly; row-major interleaving delegates to the compiled
``sqlspec.driver._wire`` module.
"""

import importlib
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from typing import TYPE_CHECKING, Any, Final, cast

from sqlspec.driver import _wire
from sqlspec.driver._wire import FallbackWireColumn, FixedWireColumn, VarlenWireColumn, WireColumn, encode_binary_rows
from sqlspec.utils.arrow_helpers import coerce_arrow_batches
from sqlspec.utils.module_loader import ensure_pyarrow

if TYPE_CHECKING:
    from librt.vecs import vec
    from mypy_extensions import i32, i64

    from sqlspec.core.result import ArrowResult
    from sqlspec.typing import ArrowRecordBatch

try:
    from librt.vecs import vec as _librt_vec
    from mypy_extensions import i32 as _i32
    from mypy_extensions import i64 as _i64

    _VEC_I32: Any = _librt_vec[_i32]
    _VEC_I64: Any = _librt_vec[_i64]
    _HAS_LIBRT_VECS = True
except ImportError:
    _VEC_I32 = None
    _VEC_I64 = None
    _HAS_LIBRT_VECS = False

__all__ = (
    "PG_BINARY_COPY_HEADER",
    "PG_BINARY_COPY_TRAILER",
    "encode_arrow_batch_pg_binary",
    "iter_pgcopy_binary_chunks",
    "iter_pgcopy_binary_chunks_async",
)

PG_BINARY_COPY_HEADER: Final[bytes] = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
PG_BINARY_COPY_TRAILER: Final[bytes] = b"\xff\xff"
_PG_JSONB_VERSION_BYTE: Final[int] = 1
_PG_DATE_EPOCH_DAYS: Final[int] = 10957
_PG_EPOCH_OFFSET_US: Final[int] = 946_684_800_000_000


def encode_arrow_batch_pg_binary(
    batch: "ArrowRecordBatch",
    *,
    columns: "Sequence[str] | None" = None,
    vector_columns: frozenset[str] = frozenset(),
    jsonb_columns: frozenset[str] = frozenset(),
    include_header: bool = False,
    include_trailer: bool = False,
) -> bytes:
    """Encode an Arrow RecordBatch into PostgreSQL COPY BINARY format.

    Uses zero-loop structured NumPy dtype packing when all columns have fixed
    wire widths and no nulls, falling back to direct Arrow buffer slicing for
    variable-width and nullable columns.

    Args:
        batch: Arrow RecordBatch to encode.
        columns: Optional subset or order of columns to encode.
        vector_columns: Column names using pgvector binary wire format.
        jsonb_columns: Column names requiring PostgreSQL jsonb version byte prefix.
        include_header: Whether to prepend ``PG_BINARY_COPY_HEADER``.
        include_trailer: Whether to append ``PG_BINARY_COPY_TRAILER``.

    Returns:
        PostgreSQL ``COPY ... WITH (FORMAT BINARY)`` byte payload.
    """
    ensure_pyarrow()
    resolved_columns = list(columns) if columns is not None else list(batch.schema.names)
    body = b""
    if resolved_columns and batch.num_rows > 0:
        fast_body = _encode_pg_binary_fast_path_1(batch, resolved_columns, jsonb_columns)
        if fast_body is not None:
            body = fast_body
        else:
            body = _encode_pg_binary_fast_path_2(batch, resolved_columns, vector_columns, jsonb_columns)
    parts: list[bytes] = []
    if include_header:
        parts.append(PG_BINARY_COPY_HEADER)
    if body:
        parts.append(body)
    if include_trailer:
        parts.append(PG_BINARY_COPY_TRAILER)
    return b"".join(parts)


def iter_pgcopy_binary_chunks(
    source: "ArrowResult | Any",
    *,
    columns: "Sequence[str] | None" = None,
    batch_size: int = 65_536,
    chunk_bytes: int = 8_388_608,
    vector_columns: frozenset[str] = frozenset(),
    jsonb_columns: frozenset[str] = frozenset(),
    metrics: "dict[str, int] | None" = None,
) -> "Iterator[bytes]":
    """Yield PostgreSQL COPY BINARY chunks from an Arrow source in bounded memory.

    Args:
        source: Arrow Table, RecordBatch, RecordBatchReader, ArrowResult, or RecordBatch iterator.
        columns: Optional explicit column order.
        batch_size: Maximum rows per batch when splitting a Table.
        chunk_bytes: Target byte size for yielded chunks (default 8 MiB).
        vector_columns: Column names using pgvector binary wire format.
        jsonb_columns: Column names requiring PostgreSQL jsonb version byte prefix.
        metrics: Optional mutable dict updated in-place with ``rows_processed`` and ``bytes_processed``.

    Yields:
        Byte chunks forming a complete ``PGCOPY`` binary stream.
    """
    ensure_pyarrow()
    import pyarrow as pa

    if columns is not None and isinstance(source, Iterator) and not isinstance(source, pa.RecordBatchReader):
        resolved_columns = list(columns)
        batches: Iterator[ArrowRecordBatch] = source
    else:
        inferred_columns, batches = coerce_arrow_batches(source, batch_size=batch_size)
        resolved_columns = list(columns) if columns is not None else inferred_columns

    buffer = bytearray(PG_BINARY_COPY_HEADER)
    threshold = max(1, int(chunk_bytes))
    total_rows = 0
    total_bytes = 0
    for batch in batches:
        if batch.num_rows == 0:
            continue
        total_rows += int(batch.num_rows)
        total_bytes += int(batch.nbytes)
        encoded = encode_arrow_batch_pg_binary(
            batch,
            columns=resolved_columns,
            vector_columns=vector_columns,
            jsonb_columns=jsonb_columns,
            include_header=False,
            include_trailer=False,
        )
        buffer.extend(encoded)
        if len(buffer) >= threshold:
            yield bytes(buffer)
            buffer.clear()
    if metrics is not None:
        metrics["rows_processed"] = total_rows
        metrics["bytes_processed"] = total_bytes
    buffer.extend(PG_BINARY_COPY_TRAILER)
    yield bytes(buffer)


async def iter_pgcopy_binary_chunks_async(
    source: "ArrowResult | Any",
    *,
    columns: "Sequence[str] | None" = None,
    batch_size: int = 65_536,
    chunk_bytes: int = 8_388_608,
    vector_columns: frozenset[str] = frozenset(),
    jsonb_columns: frozenset[str] = frozenset(),
    metrics: "dict[str, int] | None" = None,
) -> "AsyncIterator[bytes]":
    """Yield PostgreSQL COPY BINARY byte chunks asynchronously from an Arrow source."""
    for chunk in iter_pgcopy_binary_chunks(
        source,
        columns=columns,
        batch_size=batch_size,
        chunk_bytes=chunk_bytes,
        vector_columns=vector_columns,
        jsonb_columns=jsonb_columns,
        metrics=metrics,
    ):
        yield chunk


def _extract_pg_fixed_column_array(col: Any, dtype: Any, num_rows: int) -> "tuple[int, str, Any] | None":
    """Return ``(byte_width, numpy_dtype_str, numpy_array)`` for fixed-width scalar columns."""
    import numpy as np
    import pyarrow as pa

    is_extension = getattr(pa.types, "is_extension", None)
    if is_extension is not None and is_extension(dtype):
        dtype = dtype.storage_type
        col = col.storage if hasattr(col, "storage") else col

    if pa.types.is_boolean(dtype):
        filled = col.fill_null(False) if col.null_count > 0 else col
        arr = filled.to_numpy(zero_copy_only=False).astype("|u1", copy=False)
        return 1, "|u1", arr
    for predicate, byte_width, buffer_dtype, wire_dtype in (
        (pa.types.is_int8, 2, np.int8, ">i2"),
        (pa.types.is_uint8, 2, np.uint8, ">i2"),
        (pa.types.is_int16, 2, np.int16, ">i2"),
        (pa.types.is_uint16, 4, np.uint16, ">i4"),
        (pa.types.is_int32, 4, np.int32, ">i4"),
        (pa.types.is_uint32, 8, np.uint32, ">i8"),
        (pa.types.is_int64, 8, np.int64, ">i8"),
        (pa.types.is_uint64, 8, np.int64, ">i8"),
        (pa.types.is_float16, 4, np.float16, ">f4"),
        (pa.types.is_float32, 4, np.float32, ">f4"),
        (pa.types.is_float64, 8, np.float64, ">f8"),
    ):
        if predicate(dtype):
            values = np.frombuffer(col.buffers()[1], dtype=buffer_dtype, count=col.offset + num_rows)[col.offset :]
            return byte_width, wire_dtype, values.astype(wire_dtype, copy=False)
    if pa.types.is_date32(dtype):
        buf = col.buffers()[1]
        raw_date32 = np.frombuffer(buf, dtype=np.int32, count=col.offset + num_rows)[col.offset :]
        return 4, ">i4", (raw_date32 - _PG_DATE_EPOCH_DAYS).astype(">i4")
    if pa.types.is_date64(dtype):
        buf = col.buffers()[1]
        raw_date64 = np.frombuffer(buf, dtype=np.int64, count=col.offset + num_rows)[col.offset :]
        return 4, ">i4", ((raw_date64 // 86_400_000) - _PG_DATE_EPOCH_DAYS).astype(">i4")
    if pa.types.is_timestamp(dtype):
        buf = col.buffers()[1]
        raw_ts = np.frombuffer(buf, dtype=np.int64, count=col.offset + num_rows)[col.offset :]
        unit = dtype.unit
        if unit == "us":
            shifted = raw_ts - _PG_EPOCH_OFFSET_US
        elif unit == "ms":
            shifted = raw_ts * 1_000 - _PG_EPOCH_OFFSET_US
        elif unit == "s":
            shifted = raw_ts * 1_000_000 - _PG_EPOCH_OFFSET_US
        else:
            shifted = (raw_ts // 1_000) - _PG_EPOCH_OFFSET_US
        return 8, ">i8", shifted.astype(">i8")
    if pa.types.is_fixed_size_binary(dtype):
        width = int(dtype.byte_width)
        buf = col.buffers()[1]
        arr = np.frombuffer(buf, dtype=f"|V{width}", count=col.offset + num_rows)[col.offset :]
        return width, f"|V{width}", arr
    return None


def _encode_pg_binary_fast_path_1(
    batch: "ArrowRecordBatch", columns: "list[str]", jsonb_columns: frozenset[str]
) -> bytes | None:
    """Pack non-null fixed-width and FixedSizeList float vector columns via structured NumPy dtype."""
    import numpy as np
    import pyarrow as pa

    num_rows = int(batch.num_rows)
    dtype_fields: list[Any] = [("ncols", ">i2")]
    assignments: list[tuple[str, Any]] = [("ncols", len(columns))]

    for idx, col_name in enumerate(columns):
        if col_name in jsonb_columns:
            return None
        col = batch.column(col_name)
        if col.null_count > 0:
            return None
        if isinstance(col, pa.ChunkedArray):
            col = col.combine_chunks()
        field_type = col.type
        fixed_info = _extract_pg_fixed_column_array(col, field_type, num_rows)
        if fixed_info is not None:
            byte_width, np_dtype, arr = fixed_info
            len_key = f"c{idx}_len"
            val_key = f"c{idx}_val"
            dtype_fields.append((len_key, ">i4"))
            dtype_fields.append((val_key, np_dtype))
            assignments.append((len_key, byte_width))
            assignments.append((val_key, arr))
            continue

        if pa.types.is_fixed_size_list(field_type) and pa.types.is_floating(field_type.value_type):
            dim = int(field_type.list_size)
            flat_values = cast("Any", col).flatten()
            if flat_values.null_count > 0:
                return None
            is_f16 = pa.types.is_float16(field_type.value_type)
            elem_dtype = ">f2" if is_f16 else ">f4"
            elem_size = 2 if is_f16 else 4
            arr_2d = flat_values.to_numpy(zero_copy_only=False).astype(elem_dtype, copy=False).reshape(num_rows, dim)
            len_key = f"c{idx}_len"
            dim_key = f"c{idx}_dim"
            unused_key = f"c{idx}_unused"
            val_key = f"c{idx}_val"
            dtype_fields.extend([
                (len_key, ">i4"),
                (dim_key, ">u2"),
                (unused_key, ">u2"),
                (val_key, elem_dtype, (dim,)),
            ])
            assignments.extend([(len_key, 4 + elem_size * dim), (dim_key, dim), (unused_key, 0), (val_key, arr_2d)])
            continue

        return None

    row_dtype = np.dtype(dtype_fields)
    out = np.empty(num_rows, dtype=row_dtype)
    for field_key, value in assignments:
        out[field_key] = value
    return out.tobytes()


def _build_pg_fixed_column_spec(
    col: Any, field_type: Any, num_rows: int, null_mask: "bytes | None"
) -> "FixedWireColumn | None":
    """Build a compiled fixed-stride PGCOPY column descriptor for scalar or FixedSizeList vector columns."""
    import numpy as np
    import pyarrow as pa

    fixed_info = _extract_pg_fixed_column_array(col, field_type, num_rows)
    if fixed_info is not None:
        byte_width, np_dtype, arr = fixed_info
        packed = np.empty(num_rows, dtype=np.dtype([("len", ">i4"), ("val", np_dtype)]))
        packed["len"] = byte_width
        packed["val"] = arr
        stride = 4 + byte_width
    elif pa.types.is_fixed_size_list(field_type) and pa.types.is_floating(field_type.value_type):
        dim = int(field_type.list_size)
        flat_values = (col.fill_null([0.0] * dim) if null_mask is not None else col).flatten()
        if flat_values.null_count > 0:
            msg = "Vector column contains NULL element(s); pgvector binary COPY does not support NULL vector elements"
            raise ValueError(msg)
        is_f16 = pa.types.is_float16(field_type.value_type)
        elem_dtype = ">f2" if is_f16 else ">f4"
        elem_size = 2 if is_f16 else 4
        arr_2d = flat_values.to_numpy(zero_copy_only=False).astype(elem_dtype, copy=False).reshape(num_rows, dim)
        packed = np.empty(
            num_rows, dtype=np.dtype([("len", ">i4"), ("dim", ">u2"), ("unused", ">u2"), ("val", elem_dtype, (dim,))])
        )
        packed["len"] = 4 + elem_size * dim
        packed["dim"] = dim
        packed["unused"] = 0
        packed["val"] = arr_2d
        stride = 8 + elem_size * dim
    else:
        return None
    return FixedWireColumn(packed.tobytes(), stride, null_mask)


def _resolve_json_bytes_encoder() -> "Callable[[Any], bytes]":
    """Resolve the active JSON-to-bytes encoder once outside row loops without pinning stale caches."""
    serializer_mod = importlib.import_module("sqlspec.utils.serializers._json")
    encoder: Callable[..., Any] = serializer_mod.to_json

    def _encode_with_serializer(value: Any, _encoder: "Callable[..., Any]" = encoder) -> bytes:
        encoded = _encoder(value, as_bytes=True)
        if type(encoded) is bytes:
            return encoded
        if isinstance(encoded, (bytes, bytearray, memoryview)):
            return bytes(encoded)
        return str(encoded).encode("utf-8")

    return _encode_with_serializer


def _materialize_varlen_offsets(offsets: Any) -> "vec[i32] | vec[i64] | list[int]":
    """Materialize a NumPy offset buffer into a width-matched ``librt.vecs.vec`` or ``list[int]``.

    Inspects ``offsets.dtype`` so ``int32`` offsets from ``pa.string()`` and
    ``pa.binary()`` build ``vec[i32]`` directly while ``int64`` offsets from
    ``pa.large_string()``, ``pa.large_binary()``, and scaled vector byte offsets
    build ``vec[i64]`` without widening regressions.
    """
    import numpy as np

    if _HAS_LIBRT_VECS and _wire._USE_NATIVE_WIRE:
        if offsets.dtype == np.int32 and _VEC_I32 is not None:
            return cast("vec[i32]", _VEC_I32(offsets))
        if offsets.dtype == np.int64 and _VEC_I64 is not None:
            return cast("vec[i64]", _VEC_I64(offsets))
    return cast("list[int]", offsets.tolist())


def _build_pg_column_spec(
    col: Any,
    col_name: str,
    num_rows: int,
    vector_columns: frozenset[str],
    jsonb_columns: frozenset[str],
    json_encoder: "Callable[[Any], bytes] | None",
) -> "tuple[WireColumn, Callable[[Any], bytes] | None]":
    """Build a compiled PGCOPY column descriptor for a single Arrow column."""
    import numpy as np
    import pyarrow as pa

    if isinstance(col, pa.ChunkedArray):
        col = col.combine_chunks()
    field_type = col.type
    has_nulls = col.null_count > 0
    null_mask = col.is_null().to_numpy(zero_copy_only=False).tobytes() if has_nulls else None

    if col_name not in jsonb_columns:
        fixed_spec = _build_pg_fixed_column_spec(col, field_type, num_rows, null_mask)
        if fixed_spec is not None:
            return fixed_spec, json_encoder

    if (
        pa.types.is_string(field_type)
        or pa.types.is_large_string(field_type)
        or pa.types.is_binary(field_type)
        or pa.types.is_large_binary(field_type)
    ):
        offset_dtype = (
            np.int64 if (pa.types.is_large_string(field_type) or pa.types.is_large_binary(field_type)) else np.int32
        )
        offsets = np.frombuffer(col.buffers()[1], dtype=offset_dtype, count=col.offset + num_rows + 1)[col.offset :]
        data_buf = col.buffers()[2]
        data_bytes = bytes(data_buf) if data_buf is not None else b""
        is_jsonb = col_name in jsonb_columns
        return (
            VarlenWireColumn(
                headers=b"",
                header_stride=0,
                offsets=_materialize_varlen_offsets(offsets),
                data=data_bytes,
                null_mask=null_mask,
                prefix_byte=_PG_JSONB_VERSION_BYTE if is_jsonb else -1,
            ),
            json_encoder,
        )

    if (pa.types.is_list(field_type) or pa.types.is_large_list(field_type)) and (
        col_name in vector_columns or pa.types.is_floating(field_type.value_type)
    ):
        offset_dtype = np.int64 if pa.types.is_large_list(field_type) else np.int32
        offsets = np.frombuffer(col.buffers()[1], dtype=offset_dtype, count=col.offset + num_rows + 1)[col.offset :]
        flat_values = col.values
        if num_rows > 0:
            start_off = int(offsets[0])
            end_off = int(offsets[-1])
            sliced_values = flat_values.slice(start_off, end_off - start_off)
            if sliced_values.null_count > 0:
                msg = (
                    f"Vector column '{col_name}' contains NULL element(s); "
                    "pgvector binary COPY does not support NULL vector elements"
                )
                raise ValueError(msg)
        is_f16 = pa.types.is_float16(field_type.value_type)
        elem_dtype = ">f2" if is_f16 else ">f4"
        elem_size = 2 if is_f16 else 4
        flat_bytes = flat_values.to_numpy(zero_copy_only=False).astype(elem_dtype, copy=False).tobytes()
        dims = np.diff(offsets)
        headers = np.empty(num_rows, dtype=np.dtype([("len", ">i4"), ("dim", ">u2"), ("unused", ">u2")]))
        headers["len"] = 4 + elem_size * dims
        headers["dim"] = dims
        headers["unused"] = 0
        byte_offsets = _materialize_varlen_offsets(offsets.astype(np.int64, copy=False) * elem_size)
        return (
            VarlenWireColumn(
                headers=headers.tobytes(),
                header_stride=8,
                offsets=byte_offsets,
                data=flat_bytes,
                null_mask=null_mask,
                prefix_byte=-1,
            ),
            json_encoder,
        )

    if json_encoder is None:
        json_encoder = _resolve_json_bytes_encoder()
    py_values = col.to_pylist()
    is_jsonb = col_name in jsonb_columns
    return (
        FallbackWireColumn(
            py_values, json_encoder=json_encoder, prefix_byte=_PG_JSONB_VERSION_BYTE if is_jsonb else -1
        ),
        json_encoder,
    )


def _encode_pg_binary_fast_path_2(
    batch: "ArrowRecordBatch",
    columns: "list[str]",
    vector_columns: frozenset[str],
    jsonb_columns: frozenset[str],
    *,
    _use_librt: bool = True,
) -> bytes:
    """Encode variable-width and nullable columns by delegating row interleaving to ``sqlspec.driver._wire``."""
    num_rows = int(batch.num_rows)
    col_specs: list[WireColumn] = []
    json_encoder: Callable[[Any], bytes] | None = None
    for col_name in columns:
        spec, json_encoder = _build_pg_column_spec(
            batch.column(col_name), col_name, num_rows, vector_columns, jsonb_columns, json_encoder
        )
        col_specs.append(spec)
    return encode_binary_rows(num_rows, col_specs, _use_librt=_use_librt)
