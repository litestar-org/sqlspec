"""Unit tests for binary wire framing (sqlspec.driver._wire and sqlspec.driver._wire_arrow)."""

import datetime as dt
import struct
from decimal import Decimal
from typing import Any, cast

import pytest

from sqlspec.driver import _wire
from sqlspec.driver._wire import (
    BINARY_NULL_MARKER,
    BinaryRowWriter,
    FallbackWireColumn,
    FixedWireColumn,
    VarlenWireColumn,
    encode_binary_rows,
)
from sqlspec.typing import PYARROW_INSTALLED
from tests.conftest import is_compiled


def _decode_pgcopy_rows(
    payload: bytes, *, has_header: bool = False, has_trailer: bool = False
) -> list[list[bytes | None]]:
    """Decode big-endian PostgreSQL COPY BINARY row frames into raw field bytes or None."""
    from sqlspec.driver._wire_arrow import PG_BINARY_COPY_HEADER, PG_BINARY_COPY_TRAILER

    view = memoryview(payload)
    pos = 0
    if has_header:
        assert bytes(view[: len(PG_BINARY_COPY_HEADER)]) == PG_BINARY_COPY_HEADER
        pos = len(PG_BINARY_COPY_HEADER)
    end = len(view)
    if has_trailer:
        assert bytes(view[end - len(PG_BINARY_COPY_TRAILER) : end]) == PG_BINARY_COPY_TRAILER
        end -= len(PG_BINARY_COPY_TRAILER)
    rows: list[list[bytes | None]] = []
    while pos < end:
        (ncols,) = struct.unpack_from(">h", view, pos)
        pos += 2
        row: list[bytes | None] = []
        for _ in range(ncols):
            (flen,) = struct.unpack_from(">i", view, pos)
            pos += 4
            if flen == -1:
                row.append(None)
            else:
                row.append(bytes(view[pos : pos + flen]))
                pos += flen
        rows.append(row)
    return rows


@pytest.mark.parametrize("use_librt", [True, False], ids=["librt", "bytearray"])
def test_binary_row_writer_primitives_and_parity(use_librt: bool) -> None:
    """BinaryRowWriter emits identical framing across BytesWriter and bytearray backends."""
    writer = BinaryRowWriter(_use_librt=use_librt)
    assert writer.uses_librt is (use_librt and _wire._HAS_LIBRT_STRINGS)

    writer.write_row_header(4)
    writer.write_field(b"abc")
    writer.write_field(b"")
    writer.write_prefixed_field(bytearray(b"{}"), prefix_byte=1)
    writer.write_null()
    writer.write_raw(memoryview(b"\x01\x02"))
    writer.append_byte(0xFF)

    payload = writer.getvalue()
    expected = (
        struct.pack(">h", 4)
        + struct.pack(">i", 3)
        + b"abc"
        + struct.pack(">i", 0)
        + struct.pack(">i", 3)
        + b"\x01{}"
        + BINARY_NULL_MARKER
        + b"\x01\x02\xff"
    )
    assert payload == expected


@pytest.mark.parametrize("use_librt", [True, False], ids=["librt", "bytearray"])
def test_binary_row_writer_validation_errors(use_librt: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    """BinaryRowWriter validates column counts, prefix bytes, and 32-bit field lengths."""
    writer = BinaryRowWriter(_use_librt=use_librt)

    with pytest.raises(ValueError, match="signed 16-bit header"):
        writer.write_row_header(40_000)

    with pytest.raises(ValueError, match="signed 16-bit header"):
        writer.write_row_header(-40_000)

    with pytest.raises(ValueError, match="prefix_byte"):
        writer.write_prefixed_field(b"x", prefix_byte=256)

    with pytest.raises(ValueError, match="prefix_byte"):
        writer.write_prefixed_field(b"x", prefix_byte=-2)

    with pytest.raises(ValueError, match="prefix_byte"):
        VarlenWireColumn(b"", 4, [0], b"", prefix_byte=300)

    with pytest.raises(ValueError, match="prefix_byte"):
        FallbackWireColumn([], prefix_byte=-5)

    if not is_compiled():
        monkeypatch.setattr(_wire, "_I32_MAX", 4)
        with pytest.raises(ValueError, match="signed 32-bit header"):
            writer.write_prefixed_field(b"12345")

        with pytest.raises(ValueError, match="signed 32-bit header"):
            writer.write_prefixed_field(b"1234", prefix_byte=1)

        with pytest.raises(ValueError, match="signed 32-bit header"):
            encode_binary_rows(1, [FallbackWireColumn(["12345"])], _use_librt=use_librt)

        monkeypatch.setattr(_wire, "_I16_MAX", 1)
        with pytest.raises(ValueError, match="signed 16-bit header"):
            writer.write_rows(1, (FallbackWireColumn(["a"]), FallbackWireColumn(["b"])))


def test_encode_binary_rows_empty_and_all_column_descriptors_match_across_backends() -> None:
    """FixedWireColumn, VarlenWireColumn, and FallbackWireColumn produce identical bytes in both backends."""
    assert encode_binary_rows(0, [FallbackWireColumn(["a"])]) == b""
    assert encode_binary_rows(3, []) == b""

    writer = BinaryRowWriter(_use_librt=False)
    writer.write_rows(0, [FallbackWireColumn(["a"])])
    writer.write_rows(2, [])
    assert writer.getvalue() == b""

    fixed_data = struct.pack(">ii", 4, 10) + struct.pack(">ii", 4, 20) + struct.pack(">ii", 4, 30)
    fixed_col = FixedWireColumn(fixed_data, stride=8, null_mask=bytes([0, 1, 0]))
    fixed_nonnull = FixedWireColumn(fixed_data, stride=8, null_mask=None)

    var_headers = struct.pack(">iii", 2, 0, 3)
    var_col = VarlenWireColumn(
        headers=var_headers, header_stride=4, offsets=[0, 2, 2, 5], data=b"hiabc", null_mask=None, prefix_byte=-1
    )
    var_prefixed_headers = struct.pack(">iii", 3, 1, 1)
    var_prefixed = VarlenWireColumn(
        headers=var_prefixed_headers,
        header_stride=4,
        offsets=[0, 2, 2, 2],
        data=b"{}",
        null_mask=bytes([0, 1, 0]),
        prefix_byte=1,
    )

    fallback_default = FallbackWireColumn([None, b"raw", {"a": 1}])
    fallback_custom = FallbackWireColumn(
        [bytearray(b"ba"), memoryview(b"mv"), [1, 2]],
        json_encoder=lambda v: bytearray(f"J:{len(v)}".encode()),
        prefix_byte=1,
    )
    fallback_misc = FallbackWireColumn(["", "hi", 42])

    columns = (fixed_col, fixed_nonnull, var_col, var_prefixed, fallback_default, fallback_custom, fallback_misc)
    librt_bytes = encode_binary_rows(3, columns, _use_librt=True)
    bytearray_bytes = encode_binary_rows(3, columns, _use_librt=False)
    assert librt_bytes == bytearray_bytes

    rows = _decode_pgcopy_rows(librt_bytes)
    assert len(rows) == 3
    assert rows[0] == [struct.pack(">i", 10), struct.pack(">i", 10), b"hi", b"\x01{}", None, b"\x01ba", b""]
    assert rows[1] == [None, struct.pack(">i", 20), b"", None, b"raw", b"\x01mv", b"hi"]
    assert rows[2] == [struct.pack(">i", 30), struct.pack(">i", 30), b"abc", b"\x01", b'{"a":1}', b"\x01J:2", b"42"]


def test_wire_native_guard_and_colwise_edge_cases(monkeypatch: pytest.MonkeyPatch) -> None:
    """Interpreted _wire skips _write_rows_librt, chunks large batches, and handles zero-stride and NULL lengths."""
    assert _wire._USE_NATIVE_WIRE is is_compiled()

    zero_stride = FixedWireColumn(b"", stride=0)
    assert encode_binary_rows(3, [zero_stride], _use_librt=False) == struct.pack(">h", 1) * 3

    zero_stride_null = FixedWireColumn(b"", stride=0, null_mask=b"\x00\x01\x00")
    assert encode_binary_rows(3, [zero_stride_null], _use_librt=False) == (
        struct.pack(">h", 1) + struct.pack(">h", 1) + BINARY_NULL_MARKER + struct.pack(">h", 1)
    )

    zero_hdr_stride = VarlenWireColumn(
        headers=b"ignored", header_stride=0, offsets=[0, 2, 4], data=b"abcd", null_mask=b"\x00\x01"
    )
    assert encode_binary_rows(2, [zero_hdr_stride], _use_librt=False) == (
        struct.pack(">h", 1) + b"ab" + struct.pack(">h", 1) + BINARY_NULL_MARKER
    )

    if is_compiled():
        return

    calls: list[int] = []
    real_librt = _wire._write_rows_librt

    def record_librt(writer: Any, num_rows: int, columns: list[Any]) -> None:
        calls.append(num_rows)
        real_librt(writer, num_rows, columns)

    monkeypatch.setattr(_wire, "_write_rows_librt", record_librt)
    fixed = FixedWireColumn(
        b"".join(struct.pack(">ii", 4, i) for i in range(5)), stride=8, null_mask=b"\x00\x01\x00\x00\x01"
    )
    varlen = VarlenWireColumn(
        headers=b"",
        header_stride=0,
        offsets=[0, 1, 3, 6, 6, 8],
        data=b"abcdefgh",
        null_mask=b"\x00\x00\x01\x00\x00",
        prefix_byte=1,
    )
    fallback = FallbackWireColumn(["a", None, {"k": 1}, "d", b"e"])
    cols = (fixed, varlen, fallback)

    default_bytes = encode_binary_rows(5, cols, _use_librt=True)
    writer = BinaryRowWriter(_use_librt=True)
    writer.write_rows(5, cols)
    assert writer.getvalue() == default_bytes
    assert calls == []

    monkeypatch.setattr(_wire, "_COLWISE_CHUNK_ROWS", 2)
    assert encode_binary_rows(5, cols, _use_librt=False) == default_bytes

    varlen_tuple_offsets = VarlenWireColumn(
        headers=b"",
        header_stride=0,
        offsets=cast("Any", (0, 1, 3, 6, 6, 8)),
        data=b"abcdefgh",
        null_mask=b"\x00\x00\x01\x00\x00",
        prefix_byte=1,
    )
    assert encode_binary_rows(5, (fixed, varlen_tuple_offsets, fallback), _use_librt=False) == default_bytes

    if _wire._HAS_LIBRT_VECS:
        from librt.vecs import vec
        from mypy_extensions import i32

        vec_offsets: Any = vec[i32]([0, 1, 3, 6, 6, 8])
        varlen_vec_offsets = VarlenWireColumn(
            headers=b"",
            header_stride=0,
            offsets=vec_offsets,
            data=b"abcdefgh",
            null_mask=b"\x00\x00\x01\x00\x00",
            prefix_byte=1,
        )
        assert encode_binary_rows(5, (fixed, varlen_vec_offsets, fallback), _use_librt=False) == default_bytes

    if _wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS:
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
        assert encode_binary_rows(5, cols, _use_librt=True) == default_bytes
        assert calls == [5]
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", False)

    monkeypatch.setattr(_wire, "_I32_MAX", 4)
    null_oversized = VarlenWireColumn(
        headers=b"", header_stride=0, offsets=[0, 6, 8], data=b"123456ok", null_mask=b"\x01\x00"
    )
    assert _decode_pgcopy_rows(encode_binary_rows(2, [null_oversized], _use_librt=False)) == [[None], [b"ok"]]

    non_null_oversized = VarlenWireColumn(headers=b"", header_stride=0, offsets=[0, 4], data=b"1234", prefix_byte=1)
    with pytest.raises(ValueError, match="signed 32-bit header"):
        encode_binary_rows(1, [non_null_oversized], _use_librt=False)


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_encode_arrow_batch_pg_binary_fast_path_1_all_fixed_types_and_slices() -> None:
    """Fast path 1 encodes all fixed-width scalar types, vectors, extension types, and sliced batches."""
    import numpy as np
    import pyarrow as pa

    from sqlspec.driver._wire_arrow import PG_BINARY_COPY_HEADER, PG_BINARY_COPY_TRAILER, encode_arrow_batch_pg_binary

    class _WrappedInt32Type(pa.ExtensionType):
        def __init__(self) -> None:
            super().__init__(pa.int32(), "test.wrapped_int32")

        def __arrow_ext_serialize__(self) -> bytes:
            return b""

        @classmethod
        def __arrow_ext_deserialize__(cls, storage_type: Any, serialized: bytes) -> "_WrappedInt32Type":
            _ = storage_type, serialized
            return cls()

    f16_vals = pa.array(np.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], dtype=np.float16), type=pa.float16())
    f32_vals = pa.array(np.array([1.5, 2.5, 3.5, 4.5, 5.5, 6.5], dtype=np.float32), type=pa.float32())

    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([True, False, True], type=pa.bool_()),
            pa.array([1, 2, 3], type=pa.int8()),
            pa.array([4, 5, 6], type=pa.uint8()),
            pa.array([7, 8, 9], type=pa.int16()),
            pa.array([10, 11, 12], type=pa.uint16()),
            pa.array([13, 14, 15], type=pa.int32()),
            pa.array([16, 17, 18], type=pa.uint32()),
            pa.array([19, 20, 21], type=pa.int64()),
            pa.array([22, 23, 24], type=pa.uint64()),
            pa.array(np.array([1.0, 2.0, 3.0], dtype=np.float16), type=pa.float16()),
            pa.array([1.25, 2.25, 3.25], type=pa.float32()),
            pa.array([1.5, 2.5, 3.5], type=pa.float64()),
            pa.array([dt.date(2000, 1, 1), dt.date(2000, 1, 2), dt.date(2000, 1, 3)], type=pa.date32()),
            pa.array([dt.date(2000, 1, 1), dt.date(2000, 1, 2), dt.date(2000, 1, 3)], type=pa.date64()),
            pa.array([dt.datetime(2000, 1, 1, 0, 0, 1)] * 3, type=pa.timestamp("us")),
            pa.array([dt.datetime(2000, 1, 1, 0, 0, 1)] * 3, type=pa.timestamp("ms")),
            pa.array([dt.datetime(2000, 1, 1, 0, 0, 1)] * 3, type=pa.timestamp("s")),
            pa.array([dt.datetime(2000, 1, 1, 0, 0, 1)] * 3, type=pa.timestamp("ns")),
            pa.array([b"0123456789abcdef", b"fedcba9876543210", b"aaaaaaaaaaaaaaaa"], type=pa.binary(16)),
            pa.FixedSizeListArray.from_arrays(f32_vals, 2),
            pa.FixedSizeListArray.from_arrays(f16_vals, 2),
        ],
        names=[
            "b",
            "i8",
            "u8",
            "i16",
            "u16",
            "i32",
            "u32",
            "i64",
            "u64",
            "f16",
            "f32",
            "f64",
            "d32",
            "d64",
            "ts_us",
            "ts_ms",
            "ts_s",
            "ts_ns",
            "bin16",
            "vec32",
            "vec16",
        ],
    )

    sliced = batch.slice(1, 2)
    payload = encode_arrow_batch_pg_binary(sliced, include_header=True, include_trailer=True)
    rows = _decode_pgcopy_rows(payload, has_header=True, has_trailer=True)
    assert len(rows) == 2
    assert rows[0][0] == b"\x00"
    assert struct.unpack(">h", rows[0][1] or b"")[0] == 2
    assert struct.unpack(">i", rows[0][12] or b"")[0] == 1
    assert struct.unpack(">i", rows[0][13] or b"")[0] == 1
    assert struct.unpack(">q", rows[0][14] or b"")[0] == 1_000_000
    assert struct.unpack(">q", rows[0][15] or b"")[0] == 1_000_000
    assert struct.unpack(">q", rows[0][16] or b"")[0] == 1_000_000
    assert struct.unpack(">q", rows[0][17] or b"")[0] == 1_000_000
    assert rows[0][18] == b"fedcba9876543210"
    assert struct.unpack(">HHff", rows[0][19] or b"") == (2, 0, 3.5, 4.5)
    assert struct.unpack(">HHee", rows[0][20] or b"") == (2, 0, 3.0, 4.0)

    ext_arr = pa.ExtensionArray.from_storage(_WrappedInt32Type(), pa.array([100, 200, 300], type=pa.int32()))
    ext_batch = pa.RecordBatch.from_arrays([ext_arr], names=["ext"])
    ext_rows = _decode_pgcopy_rows(encode_arrow_batch_pg_binary(ext_batch))
    assert len(ext_rows) == 3
    assert ext_rows[0][0] in {struct.pack(">i", 100), b"100"}

    empty_payload = encode_arrow_batch_pg_binary(batch.slice(0, 0), include_header=True, include_trailer=True)
    assert empty_payload == PG_BINARY_COPY_HEADER + PG_BINARY_COPY_TRAILER
    assert encode_arrow_batch_pg_binary(batch, columns=[]) == b""


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_encode_arrow_batch_pg_binary_fast_path_2_nullable_varlen_vectors_and_fallback() -> None:
    """Fast path 2 encodes nullable scalars, strings, binaries, jsonb, list vectors, and fallback values."""
    import numpy as np
    import pyarrow as pa

    from sqlspec.driver._wire_arrow import (
        _encode_pg_binary_fast_path_1,
        _encode_pg_binary_fast_path_2,
        encode_arrow_batch_pg_binary,
    )

    fsl_f32_nullable = pa.array([[1.0, 2.0], None, [5.0, 6.0]], type=pa.list_(pa.float32(), 2))
    fsl_f16_vals = pa.array(np.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], dtype=np.float16), type=pa.float16())
    fsl_f16_nonnull = pa.FixedSizeListArray.from_arrays(fsl_f16_vals, 2)
    fsl_inner_null = pa.FixedSizeListArray.from_arrays(pa.array([1.0, None, 3.0, 4.0, 5.0, 6.0], type=pa.float32()), 2)
    large_f16_list = pa.array(
        [np.array([1.0, 2.0], dtype=np.float16), None, np.array([3.0], dtype=np.float16)],
        type=pa.large_list(pa.float16()),
    )

    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([True, None, False], type=pa.bool_()),
            pa.array([10, None, 30], type=pa.int32()),
            pa.array(["hello", None, ""], type=pa.string()),
            pa.array(["big", "str", None], type=pa.large_string()),
            pa.array([b"\x01\x02", None, b""], type=pa.binary()),
            pa.array([b"\x03", b"\x04\x05", None], type=pa.large_binary()),
            pa.array(['{"a":1}', None, "[1,2]"], type=pa.string()),
            fsl_f32_nullable,
            fsl_f16_nonnull,
            pa.array([[1.0, 2.0], [], None], type=pa.list_(pa.float32())),
            large_f16_list,
            pa.array([[1, 2], [3], None], type=pa.list_(pa.int32())),
            pa.array([Decimal("12.34"), None, Decimal("56.78")], type=pa.decimal128(10, 2)),
            pa.array([{"x": 1}, None, {"x": 2}], type=pa.struct([("x", pa.int32())])),
        ],
        names=[
            "flag",
            "num",
            "txt",
            "ltxt",
            "bin",
            "lbin",
            "jb_str",
            "vec_fsl_null",
            "vec_fsl_f16",
            "vec_list",
            "vec_large_f16",
            "vec_int_list",
            "dec",
            "jb_struct",
        ],
    )

    payload = encode_arrow_batch_pg_binary(
        batch, vector_columns=frozenset({"vec_int_list"}), jsonb_columns=frozenset({"jb_str", "jb_struct"})
    )
    rows = _decode_pgcopy_rows(payload)
    assert len(rows) == 3
    assert rows[0][0] == b"\x01"
    assert rows[1][0] is None
    assert rows[0][2] == b"hello"
    assert rows[1][2] is None
    assert rows[2][2] == b""
    assert rows[0][6] == b'\x01{"a":1}'
    assert rows[1][6] is None
    assert struct.unpack(">HHff", rows[0][7] or b"") == (2, 0, 1.0, 2.0)
    assert rows[1][7] is None
    assert struct.unpack(">HHee", rows[0][8] or b"") == (2, 0, 1.0, 2.0)
    assert struct.unpack(">HHff", rows[0][9] or b"") == (2, 0, 1.0, 2.0)
    assert struct.unpack(">HH", rows[1][9] or b"") == (0, 0)
    assert rows[2][9] is None
    assert struct.unpack(">HHee", rows[0][10] or b"") == (2, 0, 1.0, 2.0)
    assert rows[1][10] is None
    assert struct.unpack(">HHff", rows[0][11] or b"") == (2, 0, 1.0, 2.0)
    assert rows[0][12] == b"12.34"
    assert rows[1][12] is None
    assert rows[0][13] == b'\x01{"x":1}'

    inner_null_batch = pa.RecordBatch.from_arrays([fsl_inner_null], names=["v"])
    assert _encode_pg_binary_fast_path_1(inner_null_batch, ["v"], frozenset()) is None

    jsonb_only_batch = pa.RecordBatch.from_arrays([pa.array([1, 2], type=pa.int32())], names=["j"])
    assert _encode_pg_binary_fast_path_1(jsonb_only_batch, ["j"], frozenset({"j"})) is None

    table_chunked = pa.table([pa.chunked_array([[1, 2], [3]])], names=["a"])
    fp1_chunked = _encode_pg_binary_fast_path_1(cast("Any", table_chunked), ["a"], frozenset())
    assert fp1_chunked is not None
    assert _decode_pgcopy_rows(fp1_chunked) == [[struct.pack(">q", 1)], [struct.pack(">q", 2)], [struct.pack(">q", 3)]]

    fp2_chunked = _encode_pg_binary_fast_path_2(
        cast("Any", table_chunked), ["a"], frozenset(), frozenset(), _use_librt=False
    )
    assert fp2_chunked == fp1_chunked


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_resolve_json_bytes_encoder_handles_bytes_bytearray_and_str(monkeypatch: pytest.MonkeyPatch) -> None:
    """_resolve_json_bytes_encoder normalizes bytes, bytearray, and str serializer return types."""
    from sqlspec.driver._wire_arrow import _resolve_json_bytes_encoder
    from sqlspec.utils.serializers import _json as serializers_json

    for fake_return, expected in [
        (b'{"k":1}', b'{"k":1}'),
        (bytearray(b'{"k":2}'), b'{"k":2}'),
        ('{"k":3}', b'{"k":3}'),
    ]:
        monkeypatch.setattr(serializers_json, "to_json", lambda _val, as_bytes=True, _ret=fake_return: _ret)
        encoder = _resolve_json_bytes_encoder()
        assert encoder({"k": 1}) == expected


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
async def test_iter_pgcopy_binary_chunks_sync_and_async_sources_metrics_and_chunking() -> None:
    """iter_pgcopy_binary_chunks and async variant stream Table, RecordBatch iterator, empty batches, and metrics."""
    import pyarrow as pa

    from sqlspec.driver._wire_arrow import iter_pgcopy_binary_chunks, iter_pgcopy_binary_chunks_async

    table = pa.table({"id": [1, 2, 3, 4], "name": ["a", "b", "c", "d"]})
    metrics_sync: dict[str, int] = {}
    sync_chunks = list(iter_pgcopy_binary_chunks(table, batch_size=2, chunk_bytes=16, metrics=metrics_sync))
    assert len(sync_chunks) >= 2
    assert metrics_sync["rows_processed"] == 4
    assert metrics_sync["bytes_processed"] > 0

    sync_payload = b"".join(sync_chunks)
    rows = _decode_pgcopy_rows(sync_payload, has_header=True, has_trailer=True)
    assert len(rows) == 4
    assert [struct.unpack(">q", row[0] or b"")[0] for row in rows] == [1, 2, 3, 4]
    assert [row[1] for row in rows] == [b"a", b"b", b"c", b"d"]

    async_chunks = [
        chunk async for chunk in iter_pgcopy_binary_chunks_async(table, batch_size=2, chunk_bytes=16, metrics=None)
    ]
    assert b"".join(async_chunks) == sync_payload

    empty_batch = pa.RecordBatch.from_arrays(
        [pa.array([], type=pa.int64()), pa.array([], type=pa.string())], names=["id", "name"]
    )
    iter_batches = iter([empty_batch, *table.to_batches(max_chunksize=2)])
    iter_chunks = list(iter_pgcopy_binary_chunks(iter_batches, columns=["name", "id"], chunk_bytes=1024))
    iter_rows = _decode_pgcopy_rows(b"".join(iter_chunks), has_header=True, has_trailer=True)
    assert [(row[0], struct.unpack(">q", row[1] or b"")[0]) for row in iter_rows] == [
        (b"a", 1),
        (b"b", 2),
        (b"c", 3),
        (b"d", 4),
    ]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
@pytest.mark.parametrize("kind", ["fixed_f32", "fixed_f16", "list_f32", "large_list_f16"])
def test_encode_arrow_batch_pg_binary_rejects_inner_null_vector_elements(kind: str) -> None:
    """PGCOPY encoding rejects inner NULL vector elements with ValueError instead of writing IEEE NaN."""
    import numpy as np
    import pyarrow as pa

    from sqlspec.driver._wire_arrow import encode_arrow_batch_pg_binary

    if kind == "fixed_f32":
        arr: Any = pa.FixedSizeListArray.from_arrays(pa.array([1.0, None, 3.0, 4.0], type=pa.float32()), 2)
    elif kind == "fixed_f16":
        arr = pa.FixedSizeListArray.from_arrays(
            pa.array([np.float16(1.0), None, np.float16(3.0), np.float16(4.0)], type=pa.float16()), 2
        )
    elif kind == "list_f32":
        arr = pa.array([[1.0, None], [3.0]], type=pa.list_(pa.float32()))
    else:
        arr = pa.array([[np.float16(1.0), None], [np.float16(3.0)]], type=pa.large_list(pa.float16()))

    batch = pa.RecordBatch.from_arrays([arr], names=["v"])
    with pytest.raises(ValueError, match="NULL element"):
        encode_arrow_batch_pg_binary(batch)


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow required")
def test_encode_arrow_batch_pg_binary_ignores_inner_null_outside_list_slice() -> None:
    """Sliced variable-length vector lists ignore inner NULL elements outside the active slice."""
    import pyarrow as pa

    from sqlspec.driver._wire_arrow import encode_arrow_batch_pg_binary

    batch = pa.RecordBatch.from_arrays([pa.array([[1.0, None], [2.0, 3.0]], type=pa.list_(pa.float32()))], names=["v"])
    rows = _decode_pgcopy_rows(encode_arrow_batch_pg_binary(batch.slice(1, 1)))
    assert len(rows) == 1
    assert struct.unpack(">HHff", rows[0][0] or b"") == (2, 0, 2.0, 3.0)
