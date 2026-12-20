# pyright: reportPrivateUsage=false
"""Unit tests for vectorized PGCOPY binary encoding and streaming COPY across PostgreSQL & CockroachDB drivers."""

import datetime as dt
import struct
import uuid
from types import SimpleNamespace
from typing import Any, Self, cast

import numpy as np
import pyarrow as pa
import pytest

from sqlspec.adapters.asyncpg import AsyncpgDriver
from sqlspec.adapters.asyncpg import default_statement_config as asyncpg_statement_config
from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgDriver
from sqlspec.adapters.cockroach_psycopg import CockroachPsycopgAsyncDriver, CockroachPsycopgSyncDriver
from sqlspec.adapters.cockroach_psycopg.core import build_copy_from_command as crdb_build_copy_from_command
from sqlspec.adapters.psqlpy import PsqlpyDriver
from sqlspec.adapters.psqlpy import default_statement_config as psqlpy_statement_config
from sqlspec.adapters.psycopg import PsycopgAsyncDriver, PsycopgSyncDriver
from sqlspec.adapters.psycopg import default_statement_config as psycopg_statement_config
from sqlspec.adapters.psycopg.core import build_copy_from_command as pg_build_copy_from_command
from sqlspec.driver import _wire, _wire_arrow
from sqlspec.driver._wire import (
    BINARY_NULL_MARKER,
    BinaryRowWriter,
    FallbackWireColumn,
    FixedWireColumn,
    VarlenWireColumn,
    encode_binary_rows,
)
from sqlspec.driver._wire_arrow import (
    PG_BINARY_COPY_HEADER,
    PG_BINARY_COPY_TRAILER,
    _build_pg_column_spec,
    _encode_pg_binary_fast_path_2,
    encode_arrow_batch_pg_binary,
    iter_pgcopy_binary_chunks,
)
from tests.conftest import is_compiled

_CAPS: dict[str, Any] = {
    "arrow_export_enabled": True,
    "arrow_import_enabled": True,
    "parquet_export_enabled": True,
    "parquet_import_enabled": True,
    "partition_strategies": ["fixed"],
}
PG_JSONB_VERSION_BYTE = 1


def test_pg_binary_copy_constants() -> None:
    """PGCOPY binary header and trailer match the PostgreSQL wire specification."""
    assert len(PG_BINARY_COPY_HEADER) == 19
    assert PG_BINARY_COPY_HEADER[:11] == b"PGCOPY\n\xff\r\n\x00"
    assert PG_BINARY_COPY_HEADER[11:15] == b"\x00\x00\x00\x00"
    assert PG_BINARY_COPY_HEADER[15:19] == b"\x00\x00\x00\x00"
    assert PG_BINARY_COPY_TRAILER == b"\xff\xff"
    assert BINARY_NULL_MARKER == b"\xff\xff\xff\xff"


def test_encode_arrow_batch_pg_binary_fast_path_1_fixed_width_and_pgvector() -> None:
    """Fast Path 1 packs non-null fixed-width and FixedSizeList vector columns via structured NumPy dtype."""
    uid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([True, False], type=pa.bool_()),
            pa.array([10, -20], type=pa.int16()),
            pa.array([1000, -2000], type=pa.int32()),
            pa.array([100_000, -200_000], type=pa.int64()),
            pa.array([1.5, -2.5], type=pa.float32()),
            pa.array([3.125, -6.25], type=pa.float64()),
            pa.array([dt.date(2000, 1, 1), dt.date(2000, 1, 3)], type=pa.date32()),
            pa.array(
                [dt.datetime(2000, 1, 1, 0, 0, 0, tzinfo=dt.UTC), dt.datetime(2000, 1, 1, 0, 0, 2, tzinfo=dt.UTC)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            pa.array([uid.bytes, uid.bytes], type=pa.binary(16)),
            pa.FixedSizeListArray.from_arrays(pa.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], type=pa.float32()), 3),
            pa.FixedSizeListArray.from_arrays(
                pa.array([np.float16(0.5), np.float16(1.5), np.float16(2.5), np.float16(3.5)], type=pa.float16()), 2
            ),
        ],
        names=["flag", "i16", "i32", "i64", "f32", "f64", "dt", "ts", "uid", "vec_f32", "vec_f16"],
    )

    payload = encode_arrow_batch_pg_binary(batch, include_header=True, include_trailer=True)
    assert payload.startswith(PG_BINARY_COPY_HEADER)
    assert payload.endswith(PG_BINARY_COPY_TRAILER)

    body = payload[len(PG_BINARY_COPY_HEADER) : -len(PG_BINARY_COPY_TRAILER)]
    expected_row_0 = b"".join([
        struct.pack(">h", 11),
        struct.pack(">iB", 1, 1),
        struct.pack(">ih", 2, 10),
        struct.pack(">ii", 4, 1000),
        struct.pack(">iq", 8, 100_000),
        struct.pack(">if", 4, 1.5),
        struct.pack(">id", 8, 3.125),
        struct.pack(">ii", 4, 0),
        struct.pack(">iq", 8, 0),
        struct.pack(">i16s", 16, uid.bytes),
        struct.pack(">iHH3f", 16, 3, 0, 1.0, 2.0, 3.0),
        struct.pack(">iHH2e", 8, 2, 0, 0.5, 1.5),
    ])
    expected_row_1 = b"".join([
        struct.pack(">h", 11),
        struct.pack(">iB", 1, 0),
        struct.pack(">ih", 2, -20),
        struct.pack(">ii", 4, -2000),
        struct.pack(">iq", 8, -200_000),
        struct.pack(">if", 4, -2.5),
        struct.pack(">id", 8, -6.25),
        struct.pack(">ii", 4, 2),
        struct.pack(">iq", 8, 2_000_000),
        struct.pack(">i16s", 16, uid.bytes),
        struct.pack(">iHH3f", 16, 3, 0, 4.0, 5.0, 6.0),
        struct.pack(">iHH2e", 8, 2, 0, 2.5, 3.5),
    ])
    assert body == expected_row_0 + expected_row_1


def test_encode_arrow_batch_pg_binary_fast_path_2_variable_width_jsonb_and_nulls() -> None:
    """Fast Path 2 slices Arrow UTF-8/binary buffers, prepends jsonb version byte, and writes -1 for NULLs."""
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([1, None, 3], type=pa.int64()),
            pa.array(["alpha", None, "gamma"], type=pa.string()),
            pa.array(['{"a":1}', None, '{"b":2}'], type=pa.string()),
            pa.array([[1.0, 2.0], None, [3.0, 4.0]], type=pa.list_(pa.float32())),
        ],
        names=["id", "label", "payload", "embedding"],
    )

    payload = encode_arrow_batch_pg_binary(
        batch,
        jsonb_columns=frozenset({"payload"}),
        vector_columns=frozenset({"embedding"}),
        include_header=False,
        include_trailer=False,
    )

    expected_row_0 = b"".join([
        struct.pack(">h", 4),
        struct.pack(">iq", 8, 1),
        struct.pack(">i5s", 5, b"alpha"),
        struct.pack(">iB7s", 8, 1, b'{"a":1}'),
        struct.pack(">iHH2f", 12, 2, 0, 1.0, 2.0),
    ])
    expected_row_1 = b"".join([
        struct.pack(">h", 4),
        struct.pack(">i", -1),
        struct.pack(">i", -1),
        struct.pack(">i", -1),
        struct.pack(">i", -1),
    ])
    expected_row_2 = b"".join([
        struct.pack(">h", 4),
        struct.pack(">iq", 8, 3),
        struct.pack(">i5s", 5, b"gamma"),
        struct.pack(">iB7s", 8, 1, b'{"b":2}'),
        struct.pack(">iHH2f", 12, 2, 0, 3.0, 4.0),
    ])
    assert payload == expected_row_0 + expected_row_1 + expected_row_2


def test_iter_pgcopy_binary_chunks_streams_reader_batches() -> None:
    """iter_pgcopy_binary_chunks emits header, batch payloads, and trailer across RecordBatchReader."""
    schema = pa.schema(cast("Any", [("id", pa.int64()), ("name", pa.string())]))
    batches = [
        pa.RecordBatch.from_pydict({"id": [1, 2], "name": ["a", "b"]}, schema=schema),
        pa.RecordBatch.from_pydict({"id": [3, 4], "name": ["c", "d"]}, schema=schema),
    ]
    reader = pa.RecordBatchReader.from_batches(schema, batches)

    chunks = list(iter_pgcopy_binary_chunks(reader, chunk_bytes=16))
    combined = b"".join(chunks)

    assert combined.startswith(PG_BINARY_COPY_HEADER)
    assert combined.endswith(PG_BINARY_COPY_TRAILER)
    assert len(chunks) >= 2


def test_build_copy_from_command_supports_binary_and_text_modes() -> None:
    """psycopg and cockroach_psycopg build_copy_from_command emit FORMAT BINARY when binary=True."""
    pg_bin = pg_build_copy_from_command("public.items", ["id", "name"], binary=True)
    pg_txt = pg_build_copy_from_command("public.items", ["id", "name"], binary=False)
    crdb_bin = crdb_build_copy_from_command("public.items", ["id", "name"], binary=True)

    assert "WITH (FORMAT BINARY)" in repr(pg_bin)
    assert "WITH (FORMAT BINARY)" not in repr(pg_txt)
    assert "WITH (FORMAT BINARY)" in repr(crdb_bin)


class _DummyPsycopgCopy:
    def __init__(self, writes: list[bytes], rows: list[tuple[Any, ...]]) -> None:
        self._writes = writes
        self._rows = rows

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: Any) -> None:
        return None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_args: Any) -> None:
        return None

    def write(self, data: bytes) -> None:
        self._writes.append(bytes(data))

    def write_row(self, row: tuple[Any, ...]) -> None:
        self._rows.append(tuple(row))


class _DummyPsycopgAsyncCopy:
    def __init__(self, writes: list[bytes], rows: list[tuple[Any, ...]]) -> None:
        self._writes = writes
        self._rows = rows

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_args: Any) -> None:
        return None

    async def write(self, data: bytes) -> None:
        self._writes.append(bytes(data))

    async def write_row(self, row: tuple[Any, ...]) -> None:
        self._rows.append(tuple(row))


class _DummyPsycopgSyncCursor:
    def __init__(self, conn: "_DummyPsycopgSyncConn") -> None:
        self._conn = conn

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: Any) -> None:
        return None

    def execute(self, sql: Any) -> None:
        self._conn.executed.append(sql)

    def copy(self, sql: Any) -> _DummyPsycopgCopy:
        self._conn.copy_sqls.append(sql)
        return _DummyPsycopgCopy(self._conn.binary_writes, self._conn.row_writes)


class _DummyPsycopgSyncConn:
    def __init__(self) -> None:
        self.executed: list[Any] = []
        self.copy_sqls: list[Any] = []
        self.binary_writes: list[bytes] = []
        self.row_writes: list[tuple[Any, ...]] = []
        self.info = SimpleNamespace(transaction_status=0)

    def cursor(self) -> _DummyPsycopgSyncCursor:
        return _DummyPsycopgSyncCursor(self)


class _DummyPsycopgAsyncCursor:
    def __init__(self, conn: "_DummyPsycopgAsyncConn") -> None:
        self._conn = conn

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_args: Any) -> None:
        return None

    async def execute(self, sql: Any) -> None:
        self._conn.executed.append(sql)

    def copy(self, sql: Any) -> _DummyPsycopgAsyncCopy:
        self._conn.copy_sqls.append(sql)
        return _DummyPsycopgAsyncCopy(self._conn.binary_writes, self._conn.row_writes)


class _DummyPsycopgAsyncConn:
    def __init__(self) -> None:
        self.executed: list[Any] = []
        self.copy_sqls: list[Any] = []
        self.binary_writes: list[bytes] = []
        self.row_writes: list[tuple[Any, ...]] = []
        self.info = SimpleNamespace(transaction_status=0)

    def cursor(self) -> _DummyPsycopgAsyncCursor:
        return _DummyPsycopgAsyncCursor(self)


def test_psycopg_and_cockroach_sync_load_from_arrow_streams_binary_copy() -> None:
    """PsycopgSyncDriver and CockroachPsycopgSyncDriver stream RecordBatchReader via binary COPY."""
    schema = pa.schema(cast("Any", [("id", pa.int64()), ("label", pa.string())]))
    for driver_cls in (PsycopgSyncDriver, CockroachPsycopgSyncDriver):
        conn = _DummyPsycopgSyncConn()
        driver = driver_cls(
            connection=cast("Any", conn),
            statement_config=psycopg_statement_config,
            driver_features={"storage_capabilities": _CAPS, "enable_pgcopy_binary": True},
        )
        reader = pa.RecordBatchReader.from_batches(
            schema,
            [
                pa.RecordBatch.from_pydict({"id": [1, 2], "label": ["a", "b"]}, schema=schema),
                pa.RecordBatch.from_pydict({"id": [3], "label": ["c"]}, schema=schema),
            ],
        )
        job = driver.load_from_arrow("public.items", reader)

        assert job.telemetry["rows_processed"] == 3
        assert len(conn.copy_sqls) == 1
        assert "WITH (FORMAT BINARY)" in repr(conn.copy_sqls[0])
        combined = b"".join(conn.binary_writes)
        assert combined.startswith(PG_BINARY_COPY_HEADER)
        assert combined.endswith(PG_BINARY_COPY_TRAILER)
        assert conn.row_writes == []


async def test_psycopg_and_cockroach_async_load_from_arrow_streams_binary_copy() -> None:
    """PsycopgAsyncDriver and CockroachPsycopgAsyncDriver stream RecordBatchReader via async binary COPY."""
    schema = pa.schema(cast("Any", [("id", pa.int64()), ("label", pa.string())]))
    for driver_cls in (PsycopgAsyncDriver, CockroachPsycopgAsyncDriver):
        conn = _DummyPsycopgAsyncConn()
        driver = driver_cls(
            connection=cast("Any", conn),
            statement_config=psycopg_statement_config,
            driver_features={"storage_capabilities": _CAPS, "enable_pgcopy_binary": True},
        )
        reader = pa.RecordBatchReader.from_batches(
            schema, [pa.RecordBatch.from_pydict({"id": [10, 20], "label": ["x", "y"]}, schema=schema)]
        )
        job = await driver.load_from_arrow("public.items", reader)

        assert job.telemetry["rows_processed"] == 2
        assert len(conn.copy_sqls) == 1
        assert "WITH (FORMAT BINARY)" in repr(conn.copy_sqls[0])
        combined = b"".join(conn.binary_writes)
        assert combined.startswith(PG_BINARY_COPY_HEADER)
        assert combined.endswith(PG_BINARY_COPY_TRAILER)


class _DummyAsyncpgBinaryConn:
    def __init__(self) -> None:
        self.copy_to_table_calls: list[dict[str, Any]] = []
        self.chunks: list[bytes] = []

    async def copy_to_table(
        self,
        table_name: str,
        *,
        source: Any,
        columns: list[str] | None = None,
        schema_name: str | None = None,
        format: str | None = None,
    ) -> None:
        async for chunk in source:
            self.chunks.append(bytes(chunk))
        self.copy_to_table_calls.append({
            "table_name": table_name,
            "columns": columns,
            "schema_name": schema_name,
            "format": format,
        })


async def test_asyncpg_and_cockroach_asyncpg_load_from_arrow_streams_binary_copy() -> None:
    """AsyncpgDriver and CockroachAsyncpgDriver stream RecordBatchReader into copy_to_table(format='binary')."""
    schema = pa.schema([("id", pa.int64()), ("vec", pa.list_(pa.float32(), 2))])
    for driver_cls in (AsyncpgDriver, CockroachAsyncpgDriver):
        conn = _DummyAsyncpgBinaryConn()
        driver = driver_cls(
            connection=cast("Any", conn),
            statement_config=asyncpg_statement_config,
            driver_features={"storage_capabilities": _CAPS, "enable_pgcopy_binary": True},
        )
        batch = pa.RecordBatch.from_arrays(
            [
                pa.array([1, 2], type=pa.int64()),
                pa.FixedSizeListArray.from_arrays(pa.array([1.0, 2.0, 3.0, 4.0], type=pa.float32()), 2),
            ],
            schema=schema,
        )
        reader = pa.RecordBatchReader.from_batches(schema, [batch])
        job = await driver.load_from_arrow("analytics.embeddings", reader)

        assert job.telemetry["rows_processed"] == 2
        assert len(conn.copy_to_table_calls) == 1
        assert conn.copy_to_table_calls[0] == {
            "table_name": "embeddings",
            "columns": ["id", "vec"],
            "schema_name": "analytics",
            "format": "binary",
        }
        combined = b"".join(conn.chunks)
        assert combined.startswith(PG_BINARY_COPY_HEADER)
        assert combined.endswith(PG_BINARY_COPY_TRAILER)


class _DummyPsqlpyBinaryConn:
    def __init__(self) -> None:
        self.binary_calls: list[dict[str, Any]] = []

    async def binary_copy_to_table(
        self, source: bytes, table_name: str, *, columns: list[str] | None = None, schema_name: str | None = None
    ) -> int:
        self.binary_calls.append({
            "source": bytes(source),
            "table_name": table_name,
            "columns": columns,
            "schema_name": schema_name,
        })
        return 2

    async def fetch(self, _sql: str, _params: Any = None) -> Any:
        return SimpleNamespace(result=list)


async def test_psqlpy_load_from_arrow_supports_binary_copy_to_table() -> None:
    """PsqlpyDriver streams PGCOPY binary payloads to binary_copy_to_table when enable_pgcopy_binary=True."""
    schema = pa.schema(cast("Any", [("id", pa.int64()), ("name", pa.string())]))
    reader = pa.RecordBatchReader.from_batches(
        schema, [pa.RecordBatch.from_pydict({"id": [1, 2], "name": ["alpha", "beta"]}, schema=schema)]
    )
    conn = _DummyPsqlpyBinaryConn()
    driver = PsqlpyDriver(
        connection=cast("Any", conn),
        statement_config=psqlpy_statement_config,
        driver_features={"storage_capabilities": _CAPS, "enable_pgcopy_binary": True},
    )

    job = await driver.load_from_arrow("public.items", reader)

    assert job.telemetry["rows_processed"] == 2
    assert len(conn.binary_calls) == 1
    assert conn.binary_calls[0]["table_name"] == "items"
    assert conn.binary_calls[0]["columns"] == ["id", "name"]
    assert conn.binary_calls[0]["source"].startswith(PG_BINARY_COPY_HEADER)
    assert conn.binary_calls[0]["source"].endswith(PG_BINARY_COPY_TRAILER)


def _decode_pgcopy_rows(payload: bytes) -> list[list[bytes | None]]:
    """Decode raw PostgreSQL COPY BINARY row bytes (without header/trailer) into cell byte lists."""
    rows: list[list[bytes | None]] = []
    pos = 0
    total = len(payload)
    while pos < total:
        (num_cols,) = struct.unpack_from(">h", payload, pos)
        pos += 2
        row: list[bytes | None] = []
        for _ in range(num_cols):
            (field_len,) = struct.unpack_from(">i", payload, pos)
            pos += 4
            if field_len == -1:
                row.append(None)
            else:
                row.append(payload[pos : pos + field_len])
                pos += field_len
        rows.append(row)
    return rows


def _build_pgcopy_parity_case(case_name: str) -> tuple[pa.RecordBatch, frozenset[str], frozenset[str], bytes]:
    """Construct an Arrow RecordBatch and its exact expected PostgreSQL COPY BINARY wire bytes."""
    if case_name == "nulls_and_ints":
        batch = pa.RecordBatch.from_arrays(
            [
                pa.array([None, -12, 34], type=pa.int16()),
                pa.array([100, None, -200], type=pa.int32()),
                pa.array([None, None, 9_000_000_000], type=pa.int64()),
                pa.array([None, None, None], type=pa.null()),
            ],
            names=["i16", "i32", "i64", "all_null"],
        )
        expected = b"".join([
            struct.pack(">h", 4),
            BINARY_NULL_MARKER,
            struct.pack(">ii", 4, 100),
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            struct.pack(">h", 4),
            struct.pack(">ih", 2, -12),
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            struct.pack(">h", 4),
            struct.pack(">ih", 2, 34),
            struct.pack(">ii", 4, -200),
            struct.pack(">iq", 8, 9_000_000_000),
            BINARY_NULL_MARKER,
        ])
        return batch, frozenset(), frozenset(), expected

    if case_name == "floats_and_strings":
        batch = pa.RecordBatch.from_arrays(
            [
                pa.array([1.25, None, -3.5], type=pa.float32()),
                pa.array([None, 6.5, 0.0], type=pa.float64()),
                pa.array(["", "héllo", None], type=pa.string()),
                pa.array([b"\x00\x01", None, b""], type=pa.large_binary()),
            ],
            names=["f32", "f64", "txt", "blob"],
        )
        utf8_hello = "héllo".encode()
        expected = b"".join([
            struct.pack(">h", 4),
            struct.pack(">if", 4, 1.25),
            BINARY_NULL_MARKER,
            struct.pack(">i", 0),
            struct.pack(">i2s", 2, b"\x00\x01"),
            struct.pack(">h", 4),
            BINARY_NULL_MARKER,
            struct.pack(">id", 8, 6.5),
            struct.pack(">i", len(utf8_hello)),
            utf8_hello,
            BINARY_NULL_MARKER,
            struct.pack(">h", 4),
            struct.pack(">if", 4, -3.5),
            struct.pack(">id", 8, 0.0),
            BINARY_NULL_MARKER,
            struct.pack(">i", 0),
        ])
        return batch, frozenset(), frozenset(), expected

    if case_name == "json_and_jsonb":
        struct_type = pa.struct([("k", pa.string()), ("n", pa.int64())])
        batch = pa.RecordBatch.from_arrays(
            [
                pa.array(['{"raw":true}', "", None], type=pa.string()),
                pa.array([{"k": "a", "n": 1}, None, {"k": "b", "n": 2}], type=struct_type),
                pa.array([{"k": "x", "n": 9}, None, {"k": "y", "n": 10}], type=struct_type),
            ],
            names=["jsonb_str", "json_struct", "jsonb_struct"],
        )
        expected = b"".join([
            struct.pack(">h", 3),
            struct.pack(">iB12s", 13, PG_JSONB_VERSION_BYTE, b'{"raw":true}'),
            struct.pack(">i15s", 15, b'{"k":"a","n":1}'),
            struct.pack(">iB15s", 16, PG_JSONB_VERSION_BYTE, b'{"k":"x","n":9}'),
            struct.pack(">h", 3),
            struct.pack(">iB", 1, PG_JSONB_VERSION_BYTE),
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            struct.pack(">h", 3),
            BINARY_NULL_MARKER,
            struct.pack(">i15s", 15, b'{"k":"b","n":2}'),
            struct.pack(">iB16s", 17, PG_JSONB_VERSION_BYTE, b'{"k":"y","n":10}'),
        ])
        return batch, frozenset(), frozenset({"jsonb_str", "jsonb_struct"}), expected

    if case_name == "vectors_fixed_and_variable":
        batch = pa.RecordBatch.from_arrays(
            [
                pa.array([[1.0, 2.0], None, [3.0, 4.0]], type=pa.list_(pa.float32(), 2)),
                pa.array([[0.5, 1.5], None, [2.5]], type=pa.list_(pa.float32())),
                pa.array(
                    [[np.float16(1.0)], None, [np.float16(2.0), np.float16(3.0)]], type=pa.large_list(pa.float16())
                ),
            ],
            names=["fixed_vec", "var_f32", "var_f16"],
        )
        expected = b"".join([
            struct.pack(">h", 3),
            struct.pack(">iHH2f", 12, 2, 0, 1.0, 2.0),
            struct.pack(">iHH2f", 12, 2, 0, 0.5, 1.5),
            struct.pack(">iHH1e", 6, 1, 0, 1.0),
            struct.pack(">h", 3),
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            struct.pack(">h", 3),
            struct.pack(">iHH2f", 12, 2, 0, 3.0, 4.0),
            struct.pack(">iHH1f", 8, 1, 0, 2.5),
            struct.pack(">iHH2e", 8, 2, 0, 2.0, 3.0),
        ])
        return batch, frozenset({"var_f32", "var_f16"}), frozenset(), expected

    if case_name == "sliced_batch":
        full_batch = pa.RecordBatch.from_arrays(
            [
                pa.array([0, 10, None, 30], type=pa.int64()),
                pa.array(["drop", "keep", None, "tail"], type=pa.string()),
                pa.array([[9.0], [1.0, 2.0], None, [3.0]], type=pa.list_(pa.float32())),
            ],
            names=["id", "label", "vec"],
        )
        batch = full_batch.slice(1, 3)
        expected = b"".join([
            struct.pack(">h", 3),
            struct.pack(">iq", 8, 10),
            struct.pack(">i4s", 4, b"keep"),
            struct.pack(">iHH2f", 12, 2, 0, 1.0, 2.0),
            struct.pack(">h", 3),
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            BINARY_NULL_MARKER,
            struct.pack(">h", 3),
            struct.pack(">iq", 8, 30),
            struct.pack(">i4s", 4, b"tail"),
            struct.pack(">iHH1f", 8, 1, 0, 3.0),
        ])
        return batch, frozenset({"vec"}), frozenset(), expected

    empty_batch = pa.RecordBatch.from_arrays(
        [pa.array([], type=pa.int64()), pa.array([], type=pa.string())], names=["id", "name"]
    )
    return empty_batch, frozenset(), frozenset(), b""


@pytest.mark.parametrize(
    "case_name",
    [
        "nulls_and_ints",
        "floats_and_strings",
        "json_and_jsonb",
        "vectors_fixed_and_variable",
        "sliced_batch",
        "empty_batch",
    ],
)
def test_pgcopy_binary_librt_and_bytearray_paths_are_byte_identical(
    case_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """BytesWriter and pure-Python bytearray paths emit identical PostgreSQL COPY BINARY payloads."""
    batch, vector_cols, jsonb_cols, expected = _build_pgcopy_parity_case(case_name)
    columns = list(batch.schema.names)

    librt_bytes = _encode_pg_binary_fast_path_2(batch, columns, vector_cols, jsonb_cols, _use_librt=True)
    bytearray_bytes = _encode_pg_binary_fast_path_2(batch, columns, vector_cols, jsonb_cols, _use_librt=False)
    public_bytes = encode_arrow_batch_pg_binary(
        batch, vector_columns=vector_cols, jsonb_columns=jsonb_cols, include_header=False, include_trailer=False
    )

    assert librt_bytes == expected
    assert bytearray_bytes == expected
    assert public_bytes == expected
    assert _decode_pgcopy_rows(librt_bytes) == _decode_pgcopy_rows(bytearray_bytes)

    if not is_compiled():
        if _wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS:
            with monkeypatch.context() as mp:
                mp.setattr(_wire, "_USE_NATIVE_WIRE", True)
                native_bytes = _encode_pg_binary_fast_path_2(batch, columns, vector_cols, jsonb_cols, _use_librt=True)
                assert native_bytes == expected
                librt_calls: list[int] = []
                real_librt = _wire._write_rows_librt

                def record_librt(writer: Any, num_rows: int, cols: list[Any]) -> None:
                    librt_calls.append(num_rows)
                    real_librt(writer, num_rows, cols)

                mp.setattr(_wire, "_write_rows_librt", record_librt)
                mp.setattr(_wire, "_HAS_LIBRT_STRINGS", False)
                assert not BinaryRowWriter().uses_librt
                fallback_when_unavailable = encode_arrow_batch_pg_binary(
                    batch,
                    vector_columns=vector_cols,
                    jsonb_columns=jsonb_cols,
                    include_header=False,
                    include_trailer=False,
                )
                assert fallback_when_unavailable == expected
                assert librt_calls == []
        else:
            monkeypatch.setattr(_wire, "_HAS_LIBRT_STRINGS", False)
            assert not BinaryRowWriter().uses_librt
            fallback_when_unavailable = encode_arrow_batch_pg_binary(
                batch, vector_columns=vector_cols, jsonb_columns=jsonb_cols, include_header=False, include_trailer=False
            )
            assert fallback_when_unavailable == expected


@pytest.mark.parametrize("use_librt", [True, False])
def test_pgcopy_binary_writer_handles_buffer_views_append_byte_and_columns(use_librt: bool) -> None:
    """BinaryRowWriter handles buffer views, single bytes, and optional prefix bytes across backends."""
    writer = BinaryRowWriter(_use_librt=use_librt)
    assert writer.uses_librt is (use_librt and _wire._HAS_LIBRT_STRINGS)

    writer.write_row_header(4)
    writer.write_null()
    writer.write_field(memoryview(b"test-token-placeholder"))
    writer.write_prefixed_field(b"raw")
    writer.write_prefixed_field(bytearray(b'{"k":1}'), prefix_byte=1)
    writer.write_raw(memoryview(struct.pack(">i", 1)))
    writer.append_byte(0x2A)

    expected = b"".join([
        struct.pack(">h", 4),
        BINARY_NULL_MARKER,
        struct.pack(">i22s", 22, b"test-token-placeholder"),
        struct.pack(">i3s", 3, b"raw"),
        struct.pack(">iB7s", 8, 1, b'{"k":1}'),
        struct.pack(">iB", 1, 0x2A),
    ])
    assert writer.getvalue() == expected


@pytest.mark.parametrize("use_librt", [True, False])
@pytest.mark.parametrize("bad_count", [-32769, 32768])
def test_binary_row_writer_rejects_out_of_range_column_count(use_librt: bool, bad_count: int) -> None:
    """Both writer backends raise ValueError for column counts outside signed 16-bit range."""
    writer = BinaryRowWriter(_use_librt=use_librt)
    with pytest.raises(ValueError, match="signed 16-bit header"):
        writer.write_row_header(bad_count)
    assert writer.getvalue() == b""


@pytest.mark.parametrize("use_librt", [True, False])
@pytest.mark.parametrize("bad_prefix", [-2, 256])
def test_binary_row_writer_rejects_invalid_prefix_byte_without_corrupting_buffer(
    use_librt: bool, bad_prefix: int
) -> None:
    """Invalid prefix_byte raises ValueError before any bytes are written to the stream."""
    writer = BinaryRowWriter(_use_librt=use_librt)
    writer.write_row_header(1)
    before = writer.getvalue()
    with pytest.raises(ValueError, match="prefix_byte"):
        writer.write_prefixed_field(b"abc", prefix_byte=bad_prefix)
    assert writer.getvalue() == before


@pytest.mark.parametrize("bad_prefix", [-2, 256])
def test_wire_columns_reject_invalid_prefix_byte(bad_prefix: int) -> None:
    """VarlenWireColumn and FallbackWireColumn validate prefix_byte on construction."""
    with pytest.raises(ValueError, match="prefix_byte"):
        VarlenWireColumn(headers=b"", header_stride=4, offsets=[0], data=b"", prefix_byte=bad_prefix)
    with pytest.raises(ValueError, match="prefix_byte"):
        FallbackWireColumn(values=[], prefix_byte=bad_prefix)


@pytest.mark.parametrize("use_librt", [True, False])
def test_binary_row_writer_write_rows_rejects_out_of_range_column_count(use_librt: bool) -> None:
    """write_rows validates signed 16-bit column counts before emitting bytes."""
    writer = BinaryRowWriter(_use_librt=use_librt)
    col = FixedWireColumn(data=b"", stride=0)
    with pytest.raises(ValueError, match="signed 16-bit header"):
        writer.write_rows(1, [col] * 32768)
    assert writer.getvalue() == b""


def test_encode_binary_rows_direct_parity_and_empty_inputs(monkeypatch: pytest.MonkeyPatch) -> None:
    """encode_binary_rows handles empty inputs and produces identical output across both backends."""
    fixed_col = FixedWireColumn(data=struct.pack(">iqiq", 8, 11, 8, 22), stride=12, null_mask=b"\x00\x01")
    varlen_col = VarlenWireColumn(
        headers=struct.pack(">ii", 4, 1),
        header_stride=4,
        offsets=[0, 3, 3],
        data=b"abc",
        null_mask=b"\x00\x00",
        prefix_byte=1,
    )
    fallback_col = FallbackWireColumn(values=[memoryview(b"mv"), bytearray(b"ba")], json_encoder=None, prefix_byte=-1)

    assert encode_binary_rows(0, [fixed_col], _use_librt=True) == b""
    assert encode_binary_rows(2, [], _use_librt=True) == b""
    assert encode_binary_rows(0, [fixed_col], _use_librt=False) == b""

    librt_payload = encode_binary_rows(2, [fixed_col, varlen_col, fallback_col], _use_librt=True)
    bytearray_payload = encode_binary_rows(2, [fixed_col, varlen_col, fallback_col], _use_librt=False)
    assert librt_payload == bytearray_payload

    if not is_compiled() and _wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS:
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
        assert encode_binary_rows(2, [fixed_col, varlen_col, fallback_col], _use_librt=True) == bytearray_payload

    rows = _decode_pgcopy_rows(librt_payload)
    assert rows == [[struct.pack(">q", 11), b"\x01abc", b"mv"], [None, b"\x01", b"ba"]]


@pytest.mark.parametrize(
    ("arrow_type", "values", "expected_vec_attr"),
    [
        (pa.string(), ["alpha", "", None, "omega"], "_VEC_I32"),
        (pa.binary(), [b"\x00\x01", b"", None, b"\xfe\xff"], "_VEC_I32"),
        (pa.large_string(), ["alpha", "", None, "omega"], "_VEC_I64"),
        (pa.large_binary(), [b"\x00\x01", b"", None, b"\xfe\xff"], "_VEC_I64"),
    ],
    ids=["string", "binary", "large_string", "large_binary"],
)
def test_build_pg_column_spec_materializes_width_matched_vecs_and_inline_headers(
    arrow_type: pa.DataType, values: list[Any], expected_vec_attr: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_build_pg_column_spec produces width-matched vec[i32]/vec[i64] offsets and inline 4B headers."""
    arr = pa.array(values, type=arrow_type)
    spec, _ = _build_pg_column_spec(arr, "col", len(arr), frozenset(), frozenset(), None)
    assert isinstance(spec, VarlenWireColumn)
    assert spec.headers == b""
    assert spec.header_stride == 0
    expected_type = getattr(_wire_arrow, expected_vec_attr)
    other_type = getattr(_wire_arrow, "_VEC_I64" if expected_vec_attr == "_VEC_I32" else "_VEC_I32")
    if _wire_arrow._HAS_LIBRT_VECS and _wire._USE_NATIVE_WIRE:
        assert type(spec.offsets) is expected_type
        assert type(spec.offsets) is not other_type
    else:
        assert type(spec.offsets) is list

    if not is_compiled() and _wire_arrow._HAS_LIBRT_VECS:
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
        native_spec, _ = _build_pg_column_spec(arr, "col", len(arr), frozenset(), frozenset(), None)
        assert isinstance(native_spec, VarlenWireColumn)
        assert type(native_spec.offsets) is expected_type
        assert type(native_spec.offsets) is not other_type
        assert list(native_spec.offsets) == list(spec.offsets)

    monkeypatch.setattr(_wire_arrow, "_HAS_LIBRT_VECS", False)
    fallback_spec, _ = _build_pg_column_spec(arr, "col", len(arr), frozenset(), frozenset(), None)
    assert isinstance(fallback_spec, VarlenWireColumn)
    assert type(fallback_spec.offsets) is list
    assert list(spec.offsets) == fallback_spec.offsets


@pytest.mark.parametrize(
    ("arrow_type", "raw_values", "slice_offset", "slice_len"),
    [
        (pa.string(), ["drop", "", None, "exact8ch", "thirteenbytes", "x" * 160], 1, 5),
        (pa.large_string(), ["drop", "", None, "exact8ch", "thirteenbytes", "x" * 160], 1, 5),
        (pa.binary(), [b"drop", b"", None, b"01234567", b"\x00\xff" * 6 + b"\xab", b"\x7f" * 160], 1, 5),
        (pa.large_binary(), [b"drop", b"", None, b"01234567", b"\x00\xff" * 6 + b"\xab", b"\x7f" * 160], 1, 5),
        (pa.string(), ["a", "b", "c"], 2, 0),
        (pa.large_string(), ["a", "b", "c"], 2, 0),
        (pa.binary(), [b"a", b"b", b"c"], 2, 0),
        (pa.large_binary(), [b"a", b"b", b"c"], 2, 0),
    ],
    ids=[
        "string_sliced",
        "large_string_sliced",
        "binary_sliced",
        "large_binary_sliced",
        "string_empty_slice",
        "large_string_empty_slice",
        "binary_empty_slice",
        "large_binary_empty_slice",
    ],
)
@pytest.mark.parametrize("is_jsonb", [False, True], ids=["plain", "jsonb"])
def test_pgcopy_binary_varlen_widths_slices_empty_and_nulls_byte_identical(
    arrow_type: pa.DataType,
    raw_values: list[Any],
    slice_offset: int,
    slice_len: int,
    is_jsonb: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All Arrow varlen widths, non-zero slices, empty strings/batches, NULLs, and librt fallbacks match byte-for-byte."""
    if is_jsonb and (pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type)):
        return

    full_ids = pa.array([100 + idx for idx in range(len(raw_values))], type=pa.int64())
    full_vals = pa.array(raw_values, type=arrow_type)
    batch = pa.RecordBatch.from_arrays([full_ids, full_vals], names=["id", "val"]).slice(slice_offset, slice_len)
    jsonb_cols = frozenset({"val"}) if is_jsonb else frozenset()

    expected_parts: list[bytes] = []
    for idx in range(slice_offset, slice_offset + slice_len):
        expected_parts.append(struct.pack(">h", 2))
        expected_parts.append(struct.pack(">iq", 8, 100 + idx))
        cell = raw_values[idx]
        if cell is None:
            expected_parts.append(BINARY_NULL_MARKER)
        else:
            raw_bytes = cell.encode("utf-8") if isinstance(cell, str) else bytes(cell)
            if is_jsonb:
                expected_parts.append(struct.pack(">iB", len(raw_bytes) + 1, PG_JSONB_VERSION_BYTE))
            else:
                expected_parts.append(struct.pack(">i", len(raw_bytes)))
            expected_parts.append(raw_bytes)
    expected = b"".join(expected_parts)

    librt_bytes = _encode_pg_binary_fast_path_2(batch, ["id", "val"], frozenset(), jsonb_cols, _use_librt=True)
    bytearray_bytes = _encode_pg_binary_fast_path_2(batch, ["id", "val"], frozenset(), jsonb_cols, _use_librt=False)
    public_bytes = encode_arrow_batch_pg_binary(batch, jsonb_columns=jsonb_cols)

    assert librt_bytes == expected
    assert bytearray_bytes == expected
    assert public_bytes == expected

    monkeypatch.setattr(_wire_arrow, "_HAS_LIBRT_VECS", False)
    no_vec_bytes = _encode_pg_binary_fast_path_2(batch, ["id", "val"], frozenset(), jsonb_cols, _use_librt=True)
    assert no_vec_bytes == expected

    if not is_compiled():
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
        if _wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS:
            assert (
                _encode_pg_binary_fast_path_2(batch, ["id", "val"], frozenset(), jsonb_cols, _use_librt=True)
                == expected
            )
            with monkeypatch.context() as mp:
                mp.setattr(_wire_arrow, "_HAS_LIBRT_VECS", True)
                assert (
                    _encode_pg_binary_fast_path_2(batch, ["id", "val"], frozenset(), jsonb_cols, _use_librt=True)
                    == expected
                )
        librt_calls: list[int] = []
        real_librt = _wire._write_rows_librt

        def record_librt(writer: Any, num_rows: int, cols: list[Any]) -> None:
            librt_calls.append(num_rows)
            real_librt(writer, num_rows, cols)

        monkeypatch.setattr(_wire, "_write_rows_librt", record_librt)
        monkeypatch.setattr(_wire, "_HAS_LIBRT_VECS", False)
        no_wire_vec_bytes = _encode_pg_binary_fast_path_2(
            batch, ["id", "val"], frozenset(), jsonb_cols, _use_librt=True
        )
        assert no_wire_vec_bytes == expected
        assert librt_calls == []


@pytest.mark.parametrize("varlen_type", [pa.string(), pa.large_string()], ids=["string_i32", "large_string_i64"])
def test_pgcopy_binary_fixed_4b_8b_int_timestamp_float_and_null_bitmaps(
    varlen_type: pa.DataType, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fixed 4B/8B integer, timestamp, and float columns with NULL bitmaps and slices match byte-for-byte."""
    ts0 = dt.datetime(2000, 1, 1, 0, 0, 0, tzinfo=dt.UTC)
    ts1 = dt.datetime(2000, 1, 1, 0, 0, 5, tzinfo=dt.UTC)
    ts2 = dt.datetime(2000, 1, 1, 0, 0, 10, tzinfo=dt.UTC)

    full_batch = pa.RecordBatch.from_arrays(
        [
            pa.array([10, 20, None, -40], type=pa.int32()),
            pa.array([100, None, 300, -400], type=pa.int64()),
            pa.array([1.25, -2.5, None, 4.75], type=pa.float32()),
            pa.array([None, 8.5, -16.25, 32.0], type=pa.float64()),
            pa.array([ts0, ts1, None, ts2], type=pa.timestamp("us", tz="UTC")),
            pa.array([ts0, None, ts1, ts2], type=pa.timestamp("ms", tz="UTC")),
            pa.array(["drop", "four", "", None], type=varlen_type),
        ],
        names=["i32", "i64", "f32", "f64", "ts_us", "ts_ms", "txt"],
    )
    batch = full_batch.slice(1, 3)

    expected = b"".join([
        struct.pack(">h", 7),
        struct.pack(">ii", 4, 20),
        BINARY_NULL_MARKER,
        struct.pack(">if", 4, -2.5),
        struct.pack(">id", 8, 8.5),
        struct.pack(">iq", 8, 5_000_000),
        BINARY_NULL_MARKER,
        struct.pack(">i4s", 4, b"four"),
        struct.pack(">h", 7),
        BINARY_NULL_MARKER,
        struct.pack(">iq", 8, 300),
        BINARY_NULL_MARKER,
        struct.pack(">id", 8, -16.25),
        BINARY_NULL_MARKER,
        struct.pack(">iq", 8, 5_000_000),
        struct.pack(">i", 0),
        struct.pack(">h", 7),
        struct.pack(">ii", 4, -40),
        struct.pack(">iq", 8, -400),
        struct.pack(">if", 4, 4.75),
        struct.pack(">id", 8, 32.0),
        struct.pack(">iq", 8, 10_000_000),
        struct.pack(">iq", 8, 10_000_000),
        BINARY_NULL_MARKER,
    ])

    cols = list(batch.schema.names)
    librt_bytes = _encode_pg_binary_fast_path_2(batch, cols, frozenset(), frozenset(), _use_librt=True)
    bytearray_bytes = _encode_pg_binary_fast_path_2(batch, cols, frozenset(), frozenset(), _use_librt=False)
    assert librt_bytes == expected
    assert bytearray_bytes == expected
    if not is_compiled() and _wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS:
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
        assert _encode_pg_binary_fast_path_2(batch, cols, frozenset(), frozenset(), _use_librt=True) == expected


@pytest.mark.parametrize(
    ("fixed_type", "fixed_vals", "fixed_fmt", "fixed_width"),
    [
        (pa.int32(), [1, None, -3], ">ii", 4),
        (pa.float32(), [1.5, None, -2.5], ">if", 4),
        (pa.int64(), [10_000_000_000, None, -20], ">iq", 8),
        (pa.float64(), [3.125, None, -6.25], ">id", 8),
        (
            pa.timestamp("us", tz="UTC"),
            [dt.datetime(2000, 1, 1, 0, 0, 1, tzinfo=dt.UTC), None, dt.datetime(2000, 1, 1, 0, 0, 3, tzinfo=dt.UTC)],
            ">iq",
            8,
        ),
    ],
    ids=["int32", "float32", "int64", "float64", "timestamp_us"],
)
@pytest.mark.parametrize("varlen_type", [pa.string(), pa.large_string()], ids=["vec_i32", "vec_i64"])
def test_pgcopy_binary_hoisted_two_column_fixed_and_varlen_parity(
    fixed_type: pa.DataType,
    fixed_vals: list[Any],
    fixed_fmt: str,
    fixed_width: int,
    varlen_type: pa.DataType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two-column hoisted (Fixed 4B/8B + Varlen vec[i32]/vec[i64]) path matches bytearray and exact wire framing."""
    str_vals = ["abcdefgh", "", None]
    batch = pa.RecordBatch.from_arrays(
        [pa.array(fixed_vals, type=fixed_type), pa.array(str_vals, type=varlen_type)], names=["fixed", "text"]
    )
    librt_bytes = _encode_pg_binary_fast_path_2(batch, ["fixed", "text"], frozenset(), frozenset(), _use_librt=True)
    bytearray_bytes = _encode_pg_binary_fast_path_2(
        batch, ["fixed", "text"], frozenset(), frozenset(), _use_librt=False
    )
    assert librt_bytes == bytearray_bytes

    expected_fixed_0 = (
        struct.pack(fixed_fmt, fixed_width, 1_000_000)
        if pa.types.is_timestamp(fixed_type)
        else struct.pack(fixed_fmt, fixed_width, fixed_vals[0])
    )
    expected_fixed_2 = (
        struct.pack(fixed_fmt, fixed_width, 3_000_000)
        if pa.types.is_timestamp(fixed_type)
        else struct.pack(fixed_fmt, fixed_width, fixed_vals[2])
    )
    expected = b"".join([
        struct.pack(">h", 2),
        expected_fixed_0,
        struct.pack(">i8s", 8, b"abcdefgh"),
        struct.pack(">h", 2),
        BINARY_NULL_MARKER,
        struct.pack(">i", 0),
        struct.pack(">h", 2),
        expected_fixed_2,
        BINARY_NULL_MARKER,
    ])
    assert librt_bytes == expected
    if not is_compiled() and _wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS:
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
        assert (
            _encode_pg_binary_fast_path_2(batch, ["fixed", "text"], frozenset(), frozenset(), _use_librt=True)
            == expected
        )


@pytest.mark.parametrize(
    "payload_lengths",
    [[0, 1, 2, 3, 4, 5, 6, 7, 8], [9, 13, 15, 16, 32, 64, 127, 128, 129, 300]],
    ids=["small_0_to_8", "medium_9_to_300"],
)
@pytest.mark.parametrize("offset_kind", ["list", "vec_i32", "vec_i64"])
@pytest.mark.parametrize("header_mode", ["inline", "headers_4b"])
@pytest.mark.parametrize("wire_mode", ["bytearray", "librt", "native_librt"])
def test_pgcopy_binary_varlen_le_copy_length_boundaries_and_list_int_compat(
    payload_lengths: list[int], offset_kind: str, header_mode: str, wire_mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """LE chunked copy boundaries and pure-Python list[int] VarlenWireColumn inputs emit byte-identical frames."""
    if offset_kind != "list" and not (
        _wire_arrow._HAS_LIBRT_VECS and _wire_arrow._VEC_I32 is not None and _wire_arrow._VEC_I64 is not None
    ):
        pytest.skip("librt.vecs required")
    if wire_mode == "native_librt" and (is_compiled() or not (_wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS)):
        pytest.skip("interpreted mode with librt required")

    raw_cells = [bytes((idx + offset) % 256 for offset in range(length)) for idx, length in enumerate(payload_lengths)]
    data_blob = b"".join(raw_cells)
    offsets_list = [0]
    for cell in raw_cells:
        offsets_list.append(offsets_list[-1] + len(cell))
    num_rows = len(raw_cells)
    headers_4b = b"".join(struct.pack(">i", len(cell)) for cell in raw_cells)

    if offset_kind == "list":
        offsets: Any = offsets_list
    elif offset_kind == "vec_i32":
        offsets = _wire_arrow._VEC_I32(np.array(offsets_list, dtype=np.int32))
    else:
        offsets = _wire_arrow._VEC_I64(np.array(offsets_list, dtype=np.int64))

    var_col = (
        VarlenWireColumn(headers=b"", header_stride=0, offsets=offsets, data=data_blob)
        if header_mode == "inline"
        else VarlenWireColumn(headers=headers_4b, header_stride=4, offsets=offsets, data=data_blob)
    )
    fixed_stride4 = FixedWireColumn(data=b"".join(struct.pack(">i", i) for i in range(num_rows)), stride=4)
    expected = b"".join(
        struct.pack(">h", 2) + struct.pack(">i", i) + struct.pack(">i", len(cell)) + cell
        for i, cell in enumerate(raw_cells)
    )

    if wire_mode == "native_librt":
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
    use_librt = wire_mode != "bytearray"
    assert encode_binary_rows(num_rows, [fixed_stride4, var_col], _use_librt=use_librt) == expected


def test_varlen_wire_column_pure_python_list_offsets_with_jsonb_nulls_and_8b_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pure-Python list[int] VarlenWireColumn works with inline headers, pre-packed 8B headers, JSONB prefix, and NULLs."""
    inline_jsonb = VarlenWireColumn(
        headers=b"",
        header_stride=0,
        offsets=[2, 9, 9, 9],
        data=b'XX{"k":1}',
        null_mask=b"\x00\x00\x01",
        prefix_byte=PG_JSONB_VERSION_BYTE,
    )
    vec_headers = b"".join([struct.pack(">iHH", 12, 2, 0), struct.pack(">iHH", 4, 0, 0), struct.pack(">iHH", 8, 1, 0)])
    vec_data = struct.pack(">3f", 1.5, 2.5, 3.5)
    prepacked_8b = VarlenWireColumn(
        headers=vec_headers,
        header_stride=8,
        offsets=[0, 8, 8, 12],
        data=vec_data,
        null_mask=b"\x00\x01\x00",
        prefix_byte=-1,
    )

    librt_bytes = encode_binary_rows(3, [inline_jsonb, prepacked_8b], _use_librt=True)
    bytearray_bytes = encode_binary_rows(3, [inline_jsonb, prepacked_8b], _use_librt=False)
    assert librt_bytes == bytearray_bytes

    expected = b"".join([
        struct.pack(">h", 2),
        struct.pack(">iB7s", 8, PG_JSONB_VERSION_BYTE, b'{"k":1}'),
        struct.pack(">iHH2f", 12, 2, 0, 1.5, 2.5),
        struct.pack(">h", 2),
        struct.pack(">iB", 1, PG_JSONB_VERSION_BYTE),
        BINARY_NULL_MARKER,
        struct.pack(">h", 2),
        BINARY_NULL_MARKER,
        struct.pack(">iHH1f", 8, 1, 0, 3.5),
    ])
    assert librt_bytes == expected
    if not is_compiled() and _wire._HAS_LIBRT_STRINGS and _wire._HAS_LIBRT_VECS:
        monkeypatch.setattr(_wire, "_USE_NATIVE_WIRE", True)
        assert encode_binary_rows(3, [inline_jsonb, prepacked_8b], _use_librt=True) == expected
