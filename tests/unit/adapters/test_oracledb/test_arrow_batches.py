"""Unit tests for Oracle native Arrow batch export."""

from collections.abc import AsyncIterator, Iterator
from typing import TYPE_CHECKING, Any, cast

import oracledb
import pyarrow as pa
import pytest

from sqlspec.adapters.oracledb.core import (
    build_arrow_fetch_kwargs,
    coerce_oracle_df_to_arrow_batches,
    coerce_oracle_df_to_arrow_table,
    oracle_df_batches_to_arrow_reader,
    oracle_df_to_arrow_table,
)
from sqlspec.adapters.oracledb.driver import OracleAsyncDriver, OracleSyncDriver
from sqlspec.exceptions import SQLParsingError

if TYPE_CHECKING:
    from sqlspec.adapters.oracledb._typing import OracleAsyncConnection, OracleSyncConnection


class _OracleBatchConnection:
    def __init__(self, tables: list[pa.Table] | None = None) -> None:
        self.fetch_batch_calls: list[dict[str, object]] = []
        self.tables = (
            tables
            if tables is not None
            else [pa.table({"ID": [1, 2], "VALUE": [10, 20]}), pa.table({"ID": [3], "VALUE": [30]})]
        )

    def fetch_df_batches(self, **kwargs: object) -> Iterator[pa.Table]:
        self.fetch_batch_calls.append(kwargs)
        yield from self.tables

    def fetch_df_all(self, **_kwargs: object) -> object:
        msg = "reader and batches formats should use fetch_df_batches(), not fetch_df_all()"
        raise AssertionError(msg)


class _OracleAllConnection:
    def __init__(self) -> None:
        self.fetch_all_calls: list[dict[str, object]] = []

    def fetch_df_all(self, **kwargs: object) -> pa.Table:
        self.fetch_all_calls.append(kwargs)
        return pa.table({"ID": [1], "VALUE": [10]})


class _OracleAsyncBatchConnection:
    def __init__(self, tables: list[pa.Table] | None = None) -> None:
        self.fetch_batch_calls: list[dict[str, object]] = []
        self.tables = (
            tables
            if tables is not None
            else [pa.table({"ID": [1, 2], "VALUE": [10, 20]}), pa.table({"ID": [3], "VALUE": [30]})]
        )

    async def fetch_df_batches(self, **kwargs: object) -> AsyncIterator[pa.Table]:
        self.fetch_batch_calls.append(kwargs)
        for table in self.tables:
            yield table

    async def fetch_df_all(self, **_kwargs: object) -> object:
        msg = "reader and batches formats should use fetch_df_batches(), not fetch_df_all()"
        raise AssertionError(msg)


class _OracleAsyncAllConnection:
    def __init__(self) -> None:
        self.fetch_all_calls: list[dict[str, object]] = []

    async def fetch_df_all(self, **kwargs: object) -> pa.Table:
        self.fetch_all_calls.append(kwargs)
        return pa.table({"ID": [1], "VALUE": [10]})


def test_sync_select_to_arrow_batches_uses_fetch_df_batches() -> None:
    connection = _OracleBatchConnection()
    driver = OracleSyncDriver(
        cast("OracleSyncConnection", connection),
        driver_features={"enable_lowercase_column_names": True, "fetch_decimals": True, "fetch_lobs": False},
    )

    result = driver.select_to_arrow("SELECT id, value FROM example", return_format="batches", batch_size=2)

    batches = result.get_data()
    assert [batch.num_rows for batch in batches] == [2, 1]
    assert batches[0].schema.names == ["id", "value"]
    assert result.rows_affected == 3
    assert connection.fetch_batch_calls[0]["size"] == 2
    assert connection.fetch_batch_calls[0]["fetch_decimals"] is True
    assert "fetch_lobs" not in connection.fetch_batch_calls[0]


@pytest.mark.parametrize("use_schema", (False, True))
def test_sync_empty_native_reader_keeps_schema(use_schema: bool) -> None:
    native_schema = pa.schema(
        (pa.field("ID", pa.int64(), metadata={b"source": b"native"}), pa.field("VALUE", pa.decimal128(9, 2))),
        metadata={b"table": b"example"},
    )
    expected = pa.schema(
        (pa.field("id", pa.int64(), metadata={b"source": b"native"}), pa.field("value", pa.decimal128(9, 2))),
        metadata={b"table": b"example"},
    )
    requested_schema = (
        pa.schema((("id", pa.int32()), ("value", pa.decimal128(12, 4))), metadata={b"source": b"caller"})
        if use_schema
        else None
    )
    connection = _OracleBatchConnection([pa.Table.from_pylist([], schema=native_schema)])
    driver = OracleSyncDriver(
        cast("OracleSyncConnection", connection), driver_features={"enable_lowercase_column_names": True}
    )

    result = driver.select_to_arrow(
        "SELECT id, value FROM example WHERE 1 = 0", return_format="reader", arrow_schema=requested_schema
    )
    reader = result.get_data()

    assert reader.schema.equals(requested_schema if use_schema else expected, check_metadata=True)
    assert reader.read_all().num_rows == 0
    assert len(connection.fetch_batch_calls) == 1


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", (False, True))
async def test_native_reader_without_frames_honors_explicit_schema(is_async: bool) -> None:
    schema = pa.schema((("id", pa.int64()), ("value", pa.string())), metadata={b"source": b"caller"})
    if is_async:
        async_connection = _OracleAsyncBatchConnection([])
        driver = OracleAsyncDriver(cast("OracleAsyncConnection", async_connection))
        result = await driver.select_to_arrow(
            "SELECT id, value FROM example WHERE 1 = 0", return_format="reader", arrow_schema=schema
        )
        calls = async_connection.fetch_batch_calls
    else:
        connection = _OracleBatchConnection([])
        result = OracleSyncDriver(cast("OracleSyncConnection", connection)).select_to_arrow(
            "SELECT id, value FROM example WHERE 1 = 0", return_format="reader", arrow_schema=schema
        )
        calls = connection.fetch_batch_calls
    reader = result.get_data()

    assert reader.schema.equals(schema, check_metadata=True)
    assert reader.read_all().num_rows == 0
    assert result.rows_affected == 0
    assert len(calls) == 1


def test_sync_select_to_arrow_table_omits_fetch_lobs_from_fetch_df_all() -> None:
    connection = _OracleAllConnection()
    driver = OracleSyncDriver(
        cast("OracleSyncConnection", connection),
        driver_features={"enable_lowercase_column_names": True, "fetch_decimals": True, "fetch_lobs": False},
    )

    result = driver.select_to_arrow("SELECT id, value FROM example", batch_size=2)

    assert result.get_data().to_pydict() == {"id": [1], "value": [10]}
    assert connection.fetch_all_calls[0]["arraysize"] == 2
    assert connection.fetch_all_calls[0]["fetch_decimals"] is True
    assert "fetch_lobs" not in connection.fetch_all_calls[0]


@pytest.mark.anyio
async def test_async_select_to_arrow_reader_uses_fetch_df_batches() -> None:
    connection = _OracleAsyncBatchConnection()
    driver = OracleAsyncDriver(
        cast("OracleAsyncConnection", connection),
        driver_features={"enable_lowercase_column_names": True, "fetch_decimals": True, "fetch_lobs": False},
    )

    result = await driver.select_to_arrow("SELECT id, value FROM example", return_format="reader", batch_size=2)

    assert result.rows_affected == 3
    assert result.get_data().read_all().to_pydict() == {"id": [1, 2, 3], "value": [10, 20, 30]}
    assert connection.fetch_batch_calls[0]["size"] == 2
    assert connection.fetch_batch_calls[0]["fetch_decimals"] is True
    assert "fetch_lobs" not in connection.fetch_batch_calls[0]


@pytest.mark.anyio
async def test_async_select_to_arrow_table_omits_fetch_lobs_from_fetch_df_all() -> None:
    connection = _OracleAsyncAllConnection()
    driver = OracleAsyncDriver(
        cast("OracleAsyncConnection", connection),
        driver_features={"enable_lowercase_column_names": True, "fetch_decimals": True, "fetch_lobs": False},
    )

    result = await driver.select_to_arrow("SELECT id, value FROM example", batch_size=2)

    assert result.get_data().to_pydict() == {"id": [1], "value": [10]}
    assert connection.fetch_all_calls[0]["arraysize"] == 2
    assert connection.fetch_all_calls[0]["fetch_decimals"] is True
    assert "fetch_lobs" not in connection.fetch_all_calls[0]


class _StreamOnlyOracleDataFrame:
    """Fake OracleDataFrame that exposes only __arrow_c_stream__."""

    def __init__(self, table: pa.Table) -> None:
        self._table = table
        self.stream_calls = 0

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any:
        self.stream_calls += 1
        return cast("Any", self._table).__arrow_c_stream__(requested_schema=requested_schema)

    def __arrow_c_array__(self, *_args: Any, **_kwargs: Any) -> Any:
        msg = "select_to_arrow must use __arrow_c_stream__ rather than __arrow_c_array__"
        raise AssertionError(msg)


def test_build_arrow_fetch_kwargs_excludes_fetch_lobs_and_passes_requested_schema() -> None:
    schema = pa.schema([("id", pa.int64())])
    kwargs = build_arrow_fetch_kwargs({"fetch_lobs": True, "fetch_decimals": True}, arrow_schema=schema, batch_size=500)
    assert "fetch_lobs" not in kwargs
    assert kwargs["arraysize"] == 500
    assert kwargs["fetch_decimals"] is True
    assert kwargs["requested_schema"] is schema


def test_select_to_arrow_consumes_arrow_c_stream_pycapsule_sync() -> None:
    raw_table = pa.table({"ID": [1, 2], "VALUE": [10, 20]})
    stream_df = _StreamOnlyOracleDataFrame(raw_table)

    class _StreamConn:
        def fetch_df_all(self, **_kwargs: object) -> _StreamOnlyOracleDataFrame:
            return stream_df

    driver = OracleSyncDriver(
        cast("OracleSyncConnection", _StreamConn()), driver_features={"enable_lowercase_column_names": True}
    )
    res_table = driver.select_to_arrow("SELECT id, value FROM example", return_format="table")
    assert res_table.get_data().to_pydict() == {"id": [1, 2], "value": [10, 20]}
    assert stream_df.stream_calls == 1

    batches = coerce_oracle_df_to_arrow_batches(stream_df, pa)
    assert sum(b.num_rows for b in batches) == 2
    assert coerce_oracle_df_to_arrow_table(stream_df, pa).num_rows == 2


@pytest.mark.anyio
async def test_select_to_arrow_consumes_arrow_c_stream_pycapsule_async() -> None:
    raw_table = pa.table({"ID": [1, 2], "VALUE": [10, 20]})
    stream_df = _StreamOnlyOracleDataFrame(raw_table)

    class _AsyncStreamConn:
        async def fetch_df_all(self, **_kwargs: object) -> _StreamOnlyOracleDataFrame:
            return stream_df

    driver = OracleAsyncDriver(
        cast("OracleAsyncConnection", _AsyncStreamConn()), driver_features={"enable_lowercase_column_names": True}
    )
    res_table = await driver.select_to_arrow("SELECT id, value FROM example", return_format="table")
    assert res_table.get_data().to_pydict() == {"id": [1, 2], "value": [10, 20]}


def test_oracle_df_to_arrow_table_lazy_pyarrow_resolution() -> None:
    """oracle_df_to_arrow_table lazily resolves pyarrow when pa_module is None."""
    raw_table = pa.table({"ID": [1, 2], "VALUE": [10, 20]})
    stream_df = _StreamOnlyOracleDataFrame(raw_table)
    table = oracle_df_to_arrow_table(stream_df, pa_module=None)
    assert table.num_rows == 2


@pytest.mark.parametrize(
    ("raw_batches", "explicit_schema", "expected_rows", "expected_cols"),
    [
        ([], None, 0, []),
        ([], pa.schema([("ID", pa.int64())]), 0, ["ID"]),
        ([pa.table({"ID": [1, 2]}), pa.table({"ID": [3]})], None, 3, ["ID"]),
        ([pa.table({"ID": [1]})], pa.schema([("ID", pa.int32())]), 1, ["ID"]),
    ],
)
def test_oracle_df_batches_to_arrow_reader(
    raw_batches: list[pa.Table], explicit_schema: pa.Schema | None, expected_rows: int, expected_cols: list[str]
) -> None:
    """oracle_df_batches_to_arrow_reader handles empty and non-empty stream batches with optional schema."""
    reader = oracle_df_batches_to_arrow_reader(
        [_StreamOnlyOracleDataFrame(table) for table in raw_batches], schema=explicit_schema
    )
    result = reader.read_all()
    assert result.num_rows == expected_rows
    assert result.column_names == expected_cols
    if explicit_schema is not None:
        assert result.schema == explicit_schema


def test_select_to_arrow_maps_native_database_error() -> None:
    """select_to_arrow routes oracledb.DatabaseError through exception handler."""
    import oracledb

    from sqlspec.exceptions import SQLSpecError

    class _FailingOracleConn:
        def fetch_df_all(self, **_kwargs: object) -> None:
            raise oracledb.DatabaseError("ORA-00942: table or view does not exist")

    driver = OracleSyncDriver(cast("OracleSyncConnection", _FailingOracleConn()))
    with pytest.raises(SQLSpecError):
        driver.select_to_arrow("SELECT * FROM non_existent", return_format="table")


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("return_format", ["batches", "reader"])
async def test_arrow_batch_failure_preserves_database_error(is_async: bool, return_format: Any) -> None:
    import oracledb

    from sqlspec.exceptions import SQLParsingError

    class _FailingConnection:
        def fetch_df_all(self, **_kwargs: Any) -> None:
            raise AssertionError("batch export should use fetch_df_batches")

        def fetch_df_batches(self, **_kwargs: Any) -> Iterator[pa.Table]:
            raise oracledb.DatabaseError("ORA-00942: missing table")
            yield pa.table({"ID": [1]})

    class _FailingAsyncConnection:
        async def fetch_df_all(self, **_kwargs: Any) -> None:
            raise AssertionError("batch export should use fetch_df_batches")

        async def fetch_df_batches(self, **_kwargs: Any) -> AsyncIterator[pa.Table]:
            raise oracledb.DatabaseError("ORA-00942: missing table")
            yield pa.table({"ID": [1]})

    with pytest.raises(SQLParsingError, match="ORA-00942") as exc_info:
        if is_async:
            await OracleAsyncDriver(cast("Any", _FailingAsyncConnection())).select_to_arrow(
                "SELECT * FROM missing", return_format=return_format
            )
        else:
            OracleSyncDriver(cast("Any", _FailingConnection())).select_to_arrow(
                "SELECT * FROM missing", return_format=return_format
            )

    assert isinstance(exc_info.value.__cause__, oracledb.DatabaseError)


def test_lazy_arrow_reader_maps_errors_after_the_first_batch() -> None:
    import oracledb

    from sqlspec.exceptions import SQLParsingError

    class _FailingConnection:
        def fetch_df_batches(self, **_kwargs: Any) -> Iterator[pa.Table]:
            yield pa.table({"ID": [1]})
            raise oracledb.DatabaseError("ORA-00942: missing table")

        def fetch_df_all(self, **_kwargs: Any) -> None:
            raise AssertionError("reader export should use fetch_df_batches")

    result = OracleSyncDriver(cast("Any", _FailingConnection())).select_to_arrow(
        "SELECT * FROM example", return_format="reader"
    )
    reader = result.get_data()
    assert reader.read_next_batch().to_pydict() == {"ID": [1]}
    with pytest.raises(SQLParsingError, match="ORA-00942") as exc_info:
        reader.read_next_batch()
    assert isinstance(exc_info.value.__cause__, oracledb.DatabaseError)


def test_sync_select_to_arrow_reader_yields_lazily() -> None:
    """return_format=reader yields record batches lazily from the underlying stream."""
    yielded: list[int] = []

    def _generate_tables() -> Iterator[pa.Table]:
        yielded.append(1)
        yield pa.table({"ID": [1, 2], "VALUE": [10, 20]})
        yielded.append(2)
        yield pa.table({"ID": [3], "VALUE": [30]})

    class _LazyBatchConnection:
        def fetch_df_batches(self, **_kwargs: object) -> Iterator[pa.Table]:
            return _generate_tables()

    driver = OracleSyncDriver(
        cast("OracleSyncConnection", _LazyBatchConnection()), driver_features={"enable_lowercase_column_names": True}
    )

    result = driver.select_to_arrow("SELECT id, value FROM example", return_format="reader", batch_size=2)
    reader = result.get_data()
    assert yielded == [1]
    first_batch = reader.read_next_batch()
    assert first_batch.num_rows == 2
    assert yielded == [1]
    second_batch = reader.read_next_batch()
    assert second_batch.num_rows == 1
    assert yielded == [1, 2]


def test_storage_reader_exposes_stream_close() -> None:
    """OracleSyncDriver.select_to_arrow(return_format='reader') exposes stream_close metadata."""
    finalized = False

    def _generate_tables() -> Iterator[pa.Table]:
        nonlocal finalized
        try:
            yield pa.table({"ID": [1, 2]})
            yield pa.table({"ID": [3, 4]})
        finally:
            finalized = True

    source_gen = _generate_tables()

    class _ClosableBatchConnection:
        def fetch_df_batches(self, **_kwargs: object) -> Iterator[pa.Table]:
            return source_gen

    driver = OracleSyncDriver(cast("OracleSyncConnection", _ClosableBatchConnection()))
    result = driver.select_to_arrow("SELECT id FROM example", return_format="reader", batch_size=2)
    assert finalized is False
    assert "stream_close" in result.metadata
    stream_close = result.metadata["stream_close"]
    assert callable(stream_close)
    stream_close()
    assert finalized is True


def test_oracle_async_driver_declares_export_integers_may_widen() -> None:
    """OracleAsyncDriver declares integer-widening read-ahead for row-stream fallback exports."""
    assert OracleAsyncDriver.export_integers_may_widen is True


@pytest.mark.anyio
async def test_async_select_for_storage_fetches_frames_lazily_and_closes_on_aclose() -> None:
    """OracleAsyncDriver._select_for_storage yields batches lazily on demand and closes inner stream on aclose."""
    frames_consumed = 0
    finalized = False

    class _LazyAsyncBatchConnection:
        async def fetch_df_batches(self, **_kwargs: object) -> AsyncIterator[pa.Table]:
            nonlocal frames_consumed, finalized
            try:
                frames_consumed += 1
                yield pa.table({"ID": [1, 2], "VALUE": [10, 20]})
                frames_consumed += 1
                yield pa.table({"ID": [3], "VALUE": [30]})
            finally:
                finalized = True

    driver = OracleAsyncDriver(
        cast("OracleAsyncConnection", _LazyAsyncBatchConnection()),
        driver_features={"enable_lowercase_column_names": True},
    )
    result = await driver._select_for_storage("SELECT id, value FROM example", batch_size=2)
    assert hasattr(result.data, "__aiter__")
    assert result.metadata["streamed"] is True
    assert frames_consumed == 0

    batches = aiter(result.data)
    first_batch = await anext(batches)
    assert frames_consumed == 1
    assert first_batch.to_pydict() == {"id": [1, 2], "value": [10, 20]}
    assert finalized is False

    await batches.aclose()
    assert finalized is True


@pytest.mark.anyio
async def test_async_select_for_storage_empty_frame_preserves_schema() -> None:
    """OracleAsyncDriver._select_for_storage yields a zero-row batch preserving schema for empty frames."""
    empty_frame = pa.Table.from_pylist([], schema=pa.schema([("A", pa.int64())]))

    class _EmptyAsyncBatchConnection:
        async def fetch_df_batches(self, **_kwargs: object) -> AsyncIterator[pa.Table]:
            yield empty_frame

    driver = OracleAsyncDriver(cast("OracleAsyncConnection", _EmptyAsyncBatchConnection()))
    result = await driver._select_for_storage("SELECT a FROM example WHERE 1 = 0")
    collected = [batch async for batch in result.data]
    assert len(collected) == 1
    assert collected[0].num_rows == 0
    assert collected[0].schema.names == ["A"]


@pytest.mark.anyio
async def test_async_select_for_storage_explicit_return_format_and_no_frame_support(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OracleAsyncDriver._select_for_storage delegates explicit return_format and non-batch connections to super."""
    batch_conn = _OracleAsyncBatchConnection()
    driver = OracleAsyncDriver(cast("OracleAsyncConnection", batch_conn))
    arrow_calls: list[dict[str, Any]] = []

    async def fake_select_to_arrow(self: Any, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = (self, statement, parameters)
        arrow_calls.append(dict(kwargs))
        return pa.table({"a": [1]})

    monkeypatch.setattr(OracleAsyncDriver, "select_to_arrow", fake_select_to_arrow)
    await driver._select_for_storage("SELECT 1", return_format="table")
    assert len(arrow_calls) == 1
    assert arrow_calls[0]["return_format"] == "table"

    super_calls: list[str] = []

    async def fake_super_select(self: Any, statement: Any, /, *parameters: Any, **kwargs: Any) -> Any:
        _ = (self, parameters, kwargs)
        super_calls.append(str(statement))
        return pa.table({"a": [1]})

    from sqlspec.driver import AsyncDriverAdapterBase

    monkeypatch.setattr(AsyncDriverAdapterBase, "_select_for_storage", fake_super_select)
    fallback_driver = OracleAsyncDriver(cast("OracleAsyncConnection", _OracleAsyncAllConnection()))
    await fallback_driver._select_for_storage("SELECT 1")
    assert super_calls == ["SELECT 1"]


@pytest.mark.anyio
async def test_async_select_for_storage_maps_mid_stream_oracle_error() -> None:
    """OracleAsyncDriver._select_for_storage maps mid-stream OracleError to SQLSpec exceptions."""
    import oracledb

    from sqlspec.exceptions import SQLParsingError

    class _MidStreamFailingAsyncConnection:
        async def fetch_df_batches(self, **_kwargs: object) -> AsyncIterator[pa.Table]:
            yield pa.table({"ID": [1]})
            raise oracledb.DatabaseError("ORA-00942: missing table")

    driver = OracleAsyncDriver(cast("OracleAsyncConnection", _MidStreamFailingAsyncConnection()))
    result = await driver._select_for_storage("SELECT id FROM example")
    batches = aiter(result.data)
    first = await anext(batches)
    assert first.to_pydict() == {"ID": [1]}
    with pytest.raises(SQLParsingError, match="ORA-00942") as exc_info:
        await anext(batches)
    assert isinstance(exc_info.value.__cause__, oracledb.DatabaseError)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_select_to_arrow_batches_maps_error_and_closes_iterator(is_async: bool) -> None:
    """OracleSyncDriver/OracleAsyncDriver.select_to_arrow(batches) maps mid-stream OracleError and closes dfs."""
    closed = False
    native = oracledb.DatabaseError("ORA-00942: missing table")

    if is_async:

        class _AsyncBatchIter:
            def __init__(self) -> None:
                self._step = 0

            def __aiter__(self) -> "_AsyncBatchIter":
                return self

            async def __anext__(self) -> pa.Table:
                if self._step == 0:
                    self._step += 1
                    return pa.table({"ID": [1]})
                raise native

            async def aclose(self) -> None:
                nonlocal closed
                closed = True

        class _AsyncConn:
            def fetch_df_batches(self, **_kwargs: object) -> _AsyncBatchIter:
                return _AsyncBatchIter()

        driver_async = OracleAsyncDriver(cast("OracleAsyncConnection", _AsyncConn()))
        with pytest.raises(SQLParsingError, match="ORA-00942") as exc_info:
            await driver_async.select_to_arrow("SELECT id FROM missing_tbl", return_format="batches")
    else:

        class _SyncBatchIter:
            def __init__(self) -> None:
                self._step = 0

            def __iter__(self) -> "_SyncBatchIter":
                return self

            def __next__(self) -> pa.Table:
                if self._step == 0:
                    self._step += 1
                    return pa.table({"ID": [1]})
                raise native

            def close(self) -> None:
                nonlocal closed
                closed = True

        class _SyncConn:
            def fetch_df_batches(self, **_kwargs: object) -> _SyncBatchIter:
                return _SyncBatchIter()

        driver_sync = OracleSyncDriver(cast("OracleSyncConnection", _SyncConn()))
        with pytest.raises(SQLParsingError, match="ORA-00942") as exc_info:
            driver_sync.select_to_arrow("SELECT id FROM missing_tbl", return_format="batches")

    assert closed is True
    assert exc_info.value.__cause__ is native
