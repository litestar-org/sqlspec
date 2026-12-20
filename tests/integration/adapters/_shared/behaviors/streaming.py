"""Row-streaming contract behaviors and stream cleanup probes."""

import contextlib
import inspect
from typing import Any, cast

import pytest

from sqlspec.exceptions import ImproperConfigurationError
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._schema import ContractRow, ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _seed_async,
    _seed_sync,
    dispatch_async_extra_assertions,
    dispatch_sync_extra_assertions,
    register_async_extra_assertion,
    register_sync_extra_assertion,
)

_STREAMING_SCOPE = "streaming"


_STREAM_CHUNK_SIZE = 100


_STREAMING_MISSING_TABLE_SQL = "SELECT * FROM sqlspec_streaming_missing_table"


def _stream_seed_rows(count: int) -> "list[tuple[str, int, None]]":
    return [(f"row-{i:06d}", i, None) for i in range(count)]


def _stream_contract_rows(count: int) -> tuple[ContractRow, ...]:
    return tuple(ContractRow(name, value, note) for name, value, note in _stream_seed_rows(count))


def _seed_stream_table(driver: SyncContractDriver, table: ContractTable, count: int, case: DriverCase) -> None:
    driver.execute(table.delete_sql)
    driver.commit()
    _seed_sync(driver, _stream_contract_rows(count), table, case)


async def _seed_stream_table_async(
    driver: AsyncContractDriver, table: ContractTable, count: int, case: DriverCase
) -> None:
    await driver.execute(table.delete_sql)
    await driver.commit()
    await _seed_async(driver, _stream_contract_rows(count), table, case)


def assert_sync_streaming_unsupported_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers without native streaming raise under native_only and fall back eagerly."""
    if case.supports_native_row_streaming:
        pytest.skip(f"{case.adapter} is covered by the native row-streaming contract")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    sync_driver.execute(table.delete_sql)
    sync_driver.commit()
    _seed_sync(sync_driver, (ContractRow("a", 1), ContractRow("b", 2)), table, case)

    with pytest.raises(ImproperConfigurationError):
        sync_driver.select_stream(table.select_ordered_sql, native_only=True)

    with sync_driver.select_stream(table.select_ordered_sql, chunk_size=1) as stream:
        rows = list(stream)
    assert [row["value"] for row in rows] == [1, 2]


async def assert_async_streaming_unsupported_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers without native streaming raise under native_only and fall back eagerly."""
    if case.supports_native_row_streaming:
        pytest.skip(f"{case.adapter} is covered by the native row-streaming contract")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await async_driver.execute(table.delete_sql)
    await async_driver.commit()
    await _seed_async(async_driver, (ContractRow("a", 1), ContractRow("b", 2)), table, case)

    with pytest.raises(ImproperConfigurationError):
        async_driver.select_stream(table.select_ordered_sql, native_only=True)

    async with async_driver.select_stream(table.select_ordered_sql, chunk_size=1) as stream:
        rows = [row async for row in stream]
    assert [row["value"] for row in rows] == [1, 2]


def assert_sync_streaming_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers stream dict rows in bounded chunks with cleanup guarantees."""
    if not case.supports_native_row_streaming:
        pytest.skip(f"{case.adapter} has no native row streaming")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    count = case.streaming_row_count
    _seed_stream_table(sync_driver, table, count, case)

    stream = sync_driver.select_stream(table.select_ordered_sql, chunk_size=_STREAM_CHUNK_SIZE)
    iterator = iter(stream)
    first = next(iterator)
    assert first["value"] == 0
    if case.stream_chunk_policy == "bounded":
        assert len(stream._buffer) <= _STREAM_CHUNK_SIZE  # pyright: ignore[reportPrivateUsage]
    remaining = list(iterator)
    assert len(remaining) == count - 1
    assert [row["value"] for row in remaining[:3]] == [1, 2, 3]
    assert remaining[-1]["value"] == count - 1

    if case.supports_stream_reopen_after_partial_iteration:
        with sync_driver.select_stream(table.select_ordered_sql, chunk_size=_STREAM_CHUNK_SIZE) as partial:
            partial_iterator = iter(partial)
            for _ in range(50):
                next(partial_iterator)
        assert int(cast("int", sync_driver.select_value(table.select_count_sql))) == count

    if case.invalid_sql_error_policy != "emulator_retries":
        bad_stream = sync_driver.select_stream(_STREAMING_MISSING_TABLE_SQL)
        with pytest.raises(Exception):
            next(iter(bad_stream))
        with contextlib.suppress(Exception):
            sync_driver.rollback()
        assert int(cast("int", sync_driver.select_value(table.select_count_sql))) == count

    dispatch_sync_extra_assertions(driver, case, _STREAMING_SCOPE)


async def assert_async_streaming_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers stream dict rows in bounded chunks with cleanup guarantees."""
    if not case.supports_native_row_streaming:
        pytest.skip(f"{case.adapter} has no native row streaming")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    count = case.streaming_row_count
    await _seed_stream_table_async(async_driver, table, count, case)

    stream = async_driver.select_stream(table.select_ordered_sql, chunk_size=_STREAM_CHUNK_SIZE)
    iterator = aiter(stream)
    first = await anext(iterator)
    assert first["value"] == 0
    if case.stream_chunk_policy == "bounded":
        assert len(stream._buffer) <= _STREAM_CHUNK_SIZE  # pyright: ignore[reportPrivateUsage]
    remaining: list[dict[str, Any]] = [row async for row in iterator]
    assert len(remaining) == count - 1
    assert [row["value"] for row in remaining[:3]] == [1, 2, 3]
    assert remaining[-1]["value"] == count - 1

    if case.supports_stream_reopen_after_partial_iteration:
        async with async_driver.select_stream(table.select_ordered_sql, chunk_size=_STREAM_CHUNK_SIZE) as partial:
            partial_iterator = aiter(partial)
            for _ in range(50):
                await anext(partial_iterator)
        assert int(cast("int", await async_driver.select_value(table.select_count_sql))) == count

    if case.invalid_sql_error_policy != "emulator_retries":
        bad_stream = async_driver.select_stream(_STREAMING_MISSING_TABLE_SQL)
        with pytest.raises(Exception):
            await anext(aiter(bad_stream))
        with contextlib.suppress(Exception):
            await async_driver.rollback()
        assert int(cast("int", await async_driver.select_value(table.select_count_sql))) == count

    await dispatch_async_extra_assertions(driver, case, _STREAMING_SCOPE)


class _StreamErrorProbe(Exception):
    """Sentinel raised to force a mid-stream chunk fetch failure without a live database error."""


class _SyncStreamFetchFailSource:
    """Delegating sync stream source that forces the next chunk fetch to fail and delegates close to the origin."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def start(self) -> None:
        self._inner.start()

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        raise _StreamErrorProbe("forced mid-stream fetch failure")

    def close(self, error: bool = False) -> None:
        self._inner.close(error=error)


class _AsyncStreamFetchFailSource:
    """Delegating async stream source that forces the next chunk fetch to fail and delegates close to the origin."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    async def start(self) -> None:
        await self._inner.start()

    async def fetch_chunk(self) -> "list[dict[str, Any]]":
        raise _StreamErrorProbe("forced mid-stream fetch failure")

    async def close(self, error: bool = False) -> None:
        await self._inner.close(error=error)


def _assert_sync_stream_error_close_rollback(driver: object, case: DriverCase) -> None:
    """Assert a mid-stream fetch failure rolls back a stream-owned transaction instead of committing."""
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    sync_driver.rollback()
    stream = sync_driver.select_stream(table.select_ordered_sql, chunk_size=1)
    iterator = iter(stream)
    next(iterator)
    real_source = stream._source  # pyright: ignore[reportPrivateUsage]
    sync_driver.execute(table.insert_named_sql, name="stream_rollback_probe", value=-1, note=None)
    stream._source = _SyncStreamFetchFailSource(real_source)  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(_StreamErrorProbe):
        next(iterator)
    assert sync_driver.select(table.select_by_name_named_sql, name="stream_rollback_probe") == []
    assert int(cast("int", sync_driver.select_value(table.select_count_sql))) == case.streaming_row_count


async def _assert_async_stream_error_close_rollback(driver: object, case: DriverCase) -> None:
    """Assert a mid-stream fetch failure rolls back a stream-owned transaction instead of committing."""
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await async_driver.rollback()
    stream = async_driver.select_stream(table.select_ordered_sql, chunk_size=1)
    iterator = aiter(stream)
    await anext(iterator)
    real_source = stream._source  # pyright: ignore[reportPrivateUsage]
    supports_probe_insert = case.adapter != "cockroach_asyncpg"
    if supports_probe_insert:
        await async_driver.execute(table.insert_named_sql, name="stream_rollback_probe", value=-1, note=None)
    stream._source = _AsyncStreamFetchFailSource(real_source)  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(_StreamErrorProbe):
        await anext(iterator)
    if supports_probe_insert:
        assert await async_driver.select(table.select_by_name_named_sql, name="stream_rollback_probe") == []
    else:
        assert cast("Any", driver).connection.is_in_transaction() is False
    assert int(cast("int", await async_driver.select_value(table.select_count_sql))) == case.streaming_row_count


class _CursorCloseRecordingCursor:
    """Delegating cursor recording every close call to detect start-failure cursor leaks."""

    def __init__(self, inner: Any, closes: "list[int]") -> None:
        object.__setattr__(self, "_inner", inner)
        object.__setattr__(self, "_closes", closes)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_inner"), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(object.__getattribute__(self, "_inner"), name, value)

    def close(self, *args: Any, **kwargs: Any) -> Any:
        object.__getattribute__(self, "_closes").append(1)
        return object.__getattribute__(self, "_inner").close(*args, **kwargs)


async def _await_recording_cursor(awaitable: Any, closes: "list[int]") -> "_CursorCloseRecordingCursor":
    """Await a coroutine-returning cursor factory and wrap the resolved cursor in a close recorder."""
    real_cursor = await awaitable
    return _CursorCloseRecordingCursor(real_cursor, closes)


class _CursorCloseRecordingConnection:
    """Delegating connection issuing close-recording cursors for stream start-failure probes."""

    def __init__(self, inner: Any, closes: "list[int]") -> None:
        object.__setattr__(self, "_inner", inner)
        object.__setattr__(self, "_closes", closes)

    def __getattr__(self, name: str) -> Any:
        return getattr(object.__getattribute__(self, "_inner"), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(object.__getattribute__(self, "_inner"), name, value)

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        closes = object.__getattribute__(self, "_closes")
        result = object.__getattribute__(self, "_inner").cursor(*args, **kwargs)
        if inspect.isawaitable(result) and not hasattr(result, "execute"):
            return _await_recording_cursor(result, closes)
        return _CursorCloseRecordingCursor(result, closes)


def _assert_sync_stream_start_failure_cursor_cleanup(driver: object, case: DriverCase) -> None:
    """Assert a stream start failure closes the opened cursor exactly once instead of leaking it."""
    sync_driver = cast("SyncContractDriver", driver)
    driver_any = cast("Any", driver)
    original_connection = driver_any.connection
    closes: list[int] = []
    driver_any.connection = _CursorCloseRecordingConnection(original_connection, closes)
    try:
        bad_stream = sync_driver.select_stream(_STREAMING_MISSING_TABLE_SQL)
        with pytest.raises(Exception):
            next(iter(bad_stream))
        assert closes == [1]
    finally:
        driver_any.connection = original_connection
        with contextlib.suppress(Exception):
            sync_driver.rollback()


async def _assert_async_stream_start_failure_cursor_cleanup(driver: object, case: DriverCase) -> None:
    """Assert a stream start failure closes the opened cursor exactly once instead of leaking it."""
    async_driver = cast("AsyncContractDriver", driver)
    driver_any = cast("Any", driver)
    original_connection = driver_any.connection
    closes: list[int] = []
    driver_any.connection = _CursorCloseRecordingConnection(original_connection, closes)
    try:
        bad_stream = async_driver.select_stream(_STREAMING_MISSING_TABLE_SQL)
        with pytest.raises(Exception):
            await anext(aiter(bad_stream))
        assert closes == [1]
    finally:
        driver_any.connection = original_connection
        with contextlib.suppress(Exception):
            await async_driver.rollback()


register_sync_extra_assertion("stream_error_close:pg", _STREAMING_SCOPE, _assert_sync_stream_error_close_rollback)
register_async_extra_assertion("stream_error_close:pg", _STREAMING_SCOPE, _assert_async_stream_error_close_rollback)
register_sync_extra_assertion(
    "stream_cursor_cleanup:start_failure", _STREAMING_SCOPE, _assert_sync_stream_start_failure_cursor_cleanup
)
register_async_extra_assertion(
    "stream_cursor_cleanup:start_failure", _STREAMING_SCOPE, _assert_async_stream_start_failure_cursor_cleanup
)


__all__ = (
    "_STREAMING_SCOPE",
    "assert_async_streaming_contract",
    "assert_async_streaming_unsupported_contract",
    "assert_sync_streaming_contract",
    "assert_sync_streaming_unsupported_contract",
)
