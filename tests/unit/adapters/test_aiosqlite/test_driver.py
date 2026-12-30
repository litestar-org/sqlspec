import asyncio
import sqlite3
import threading
from collections.abc import Iterator
from threading import Thread
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import aiosqlite
import pytest
from sqlglot import parse_one

import sqlspec.adapters.aiosqlite as aiosqlite_adapter
import sqlspec.adapters.aiosqlite.data_dictionary as aiosqlite_dd_module
import sqlspec.adapters.aiosqlite.driver as aiosqlite_driver_module
from sqlspec.adapters.aiosqlite._typing import AiosqliteCursor
from sqlspec.adapters.aiosqlite.core import (
    build_profile,
    build_statement_config,
    default_statement_config,
    driver_profile,
    resolve_lastrowid,
)
from sqlspec.adapters.aiosqlite.data_dictionary import AiosqliteDataDictionary
from sqlspec.adapters.aiosqlite.driver import AiosqliteDriver
from sqlspec.adapters.aiosqlite.pool import AiosqliteConnectionPool
from sqlspec.core import ParameterStyle
from sqlspec.core.compiler import OperationType
from sqlspec.data_dictionary.dialects.sqlite import SqliteAsyncDataDictionary
from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError, UniqueViolationError


def test_rowid_eligibility_falls_back_when_table_list_is_unavailable() -> None:
    from sqlspec.adapters.aiosqlite.core import _target_supports_rowid

    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE rowid_target (id INTEGER PRIMARY KEY)")
    connection.execute("CREATE TABLE without_rowid_target (id TEXT PRIMARY KEY) WITHOUT ROWID")
    connection.execute("CREATE TABLE shadowed_without_rowid (rowid TEXT PRIMARY KEY) WITHOUT ROWID")

    class LegacyConnection:
        def execute(self, sql: str, parameters: object = ()) -> sqlite3.Cursor:
            if sql == "PRAGMA table_list":
                raise sqlite3.OperationalError
            return connection.execute(sql, cast("Any", parameters))

    legacy_connection = LegacyConnection()
    try:
        assert _target_supports_rowid(legacy_connection, (None, "rowid_target"))
        assert not _target_supports_rowid(legacy_connection, (None, "without_rowid_target"))
        assert not _target_supports_rowid(legacy_connection, (None, "shadowed_without_rowid"))
    finally:
        connection.close()


async def test_execute_select_returns_rows_and_column_names() -> None:
    connection = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection)
        result = await driver.execute("SELECT 1 AS value")
        assert result.get_data() == [{"value": 1}]
        assert result.column_names == ["value"]
    finally:
        await connection.close()


async def test_execute_insert_resolves_rowcount() -> None:
    connection = await aiosqlite.connect(":memory:")
    try:
        await connection.execute("CREATE TABLE helper_contract (id INTEGER PRIMARY KEY)")
        driver = AiosqliteDriver(connection)
        result = await driver.execute("INSERT INTO helper_contract (id) VALUES (?)", (1,))
        assert result.rows_affected == 1
    finally:
        await connection.close()


async def test_cursor_lifecycle_cursor_closed_after_normal_exit() -> None:
    conn = await aiosqlite.connect(":memory:")
    try:
        async with AiosqliteCursor(conn) as cursor:
            await cursor.execute("SELECT 1")
        with pytest.raises(sqlite3.ProgrammingError, match="closed cursor"):
            cursor._cursor.execute("SELECT 1")
    finally:
        await conn.close()


async def test_cursor_lifecycle_cursor_closed_after_exception_in_block() -> None:
    conn = await aiosqlite.connect(":memory:")
    try:
        captured_cursor = None
        with pytest.raises(aiosqlite.OperationalError):
            async with AiosqliteCursor(conn) as cursor:
                captured_cursor = cursor
                await cursor.execute("SELECT * FROM nonexistent_table_xyz")
        assert captured_cursor is not None
        with pytest.raises(sqlite3.ProgrammingError, match="closed cursor"):
            captured_cursor._cursor.execute("SELECT 1")
    finally:
        await conn.close()


async def test_cursor_lifecycle_cursor_closed_after_generic_exception_in_block() -> None:
    conn = await aiosqlite.connect(":memory:")
    try:
        captured_cursor = None
        with pytest.raises(ValueError, match="simulated error"):
            async with AiosqliteCursor(conn) as cursor:
                captured_cursor = cursor
                raise ValueError("simulated error")
        assert captured_cursor is not None
        with pytest.raises(sqlite3.ProgrammingError, match="closed cursor"):
            captured_cursor._cursor.execute("SELECT 1")
    finally:
        await conn.close()


async def test_cursor_lifecycle_aexit_does_not_suppress_exception() -> None:
    conn = await aiosqlite.connect(":memory:")
    try:
        with pytest.raises(aiosqlite.OperationalError):
            async with AiosqliteCursor(conn) as cursor:
                await cursor.execute("SELECT * FROM nonexistent_table_xyz")
    finally:
        await conn.close()


class _SelectCursor:
    def __init__(self) -> None:
        self.description = [("id",), ("name",)]
        self.rowcount = 2
        self.closed = False

    def close(self) -> None:
        self.closed = True


class _WorkerConnection:
    def __init__(self) -> None:
        self._conn = self
        self.cursor = _SelectCursor()
        self.executemany_calls: list[tuple[str, object]] = []

    async def executemany(self, sql: str, parameters: object) -> _SelectCursor:
        self.executemany_calls.append((sql, parameters))
        return self.cursor


class _BeginConnection:
    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.in_transaction = False
        self.execute_calls = 0

    async def execute(self, sql: str) -> None:
        assert sql == "BEGIN IMMEDIATE"
        self.execute_calls += 1
        if self.execute_calls <= self.failures:
            raise aiosqlite.Error("database is locked")


async def test_begin_retries_native_error_until_success(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _BeginConnection(failures=2)
    driver = AiosqliteDriver(connection=cast("Any", connection), statement_config=default_statement_config)

    async def _no_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    monkeypatch.setattr("sqlspec.adapters.aiosqlite.driver._SYSTEM_RANDOM.uniform", lambda *_args: 0.0)

    await driver.begin()

    assert connection.execute_calls == 3


async def test_begin_raises_original_error_after_retry_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _BeginConnection(failures=4)
    driver = AiosqliteDriver(connection=cast("Any", connection), statement_config=default_statement_config)

    async def _no_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    monkeypatch.setattr("sqlspec.adapters.aiosqlite.driver._SYSTEM_RANDOM.uniform", lambda *_args: 0.0)

    with pytest.raises(SQLSpecError, match="Failed to begin transaction after retries") as exc_info:
        await driver.begin()

    assert connection.execute_calls == 4
    assert isinstance(exc_info.value.__cause__, aiosqlite.Error)


async def test_execute_many_inserts_records() -> None:
    conn = await aiosqlite.connect(":memory:")
    try:
        await conn.execute("CREATE TABLE test_many (value TEXT)")
        driver = AiosqliteDriver(connection=conn, statement_config=default_statement_config)
        result = await driver.execute_many("INSERT INTO test_many (value) VALUES (?)", [("a",), ("b",)])
        assert result.operation_type == "INSERT"
        assert result.rows_affected == 2
        async with conn.execute("SELECT COUNT(*) FROM test_many") as cursor:
            row = await cursor.fetchone()
            assert row is not None and row[0] == 2
    finally:
        await conn.close()


class _FakeConnection:
    def __init__(self) -> None:
        self.executed: list[str] = []
        self.scripted: list[str] = []

    async def execute(self, sql: str) -> None:
        self.executed.append(sql)

    async def executescript(self, script: str) -> None:
        self.scripted.append(script)

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def close(self) -> None:
        return None


class _FakeConnectProxy:
    def __init__(self, connection: _FakeConnection) -> None:
        self._thread = Thread(target=lambda: None)
        self._connection = connection

    def __await__(self) -> Any:

        async def _resolve() -> _FakeConnection:
            return self._connection

        return _resolve().__await__()


async def test_pool_acquire_does_not_sleep_on_fast_path(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.adapters.aiosqlite import pool as pool_module

    sleep_calls: list[float] = []

    async def _record_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    proxy = _FakeConnectProxy(_FakeConnection())
    pool = AiosqliteConnectionPool({"database": "file:test_acquire?mode=memory&cache=shared", "uri": True}, pool_size=3)
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: proxy)
    monkeypatch.setattr(pool_module.asyncio, "sleep", _record_sleep)
    pool_conn = await pool._create_connection()
    pool._queue.put_nowait(pool_conn)
    connection = await pool.acquire()
    assert sleep_calls == []
    assert connection is pool_conn
    await pool._retire_connection(pool_conn, reason="test_cleanup")


async def test_pool_acquire_acquire_multiple_concurrent_no_sleep_serialization(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.adapters.aiosqlite import pool as pool_module

    sleep_calls: list[float] = []

    async def _record_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    pool_size = 5
    pool = AiosqliteConnectionPool(
        {"database": "file:concurrent_test?mode=memory&cache=shared", "uri": True}, pool_size=pool_size
    )
    proxies: Iterator[_FakeConnectProxy] = iter(_FakeConnectProxy(_FakeConnection()) for _ in range(pool_size))
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: next(proxies))
    monkeypatch.setattr(pool_module.asyncio, "sleep", _record_sleep)
    for _ in range(pool_size):
        pool_conn = await pool._create_connection()
        pool._queue.put_nowait(pool_conn)

    async def _acquire_and_release() -> None:
        connection = await pool.acquire()
        await pool.release(connection)

    await asyncio.gather(*[_acquire_and_release() for _ in range(pool_size)])
    assert sleep_calls == []


def test_profile_build_profile_includes_named_colon_in_supported_styles() -> None:
    profile = build_profile()
    assert ParameterStyle.NAMED_COLON in profile.supported_styles


def test_profile_build_profile_includes_named_colon_in_supported_execution_styles() -> None:
    profile = build_profile()
    assert profile.supported_execution_styles is not None
    assert ParameterStyle.NAMED_COLON in profile.supported_execution_styles


def test_profile_build_profile_default_style_remains_qmark() -> None:
    profile = build_profile()
    assert profile.default_style == ParameterStyle.QMARK
    assert profile.default_execution_style == ParameterStyle.QMARK


def test_profile_build_profile_qmark_still_supported() -> None:
    profile = build_profile()
    assert ParameterStyle.QMARK in profile.supported_styles
    assert profile.supported_execution_styles is not None
    assert ParameterStyle.QMARK in profile.supported_execution_styles


def test_profile_build_statement_config_disables_parameter_type_wrapping() -> None:
    config = build_statement_config()
    assert config.enable_parameter_type_wrapping is False


def test_profile_default_statement_config_disables_parameter_type_wrapping() -> None:
    assert default_statement_config.enable_parameter_type_wrapping is False


def test_profile_driver_profile_module_singleton_has_named_colon() -> None:
    assert ParameterStyle.NAMED_COLON in driver_profile.supported_styles
    assert driver_profile.supported_execution_styles is not None
    assert ParameterStyle.NAMED_COLON in driver_profile.supported_execution_styles


def test_profile_aiosqlite_profile_parity_with_sqlite_profile() -> None:
    from sqlspec.adapters.sqlite.core import build_profile as sqlite_build_profile

    aio_profile = build_profile()
    sqlite_profile = sqlite_build_profile()
    assert aio_profile.supported_styles == sqlite_profile.supported_styles
    assert aio_profile.supported_execution_styles == sqlite_profile.supported_execution_styles
    assert aio_profile.default_style == sqlite_profile.default_style
    assert aio_profile.default_execution_style == sqlite_profile.default_execution_style


def test_profile_aiosqlite_statement_config_parity_with_sqlite() -> None:
    from sqlspec.adapters.sqlite.core import build_statement_config as sqlite_build_statement_config

    aio_config = build_statement_config()
    sqlite_config = sqlite_build_statement_config()
    assert aio_config.enable_parameter_type_wrapping == sqlite_config.enable_parameter_type_wrapping


class _AsyncAutocommitConnection:
    """Mimics an aiosqlite connection wrapping a Python 3.12+ sqlite3 connection in autocommit mode."""

    def __init__(self, in_transaction: bool = True, autocommit: bool = True) -> None:
        self.autocommit = autocommit
        self.in_transaction = in_transaction
        self._conn = self
        self.statements: list[str] = []
        self.commit_calls = 0
        self.rollback_calls = 0

    async def execute(self, sql: str, parameters: object = ()) -> None:
        _ = parameters
        self.statements.append(sql)

    async def commit(self) -> None:
        self.commit_calls += 1

    async def rollback(self) -> None:
        self.rollback_calls += 1


@pytest.mark.parametrize(
    ("method", "statement"), [("commit", "COMMIT"), ("rollback", "ROLLBACK")], ids=["commit", "rollback"]
)
async def test_aiosqlite_autocommit_mode_ends_transactions_with_explicit_statement(
    method: str, statement: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In autocommit mode AiosqliteDriver commit/rollback must execute explicit SQL."""
    monkeypatch.setattr("sqlspec.adapters.aiosqlite.core.SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", True)
    connection = _AsyncAutocommitConnection(in_transaction=True, autocommit=True)
    driver = AiosqliteDriver(connection=cast("Any", connection), statement_config=default_statement_config)

    await getattr(driver, method)()

    assert connection.statements == [statement]
    assert connection.commit_calls == 0
    assert connection.rollback_calls == 0


@pytest.mark.parametrize("method", ["commit", "rollback"])
async def test_aiosqlite_autocommit_mode_skips_statement_without_open_transaction(
    method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ending a transaction in autocommit mode without an open transaction must be a no-op."""
    monkeypatch.setattr("sqlspec.adapters.aiosqlite.core.SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", True)
    connection = _AsyncAutocommitConnection(in_transaction=False, autocommit=True)
    driver = AiosqliteDriver(connection=cast("Any", connection), statement_config=default_statement_config)

    await getattr(driver, method)()

    assert connection.statements == []
    assert connection.commit_calls == 0
    assert connection.rollback_calls == 0


async def test_aiosqlite_begin_honors_mode_and_rejects_invalid_mode() -> None:
    connection = _AsyncAutocommitConnection(in_transaction=False)
    driver = AiosqliteDriver(
        connection=cast("Any", connection), driver_features={"default_transaction_mode": "EXCLUSIVE"}
    )
    await driver.begin(mode="DEFERRED")
    await driver.begin()
    with pytest.raises(ImproperConfigurationError, match="Transaction mode"):
        await driver.begin(mode=cast("Any", "INVALID"))
    assert connection.statements == ["BEGIN DEFERRED", "BEGIN EXCLUSIVE"]


def test_aiosqlite_adapter_exports_pool_types() -> None:
    for name in (
        "AiosqliteConnectionPool",
        "AiosqliteConnectTimeoutError",
        "AiosqlitePoolClosedError",
        "AiosqlitePoolConnection",
    ):
        assert name in aiosqlite_adapter.__all__
        assert getattr(aiosqlite_adapter, name) is not None


async def test_aiosqlite_pool_tracks_in_flight_creations_and_connection_registry() -> None:
    pool = AiosqliteConnectionPool(connection_parameters={"database": ":memory:"})
    try:
        assert pool._in_flight_creations == 0
        async with pool.get_connection() as conn:
            assert conn is not None
            assert pool.size() == 1
    finally:
        await pool.close()
        assert pool.size() == 0


async def test_aiosqlite_cache_hit_preserves_ambient_exception_and_formats_wire_sql() -> None:
    import sys

    connection = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection=connection)
        await driver.execute("SELECT 1 AS value")

        ambient_preserved = False
        try:
            raise RuntimeError("ambient error")
        except RuntimeError as exc:
            result = await driver.execute("SELECT 1 AS value")
            ambient_preserved = sys.exc_info()[1] is exc
            assert result.data == [(1,)]
        assert ambient_preserved
    finally:
        await connection.close()


async def test_aiosqlite_cursor_lazy_allocation() -> None:
    conn = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection=conn)
        result = await driver.execute("SELECT 1 AS probe")
        assert result.data == [(1,)]
    finally:
        await conn.close()


async def test_aiosqlite_data_dictionary_version_cached_across_drivers() -> None:
    conn1 = await aiosqlite.connect(":memory:")
    conn2 = await aiosqlite.connect(":memory:")
    try:
        driver1 = AiosqliteDriver(connection=conn1)
        driver2 = AiosqliteDriver(connection=conn2)
        v1 = await driver1.data_dictionary.get_version(driver1)
        v2 = await driver2.data_dictionary.get_version(driver2)
        assert v1 is not None
        assert v1 is v2
    finally:
        await conn1.close()
        await conn2.close()


async def test_aiosqlite_dispatch_execute_script_emits_events() -> None:
    conn = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection=conn)
        result = await driver.execute_script("CREATE TABLE scr_t (x INT); INSERT INTO scr_t VALUES (1);")
        assert result.total_statements == 2
        assert result.successful_statements == 2
    finally:
        await conn.close()


@pytest.mark.parametrize(
    ("operation_type", "rowcount"),
    [
        ("SELECT", 1),
        ("UPDATE", 1),
        ("DELETE", 1),
        ("DDL", 1),
        ("SCRIPT", 1),
        ("COMMAND", 1),
        ("INSERT", 0),
        ("INSERT", -1),
    ],
)
def test_lastrowid_guard_skips_metadata(operation_type: OperationType, rowcount: int) -> None:
    """Ensure resolve_lastrowid returns None without accessing connection or cursor attributes."""
    connection = Mock(spec=[])
    cursor = Mock(spec=[])
    cache = cast("dict[tuple[str | None, str], bool]", Mock(spec=[]))
    expression = parse_one("INSERT INTO test (value) VALUES ('x')", read="sqlite")

    assert resolve_lastrowid(connection, cursor, operation_type, rowcount, expression, cache) is None


def test_lastrowid_resolution_reaches_metadata_for_successful_insert() -> None:
    """Ensure successful INSERT operations attempt schema and cache metadata resolution."""
    connection = Mock(spec=[])
    cursor = Mock(spec=[])
    cache = cast("dict[tuple[str | None, str], bool]", Mock(spec=[]))
    expression = parse_one("INSERT INTO test (value) VALUES ('x')", read="sqlite")

    with pytest.raises(AttributeError):
        resolve_lastrowid(connection, cursor, "INSERT", 1, expression, cache)


async def test_aiosqlite_transaction_open_checks_worker_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """Async _connection_in_transaction_async dispatches through _check_in_transaction on the worker thread."""
    conn = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection=conn)
        observed_threads: list[int] = []
        original_read = aiosqlite_driver_module._read_in_transaction_on_worker  # pyright: ignore[reportPrivateUsage]

        def _spy_read(raw_conn: Any) -> bool:
            observed_threads.append(threading.get_ident())
            return original_read(raw_conn)

        monkeypatch.setattr("sqlspec.adapters.aiosqlite.driver._read_in_transaction_on_worker", _spy_read)
        assert await driver._connection_in_transaction_async() is False
        await driver.begin()
        assert await driver._connection_in_transaction_async() is True
        await driver.rollback()
        assert await driver._connection_in_transaction_async() is False
        assert observed_threads
        assert all(tid != threading.get_ident() for tid in observed_threads)
    finally:
        await conn.close()


def _record_worker_round_trips(connection: aiosqlite.Connection, monkeypatch: pytest.MonkeyPatch) -> "list[str]":
    round_trips: list[str] = []
    execute_on_worker: Any = connection._execute

    async def recorded(function: Any, *args: Any, **kwargs: Any) -> Any:
        round_trips.append(getattr(function, "__name__", repr(function)))
        return await execute_on_worker(function, *args, **kwargs)

    monkeypatch.setattr(connection, "_execute", recorded)
    return round_trips


async def test_each_statement_takes_one_worker_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection=connection)
        await driver.execute_script("CREATE TABLE round_trips (id INTEGER PRIMARY KEY, value TEXT)")
        round_trips = _record_worker_round_trips(connection, monkeypatch)

        await driver.begin()
        begin_round_trips = len(round_trips)
        round_trips.clear()
        many = await driver.execute_many("INSERT INTO round_trips (value) VALUES (?)", [("a",), ("b",), ("c",)])
        many_round_trips = len(round_trips)
        round_trips.clear()
        inserted = await driver.execute("INSERT INTO round_trips (value) VALUES (:value)", {"value": "d"})
        insert_round_trips = len(round_trips)
        round_trips.clear()
        await driver.execute_script(
            "UPDATE round_trips SET value = 'z' WHERE id = 1; DELETE FROM round_trips WHERE id = 2"
        )
        script_round_trips = len(round_trips)
        selected = await driver.execute("SELECT value FROM round_trips WHERE id = :id", {"id": 1})

        assert (begin_round_trips, many_round_trips, insert_round_trips, script_round_trips) == (1, 1, 1, 2)
        assert many.rows_affected == 3
        assert inserted.rows_affected == 1
        assert inserted.last_inserted_id == 4
        assert selected.get_data() == [{"value": "z"}]
        assert connection.in_transaction
    finally:
        await connection.close()


async def test_failing_statement_without_cursor_round_trip_maps_error_and_keeps_connection_usable() -> None:
    connection = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection=connection)
        await driver.execute_script("CREATE TABLE unique_values (id INTEGER PRIMARY KEY)")

        with pytest.raises(UniqueViolationError):
            await driver.execute_many("INSERT INTO unique_values (id) VALUES (?)", [(1,), (1,)])
        with pytest.raises(SQLSpecError):
            await driver.execute_script(
                "INSERT INTO unique_values (id) VALUES (2); INSERT INTO missing_table VALUES (1)"
            )

        assert await driver.select_value("SELECT COUNT(*) FROM unique_values WHERE id = 2") == 1
    finally:
        await connection.close()


async def test_subclass_dispatch_override_still_receives_an_open_cursor() -> None:
    received: list[Any] = []

    class _CursorUsingDriver(AiosqliteDriver):
        async def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
            received.append(cursor)
            await cursor.execute("INSERT INTO subclass_rows (value) VALUES ('from-cursor')")
            return await super().dispatch_execute_many(cursor, statement)

    connection = await aiosqlite.connect(":memory:")
    try:
        driver = _CursorUsingDriver(connection=connection)
        await driver.execute_script("CREATE TABLE subclass_rows (id INTEGER PRIMARY KEY, value TEXT)")

        result = await driver.execute_many("INSERT INTO subclass_rows (value) VALUES (?)", [("a",), ("b",)])

        assert result.rows_affected == 2
        assert isinstance(received[0], aiosqlite.Cursor)
        assert await driver.select_value("SELECT COUNT(*) FROM subclass_rows") == 3
    finally:
        await connection.close()


class _FakeAsyncVersionDriver:
    """Minimal async driver double tracking version queries."""

    def __init__(self, version_value: Any) -> None:
        self.version_value = version_value
        self.calls: list[Any] = []

    async def select_value_or_none(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        _ = args, kwargs
        self.calls.append(statement)
        return self.version_value


def test_aiosqlite_data_dictionary_subclass_contract() -> None:
    """AiosqliteDataDictionary inherits directly from SqliteAsyncDataDictionary."""
    assert issubclass(AiosqliteDataDictionary, SqliteAsyncDataDictionary)
    assert AiosqliteDataDictionary.dialect == "sqlite"
    assert aiosqlite_dd_module.__all__ == ("AiosqliteDataDictionary",)
    assert isinstance(AiosqliteDataDictionary(), SqliteAsyncDataDictionary)


async def test_aiosqlite_data_dictionary_local_version_fast_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """get_version reads sqlite3.sqlite_version without querying the driver and caches the result."""
    monkeypatch.setattr(AiosqliteDataDictionary, "_shared_version_info", None)
    driver1 = _FakeAsyncVersionDriver(version_value="9.9.9")
    driver2 = _FakeAsyncVersionDriver(version_value="9.9.9")
    dd = AiosqliteDataDictionary()

    version1 = await dd.get_version(cast("Any", driver1))
    version2 = await dd.get_version(cast("Any", driver2))

    expected_parts = tuple(int(part) for part in sqlite3.sqlite_version.split(".")[:3])
    assert version1 is not None
    assert (version1.major, version1.minor, version1.patch) == expected_parts
    assert version2 is version1
    assert AiosqliteDataDictionary._shared_version_info is version1
    assert driver1.calls == []
    assert driver2.calls == []


@pytest.mark.parametrize(
    ("query_result", "expected_tuple"),
    [("3.45.2", (3, 45, 2)), (None, None), ("unparseable-version", None)],
    ids=["parsed_version", "missing_version", "invalid_version"],
)
async def test_aiosqlite_data_dictionary_version_driver_query_fallback(
    monkeypatch: pytest.MonkeyPatch, query_result: str | None, expected_tuple: tuple[int, int, int] | None
) -> None:
    """get_version falls back to driver.select_value_or_none when sqlite3.sqlite_version is unavailable."""
    monkeypatch.setattr(AiosqliteDataDictionary, "_shared_version_info", None)
    monkeypatch.setattr(aiosqlite_dd_module, "sqlite3", SimpleNamespace(sqlite_version=None))

    dd = AiosqliteDataDictionary()
    driver = _FakeAsyncVersionDriver(version_value=query_result)
    first = await dd.get_version(cast("Any", driver))
    second = await dd.get_version(cast("Any", driver))

    assert len(driver.calls) == 1
    if expected_tuple is None:
        assert first is None
        assert second is None
        assert AiosqliteDataDictionary._shared_version_info is None
    else:
        assert first is not None
        assert (first.major, first.minor, first.patch) == expected_tuple
        assert second is first
        assert AiosqliteDataDictionary._shared_version_info is first

        other_driver = _FakeAsyncVersionDriver(version_value="0.0.0")
        cached = await dd.get_version(cast("Any", other_driver))
        assert cached is first
        assert other_driver.calls == []


async def test_aiosqlite_connection_in_transaction_uses_tracked_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """_connection_in_transaction tracks begin/commit/rollback without reading raw in_transaction."""
    main_thread = threading.get_ident()
    original_prop = aiosqlite.Connection.in_transaction

    def _guard_main_thread(self: aiosqlite.Connection) -> bool:
        if threading.get_ident() == main_thread:
            raise AssertionError("in_transaction must not be read from the event-loop thread")
        assert original_prop.fget is not None
        return bool(original_prop.fget(self))

    monkeypatch.setattr(aiosqlite.Connection, "in_transaction", property(_guard_main_thread))
    conn = await aiosqlite.connect(":memory:")
    try:
        driver = AiosqliteDriver(connection=conn, statement_config=default_statement_config)
        assert driver._connection_in_transaction() is False
        await driver.begin()
        assert driver._connection_in_transaction() is True
        await driver.commit()
        assert driver._connection_in_transaction() is False
        await driver.begin()
        assert driver._connection_in_transaction() is True
        await driver.rollback()
        assert driver._connection_in_transaction() is False
    finally:
        await conn.close()

    class _FailingBeginConnection:
        def __init__(self) -> None:
            self.in_transaction = False

        async def execute(self, sql: str, parameters: object = ()) -> None:
            _ = sql, parameters
            raise sqlite3.OperationalError("syntax error")

    failing_driver = AiosqliteDriver(
        connection=cast("Any", _FailingBeginConnection()), statement_config=default_statement_config
    )
    with pytest.raises(SQLSpecError):
        await failing_driver.begin()
    assert failing_driver._connection_in_transaction() is False
