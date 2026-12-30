"""Unit tests for the aiosqlite connection pool acquisition contract."""

import asyncio
import sqlite3
import threading
from pathlib import Path
from threading import Thread
from typing import TYPE_CHECKING, Any, Literal, cast
from unittest.mock import AsyncMock, patch

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.aiosqlite import pool as pool_module
from sqlspec.adapters.aiosqlite.pool import (
    SQLITE_BUSY_TIMEOUT,
    SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS,
    SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS,
    SQLITE_MEMORY_CACHE_SIZE,
    AiosqliteConnectionPool,
    AiosqliteConnectTimeoutError,
)
from sqlspec.adapters.sqlite.pool import SQLITE_BUSY_TIMEOUT as SYNC_SQLITE_BUSY_TIMEOUT
from sqlspec.adapters.sqlite.pool import SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS as SYNC_SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS
from sqlspec.adapters.sqlite.pool import SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS as SYNC_SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS
from sqlspec.adapters.sqlite.pool import SQLITE_MEMORY_CACHE_SIZE as SYNC_SQLITE_MEMORY_CACHE_SIZE

if TYPE_CHECKING:
    from sqlspec.adapters.aiosqlite._typing import AiosqliteConnection

__all__ = (
    "test_acquire_and_release_idle_fast_path",
    "test_acquire_enforces_connect_timeout_on_pool_exhaustion",
    "test_close_continues_after_a_native_connection_was_closed",
    "test_concurrent_first_acquire_on_new_file_database_succeeds",
    "test_default_pool_uses_native_like_shared_pragma_profile",
    "test_disable_optimizations_preserves_native_memory_profile",
    "test_file_pool_uses_wal_normal_and_shared_busy_timeout",
    "test_file_pragma_script_fallback_replays_file_profile",
    "test_new_connection_handles_none_sqlite_errorcode",
    "test_optimization_and_foreign_key_flags_are_independent",
    "test_post_connect_failure_closes_raw_connection",
    "test_pragma_script_fallback_continues_after_optimization_failure",
    "test_pragma_script_fallback_honors_independent_flags",
    "test_pragma_script_fallback_surfaces_explicit_foreign_key_failure",
    "test_pragma_script_fallback_uses_native_like_defaults",
    "test_shared_memory_pragma_script_fallback_replays_read_uncommitted",
    "test_shared_memory_preserves_read_uncommitted",
    "test_sqlite_family_pragma_defaults_are_equal",
    "test_wal_setup_failure_propagates_from_new_connection",
    "test_wal_setup_retries_locks_and_propagates_errors",
)

pytest.importorskip("aiosqlite", reason="aiosqlite adapter requires the aiosqlite package")


def test_sqlite_family_pragma_defaults_are_equal() -> None:
    assert SQLITE_BUSY_TIMEOUT == SYNC_SQLITE_BUSY_TIMEOUT == 5000
    assert SQLITE_MEMORY_CACHE_SIZE == SYNC_SQLITE_MEMORY_CACHE_SIZE == -16000
    assert SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS is SYNC_SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS is True
    assert SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS is SYNC_SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS is False


async def test_default_pool_uses_native_like_shared_pragma_profile() -> None:
    pool = AiosqliteConnectionPool({"database": ":memory:", "timeout": 30.0})
    pool_connection = await pool.acquire()
    try:
        connection = pool_connection.connection
        assert await _read_pragma(connection, "PRAGMA foreign_keys") == 0
        assert await _read_pragma(connection, "PRAGMA busy_timeout") == 5000
        assert await _read_pragma(connection, "PRAGMA cache_size") == -16000
        assert await _read_pragma(connection, "PRAGMA journal_mode") == "memory"
        assert await _read_pragma(connection, "PRAGMA synchronous") == 0
        assert await _read_pragma(connection, "PRAGMA temp_store") == 2
    finally:
        await pool.release(pool_connection)
        await pool.close()


async def test_disable_optimizations_preserves_native_memory_profile() -> None:
    native_connection = sqlite3.connect(":memory:", timeout=30.0)
    pool = AiosqliteConnectionPool({"database": ":memory:", "timeout": 30.0}, enable_optimizations=False)
    pool_connection = await pool.acquire()
    try:
        connection = pool_connection.connection
        assert (
            await _read_pragma(connection, "PRAGMA journal_mode")
            == native_connection.execute("PRAGMA journal_mode").fetchone()[0]
        )
        assert (
            await _read_pragma(connection, "PRAGMA synchronous")
            == native_connection.execute("PRAGMA synchronous").fetchone()[0]
        )
        assert (
            await _read_pragma(connection, "PRAGMA temp_store")
            == native_connection.execute("PRAGMA temp_store").fetchone()[0]
        )
        assert (
            await _read_pragma(connection, "PRAGMA cache_size")
            == native_connection.execute("PRAGMA cache_size").fetchone()[0]
        )
        assert (
            await _read_pragma(connection, "PRAGMA busy_timeout")
            == native_connection.execute("PRAGMA busy_timeout").fetchone()[0]
        )
        assert (
            await _read_pragma(connection, "PRAGMA foreign_keys")
            == native_connection.execute("PRAGMA foreign_keys").fetchone()[0]
        )
    finally:
        await pool.release(pool_connection)
        await pool.close()
        native_connection.close()


async def test_file_pool_uses_wal_normal_and_shared_busy_timeout(tmp_path: Path) -> None:
    pool = AiosqliteConnectionPool({"database": tmp_path / "profile.db", "timeout": 30.0})
    pool_connection = await pool.acquire()
    try:
        connection = pool_connection.connection
        assert await _read_pragma(connection, "PRAGMA journal_mode") == "wal"
        assert await _read_pragma(connection, "PRAGMA synchronous") == 1
        assert await _read_pragma(connection, "PRAGMA busy_timeout") == 5000
        assert await _read_pragma(connection, "PRAGMA foreign_keys") == 0
    finally:
        await pool.release(pool_connection)
        await pool.close()


@pytest.mark.parametrize(
    ("enable_optimizations", "enable_foreign_keys", "expected_foreign_keys", "expected_cache_size"),
    [(False, True, 1, None), (True, False, 0, -16000)],
)
async def test_optimization_and_foreign_key_flags_are_independent(
    enable_optimizations: bool, enable_foreign_keys: bool, expected_foreign_keys: int, expected_cache_size: int | None
) -> None:
    pool = AiosqliteConnectionPool(
        {"database": ":memory:"}, enable_optimizations=enable_optimizations, enable_foreign_keys=enable_foreign_keys
    )
    pool_connection = await pool.acquire()
    try:
        connection = pool_connection.connection
        assert await _read_pragma(connection, "PRAGMA foreign_keys") == expected_foreign_keys
        cache_size = await _read_pragma(connection, "PRAGMA cache_size")
        if expected_cache_size is None:
            assert cache_size != -16000
        else:
            assert cache_size == expected_cache_size
    finally:
        await pool.release(pool_connection)
        await pool.close()


async def test_shared_memory_preserves_read_uncommitted() -> None:
    pool = AiosqliteConnectionPool({"database": "file:pragma_contract?mode=memory&cache=shared", "uri": True})
    pool_connection = await pool.acquire()
    try:
        assert await _read_pragma(pool_connection.connection, "PRAGMA read_uncommitted") == 1
    finally:
        await pool.release(pool_connection)
        await pool.close()


async def test_pragma_script_fallback_uses_native_like_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _FallbackConnection()
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: _FallbackConnectProxy(connection))
    pool = AiosqliteConnectionPool({"database": ":memory:"})

    await pool._create_connection()

    assert connection.executed == [
        "PRAGMA journal_mode = MEMORY",
        "PRAGMA synchronous = OFF",
        "PRAGMA temp_store = MEMORY",
        "PRAGMA cache_size = -16000",
        "PRAGMA busy_timeout = 5000",
    ]
    await pool.close()


async def test_pragma_script_fallback_honors_independent_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _FallbackConnection()
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: _FallbackConnectProxy(connection))
    pool = AiosqliteConnectionPool({"database": ":memory:"}, enable_optimizations=False, enable_foreign_keys=True)

    await pool._create_connection()

    assert connection.executed == ["PRAGMA foreign_keys = ON"]
    await pool.close()


async def test_pragma_script_fallback_surfaces_explicit_foreign_key_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _FallbackConnection(fail_statement="PRAGMA foreign_keys = ON")
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: _FallbackConnectProxy(connection))
    pool = AiosqliteConnectionPool({"database": ":memory:"}, enable_foreign_keys=True)

    with pytest.raises(RuntimeError, match="individual pragma failed"):
        await pool._create_connection()

    assert connection.executed == [
        "PRAGMA journal_mode = MEMORY",
        "PRAGMA synchronous = OFF",
        "PRAGMA temp_store = MEMORY",
        "PRAGMA cache_size = -16000",
        "PRAGMA busy_timeout = 5000",
        "PRAGMA foreign_keys = ON",
    ]
    await pool.close()


async def test_pragma_script_fallback_continues_after_optimization_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _FallbackConnection(fail_statement="PRAGMA synchronous = OFF")
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: _FallbackConnectProxy(connection))
    pool = AiosqliteConnectionPool({"database": ":memory:"})

    await pool._create_connection()

    assert connection.executed == [
        "PRAGMA journal_mode = MEMORY",
        "PRAGMA synchronous = OFF",
        "PRAGMA temp_store = MEMORY",
        "PRAGMA cache_size = -16000",
        "PRAGMA busy_timeout = 5000",
    ]
    await pool.close()


async def test_file_pragma_script_fallback_replays_file_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _FallbackConnection()
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: _FallbackConnectProxy(connection))
    pool = AiosqliteConnectionPool({"database": "profile.db", "timeout": 30.0})

    await pool._create_connection()

    assert connection.executed == [
        "PRAGMA journal_mode = WAL",
        "PRAGMA synchronous = NORMAL",
        "PRAGMA busy_timeout = 5000",
    ]
    await pool.close()


async def test_shared_memory_pragma_script_fallback_replays_read_uncommitted(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _FallbackConnection()
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: _FallbackConnectProxy(connection))
    pool = AiosqliteConnectionPool({"database": "file:fallback?mode=memory&cache=shared", "uri": True, "timeout": 30.0})

    await pool._create_connection()

    assert connection.executed == [
        "PRAGMA journal_mode = MEMORY",
        "PRAGMA synchronous = OFF",
        "PRAGMA temp_store = MEMORY",
        "PRAGMA cache_size = -16000",
        "PRAGMA busy_timeout = 5000",
        "PRAGMA read_uncommitted = ON",
    ]
    await pool.close()


@pytest.mark.parametrize("error", [RuntimeError("hook failed"), asyncio.CancelledError()])
async def test_post_connect_failure_closes_raw_connection(
    error: BaseException, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = _FallbackConnection(script_fails=False)
    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_: _FallbackConnectProxy(connection))

    async def failing_hook(_connection: Any) -> None:
        raise error

    pool = AiosqliteConnectionPool({"database": ":memory:"}, on_connection_create=failing_hook)

    with pytest.raises(type(error)):
        await pool._create_connection()

    assert connection.closed is True


async def test_acquire_enforces_connect_timeout_on_pool_exhaustion() -> None:
    """A saturated pool raises AiosqliteConnectTimeoutError instead of blocking.

    The acquire is bounded by an outer wait_for so the test fails fast rather than
    hanging the suite if the pool blocks.
    """
    pool = AiosqliteConnectionPool({"database": ":memory:"}, pool_size=1, connect_timeout=0.2)
    held = await pool.acquire()
    try:
        with pytest.raises(AiosqliteConnectTimeoutError):
            await asyncio.wait_for(pool.acquire(), timeout=5.0)
    finally:
        await pool.release(held)
        await pool.close()


async def test_concurrent_first_acquire_on_new_file_database_succeeds(tmp_path: Path) -> None:
    for iteration in range(20):
        pools = [
            AiosqliteConnectionPool({"database": str(tmp_path / f"concurrent-{iteration}.sqlite")}) for _ in range(4)
        ]

        async def acquire(pool: AiosqliteConnectionPool) -> str | int:
            connection = await pool.acquire()
            try:
                return await _read_pragma(connection.connection, "PRAGMA journal_mode")
            finally:
                await pool.release(connection)

        try:
            results = await asyncio.gather(*(acquire(pool) for pool in pools), return_exceptions=True)
            assert results == ["wal"] * 4
        finally:
            await asyncio.gather(*(pool.close() for pool in pools))


@pytest.mark.parametrize(
    ("message", "failures", "calls"),
    [("database is locked", 2, 3), ("database is locked", 50, 50), ("disk I/O error", 1, 1)],
)
async def test_wal_setup_retries_locks_and_propagates_errors(
    monkeypatch: pytest.MonkeyPatch, message: str, failures: int, calls: int
) -> None:
    connection = AsyncMock()
    connection.execute.side_effect = [sqlite3.OperationalError(message)] * failures + [None]
    monkeypatch.setattr(pool_module.asyncio, "sleep", AsyncMock())
    if failures == 2:
        await pool_module._enable_wal(connection)
    else:
        with pytest.raises(sqlite3.OperationalError, match=message):
            await pool_module._enable_wal(connection)
    assert connection.execute.call_count == calls


async def test_wal_setup_failure_propagates_from_new_connection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(
        pool_module, "_enable_wal", AsyncMock(side_effect=sqlite3.OperationalError("database is locked"))
    )
    pool = AiosqliteConnectionPool({"database": str(tmp_path / "failure.sqlite")})
    try:
        with pytest.raises(sqlite3.OperationalError, match="database is locked"):
            await pool.new_connection()
    finally:
        await pool.close()


async def test_close_continues_after_a_native_connection_was_closed() -> None:
    pool = AiosqliteConnectionPool({"database": ":memory:"}, pool_size=2)
    first = await pool.acquire()
    second = await pool.acquire()
    try:
        await first.connection.close()
        await pool.close()
        with pytest.raises(ValueError, match="no active connection"):
            await second.connection.execute("SELECT 1")
    finally:
        await second.connection.close()
        await pool.close()


async def test_acquire_and_release_idle_fast_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Warm idle connection acquire skips asyncio.wait_for and checks transaction state once on the worker thread."""
    pool = AiosqliteConnectionPool({"database": str(tmp_path / "fast_path.sqlite")}, pool_size=2, min_size=1)
    try:
        async with pool.get_connection() as conn:
            cursor = await conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
            await cursor.close()
            await conn.commit()

        wait_for_calls = 0
        end_tx_calls = 0
        original_wait_for = pool_module.asyncio.wait_for
        original_end_tx = pool_module.end_transaction

        async def spy_wait_for(aw: Any, timeout: float | None = None) -> Any:
            nonlocal wait_for_calls
            wait_for_calls += 1
            return await original_wait_for(aw, timeout=timeout)

        async def spy_end_tx(connection: Any, *, commit: bool, supports_autocommit: bool | None = None) -> None:
            nonlocal end_tx_calls
            end_tx_calls += 1
            await original_end_tx(connection, commit=commit, supports_autocommit=supports_autocommit)

        monkeypatch.setattr(pool_module.asyncio, "wait_for", spy_wait_for)
        monkeypatch.setattr(pool_module, "end_transaction", spy_end_tx)

        for _ in range(10):
            async with pool.get_connection() as conn:
                cursor = await conn.execute("SELECT 1")
                row = await cursor.fetchone()
                await cursor.close()
                assert row == (1,)

        assert wait_for_calls == 0
        assert end_tx_calls == 10

        async with pool.get_connection() as conn:
            cursor = await conn.execute("INSERT INTO items (name) VALUES ('dirty')")
            await cursor.close()

        assert end_tx_calls == 11

        async with pool.get_connection() as conn:
            cursor = await conn.execute("SELECT COUNT(*) FROM items")
            row = await cursor.fetchone()
            await cursor.close()
            assert row == (1,)
    finally:
        await pool.close()


async def _read_pragma(
    connection: "AiosqliteConnection",
    statement: Literal[
        "PRAGMA foreign_keys",
        "PRAGMA busy_timeout",
        "PRAGMA cache_size",
        "PRAGMA journal_mode",
        "PRAGMA synchronous",
        "PRAGMA temp_store",
        "PRAGMA read_uncommitted",
    ],
) -> int | str:
    cursor = await connection.execute(statement)
    try:
        row = await cursor.fetchone()
        assert row is not None
        return cast("int | str", row[0])
    finally:
        await cursor.close()


class _FallbackConnection:
    def __init__(self, fail_statement: str | None = None, *, script_fails: bool = True) -> None:
        self.executed: list[str] = []
        self.fail_statement = fail_statement
        self.script_fails = script_fails
        self.closed = False

    async def executescript(self, _script: str) -> None:
        if self.script_fails:
            raise RuntimeError("script unavailable")

    async def execute(self, statement: str) -> None:
        self.executed.append(statement)
        if statement == self.fail_statement:
            raise RuntimeError("individual pragma failed")

    async def commit(self) -> None:
        return None

    async def close(self) -> None:
        self.closed = True


class _FallbackConnectProxy:
    def __init__(self, connection: _FallbackConnection) -> None:
        self._thread = Thread(target=lambda: None)
        self._connection = connection

    def __await__(self) -> Any:
        async def resolve() -> _FallbackConnection:
            return self._connection

        return resolve().__await__()


async def test_release_retires_connection_when_rollback_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    pool = AiosqliteConnectionPool({"database": ":memory:", "timeout": 30.0})
    pool_conn = await pool.acquire()
    assert pool._queue.qsize() == 0

    await pool_conn.connection.execute("CREATE TABLE test_tx (id INT)")
    await pool_conn.connection.execute("INSERT INTO test_tx VALUES (1)")
    assert getattr(pool_conn.connection, "in_transaction", False)

    async def _failing_end_transaction(_raw_conn: Any, *, commit: bool = False) -> None:
        raise sqlite3.OperationalError("disk I/O error during rollback")

    monkeypatch.setattr(pool_module, "end_transaction", _failing_end_transaction)

    await pool.release(pool_conn)
    assert pool._queue.qsize() == 0
    assert not pool_conn.is_healthy
    await pool.close()


async def test_aiosqlite_connection_clean_exit_persists(tmp_path: Path) -> None:
    """provide_connection clean exit commits an open transaction."""
    db_path = tmp_path / "clean_exit.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        await conn.commit()

    async with config.provide_connection() as conn:
        await conn.execute("INSERT INTO t VALUES (1)")

    with sqlite3.connect(db_path) as sync_conn:
        row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
        assert row == (1,)
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_connection_raised_error_rolls_back(tmp_path: Path) -> None:
    """provide_connection exception exit rolls back an open transaction."""
    db_path = tmp_path / "raised_error.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        await conn.commit()

    with pytest.raises(ValueError, match="raised error"):
        async with config.provide_connection() as conn:
            await conn.execute("INSERT INTO t VALUES (1)")
            raise ValueError("raised error")

    with sqlite3.connect(db_path) as sync_conn:
        row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
        assert row == (0,)
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_connection_cancelled_rolls_back(tmp_path: Path) -> None:
    """provide_connection cancellation rolls back an open transaction."""
    db_path = tmp_path / "cancelled.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        await conn.commit()

    with pytest.raises(asyncio.CancelledError):
        async with config.provide_connection() as conn:
            await conn.execute("INSERT INTO t VALUES (1)")
            raise asyncio.CancelledError()

    with sqlite3.connect(db_path) as sync_conn:
        row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
        assert row == (0,)
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_session_clean_exit_persists(tmp_path: Path) -> None:
    """provide_session clean exit commits an open transaction."""
    db_path = tmp_path / "session_clean.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        await conn.commit()

    async with config.provide_session() as session:
        await session.execute("INSERT INTO t VALUES (1)")

    with sqlite3.connect(db_path) as sync_conn:
        row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
        assert row == (1,)
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_session_raised_error_rolls_back(tmp_path: Path) -> None:
    """provide_session exception exit rolls back an open transaction."""
    db_path = tmp_path / "session_err.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        await conn.commit()

    with pytest.raises(ValueError, match="session error"):
        async with config.provide_session() as session:
            await session.execute("INSERT INTO t VALUES (1)")
            raise ValueError("session error")

    with sqlite3.connect(db_path) as sync_conn:
        row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
        assert row == (0,)
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_no_transaction_is_noop(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A clean exit without an open transaction checks state once on the worker thread without issuing COMMIT."""
    db_path = tmp_path / "noop.db"
    end_tx_calls = 0
    original_end_tx = pool_module.end_transaction

    async def spy_end_tx(connection: Any, *, commit: bool, supports_autocommit: bool | None = None) -> None:
        nonlocal end_tx_calls
        end_tx_calls += 1
        await original_end_tx(connection, commit=commit, supports_autocommit=supports_autocommit)

    monkeypatch.setattr(pool_module, "end_transaction", spy_end_tx)

    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        cursor = await conn.execute("SELECT 1")
        await cursor.close()

    assert end_tx_calls == 1
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_explicit_commit_before_exit(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """An explicit commit leaves no open transaction on the worker thread and checks state once on exit."""
    db_path = tmp_path / "explicit_commit.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        await conn.commit()

    end_tx_calls = 0
    original_end_tx = pool_module.end_transaction

    async def spy_end_tx(connection: Any, *, commit: bool, supports_autocommit: bool | None = None) -> None:
        nonlocal end_tx_calls
        end_tx_calls += 1
        await original_end_tx(connection, commit=commit, supports_autocommit=supports_autocommit)

    monkeypatch.setattr(pool_module, "end_transaction", spy_end_tx)

    async with config.provide_connection() as conn:
        await conn.execute("INSERT INTO t VALUES (1)")
        await conn.commit()

    assert end_tx_calls == 1

    with sqlite3.connect(db_path) as sync_conn:
        row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
        assert row == (1,)
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_explicit_rollback_before_exit(tmp_path: Path) -> None:
    """An explicit rollback discards work and exits clean with row count 0."""
    db_path = tmp_path / "explicit_rollback.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    async with config.provide_connection() as conn:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        await conn.commit()

    async with config.provide_connection() as conn:
        await conn.execute("INSERT INTO t VALUES (1)")
        await conn.rollback()

    with sqlite3.connect(db_path) as sync_conn:
        row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
        assert row == (0,)
    if config.connection_instance:
        await config.connection_instance.close()


async def test_aiosqlite_reused_connection_starts_clean_after_commit(tmp_path: Path) -> None:
    """A reused pooled connection has in_transaction False after clean commit exit."""
    db_path = tmp_path / "reuse_commit.db"
    pool = AiosqliteConnectionPool({"database": str(db_path)}, pool_size=1, min_size=1)
    try:
        async with pool.get_connection() as conn1:
            await conn1.execute("CREATE TABLE t (x INTEGER)")
            await conn1.commit()

        async with pool.get_connection() as conn2:
            assert conn2 is conn1
            await conn2.execute("INSERT INTO t VALUES (1)")

        async with pool.get_connection() as conn3:
            assert conn3 is conn1
            assert conn3.in_transaction is False
            cursor = await conn3.execute("SELECT COUNT(*) FROM t")
            row = await cursor.fetchone()
            await cursor.close()
            assert row == (1,)
    finally:
        await pool.close()


async def test_aiosqlite_reused_connection_starts_clean_after_rollback(tmp_path: Path) -> None:
    """A reused pooled connection has in_transaction False after exception rollback exit."""
    db_path = tmp_path / "reuse_rollback.db"
    pool = AiosqliteConnectionPool({"database": str(db_path)}, pool_size=1, min_size=1)
    try:
        async with pool.get_connection() as conn1:
            await conn1.execute("CREATE TABLE t (x INTEGER)")
            await conn1.commit()

        with pytest.raises(ValueError, match="rollback forced"):
            async with pool.get_connection() as conn2:
                assert conn2 is conn1
                await conn2.execute("INSERT INTO t VALUES (1)")
                raise ValueError("rollback forced")

        async with pool.get_connection() as conn3:
            assert conn3 is conn1
            assert conn3.in_transaction is False
            cursor = await conn3.execute("SELECT COUNT(*) FROM t")
            row = await cursor.fetchone()
            await cursor.close()
            assert row == (0,)
    finally:
        await pool.close()


async def test_aiosqlite_commit_failure_rolls_back_and_raises(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Commit failure triggers rollback under suppress and raises the commit error."""
    db_path = tmp_path / "commit_fail.db"
    pool = AiosqliteConnectionPool({"database": str(db_path)}, pool_size=1, min_size=1)
    calls: list[bool] = []
    original_end_tx = pool_module.end_transaction

    async def failing_end_tx(connection: Any, *, commit: bool, supports_autocommit: bool | None = None) -> None:
        calls.append(commit)
        if commit:
            raise sqlite3.OperationalError("simulated commit failure")
        await original_end_tx(connection, commit=commit, supports_autocommit=supports_autocommit)

    try:
        async with pool.get_connection() as conn:
            await conn.execute("CREATE TABLE t (x INTEGER)")
            await conn.commit()

        monkeypatch.setattr(pool_module, "end_transaction", failing_end_tx)

        with pytest.raises(sqlite3.OperationalError, match="simulated commit failure"):
            async with pool.get_connection() as conn:
                await conn.execute("INSERT INTO t VALUES (1)")

        assert calls == [True, False]

        monkeypatch.setattr(pool_module, "end_transaction", original_end_tx)
        async with pool.get_connection() as conn:
            cursor = await conn.execute("SELECT COUNT(*) FROM t")
            row = await cursor.fetchone()
            await cursor.close()
            assert row == (0,)
    finally:
        await pool.close()


async def test_aiosqlite_direct_release_still_rolls_back(tmp_path: Path) -> None:
    """Direct acquire/release without context manager still rolls back uncommitted work."""
    db_path = tmp_path / "direct_release.db"
    pool = AiosqliteConnectionPool({"database": str(db_path)}, pool_size=1, min_size=1)
    try:
        async with pool.get_connection() as conn:
            await conn.execute("CREATE TABLE t (x INTEGER)")
            await conn.commit()

        pool_conn = await pool.acquire()
        await pool_conn.connection.execute("INSERT INTO t VALUES (1)")
        await pool.release(pool_conn)

        with sqlite3.connect(db_path) as sync_conn:
            row = sync_conn.execute("SELECT COUNT(*) FROM t").fetchone()
            assert row == (0,)
    finally:
        await pool.close()


async def test_aiosqlite_connection_context_aexit_clears_inner_ctx(tmp_path: Path) -> None:
    """AiosqliteConnectionContext.__aexit__ clears _ctx on both clean exit and inner exit failure."""
    from sqlspec.adapters.aiosqlite.config import AiosqliteConnectionContext

    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "ctx_clear.db")})
    try:
        ctx = config.provide_connection()
        assert isinstance(ctx, AiosqliteConnectionContext)
        async with ctx:
            assert ctx._ctx is not None
        assert ctx._ctx is None

        failing_ctx = AiosqliteConnectionContext(config)
        inner_mock = AsyncMock()
        inner_mock.__aexit__.side_effect = RuntimeError("inner exit boom")
        failing_ctx._ctx = inner_mock

        with pytest.raises(RuntimeError, match="inner exit boom"):
            await failing_ctx.__aexit__(None, None, None)

        assert failing_ctx._ctx is None
    finally:
        await config.close_pool()


async def test_aiosqlite_context_exit_handles_closed_connection_or_pool(tmp_path: Path) -> None:
    """Clean context exit succeeds as a no-op if the connection or pool was closed inside the block."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "closed_inside.db")})
    pool = await config.create_pool()
    async with config.provide_connection(pool) as connection:
        cursor = await connection.execute("SELECT 1")
        row = await cursor.fetchone()
        await cursor.close()
        assert row == (1,)
        await config.close_pool()

    pool2 = await config.create_pool()
    try:
        async with config.provide_connection(pool2) as connection2:
            await connection2.close()
    finally:
        await config.close_pool()


async def test_aiosqlite_pool_never_reads_in_transaction_on_event_loop_thread(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """__aexit__ and release() evaluate transaction state on the worker thread, never on the event-loop thread."""
    event_loop_thread_id = threading.get_ident()
    accessed_threads: list[int] = []

    class _ThreadRecordingConnection:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        @property
        def in_transaction(self) -> bool:
            accessed_threads.append(threading.get_ident())
            return False

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    pool = AiosqliteConnectionPool({"database": str(tmp_path / "thread_confine.db")}, pool_size=1, min_size=1)
    try:
        pool_conn = await pool.acquire()
        real_conn = pool_conn.connection
        pool_conn.connection = cast("Any", _ThreadRecordingConnection(real_conn))
        await pool.release(pool_conn)
        assert event_loop_thread_id not in accessed_threads

        async with pool.get_connection():
            pass
        assert event_loop_thread_id not in accessed_threads
        pool_conn.connection = real_conn
    finally:
        await pool.close()


async def test_aiosqlite_commit_and_rollback_double_failure_retires_and_replaces_connection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """When both commit and fallback rollback fail in __aexit__, the connection is retired and replaced."""
    db_path = tmp_path / "double_fail.db"
    pool = AiosqliteConnectionPool({"database": str(db_path)}, pool_size=1, min_size=1)
    original_end_tx = pool_module.end_transaction
    try:
        async with pool.get_connection() as first_conn:
            await first_conn.execute("CREATE TABLE t (x INTEGER)")
            await first_conn.commit()

        async def always_failing_end_tx(
            _connection: Any, *, commit: bool, supports_autocommit: bool | None = None
        ) -> None:
            _ = supports_autocommit
            raise sqlite3.OperationalError("commit boom" if commit else "rollback boom")

        monkeypatch.setattr(pool_module, "end_transaction", always_failing_end_tx)

        with pytest.raises(sqlite3.OperationalError, match="commit boom"):
            async with pool.get_connection() as conn:
                assert conn is first_conn
                await conn.execute("INSERT INTO t VALUES (1)")

        monkeypatch.setattr(pool_module, "end_transaction", original_end_tx)
        async with pool.get_connection() as replacement_conn:
            assert replacement_conn is not first_conn
    finally:
        await pool.close()


async def test_aiosqlite_pool_respects_explicit_uri_false_for_memory_substrings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pool with uri=False does not open shared-memory anchors for memory-like filenames."""
    monkeypatch.chdir(tmp_path)
    db_name = "file:async_disk?mode=memory&cache=shared"
    pool = AiosqliteConnectionPool({"database": db_name, "uri": False}, pool_size=1, min_size=1)
    try:
        async with pool.get_connection() as conn:
            await conn.execute("CREATE TABLE t (id INT)")
            await conn.commit()
        assert pool._anchor_connection is None
        assert (tmp_path / db_name).exists()
    finally:
        await pool.close()


@pytest.mark.parametrize(
    ("database", "uri", "expected"),
    [
        pytest.param("file:/x/mode=memory_notes.db", True, (False, False), id="substring-ignored"),
        pytest.param("file:x?mode=memory&cache=shared", True, (True, True), id="query-memory-shared"),
        pytest.param("file:x?mode=memory", True, (True, False), id="query-memory"),
        pytest.param("file::memory:?cache=shared", True, (True, True), id="memory-path-shared"),
        pytest.param("file:x?mode=memory", None, (False, False), id="uri-unset"),
        pytest.param("file:x?mode=memory", False, (False, False), id="uri-false"),
        pytest.param(":memory:", None, (True, False), id="plain-memory"),
    ],
)
def test_memory_detection_parses_uri(database: str, uri: "bool | None", expected: "tuple[bool, bool]") -> None:
    params: dict[str, object] = {"database": database}
    if uri is not None:
        params["uri"] = uri
    assert pool_module._classify_memory_mode(params) == expected


async def test_end_transaction_dispatches_commit_and_rollback_on_worker_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """Both commit and rollback run on the worker thread without reading raw_conn.in_transaction on the loop thread."""
    import sqlspec.adapters.aiosqlite.core as aiosqlite_core

    pool = AiosqliteConnectionPool({"database": ":memory:"}, pool_size=1, min_size=1)
    worker_calls = 0

    try:
        async with pool.get_connection() as conn:
            await conn.execute("SELECT 1")
            original_worker_hop = aiosqlite_core.run_on_worker_thread

            async def _counting_worker_hop(connection: Any, fn: Any, *args: Any, **kwargs: Any) -> Any:
                nonlocal worker_calls
                worker_calls += 1
                return await original_worker_hop(connection, fn, *args, **kwargs)

            monkeypatch.setattr(aiosqlite_core, "run_on_worker_thread", _counting_worker_hop)
            await aiosqlite_core.end_transaction(conn, commit=True)
            assert worker_calls == 1

            await aiosqlite_core.end_transaction(conn, commit=False)
            assert worker_calls == 2
    finally:
        await pool.close()


async def test_reset_session_state_uses_single_worker_thread_hop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Session reset runs row_factory restoration and cleanup inside a single worker-thread call."""
    pool = AiosqliteConnectionPool(
        {"database": ":memory:"}, pool_size=1, min_size=1, runtime_setup={"row_factory": "dict"}
    )
    worker_calls = 0
    original_worker_hop = pool_module.run_on_worker_thread

    async def _counting_worker_hop(connection: Any, fn: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal worker_calls
        worker_calls += 1
        return await original_worker_hop(connection, fn, *args, **kwargs)

    try:
        async with pool.get_connection() as conn:
            await conn.execute("CREATE TEMP TABLE scratch (id INTEGER)")
            await conn.commit()
            monkeypatch.setattr(pool_module, "run_on_worker_thread", _counting_worker_hop)
            await pool_module._reset_session_state(
                conn, query_only=False, foreign_keys=False, busy_timeout=True, runtime_pragmas=()
            )
            assert worker_calls == 1
            cursor = await conn.execute("SELECT name FROM temp.sqlite_master WHERE type = 'table' AND name = 'scratch'")
            assert await cursor.fetchall() == []
            await cursor.close()
            probe = await conn.execute("SELECT 1 AS value")
            rows = await probe.fetchall()
            await probe.close()
            assert list(rows) == [{"value": 1}]
    finally:
        await pool.close()


async def test_get_connection_enforces_idle_timeout_below_health_check_interval() -> None:
    """Connections older than idle_timeout are retired even when idle_timeout < health_check_interval."""
    pool = AiosqliteConnectionPool({"database": ":memory:"}, pool_size=1, idle_timeout=0.05, health_check_interval=60.0)
    try:
        first = await pool.acquire()
        first_id = first.id
        await pool.release(first)
        await asyncio.sleep(0.08)
        second = await pool._get_connection()
        try:
            assert second.id != first_id
        finally:
            await pool.release(second)
    finally:
        await pool.close()


async def test_checked_release_retires_connection_when_reset_is_cancelled(tmp_path: Path) -> None:
    """Cancelling session reset during checked release retires the connection and re-raises."""
    pool = AiosqliteConnectionPool(
        {"database": tmp_path / "cancel.db"}, pool_size=1, reset_session_on_release=True, operation_timeout=2
    )

    async def cancelled_reset(self: Any, raw_connection: Any) -> None:
        raise asyncio.CancelledError

    try:
        with patch.object(AiosqliteConnectionPool, "_reset_connection", cancelled_reset):
            with pytest.raises(asyncio.CancelledError):
                async with pool.get_connection() as connection:
                    await connection.execute("SELECT 1")

        assert pool.size() == 0
        assert pool.checked_out() == 0
        async with asyncio.timeout(1.5):
            async with pool.get_connection() as connection:
                await connection.execute("SELECT 1")
    finally:
        await pool.close()


async def test_checked_release_does_not_reenqueue_after_concurrent_close(tmp_path: Path) -> None:
    """Closing the pool while _reset_connection is suspended retires the connection instead of re-enqueueing it."""
    pool = AiosqliteConnectionPool(
        {"database": tmp_path / "close_race.db"}, pool_size=1, reset_session_on_release=True, operation_timeout=2
    )
    entered_reset = asyncio.Event()
    allow_finish = asyncio.Event()

    async def slow_reset(self: Any, raw_connection: Any) -> None:
        entered_reset.set()
        await allow_finish.wait()

    async def use_connection() -> None:
        async with pool.get_connection() as connection:
            await connection.execute("SELECT 1")

    with patch.object(AiosqliteConnectionPool, "_reset_connection", slow_reset):
        task = asyncio.create_task(use_connection())
        await entered_reset.wait()
        close_task = asyncio.create_task(pool.close())
        await asyncio.sleep(0)
        allow_finish.set()
        await asyncio.gather(task, close_task)

    assert pool.size() == 0
    assert pool._queue.empty()


async def test_new_connection_handles_none_sqlite_errorcode(monkeypatch: pytest.MonkeyPatch) -> None:
    """A sqlite3.Error carrying sqlite_errorcode=None propagates without a TypeError bitmask crash."""

    class _NoneCodeError(sqlite3.OperationalError):
        sqlite_errorcode = None  # type: ignore[assignment]

    class _FailingProxy:
        daemon = False

        def __await__(self) -> Any:
            raise _NoneCodeError("async connect failed")
            yield

    monkeypatch.setattr(pool_module.aiosqlite, "connect", lambda **_kwargs: _FailingProxy())
    pool = AiosqliteConnectionPool({"database": ":memory:"})
    with pytest.raises(_NoneCodeError, match="async connect failed"):
        await pool.new_connection()
