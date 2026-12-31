"""Unit tests for the SAP SQL Anywhere (sqlanydb) adapter."""

import asyncio
import threading
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock, Mock

import pytest

import sqlspec.adapters.sqlanywhere.core as sqlanywhere_core
import sqlspec.adapters.sqlanywhere.data_dictionary as sqlanywhere_data_dictionary
import sqlspec.adapters.sqlanywhere.pool as sqlanywhere_pool_module
import sqlspec.data_dictionary.dialects.sqlanywhere as sqlanywhere_dialect
from sqlspec.adapters.sqlanywhere import (
    DEFAULT_SQLANYWHERE_PORT,
    SqlanywhereConfig,
    SqlanywhereConnection,
    SqlanywhereConnectionPool,
    SqlanywhereCursor,
    SqlanywhereDataDictionary,
    SqlanywhereDriver,
    SqlanywhereExceptionHandler,
    SqlanywhereSyncDataDictionary,
    build_connection_config,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
)
from sqlspec.adapters.sqlanywhere._typing import SqlanywhereError, SqlanywhereSessionContext
from sqlspec.adapters.sqlanywhere.adk import SqlanywhereADKMemoryStore, SqlanywhereADKStore
from sqlspec.adapters.sqlanywhere.core import build_insert_statement, execute_cache_hit, format_identifier
from sqlspec.adapters.sqlanywhere.data_dictionary import build_column_metadata, build_foreign_key_metadata
from sqlspec.adapters.sqlanywhere.events import SqlanywhereEventQueueStore
from sqlspec.adapters.sqlanywhere.litestar import SqlanywhereLitestarConfig, SqlanywhereStore
from sqlspec.adapters.sqlanywhere.migrations import SqlanywhereSyncMigrationTracker
from sqlspec.core import SQL, ParameterStyle
from sqlspec.core.result._base import DMLResult
from sqlspec.data_dictionary.dialects.sqlanywhere import SqlanywhereVersionInfo
from sqlspec.data_dictionary.dialects.sqlanywhere.config import SQLANYWHERE_FEATURE_FLAGS
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    MigrationError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    PermissionDeniedError,
    SerializationConflictError,
    SQLParsingError,
    TransactionError,
    UniqueViolationError,
)
from sqlspec.extensions.adk import StoredEvent
from sqlspec.extensions.adk.migrations.reconcile import reconcile as adk_reconcile
from sqlspec.extensions.events.migrations.reconcile import reconcile as events_reconcile
from sqlspec.extensions.litestar.migrations.reconcile import reconcile as litestar_reconcile
from sqlspec.migrations.commands import SyncMigrationCommands
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import SyncMigrationRunner
from sqlspec.migrations.utils import validate_builtin_reconcile_adapter


class FakeSqlanydbError(Exception):
    """Fake sqlanydb Error for SQL Anywhere unit tests."""


class FakeCursor:
    """Minimal DB-API 2.0 cursor for SQL Anywhere unit tests."""

    def __init__(
        self, rows: "list[Any] | None" = None, description: "list[tuple[str, ...]] | None" = None, rowcount: int = -1
    ) -> None:
        self.rows = rows or []
        self.description = description
        self.rowcount = rowcount
        self.closed = False
        self.calls: list[tuple[str, Any]] = []
        self.many_calls: list[tuple[str, Any]] = []
        self.fetchmany_sizes: list[int] = []

    def execute(self, sql: str, parameters: Any = None) -> None:
        self.calls.append((sql, parameters))

    def executemany(self, sql: str, parameters: Any = None) -> None:
        self.many_calls.append((sql, parameters))

    def fetchall(self) -> "list[Any]":
        return self.rows

    def fetchmany(self, size: int) -> "list[Any]":
        self.fetchmany_sizes.append(size)
        chunk = self.rows[:size]
        self.rows = self.rows[size:]
        return chunk

    def fetchone(self) -> Any:
        return self.rows[0] if self.rows else None

    def close(self) -> None:
        self.closed = True


class FakeConnection:
    """Minimal sqlanydb connection for SQL Anywhere unit tests."""

    def __init__(self, cursor: "FakeCursor | None" = None) -> None:
        self.cursor_obj = cursor or FakeCursor()
        self.closed = False
        self.commits = 0
        self.rollbacks = 0

    def cursor(self, *args: Any, **kwargs: Any) -> FakeCursor:
        self.cursor_args = args
        self.cursor_kwargs = kwargs
        return self.cursor_obj

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def _exact(*columns: str) -> str:
    return " AND ".join(
        f"{c} = ? AND CAST({c} AS BINARY(512)) = CAST(CAST(? AS VARCHAR(128)) AS BINARY(512))" for c in columns
    )


def _doubled(*values: Any) -> tuple[Any, ...]:
    return tuple(item for value in values for item in (value, value))


def test_build_connection_config_normalizes_friendly_keys_and_strips_pool_keys() -> None:
    """build_connection_config maps friendly keys into sqlanydb connection keys and strips pool parameters."""
    cfg = build_connection_config({
        "username": "dba",
        "password": "sql",
        "database": "demo",
        "server": "demo17",
        "database_file": "/var/sa/demo.db",
        "host": "sa.internal",
        "pool_min_size": 2,
        "pool_max_size": 8,
        "pool_timeout": 15.0,
        "pool_recycle_seconds": 600,
        "health_check_interval": 30.0,
        "extra": {"cset": "UTF-8", "ignored": None},
    })

    assert cfg["uid"] == "dba"
    assert "username" not in cfg
    assert "user" not in cfg
    assert cfg["pwd"] == "sql"
    assert "password" not in cfg
    assert cfg["dbn"] == "demo"
    assert "database" not in cfg
    assert cfg["eng"] == "demo17"
    assert "server" not in cfg
    assert cfg["dbf"] == "/var/sa/demo.db"
    assert "database_file" not in cfg
    assert cfg["host"] == f"sa.internal:{DEFAULT_SQLANYWHERE_PORT}"
    assert "port" not in cfg
    assert cfg["cset"] == "UTF-8"
    assert "pool_min_size" not in cfg
    assert "pool_max_size" not in cfg
    assert "pool_timeout" not in cfg
    assert "pool_recycle_seconds" not in cfg
    assert "health_check_interval" not in cfg
    assert "extra" not in cfg


def test_build_connection_config_combines_host_and_explicit_port() -> None:
    """build_connection_config combines host and explicit port into host:port."""
    cfg = build_connection_config({"user": "dba", "pwd": "sql", "host": "10.0.0.5", "port": 2640, "dsn": "SADemo"})
    assert cfg["uid"] == "dba"
    assert cfg["pwd"] == "sql"
    assert cfg["host"] == "10.0.0.5:2640"
    assert "port" not in cfg
    assert cfg["dsn"] == "SADemo"


def test_sqlanywhere_pool_checkout_release_and_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereConnectionPool manages connection acquisition, release, and pool closure."""
    import sqlspec.adapters.sqlanywhere.pool as pool_module

    captured_kwargs: list[dict[str, Any]] = []
    fake_conn = FakeConnection(FakeCursor(rows=[(1,)], description=[("1",)]))

    class FakeSqlanydbModule:
        def connect(self, **kwargs: Any) -> FakeConnection:
            captured_kwargs.append(kwargs)
            return fake_conn

    monkeypatch.setattr(pool_module, "SQLANYDB_MODULE", FakeSqlanydbModule())

    cfg = build_connection_config({"user": "dba", "password": "sql", "database": "demo", "host": "localhost"})
    pool = SqlanywhereConnectionPool(cfg, min_size=1, max_size=2)
    conn = pool.acquire()
    assert cast("object", conn) is fake_conn
    assert captured_kwargs[0]["uid"] == "dba"
    assert captured_kwargs[0]["pwd"] == "sql"
    assert captured_kwargs[0]["dbn"] == "demo"
    assert captured_kwargs[0]["host"] == "localhost:2638"

    pool.release(conn)
    assert pool.size() == 1
    pool.close()
    assert fake_conn.closed is True


def test_sqlanywhere_pool_discards_thread_connection_on_cancelled_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """A forwarded cancellation must close and discard the thread-local connection."""
    import sqlspec.adapters.sqlanywhere.pool as pool_module

    c1 = FakeConnection(FakeCursor())
    c2 = FakeConnection(FakeCursor())
    connections = [c1, c2]

    class MultiConnectModule:
        def connect(self, **_kwargs: Any) -> FakeConnection:
            return connections.pop(0)

    monkeypatch.setattr(pool_module, "SQLANYDB_MODULE", MultiConnectModule())
    pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"}, recycle_seconds=0, health_check_interval=0
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            with pool.get_connection() as connection:
                assert cast("object", connection) is c1
                raise asyncio.CancelledError()

        assert c1.closed is True

        with pool.get_connection() as next_connection:
            assert cast("object", next_connection) is c2
            assert c2.closed is False
    finally:
        pool.close()


def test_sqlanywhere_pool_clean_exit_preserves_thread_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """A clean exit retains the connection for the thread."""
    import sqlspec.adapters.sqlanywhere.pool as pool_module

    connection = FakeConnection(FakeCursor())

    class SingleConnectModule:
        def connect(self, **_kwargs: Any) -> FakeConnection:
            return connection

    monkeypatch.setattr(pool_module, "SQLANYDB_MODULE", SingleConnectModule())
    pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"}, recycle_seconds=0, health_check_interval=0
    )
    try:
        with pool.get_connection() as conn:
            assert cast("object", conn) is connection
        assert connection.closed is False
        with pool.get_connection() as next_conn:
            assert next_conn is conn
    finally:
        pool.close()


def test_sqlanywhere_pool_nested_checkout_depth_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nested get_connection preserves active outer connection when inner exception is caught and closes when uncaught."""
    import sqlspec.adapters.sqlanywhere.pool as pool_module

    c1 = FakeConnection(FakeCursor())
    c2 = FakeConnection(FakeCursor())
    connections = [c1, c2]

    class MultiConnectModule:
        def connect(self, **_kwargs: Any) -> FakeConnection:
            return connections.pop(0)

    monkeypatch.setattr(pool_module, "SQLANYDB_MODULE", MultiConnectModule())
    pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"}, recycle_seconds=0, health_check_interval=0
    )
    try:
        with pool.get_connection() as outer_conn:
            assert cast("object", outer_conn) is c1
            with pytest.raises(ValueError, match="inner error"):
                with pool.get_connection() as inner_conn:
                    assert inner_conn is outer_conn
                    raise ValueError("inner error")
            assert c1.closed is False

        assert c1.closed is False

        with pytest.raises(RuntimeError, match="uncaught inner"):
            with pool.get_connection() as outer_conn2:
                assert outer_conn2 is outer_conn
                with pool.get_connection():
                    raise RuntimeError("uncaught inner")

        assert c1.closed is True

        with pool.get_connection() as fresh_conn:
            assert cast("object", fresh_conn) is c2
            assert c2.closed is False
    finally:
        pool.close()


@pytest.mark.parametrize(
    ("args", "expected_type"),
    [
        (("23505", -193, "Primary key for table 'users' is not unique"), UniqueViolationError),
        (("23505", -196, "Index 'ix_email' for table 'users' would not be unique"), UniqueViolationError),
        (("23503", -194, "No primary key value for foreign key 'fk_user'"), ForeignKeyViolationError),
        (("23503", -198, "Primary key for row in table 'users' is referenced"), ForeignKeyViolationError),
        (("23502", -195, "Column 'email' in table 'users' cannot be NULL"), NotNullViolationError),
        (("23506", -209, "Invalid value for column 'age'"), CheckViolationError),
        ((None, -1091, "Constraint 'chk_age' violated"), CheckViolationError),
        (("40001", -306, "Deadlock detected"), DeadlockError),
        ((None, -307, "All threads are blocked"), DeadlockError),
        ((None, -684, "Rollback occurred due to deadlock"), DeadlockError),
        ((None, -210, "User 'another' has the row in 'users' locked"), SerializationConflictError),
        (("42000", -131, "Syntax error near 'SELEC'"), SQLParsingError),
        (("42S02", -141, "Table 'missing_tbl' not found"), NotFoundError),
        (("42S22", -143, "Column 'missing_col' not found"), NotFoundError),
        (("08001", -100, "Database server not found"), DatabaseConnectionError),
        (("28000", -103, "Invalid user ID or password"), DatabaseConnectionError),
        ((None, -83, "Specified database not found"), DatabaseConnectionError),
        ((None, -308, "Connection was terminated"), DatabaseConnectionError),
        ((None, -832, "Connection error"), DatabaseConnectionError),
        ((None, -101, "Not connected to a database"), OperationalError),
        (("22018", -157, "Cannot convert 'abc' to a numeric"), DataError),
        (("22003", -158, "Value 999999 out of range for destination"), DataError),
        (("42501", -121, "Permission denied: you do not have permission"), PermissionDeniedError),
    ],
)
def test_create_mapped_exception_maps_sqlanywhere_sqlcode_and_sqlstate(
    args: tuple[Any, ...], expected_type: type[Exception]
) -> None:
    """create_mapped_exception maps SQL Anywhere negative SQLCODEs and SQLSTATEs to SQLSpec exceptions."""
    err = FakeSqlanydbError(*args)
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, expected_type)


def test_sqlanywhere_driver_profile_and_statement_config() -> None:
    """Sqlanywhere driver profile uses QMARK execution and sqlanywhere dialect."""
    assert driver_profile.name == "sqlanywhere"
    assert driver_profile.default_style == ParameterStyle.QMARK
    assert driver_profile.default_execution_style == ParameterStyle.QMARK
    assert driver_profile.default_dialect == "sqlanywhere"
    assert default_statement_config.dialect == "sqlanywhere"


def test_sqlanywhere_cursor_context_manager_closes_cursor() -> None:
    """SqlanywhereCursor creates and closes the underlying DB-API cursor."""
    fake_cursor = FakeCursor()
    fake_conn = FakeConnection(fake_cursor)
    with SqlanywhereCursor(cast("SqlanywhereConnection", fake_conn)) as cursor:
        assert cursor is fake_cursor
    assert fake_cursor.closed is True


def test_sqlanywhere_exception_handler_defers_mapped_exception() -> None:
    """SqlanywhereExceptionHandler captures DB-API errors into pending_exception."""
    handler = SqlanywhereExceptionHandler()
    with handler:
        raise SqlanywhereError("Primary key not unique", -193)
    assert isinstance(handler.pending_exception, UniqueViolationError)


def test_sqlanywhere_driver_execute_many_script_and_transactions() -> None:
    """SqlanywhereDriver executes SELECT, DML, execute_many, execute_script, and transactions."""
    select_cursor = FakeCursor(rows=[(1, "Ada")], description=[("id",), ("name",)], rowcount=1)
    conn = FakeConnection(select_cursor)
    driver = SqlanywhereDriver(cast("SqlanywhereConnection", conn))

    select_result = driver.execute(SQL("SELECT id, name FROM DBA.users WHERE id = ?", 1))
    assert select_result.get_data() == [{"id": 1, "name": "Ada"}]
    assert select_cursor.calls[0][1] == (1,)

    dml_cursor = FakeCursor(rows=[], description=None, rowcount=2)
    conn.cursor_obj = dml_cursor
    many_result = driver.execute_many(SQL("INSERT INTO DBA.users (id, name) VALUES (?, ?)"), [(1, "Ada"), (2, "Grace")])
    assert many_result.rows_affected == 2
    assert len(dml_cursor.many_calls) == 1

    script_cursor = FakeCursor(rows=[], description=None, rowcount=1)
    conn.cursor_obj = script_cursor
    script_result = driver.execute_script("CREATE TABLE IF NOT EXISTS DBA.t1 (id INT); INSERT INTO DBA.t1 VALUES (1);")
    assert script_result.total_statements == 2

    driver.begin()
    driver.commit()
    assert conn.commits == 1

    driver.begin()
    driver.rollback()
    assert conn.rollbacks == 1


def test_sqlanywhere_driver_select_to_arrow() -> None:
    """SqlanywhereDriver.select_to_arrow streams rows into a PyArrow table."""
    cursor = FakeCursor(rows=[(1, "Ada"), (2, "Grace")], description=[("id",), ("name",)], rowcount=2)
    conn = FakeConnection(cursor)
    driver = SqlanywhereDriver(cast("SqlanywhereConnection", conn))

    arrow_result = driver.select_to_arrow("SELECT id, name FROM DBA.users")
    assert arrow_result.rows_affected == 2
    assert arrow_result.to_dict() == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]


def test_sqlanywhere_data_dictionary_version_and_metadata() -> None:
    """SqlanywhereSyncDataDictionary parses version banners and builds table/column/index/FK metadata."""
    dd = SqlanywhereSyncDataDictionary()
    assert SqlanywhereDataDictionary is SqlanywhereSyncDataDictionary

    fake_driver = MagicMock(spec=SqlanywhereDriver)
    fake_driver.select_one_or_none.return_value = {"version_string": "17.0.11.7458"}
    fake_driver.select_value_or_none.return_value = "DBA"

    def _select_side_effect(query: Any, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        _ = (args, kwargs)
        sql_text = str(query)
        if "SYS.SYSTABCOL" in sql_text or "SYS.SYSCOLUMN" in sql_text:
            return [
                {
                    "schema_name": "DBA",
                    "table_name": "users",
                    "column_name": "id",
                    "data_type": "integer",
                    "is_nullable": 0,
                    "column_default": "autoincrement",
                    "ordinal_position": 1,
                    "max_length": 4,
                    "numeric_scale": 0,
                    "is_primary": 1,
                    "is_unique": 1,
                    "is_identity": 1,
                    "identity_generation": "BY DEFAULT",
                    "is_generated": 0,
                },
                {
                    "schema_name": "DBA",
                    "table_name": "users",
                    "column_name": "payload",
                    "data_type": "long nvarchar",
                    "is_nullable": 1,
                    "column_default": None,
                    "ordinal_position": 2,
                    "max_length": 2147483647,
                    "numeric_scale": 0,
                    "is_primary": 0,
                    "is_unique": 0,
                    "is_identity": 0,
                    "identity_generation": None,
                    "is_generated": 0,
                },
            ]
        if "SYS.SYSTAB" in sql_text and "SYS.SYSIDX" not in sql_text:
            return [{"schema_name": "DBA", "table_name": "users", "table_type": "BASE TABLE"}]
        return []

    fake_driver.select.side_effect = _select_side_effect

    version = dd.get_version(fake_driver)
    assert isinstance(version, SqlanywhereVersionInfo)
    assert (version.major, version.minor, version.patch, version.build_number) == (17, 0, 11, "7458")
    assert dd.get_feature_flag(fake_driver, "supports_cte") is True
    assert dd.get_feature_flag(fake_driver, "supports_merge") is True
    assert dd.get_optimal_type(fake_driver, "uuid") == "UNIQUEIDENTIFIER"
    assert dd.get_optimal_type(fake_driver, "blob") == "LONG BINARY"

    tables = dd.get_tables(fake_driver, schema="DBA")
    assert len(tables) == 1
    assert tables[0]["table_name"] == "users"

    columns = dd.get_columns(fake_driver, table="users", schema="DBA")
    assert len(columns) == 2
    assert columns[0]["identity_generation"] == "BY DEFAULT"
    assert columns[1]["data_type"] == "long nvarchar"


def test_sqlanywhere_migration_tracker_and_extension_stores() -> None:
    """SqlanywhereSyncMigrationTracker, SqlanywhereStore, SqlanywhereEventQueueStore, and SqlanywhereADKStore emit SQL Anywhere DDL."""
    tracker = SqlanywhereSyncMigrationTracker(version_table_name="DBA.ddl_migrations")
    ddl_text = tracker._idempotent_tracking_table_ddl_text()
    assert "CREATE TABLE IF NOT EXISTS" in ddl_text
    assert "VARCHAR(32)" in ddl_text
    assert "TIMESTAMP" in ddl_text
    assert "CURRENT UTC TIMESTAMP" in ddl_text
    assert "LONG VARCHAR" in ddl_text
    assert "NVARCHAR(MAX)" not in ddl_text

    config = SqlanywhereConfig(
        connection_config={"user": "dba", "password": "sql", "database": "demo"},
        extension_config={
            "litestar": {"session_table": "litestar_session", "manage_schema": False},
            "events": {"queue_table": "event_queue"},
            "adk": {
                "session_table": "adk_sessions",
                "events_table": "adk_events",
                "memory_table": "adk_memory",
                "owner_id_column": "tenant_id INTEGER NOT NULL REFERENCES DBA.tenants(id)",
            },
        },
    )

    litestar_store = SqlanywhereStore(config)
    create_litestar_sql = litestar_store._table_ddl()
    assert "CREATE TABLE IF NOT EXISTS" in create_litestar_sql
    assert "LONG BINARY" in create_litestar_sql
    assert "TIMESTAMP" in create_litestar_sql
    drop_litestar_sql = litestar_store._drop_table_sql()
    assert "DROP TABLE IF EXISTS" in drop_litestar_sql[0]

    event_store = SqlanywhereEventQueueStore(config)
    assert SqlanywhereEventQueueStore is SqlanywhereEventQueueStore
    event_statements = event_store.create_statements()
    assert "LONG VARCHAR" in event_statements[0]
    assert "TIMESTAMP" in event_statements[0]
    assert "CURRENT UTC TIMESTAMP" in event_statements[0]

    adk_store = SqlanywhereADKStore(config)
    assert isinstance(adk_store.config, SqlanywhereConfig)
    session_ddl = adk_store._sessions_table_ddl()
    events_ddl = adk_store._events_table_ddl()
    assert "CREATE TABLE IF NOT EXISTS" in session_ddl
    assert "LONG VARCHAR" in session_ddl
    assert "tenant_id INTEGER NOT NULL REFERENCES DBA.tenants(id)" in session_ddl
    assert "LONG VARCHAR" in events_ddl
    assert "LONG BINARY" in events_ddl
    assert "BIT NULL" in events_ddl

    memory_store = SqlanywhereADKMemoryStore(config)
    memory_ddl = memory_store._memory_table_ddl()
    assert "CREATE TABLE IF NOT EXISTS" in memory_ddl
    assert "LONG VARCHAR" in memory_ddl
    assert "TIMESTAMP" in memory_ddl
    assert "UNIQUE (app_name, user_id, event_id)" in memory_ddl


async def test_sqlanywhere_litestar_and_adk_stores_roundtrip_with_mocked_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SqlanywhereStore, SqlanywhereADKStore, and SqlanywhereADKMemoryStore execute operations cleanly."""
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    litestar_store = SqlanywhereStore(config)

    monkeypatch.setattr(SqlanywhereStore, "_get", MagicMock(return_value=b"payload"))
    monkeypatch.setattr(SqlanywhereStore, "_set", MagicMock())
    monkeypatch.setattr(SqlanywhereStore, "_delete", MagicMock())
    monkeypatch.setattr(SqlanywhereStore, "_exists", MagicMock(return_value=True))
    monkeypatch.setattr(SqlanywhereStore, "_expires_in", MagicMock(return_value=90))
    monkeypatch.setattr(SqlanywhereStore, "_delete_expired", MagicMock(return_value=3))

    await litestar_store.set("sess-1", "payload", expires_in=90)
    assert await litestar_store.get("sess-1") == b"payload"
    assert await litestar_store.exists("sess-1") is True
    assert await litestar_store.expires_in("sess-1") == 90
    assert await litestar_store.delete_expired() == 3
    await litestar_store.delete("sess-1")

    captured: list[tuple[str, tuple[Any, ...]]] = []

    def _capture(_self: Any, sql: str, params: "tuple[Any, ...]" = ()) -> "list[Any]":
        captured.append((sql, tuple(params)))
        return []

    connection = MagicMock()
    cursor = connection.cursor.return_value
    cursor.execute.side_effect = lambda sql, params=(): _capture(None, sql, params)
    cursor.fetchall.return_value = []
    provider = MagicMock()
    provider.return_value.__enter__.return_value = connection
    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", provider)
    adk_store = SqlanywhereADKStore(config)
    adk_store.list_sessions("app", "u1", order_by="create_time", descending=False, limit=10, offset=20)
    sql, params = captured[0]
    normalized_sql = " ".join(sql.split())
    assert "ORDER BY create_time ASC, id ASC LIMIT ? OFFSET ?" in normalized_sql
    assert params == (*_doubled("app", "u1"), 10, 20)

    monkeypatch.setattr(SqlanywhereADKMemoryStore, "insert_memory_entries", MagicMock(return_value=1))
    memory_store = SqlanywhereADKMemoryStore(config)
    assert memory_store.insert_memory_entries([]) == 1


def test_sqlanywhere_cursor_handles_cursor_without_close() -> None:
    """SqlanywhereCursor safely handles raw cursors that lack a close() method."""

    class CursorWithoutClose:
        pass

    class ConnWithBareCursor:
        def cursor(self) -> CursorWithoutClose:
            return CursorWithoutClose()

    with SqlanywhereCursor(cast("SqlanywhereConnection", ConnWithBareCursor())) as cursor:
        assert isinstance(cursor, CursorWithoutClose)


def test_sqlanywhere_adk_store_handles_native_missing_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereADKStore.get_session returns None when native driver signals table missing."""
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    store = SqlanywhereADKStore(config)

    def _table_missing(_self: Any, *_args: Any, **_kwargs: Any) -> None:
        raise SqlanywhereError("Table 'adk_session' not found", -141)

    monkeypatch.setattr(SqlanywhereADKStore, "_execute_fetchone", _table_missing)
    assert store.get_session("app", "user", "sess") is None


def test_sqlanywhere_adk_memory_store_insert_sql_contains_from_sys_dummy(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereADKMemoryStore.insert_memory_entries emits SELECT ... FROM SYS.DUMMY WHERE NOT EXISTS."""
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    store = SqlanywhereADKMemoryStore(config)
    executed_statements: list[str] = []

    class DummyCursor:
        rowcount = 1

        def execute(self, sql: str, _params: Any = ()) -> None:
            executed_statements.append(sql)

        def close(self) -> None:
            pass

    class DummyConnection:
        def cursor(self) -> DummyCursor:
            return DummyCursor()

        def commit(self) -> None:
            pass

        def rollback(self) -> None:
            pass

    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", lambda _self: nullcontext(DummyConnection()))

    entry = {
        "id": "mem-1",
        "session_id": "sess-1",
        "app_name": "app",
        "user_id": "u1",
        "scope": "user",
        "event_id": "evt-1",
        "author": "tester",
        "timestamp": datetime.now(UTC),
        "content_json": {"msg": "hi"},
        "content_text": "hi",
        "metadata_json": None,
    }
    inserted = store.insert_memory_entries([cast(Any, entry)])
    assert inserted == 1
    assert len(executed_statements) == 1
    assert "FROM SYS.DUMMY" in executed_statements[0]
    assert "WHERE NOT EXISTS" in executed_statements[0]
    assert f"WHERE {_exact('app_name', 'user_id', 'event_id')}" in " ".join(executed_statements[0].split())


def test_sqlanywhere_adk_memory_store_handles_native_missing_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereADKMemoryStore.search_entries returns empty list when table is missing."""
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    store = SqlanywhereADKMemoryStore(config)

    def _table_missing(_self: Any, *_args: Any, **_kwargs: Any) -> None:
        raise SqlanywhereError("Table 'adk_memory' not found", -141)

    monkeypatch.setattr(SqlanywhereADKMemoryStore, "_execute_fetchall", _table_missing)
    assert store.search_entries("query", "app", "user") == []


def test_sqlanywhere_litestar_config_and_delete_expired(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereLitestarConfig is usable and _delete_expired uses resolve_rowcount."""
    config = SqlanywhereLitestarConfig()
    assert isinstance(config, dict)

    adapter_config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    litestar_store = SqlanywhereStore(adapter_config)

    class DummyCursor:
        rowcount = 4

        def execute(self, _sql: str) -> None:
            pass

    class DummyConnection:
        def cursor(self) -> DummyCursor:
            return DummyCursor()

        def commit(self) -> None:
            pass

    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", lambda _self: nullcontext(DummyConnection()))
    assert litestar_store._delete_expired() == 4


def test_sqlanywhere_feature_flags_supports_transactional_ddl() -> None:
    """SQLANYWHERE_FEATURE_FLAGS supports_transactional_ddl is False."""
    assert SQLANYWHERE_FEATURE_FLAGS["supports_transactional_ddl"] is False


def test_sqlanywhere_build_column_metadata_is_nullable() -> None:
    """build_column_metadata parses NO and YES correctly."""
    cols = build_column_metadata([
        {"column_name": "id", "is_nullable": "NO"},
        {"column_name": "val", "is_nullable": "YES"},
    ])
    assert cols[0]["is_nullable"] is False
    assert cols[1]["is_nullable"] is True


def test_sqlanywhere_build_foreign_key_metadata_names() -> None:
    """build_foreign_key_metadata supports referenced_table and referenced_table_name keys."""
    fks = build_foreign_key_metadata([
        {"table_name": "t1", "column_name": "c1", "referenced_table": "t2", "referenced_column": "c2"},
        {"table_name": "t1", "column_name": "c3", "referenced_table_name": "t3", "referenced_column_name": "c4"},
    ])
    assert fks[0].referenced_table == "t2"
    assert fks[0].referenced_column == "c2"
    assert fks[1].referenced_table == "t3"
    assert fks[1].referenced_column == "c4"


def test_sqlanywhere_sync_data_dictionary_instantiation() -> None:
    """SqlanywhereSyncDataDictionary instantiates cleanly without redundant __init__."""
    dd = SqlanywhereSyncDataDictionary()
    assert dd.dialect == "sqlanywhere"


def test_sqlanywhere_has_schema_under_active_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """has_schema runs cleanly inside an active exception block without isolation leak."""
    driver = SqlanywhereDriver(cast("SqlanywhereConnection", FakeConnection()))

    class DummyCursor:
        def execute(self, _sql: str, _params: Any = ()) -> None:
            pass

        def fetchone(self) -> Any:
            return (1,)

        def close(self) -> None:
            pass

    class DummyConnection:
        def cursor(self) -> DummyCursor:
            return DummyCursor()

    monkeypatch.setattr(driver, "connection", DummyConnection())

    try:
        raise RuntimeError("active error")
    except RuntimeError:
        has_user = driver.has_schema("DBA")
        assert has_user is True


def test_sqlanywhere_format_identifier_and_insert_statement() -> None:
    """format_identifier and build_insert_statement format identifiers correctly."""
    assert format_identifier("schema.my_table") == '"schema"."my_table"'
    sql = build_insert_statement("my_table", ["col1", "col2"])
    assert sql == 'INSERT INTO "my_table" ("col1", "col2") VALUES (?, ?)'


def test_sqlanywhere_commit_and_rollback_raise_transaction_error() -> None:
    """commit() and rollback() wrap caught exceptions in TransactionError."""
    driver = SqlanywhereDriver(cast("SqlanywhereConnection", FakeConnection()))

    class FailingConnection:
        def commit(self) -> None:
            raise RuntimeError("commit failed")

        def rollback(self) -> None:
            raise RuntimeError("rollback failed")

    driver.connection = cast("SqlanywhereConnection", FailingConnection())
    with pytest.raises(TransactionError, match="Failed to commit SQL Anywhere transaction"):
        driver.commit()
    with pytest.raises(TransactionError, match="Failed to rollback SQL Anywhere transaction"):
        driver.rollback()


def test_sqlanywhere_session_context_rolls_back_implicit_work() -> None:
    """DML without begin() must be rolled back and the driver detached before a pooled connection is reused."""
    conn = FakeConnection()
    ctx = SqlanywhereSessionContext(
        acquire_connection=lambda: cast("SqlanywhereConnection", conn),
        release_connection=lambda _c, **_kw: None,
        statement_config=default_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    with ctx as driver:
        driver.execute("INSERT INTO items (id) VALUES (1)")

    assert conn.rollbacks == 1
    assert driver.connection is _CLOSED_CONNECTION


@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "body-exception"])
def test_sqlanywhere_provide_session_detaches_driver_on_exit(
    monkeypatch: pytest.MonkeyPatch, body_raises: bool
) -> None:
    """SqlanywhereConfig.provide_session detaches the yielded driver on clean and error exit."""
    conn = FakeConnection()
    monkeypatch.setattr(sqlanywhere_pool_module, "SQLANYDB_MODULE", SimpleNamespace(connect=lambda **_kwargs: conn))
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    try:
        if body_raises:
            with pytest.raises(RuntimeError, match="sa body error"), config.provide_session() as session:
                raise RuntimeError("sa body error")
        else:
            with config.provide_session() as session:
                pass
        assert session.connection is _CLOSED_CONNECTION
    finally:
        config.close_pool()


def test_sqlanywhere_connection_pool_bounds_max_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereConnectionPool enforces max_size in multi-threaded acquisition."""
    pool = SqlanywhereConnectionPool({"user": "dba", "password": "sql", "database": "demo"}, min_size=1, max_size=2)

    class DummyConn:
        def close(self) -> None:
            pass

    monkeypatch.setattr(
        SqlanywhereConnectionPool, "new_connection", lambda _self: cast("SqlanywhereConnection", DummyConn())
    )

    errors: list[Exception] = []
    conns: list[Any] = []
    barrier = threading.Barrier(3)

    def worker() -> None:
        try:
            conn = pool._get_thread_connection()
            conns.append(conn)
            barrier.wait(timeout=2.0)
        except Exception as exc:
            errors.append(exc)
            barrier.wait(timeout=2.0)

    threads = [threading.Thread(target=worker) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=3.0)

    assert any(isinstance(err, OperationalError) and "pool exhausted" in str(err) for err in errors)


def _sqlanywhere_migration_config(tmp_path: Path, **migration_options: str) -> SqlanywhereConfig:
    return SqlanywhereConfig(
        connection_config={"user": "dba", "password": "sql", "database": "demo"},
        migration_config={"script_location": str(tmp_path), **migration_options},
    )


def test_sqlanywhere_rejects_migration_schema_directive(tmp_path: Path) -> None:
    """A schema directive raises before any driver call because the driver cannot switch schemas."""
    migration_file = tmp_path / "0001_directive.sql"
    migration_file.write_text("-- schema: audit\n-- name: migrate-0001-up\nSELECT 1;\n")
    config = _sqlanywhere_migration_config(tmp_path)
    runner = SyncMigrationRunner(tmp_path, {}, MigrationContext(config=config), {})
    migration = runner.load_migration(migration_file, "0001")
    driver = Mock()

    with pytest.raises(
        MigrationError, match="SqlanywhereConfig does not support migration schema directives; schema='audit'"
    ):
        runner.execute_upgrade(driver, migration, use_transaction=False)

    driver.set_migration_non_transactional_schema.assert_not_called()


@pytest.mark.parametrize(
    ("option", "message"),
    [
        ("default_schema", "does not support migration default schemas"),
        ("version_table_schema", "does not support migration version table schemas"),
    ],
)
def test_sqlanywhere_rejects_migration_schema_options(tmp_path: Path, option: str, message: str) -> None:
    """Schema options raise when commands are created, before any connection opens."""
    config = _sqlanywhere_migration_config(tmp_path, **{option: "audit"})

    with pytest.raises(MigrationError, match=message):
        SyncMigrationCommands(config)


def test_sqlanywhere_accepts_qualified_version_table(tmp_path: Path) -> None:
    """A schema-qualified tracker name keeps the tracking table in that schema."""
    config = _sqlanywhere_migration_config(tmp_path, version_table_name="DBA.ddl_migrations")

    assert SyncMigrationCommands(config).tracker.version_table_schema == "DBA"


def test_sqlanywhere_reconcile_guard_and_litestar_events_targets() -> None:
    """Reconcile guard accepts SqlanywhereConfig and extracts Litestar and events targets and companion indexes."""
    config = SqlanywhereConfig(
        connection_config={"user": "dba", "password": "sql", "database": "demo"},
        extension_config={
            "litestar": {"session_table": "sa_sessions", "migration_mode": "reconcile"},
            "events": {"queue_table": "sa_events", "migration_mode": "reconcile"},
        },
    )
    assert validate_builtin_reconcile_adapter(config) == "sqlanywhere"

    litestar_store = SqlanywhereStore(config)
    targets = litestar_store.get_schema_targets()
    assert [t.table_name for t in targets] == ["sa_sessions"]
    col_names = [col.name for col in targets[0].create_table.columns]
    assert col_names == ["session_id", "data", "expires_at", "created_at", "updated_at"]

    companions = litestar_store.get_companion_indexes()
    assert len(companions) == 1
    assert companions[0].name == "IX_sa_sessions_expires_at"
    assert companions[0].table == "sa_sessions"
    assert "CREATE INDEX IF NOT EXISTS" in companions[0].ddl

    events_store = SqlanywhereEventQueueStore(config)
    event_targets = events_store.get_schema_targets()
    assert [t.table_name for t in event_targets] == ["sa_events"]
    companion_sql = events_store.companion_index_statement()
    assert companion_sql is not None
    assert "CREATE INDEX IF NOT EXISTS" in companion_sql


def test_sqlanywhere_reconcile_adk_targets_and_companion_indexes() -> None:
    """ADK session and memory stores return dependency-ordered targets and idempotent companion index DDL."""
    config = SqlanywhereConfig(
        connection_config={"user": "dba", "password": "sql", "database": "demo"},
        extension_config={
            "adk": {
                "migration_mode": "reconcile",
                "enable_memory": True,
                "owner_id_column": "tenant_id INTEGER NULL",
                "session_table": "adk_session",
                "events_table": "adk_event",
                "app_state_table": "adk_app_state",
                "user_state_table": "adk_user_state",
                "metadata_table": "adk_internal_metadata",
                "memory_table": "adk_memory",
            }
        },
    )
    driver = MagicMock()

    session_store = SqlanywhereADKStore(config)
    targets = session_store.get_schema_targets_sync(driver)
    assert [t.table_name for t in targets] == [
        "adk_session",
        "adk_event",
        "adk_app_state",
        "adk_user_state",
        "adk_internal_metadata",
    ]
    assert "tenant_id" in [col.name for col in targets[0].create_table.columns]

    session_store.reconcile_companion_objects_sync(driver)
    executed_session_indexes = [str(call.args[0]) for call in driver.execute.call_args_list]
    assert len(executed_session_indexes) == 7
    assert all(stmt.startswith("CREATE INDEX IF NOT EXISTS") for stmt in executed_session_indexes)
    driver.commit.assert_not_called()

    driver.reset_mock()
    memory_store = SqlanywhereADKMemoryStore(config)
    mem_targets = memory_store.get_schema_targets_sync(driver)
    assert [t.table_name for t in mem_targets] == ["adk_memory"]
    memory_store.reconcile_companion_objects_sync(driver)
    executed_mem_indexes = [str(call.args[0]) for call in driver.execute.call_args_list]
    assert len(executed_mem_indexes) == 4
    assert all(stmt.startswith("CREATE INDEX IF NOT EXISTS") for stmt in executed_mem_indexes)
    driver.commit.assert_not_called()

    disabled_config = SqlanywhereConfig(
        connection_config={"user": "dba", "password": "sql", "database": "demo"},
        extension_config={"adk": {"enable_memory": False}},
    )
    disabled_driver = MagicMock()
    disabled_mem = SqlanywhereADKMemoryStore(disabled_config)
    assert disabled_mem.get_schema_targets_sync(disabled_driver) == []
    disabled_mem.reconcile_companion_objects_sync(disabled_driver)
    disabled_driver.execute.assert_not_called()


def test_sqlanywhere_reconcile_end_to_end_orchestrators() -> None:
    """Built-in Litestar, events, and ADK reconcilers converge SQL Anywhere stores without committing."""
    config = SqlanywhereConfig(
        connection_config={"user": "dba", "password": "sql", "database": "demo"},
        extension_config={
            "litestar": {"session_table": "sa_sessions", "migration_mode": "reconcile"},
            "events": {"queue_table": "sa_events", "migration_mode": "reconcile"},
            "adk": {"migration_mode": "reconcile", "enable_memory": True},
        },
    )

    class FakeReconcileDD:
        def get_tables(self, _driver: Any, schema: str | None = None) -> list[dict[str, Any]]:
            _ = schema
            return []

        def get_columns(self, _driver: Any, _table: str, schema: str | None = None) -> list[dict[str, Any]]:
            _ = schema
            return []

        def get_indexes(
            self, _driver: Any, table: str | None = None, schema: str | None = None
        ) -> list[dict[str, Any]]:
            _ = (table, schema)
            return []

    executed: list[str] = []
    commits = 0

    class FakeReconcileDriver:
        dialect = "sqlanywhere"
        data_dictionary = FakeReconcileDD()

        def execute(self, sql: Any, *_args: Any, **_kwargs: Any) -> None:
            executed.append(str(sql))

        def execute_script(self, sql: Any, *_args: Any, **_kwargs: Any) -> None:
            executed.append(str(sql))

        def commit(self) -> None:
            nonlocal commits
            commits += 1

    ctx = MigrationContext(config=config, dialect="sqlanywhere", driver=cast("Any", FakeReconcileDriver()))
    assert litestar_reconcile(ctx) is None
    assert events_reconcile(ctx) is None
    assert adk_reconcile(ctx) is None
    assert commits == 0
    assert any('"sa_sessions"' in stmt for stmt in executed)
    assert any("sa_events" in stmt for stmt in executed)
    assert any('"adk_session"' in stmt for stmt in executed)
    assert any('"adk_memory"' in stmt for stmt in executed)
    assert any('"idx_adk_session_app_user"' in stmt for stmt in executed)
    assert any('"idx_adk_memory_session"' in stmt for stmt in executed)


def test_sqlanywhere_replica_derivation_preserves_pool_options_and_replaces_aliases() -> None:
    def connection_hook(connection: SqlanywhereConnection) -> None:
        del connection

    source = {"host": "writer", "port": 2638, "user": "dba", "database": "app", "pool_max_size": 12}
    primary = SqlanywhereConfig(
        connection_config=source, driver_features={"on_connection_create": connection_hook}, replicas=True
    )
    replica = primary.replica_groups["default"].configs[0]
    assert replica.connection_config["nodetype"] == "READONLY"
    derived = primary.derive_pool(host="reader", port=2639, user="reporter")
    assert derived.connection_config["links"] == "tcpip(host=reader;port=2639)"
    assert derived.connection_config["uid"] == "reporter"
    assert derived.connection_config["dbn"] == "app"
    assert source["user"] == "dba"
    assert getattr(derived, "_pool_max_size") == 12
    assert getattr(derived, "_user_connection_hook") is connection_hook


@pytest.mark.parametrize("bad_spec", [False, "", "sqlanywhere:///app", "postgresql://reader/app", "reader:invalid"])
def test_sqlanywhere_replica_rejects_invalid_specs(bad_spec: Any) -> None:
    """Boolean False and malformed endpoint strings should fail fast with ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        SqlanywhereConfig(connection_config={"host": "writer", "port": 2638}, replicas=[bad_spec])


@pytest.mark.parametrize(
    ("replica_spec", "expected_nodetype"),
    [
        ({"host": "reader"}, "READONLY"),
        ({"host": "reader", "extra": {"nodetype": "PRIMARY"}}, "PRIMARY"),
        ({"connection_config_overrides": {"host": "reader", "nodetype": "PRIMARY"}}, "PRIMARY"),
    ],
)
def test_sqlanywhere_replica_mapping_nodetype_defaults_and_overrides(
    replica_spec: dict[str, Any], expected_nodetype: str
) -> None:
    """Replica mappings default nodetype to READONLY inside connection_config_overrides while honoring explicit values."""
    config = SqlanywhereConfig(connection_config={"host": "writer", "port": 2638}, replicas=[replica_spec])
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["nodetype"] == expected_nodetype


@pytest.mark.parametrize("arguments", [("25006", -757), ("25006", 757), ("25006", "read-only transaction")])
def test_sqlanywhere_readonly_errors_preserve_native_cause(arguments: tuple[object, ...]) -> None:
    from sqlspec.exceptions import ReadOnlyTransactionError

    native = Exception(*arguments)
    mapped = create_mapped_exception(native)
    assert isinstance(mapped, ReadOnlyTransactionError)
    assert mapped.__cause__ is native


@pytest.mark.parametrize(
    ("raw_pwd", "expected_pwd"),
    [
        ("pa;ss=word", "'pa;ss=word'"),
        ("pa'ss;word", "'pa''ss;word'"),
        ("{braced}", "'{braced}'"),
        ("  padded  ", "'  padded  '"),
        ("plain_pwd", "plain_pwd"),
    ],
)
def test_sqlanywhere_build_connection_config_quotes_delimiter_values(raw_pwd: str, expected_pwd: str) -> None:
    """Delimiter-bearing SQL Anywhere parameter strings are single-quoted with doubled inner quotes."""
    cfg = build_connection_config({"user": "dba", "password": raw_pwd, "database": "demo"})
    assert cfg["pwd"] == expected_pwd


@pytest.mark.parametrize(
    "bad_config",
    [
        {"user": "dba", "password": "bad\x00pwd"},
        {"user": "dba", "password": "bad\npwd"},
        {"user": "dba", "extra": {"bad;key": "1"}},
        {"user": "dba", "extra": {"Server\n": "demo"}},
        {"user": "dba", "links": "tcpip\n"},
        {"user": "dba", "host": "localhost", "port": 70000},
        {"user": "dba", "host": "localhost", "port": True},
    ],
)
def test_sqlanywhere_build_connection_config_rejects_invalid_keys_ports_and_controls(
    bad_config: dict[str, Any],
) -> None:
    """Invalid SQL Anywhere keys, out-of-range ports, and control characters raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(bad_config)


@pytest.mark.parametrize(
    ("pattern_name", "value"), [("_SQLANY_KEY_PATTERN", "Server\n"), ("_SQLANY_LINKS_PATTERN", "tcpip\n")]
)
def test_sqlanywhere_identifier_patterns_reject_trailing_newline(pattern_name: str, value: str) -> None:
    """SQL Anywhere identifier regexes use full-string anchors and reject trailing newlines."""
    pattern = getattr(sqlanywhere_core, pattern_name)
    assert pattern.match(value) is None
    assert pattern.fullmatch(value) is None


def test_sqlanywhere_pool_checkin_rolls_back_and_retires_on_hook_or_rollback_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SqlanywhereConnectionPool rolls back once on outermost checkin, closes failed-hook sockets, and retires failed rollbacks."""
    hook_conn = FakeConnection()
    monkeypatch.setattr(
        sqlanywhere_pool_module, "SQLANYDB_MODULE", SimpleNamespace(connect=lambda **_kwargs: hook_conn)
    )
    hook_pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"},
        on_connection_create=lambda _c: (_ for _ in ()).throw(RuntimeError("sa hook failed")),
    )
    with pytest.raises(RuntimeError, match="sa hook failed"):
        hook_pool.new_connection()
    assert hook_conn.closed is True

    c1 = FakeConnection()
    c2 = FakeConnection()
    conns = [c1, c2]
    monkeypatch.setattr(
        sqlanywhere_pool_module, "SQLANYDB_MODULE", SimpleNamespace(connect=lambda **_kwargs: conns.pop(0))
    )
    pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"}, recycle_seconds=0, health_check_interval=0
    )
    try:
        with pool.get_connection() as outer:
            with pool.get_connection() as inner:
                assert inner is outer
            assert c1.rollbacks == 0
        assert c1.rollbacks == 1

        monkeypatch.setattr(c1, "rollback", MagicMock(side_effect=OSError("sa rollback broken")))
        with pytest.raises(OSError, match="sa rollback broken"), pool.get_connection():
            pass
        assert c1.closed is True
        assert pool.checked_out() == 0
        assert pool.size() == 0
        with pool.get_connection() as fresh:
            assert cast("object", fresh) is c2
    finally:
        pool.close()


def _sqlanywhere_event_fixture(**overrides: Any) -> StoredEvent:
    payload: dict[str, Any] = {
        "id": "evt-1",
        "app_name": "app",
        "user_id": "u1",
        "session_id": "s1",
        "invocation_id": "inv-1",
        "timestamp": datetime(2026, 1, 1, tzinfo=UTC),
        "event_data": {"text": "hello"},
    }
    payload.update(overrides)
    return cast("StoredEvent", payload)


@pytest.mark.parametrize(
    ("renew_for", "expect_renew"),
    [
        pytest.param(None, False, id="none"),
        pytest.param(0, False, id="zero"),
        pytest.param(-1, False, id="negative"),
        pytest.param(timedelta(0), False, id="zero-timedelta"),
        pytest.param(timedelta(milliseconds=250), True, id="subsecond-timedelta"),
        pytest.param(30, True, id="positive-int"),
    ],
)
def test_sqlanywhere_adk_get_session_renews_only_for_positive_duration(
    monkeypatch: pytest.MonkeyPatch, renew_for: "int | timedelta | None", expect_renew: bool
) -> None:
    """SqlanywhereADKStore.get_session executes UPDATE only when renew_for is positive."""
    now = datetime(2026, 1, 1, tzinfo=UTC)
    writes: list[tuple[str, tuple[Any, ...]]] = []

    def capture_execute(_self: SqlanywhereADKStore, sql: str, params: "tuple[Any, ...]" = (), **_kw: Any) -> int:
        writes.append((" ".join(sql.split()), tuple(params)))
        return 1

    monkeypatch.setattr(SqlanywhereADKStore, "_execute", capture_execute)
    monkeypatch.setattr(
        SqlanywhereADKStore, "_execute_fetchone", lambda *_a, **_kw: ("s1", "app", "u1", '{"step":1}', now, now)
    )
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    session = SqlanywhereADKStore(config).get_session("app", "u1", "s1", renew_for=renew_for)

    assert session is not None
    assert session["id"] == "s1"
    if expect_renew:
        assert writes == [
            (
                (
                    'UPDATE "DBA"."adk_session" SET update_time = CURRENT UTC TIMESTAMP '
                    f"WHERE {_exact('app_name', 'user_id', 'id')}"
                ),
                _doubled("app", "u1", "s1"),
            )
        ]
    else:
        assert writes == []


@pytest.mark.parametrize("session_exists", [True, False], ids=["owned-session", "missing-or-unowned"])
def test_sqlanywhere_adk_append_event_verifies_session_ownership(
    monkeypatch: pytest.MonkeyPatch, session_exists: bool
) -> None:
    """SqlanywhereADKStore.append_event probes session ownership before inserting and rolls back when unowned."""
    cursor = FakeCursor(rows=[(1,)] if session_exists else [])
    conn = FakeConnection(cursor)
    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", lambda _self: nullcontext(conn))
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    store = SqlanywhereADKStore(config)

    if session_exists:
        store.append_event(_sqlanywhere_event_fixture())
        assert len(cursor.calls) == 2
        ownership_sql, ownership_params = cursor.calls[0]
        insert_sql, _ = cursor.calls[1]
        assert " ".join(ownership_sql.split()) == (
            f'SELECT TOP 1 1 FROM "DBA"."adk_session" WHERE {_exact("id", "app_name", "user_id")}'
        )
        assert ownership_params == _doubled("s1", "app", "u1")
        assert " ".join(insert_sql.split()).startswith('INSERT INTO "DBA"."adk_event"')
        assert conn.commits == 1
        assert conn.rollbacks == 0
    else:
        with pytest.raises(ValueError, match="Session s1 not found for app='app', user='u1'"):
            store.append_event(_sqlanywhere_event_fixture())
        assert len(cursor.calls) == 1
        assert conn.rollbacks == 1
        assert conn.commits == 0


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"app_name": "other"}, id="app-mismatch"),
        pytest.param({"user_id": "other"}, id="user-mismatch"),
        pytest.param({"session_id": "other"}, id="session-mismatch"),
    ],
)
def test_sqlanywhere_adk_append_event_and_update_state_rejects_mismatched_scope(
    monkeypatch: pytest.MonkeyPatch, overrides: "dict[str, str]"
) -> None:
    """Mismatched event scope fails before acquiring a SQL Anywhere connection."""
    opened = False

    def fail_connect(_self: Any) -> Any:
        nonlocal opened
        opened = True
        return nullcontext(FakeConnection())

    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", fail_connect)
    store = SqlanywhereADKStore(
        SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    )

    with pytest.raises(ValueError, match="does not match"):
        store.append_event_and_update_state(_sqlanywhere_event_fixture(**overrides), "app", "u1", "s1", {"step": 2})

    assert opened is False


@pytest.mark.parametrize("session_exists", [True, False], ids=["owned-session", "missing-session"])
def test_sqlanywhere_adk_append_event_and_update_state_orders_update_before_insert(
    monkeypatch: pytest.MonkeyPatch, session_exists: bool
) -> None:
    """SqlanywhereADKStore.append_event_and_update_state updates and checks session row before inserting event."""
    now = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [("s1", "app", "u1", '{"step":2}', now, now)] if session_exists else []
    cursor = FakeCursor(rows=rows)
    conn = FakeConnection(cursor)
    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", lambda _self: nullcontext(conn))
    store = SqlanywhereADKStore(
        SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    )

    if session_exists:
        session = store.append_event_and_update_state(_sqlanywhere_event_fixture(), "app", "u1", "s1", {"step": 2})
        assert session["state"] == {"step": 2}
        executed_sql = [" ".join(sql.split()) for sql, _ in cursor.calls]
        assert len(executed_sql) == 3
        assert executed_sql[0].startswith('UPDATE "DBA"."adk_session"')
        assert executed_sql[1].startswith("SELECT TOP 1 id, app_name")
        assert executed_sql[2].startswith('INSERT INTO "DBA"."adk_event"')
        assert conn.commits == 1
    else:
        with pytest.raises(ValueError, match="Session s1 not found"):
            store.append_event_and_update_state(_sqlanywhere_event_fixture(), "app", "u1", "s1", {"step": 2})
        assert len(cursor.calls) == 2
        assert conn.rollbacks == 1
        assert conn.commits == 0


def test_sqlanywhere_adk_events_join_and_delete_session_scoping(monkeypatch: pytest.MonkeyPatch) -> None:
    """get_events joins on (session_id, app_name, user_id) and delete_session scopes event deletes."""
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    store = SqlanywhereADKStore(config)
    after = datetime(2026, 1, 1, tzinfo=UTC)
    events_sql, events_params = store._events_query("app", "u1", "s1", after_timestamp=after, limit=5)

    assert (
        'FROM "DBA"."adk_event" e JOIN "DBA"."adk_session" s '
        "ON e.session_id = s.id AND CAST(e.session_id AS BINARY(512)) = CAST(s.id AS BINARY(512)) "
        "AND e.app_name = s.app_name AND CAST(e.app_name AS BINARY(512)) = CAST(s.app_name AS BINARY(512)) "
        "AND e.user_id = s.user_id AND CAST(e.user_id AS BINARY(512)) = CAST(s.user_id AS BINARY(512)) "
        f"WHERE {_exact('s.app_name', 's.user_id', 's.id')} AND e.timestamp > ? "
        "ORDER BY e.timestamp DESC LIMIT ?"
    ) in " ".join(events_sql.split())
    assert events_params == (*_doubled("app", "u1", "s1"), after, 5)

    cursor = FakeCursor()
    conn = FakeConnection(cursor)
    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", lambda _self: nullcontext(conn))
    store.delete_session("app", "u1", "s1")
    executed = [(" ".join(sql.split()), params) for sql, params in cursor.calls]
    assert executed == [
        (
            f'DELETE FROM "DBA"."adk_event" WHERE {_exact("app_name", "user_id", "session_id")}',
            _doubled("app", "u1", "s1"),
        ),
        (f'DELETE FROM "DBA"."adk_session" WHERE {_exact("app_name", "user_id", "id")}', _doubled("app", "u1", "s1")),
    ]
    assert conn.commits == 1


@pytest.mark.parametrize(
    ("app_name", "user_id", "expected_sql", "expected_params"),
    [
        pytest.param(
            "app",
            "u1",
            f'DELETE FROM "DBA"."adk_memory" WHERE {_exact("session_id", "app_name", "user_id")}',
            _doubled("s1", "app", "u1"),
            id="session-app-and-user",
        )
    ],
)
def test_sqlanywhere_adk_memory_delete_entries_by_session_owner_filters(
    monkeypatch: pytest.MonkeyPatch, app_name: str, user_id: str, expected_sql: str, expected_params: "tuple[str, ...]"
) -> None:
    """SqlanywhereADKMemoryStore.delete_entries_by_session appends owner predicates when provided."""
    calls: list[tuple[str, tuple[Any, ...]]] = []

    def capture_delete(_self: SqlanywhereADKMemoryStore, sql: str, params: "tuple[Any, ...]" = (), **_kw: Any) -> int:
        calls.append((" ".join(sql.split()), tuple(params)))
        return 1

    monkeypatch.setattr(SqlanywhereADKMemoryStore, "_execute", capture_delete)
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    assert SqlanywhereADKMemoryStore(config).delete_entries_by_session("s1", app_name=app_name, user_id=user_id) == 1
    assert calls == [(expected_sql, expected_params)]


def test_sqlanywhere_session_context_cleans_up_on_prepare_and_exit_work_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SqlanywhereSessionContext always releases connections and detaches drivers across setup/exit errors."""
    conn = FakeConnection()
    monkeypatch.setattr(sqlanywhere_pool_module, "SQLANYDB_MODULE", SimpleNamespace(connect=lambda **_kwargs: conn))
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    pool = config.provide_pool()
    seen: list[Any] = []

    def fail_prepare(_self: Any, driver: Any) -> Any:
        seen.append(driver)
        raise RuntimeError("prepare boom")

    monkeypatch.setattr(SqlanywhereConfig, "_prepare_driver", fail_prepare)
    try:
        with pytest.raises(RuntimeError, match="prepare boom"), config.provide_session():
            pass

        assert pool.checked_out() == 0
        assert seen[0].connection is _CLOSED_CONNECTION

        released: list[object] = []
        ctx = SqlanywhereSessionContext(
            acquire_connection=lambda: cast("SqlanywhereConnection", conn),
            release_connection=lambda c, **_kw: released.append(c),
            statement_config=config.statement_config,
            driver_features={},
            prepare_driver=lambda d: d,
        )
        with pytest.raises(RuntimeError, match="release work boom"), ctx as driver:
            monkeypatch.setattr(
                type(driver),
                "_release_open_work",
                lambda _self: (_ for _ in ()).throw(RuntimeError("release work boom")),
            )

        assert released == [conn]
        assert driver.connection is _CLOSED_CONNECTION
    finally:
        config.close_pool()


def test_sqlanywhere_pool_nested_acquire_rolls_back_only_on_outermost_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nested SqlanywhereConnectionPool acquire/release calls roll back only on the outermost release."""
    conn = FakeConnection()
    monkeypatch.setattr(sqlanywhere_pool_module, "SQLANYDB_MODULE", SimpleNamespace(connect=lambda **_kwargs: conn))
    pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"}, recycle_seconds=0, health_check_interval=0
    )
    try:
        outer = pool.acquire()
        inner = pool.acquire()
        assert inner is outer
        assert pool.checked_out() == 2

        pool.release(inner)
        assert pool.checked_out() == 1
        assert conn.rollbacks == 0

        pool.release(outer)
        assert pool.checked_out() == 0
        assert conn.rollbacks == 1
    finally:
        pool.close()


def test_sqlanywhere_derive_pool_does_not_double_escape_delimiter_values() -> None:
    """Chained pool/replica derivations quote delimiter-bearing connection values only once."""
    primary = SqlanywhereConfig(
        connection_config={"host": "writer", "port": 2638, "user": "dba", "password": "a;b", "database": "app"},
        replicas=True,
    )
    replica = primary.replica_groups["default"].configs[0]
    derived = primary.derive_pool(host="reader", port=2639)
    derived_twice = derived.derive_pool(database="reporting")
    assert primary.connection_config["pwd"] == "'a;b'"
    assert replica.connection_config["pwd"] == "'a;b'"
    assert derived.connection_config["pwd"] == "'a;b'"
    assert derived_twice.connection_config["pwd"] == "'a;b'"
    assert derived_twice.connection_config["links"] == "tcpip(host=reader;port=2639)"
    assert derived_twice.connection_config["dbn"] == "reporting"


class _FakeSqlanyInterfaceError(FakeSqlanydbError):
    pass


class _FakeSqlanyOperationalError(FakeSqlanydbError):
    pass


_FakeSqlanyInterfaceError.__name__ = "InterfaceError"
_FakeSqlanyOperationalError.__name__ = "OperationalError"


@pytest.mark.parametrize("method", ["provide_replica_connection", "provide_replica_session"])
@pytest.mark.parametrize(
    ("driver_exc", "expected_mapped"),
    [
        (FakeSqlanydbError("08001", -100, "Server not found"), DatabaseConnectionError),
        (FakeSqlanydbError(None, -308, "Connection terminated"), DatabaseConnectionError),
        (_FakeSqlanyInterfaceError(None, None, "Socket closed"), DatabaseConnectionError),
        (_FakeSqlanyOperationalError(None, None, "Server unavailable"), OperationalError),
    ],
)
def test_sqlanywhere_read_replica_failover_maps_connection_errors(
    monkeypatch: pytest.MonkeyPatch, method: str, driver_exc: Exception, expected_mapped: type[Exception]
) -> None:
    """SQL Anywhere config and replica acquisition map driver errors so failover triggers."""
    healthy_conn = MagicMock()

    def fake_connect(**kwargs: Any) -> Any:
        if "r1" in str(kwargs.get("host", "")) or "r1" in str(kwargs.get("links", "")):
            raise driver_exc
        return healthy_conn

    monkeypatch.setattr(sqlanywhere_pool_module, "SQLANYDB_MODULE", SimpleNamespace(connect=fake_connect))
    config = SqlanywhereConfig(
        connection_config={"host": "writer", "port": 2638, "user": "dba", "password": "sql", "database": "app"},
        replicas=["r1:2638", "r2:2638"],
    )
    try:
        with getattr(config, method)() as acquired:
            conn = acquired if method == "provide_replica_connection" else acquired.connection
            assert conn is healthy_conn

        failing_only = SqlanywhereConfig(
            connection_config={"host": "r1", "port": 2638, "user": "dba", "password": "sql", "database": "app"}
        )
        try:
            with pytest.raises(expected_mapped) as exc_info:
                failing_only.create_connection()
            assert exc_info.value.__cause__ is driver_exc
            with pytest.raises(expected_mapped), failing_only.provide_connection():
                pass
            with pytest.raises(expected_mapped), failing_only.provide_session():
                pass
        finally:
            failing_only.close_pool()
    finally:
        config.close_pool()


def test_sqlanywhere_hook_runtime_error_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    """User hook RuntimeError propagates through SQL Anywhere provide_replica_session without failover."""
    hook_conn = MagicMock()
    monkeypatch.setattr(
        sqlanywhere_pool_module, "SQLANYDB_MODULE", SimpleNamespace(connect=lambda **_kwargs: hook_conn)
    )

    def failing_hook(_conn: Any) -> None:
        raise RuntimeError("hook boom")

    config = SqlanywhereConfig(
        connection_config={"host": "writer", "port": 2638, "user": "dba", "password": "sql", "database": "app"},
        driver_features={"on_connection_create": failing_hook},
        replicas=["r1:2638", "r2:2638"],
    )
    try:
        with pytest.raises(RuntimeError, match="hook boom"), config.provide_replica_session():
            pass
        hook_conn.close.assert_called_once()
    finally:
        config.close_pool()


class _QueueCursor(FakeCursor):
    """FakeCursor returning queued fetchone results in execution order."""

    def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None


def test_sqlanywhere_adk_create_append_and_get_events_chronological(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereADKStore locks app then user state with FOR UPDATE BY LOCK and reverses bounded newest-N events."""
    now = datetime(2026, 1, 1, tzinfo=UTC)
    cursor = _QueueCursor(
        rows=[
            ("s1", "app", "u1", '{"turn": 1}', now, now),
            ('{"app:existing": 1}',),
            ('{"user:lang": "en"}',),
            ("s1", "app", "u1", '{"turn": 2}', now, now),
            None,
            ('{"user:lang": "en"}',),
        ]
    )
    conn = FakeConnection(cursor)
    monkeypatch.setattr(SqlanywhereConfig, "provide_connection", lambda _self: nullcontext(conn))
    config = SqlanywhereConfig(connection_config={"user": "dba", "password": "sql", "database": "demo"})
    store = SqlanywhereADKStore(config)

    created = store.create_session(
        "s1", "app", "u1", {"turn": 1}, app_state_delta={"app:added": 2}, user_state_delta=None
    )
    assert created["state"] == {"turn": 1, "app:existing": 1, "app:added": 2, "user:lang": "en"}

    event = _sqlanywhere_event_fixture()
    updated = store.append_event_and_update_state(
        event, "app", "u1", "s1", {"turn": 2}, app_state_delta={"app:k": 1}, user_state_delta={"user:theme": "dark"}
    )
    assert updated["state"] == {"turn": 2, "app:k": 1, "user:lang": "en", "user:theme": "dark"}
    assert conn.commits == 2

    executed = [" ".join(sql.split()) for sql, _ in cursor.calls]
    assert f'SELECT state FROM "DBA"."adk_app_state" WHERE {_exact("app_name")} FOR UPDATE BY LOCK' in executed
    assert (
        f'SELECT state FROM "DBA"."adk_user_state" WHERE {_exact("app_name", "user_id")} FOR UPDATE BY LOCK' in executed
    )

    with pytest.raises(TypeError):
        cast("Any", store).append_event_and_update_state(event, "app", "u1", "s1", {}, app_state={"a": 1})

    t2 = datetime(2026, 1, 2, tzinfo=UTC)
    t3 = datetime(2026, 1, 3, tzinfo=UTC)
    captured: list[tuple[str, tuple[Any, ...]]] = []

    def _fake_fetchall(
        _store: SqlanywhereADKStore, sql: str, params: "tuple[Any, ...]", read: bool = False
    ) -> "list[tuple[Any, ...]]":
        captured.append((sql, params))
        return [("e3", "app", "u1", "s1", "i", t3, "{}"), ("e2", "app", "u1", "s1", "i", t2, "{}")]

    monkeypatch.setattr(SqlanywhereADKStore, "_execute_fetchall", _fake_fetchall)
    events = store.get_events("app", "u1", "s1", limit=2)
    assert [e["id"] for e in events] == ["e2", "e3"]
    assert "ORDER BY e.timestamp DESC LIMIT ?" in " ".join(captured[0][0].split())


def _cache_hit_driver(cursor: FakeCursor) -> "tuple[SqlanywhereDriver, FakeConnection]":
    connection = FakeConnection(cursor)
    return SqlanywhereDriver(cast("SqlanywhereConnection", connection)), connection


def _run_cache_hit_executor(driver: SqlanywhereDriver, statement: str, params: Any) -> Any:
    cached = cast("Any", driver._stmt_cache.get(statement))
    return execute_cache_hit(
        driver.connection, statement, params, cached, driver.statement_config, driver._cache_hit_state
    )


def _raising_cursor(error: BaseException) -> FakeCursor:
    cursor = FakeCursor()

    def fail(sql: str, parameters: Any = None) -> None:
        raise error

    cursor.execute = fail  # type: ignore[method-assign]
    return cursor


def test_sqlanywhere_repeated_select_runs_through_cache_hit_executor(monkeypatch: pytest.MonkeyPatch) -> None:
    statement = "SELECT id, name FROM DBA.users WHERE id = ?"
    cursor = FakeCursor(rows=[(1, "Ada")], description=[("id",), ("name",)])
    driver, _ = _cache_hit_driver(cursor)
    outcomes: list[Any] = []

    def recording_executor(*args: Any) -> Any:
        outcome = execute_cache_hit(*args)
        outcomes.append(outcome)
        return outcome

    monkeypatch.setattr(driver, "_cache_hit_executor", recording_executor)

    driver.execute(statement, 1)
    result = driver.execute(statement, 2)

    assert len(outcomes) == 1
    assert outcomes[0] is result
    assert result.get_data() == [{"id": 1, "name": "Ada"}]
    assert result.column_names == ["id", "name"]
    assert result.rows_affected == 1
    assert result.statement.sql == statement
    assert cursor.calls[-1] == (statement, (2,))
    assert cursor.closed is True


def test_sqlanywhere_cache_hit_without_parameters_executes_sql_only() -> None:
    statement = "SELECT id, name FROM DBA.users"
    cursor = FakeCursor(rows=[(1, "Ada"), (2, "Grace")], description=[("id",), ("name",)])
    driver, _ = _cache_hit_driver(cursor)
    driver.execute(statement)

    result = _run_cache_hit_executor(driver, statement, ())

    assert result.get_data() == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]
    assert cursor.calls[-1] == (statement, None)


def test_sqlanywhere_cache_hit_dml_returns_affected_rows_for_list_parameters() -> None:
    statement = "UPDATE DBA.users SET name = ? WHERE id = ?"
    cursor = FakeCursor(rowcount=3)
    driver, _ = _cache_hit_driver(cursor)
    driver.execute(statement, "Ada", 1)

    result = _run_cache_hit_executor(driver, statement, ["Grace", 2])

    assert isinstance(result, DMLResult)
    assert result.operation_type == "UPDATE"
    assert result.rows_affected == 3
    assert cursor.calls[-1] == (statement, ("Grace", 2))


def test_sqlanywhere_cache_hit_maps_driver_errors_and_keeps_sqlspec_errors() -> None:
    statement = "UPDATE DBA.users SET name = ? WHERE id = ?"
    driver, connection = _cache_hit_driver(FakeCursor(rowcount=1))
    driver.execute(statement, "Ada", 1)
    native = SqlanywhereError("Primary key not unique", -193)
    failing = _raising_cursor(native)
    connection.cursor_obj = failing

    with pytest.raises(UniqueViolationError) as exc_info:
        driver.execute(statement, "Ada", 2)

    assert exc_info.value.__cause__ is native
    assert failing.closed is True

    already_mapped = TransactionError("already mapped")
    connection.cursor_obj = _raising_cursor(already_mapped)

    with pytest.raises(TransactionError) as mapped_info:
        _run_cache_hit_executor(driver, statement, ("Ada", 3))

    assert mapped_info.value is already_mapped


def test_sqlanywhere_data_dictionary_alias_identity() -> None:
    """Adapter preserves SqlanywhereDataDictionary alias and subclasses the shared base."""
    shared_dictionary = sqlanywhere_dialect.SqlanywhereSyncDataDictionary

    assert sqlanywhere_data_dictionary.SqlanywhereDataDictionary is (
        sqlanywhere_data_dictionary.SqlanywhereSyncDataDictionary
    )
    assert sqlanywhere_data_dictionary.SqlanywhereSyncDataDictionary is not shared_dictionary
    assert issubclass(sqlanywhere_data_dictionary.SqlanywhereSyncDataDictionary, shared_dictionary)


@pytest.mark.parametrize(
    "symbol_name",
    [
        "SQLANYWHERE_CONFIG",
        "SqlanywhereVersionInfo",
        "build_column_metadata",
        "build_foreign_key_metadata",
        "build_index_metadata",
        "parse_sqlanywhere_version",
    ],
)
def test_sqlanywhere_data_dictionary_shared_helper_identity(symbol_name: str) -> None:
    """Adapter data dictionary re-exports identical shared helpers from the dialect package."""
    assert getattr(sqlanywhere_data_dictionary, symbol_name) is getattr(sqlanywhere_dialect, symbol_name)


@pytest.mark.parametrize(
    "name",
    [
        "SqlanywhereSyncDataDictionary",
        "build_column_metadata",
        "build_foreign_key_metadata",
        "build_index_metadata",
        "parse_sqlanywhere_version",
    ],
)
def test_sqlanywhere_data_dictionary_dialect_package_lazy_exports(name: str) -> None:
    """Dialect package advertises lazy dictionary exports in __all__ and __dir__."""
    assert name in sqlanywhere_dialect.__all__
    assert name in dir(sqlanywhere_dialect)


def test_sqlanywhere_data_dictionary_dialect_package_rejects_unknown_attribute() -> None:
    """Dialect package lazy facade rejects unknown attributes."""
    with pytest.raises(AttributeError, match="has no attribute 'nonexistent_sqlanywhere_symbol'"):
        getattr(sqlanywhere_dialect, "nonexistent_sqlanywhere_symbol")


@pytest.mark.parametrize("exc_type", [TypeError, ValueError, KeyError])
def test_sqlanywhere_exception_handler_and_cache_hit_propagate_python_errors(exc_type: type[Exception]) -> None:
    """Sqlanywhere exception handler and cache-hit executor only map SqlanywhereError instances."""
    handler = SqlanywhereExceptionHandler()
    err = exc_type("programming bug")
    assert handler._handle_exception(exc_type, err) is False
    assert handler.pending_exception is None

    statement = "UPDATE DBA.users SET name = ? WHERE id = ?"
    driver, connection = _cache_hit_driver(FakeCursor(rowcount=1))
    driver.execute(statement, "Ada", 1)
    connection.cursor_obj = _raising_cursor(err)

    with pytest.raises(exc_type, match="programming bug"):
        _run_cache_hit_executor(driver, statement, ("Grace", 2))


def test_sqlanywhere_pool_waits_for_permit_and_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """SqlanywhereConnectionPool waits up to timeout on exhaustion before raising ConnectionTimeoutError."""
    from sqlspec.exceptions import ConnectionTimeoutError

    connections = [FakeConnection(FakeCursor()), FakeConnection(FakeCursor())]

    class MultiConnectModule:
        def connect(self, **_kwargs: Any) -> FakeConnection:
            return connections.pop(0)

    monkeypatch.setattr(sqlanywhere_pool_module, "SQLANYDB_MODULE", MultiConnectModule())
    pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"},
        min_size=1,
        max_size=1,
        timeout=0.05,
        recycle_seconds=0,
        health_check_interval=0,
    )
    released = threading.Event()
    errors: list[BaseException] = []

    def holder() -> None:
        try:
            with pool.get_connection():
                released.wait(timeout=1.0)
        except BaseException as exc:
            errors.append(exc)

    def waiter() -> None:
        try:
            with pool.get_connection():
                pass
        except BaseException as exc:
            errors.append(exc)

    try:
        t1 = threading.Thread(target=holder, daemon=True)
        t1.start()
        t2 = threading.Thread(target=waiter, daemon=True)
        t2.start()
        t2.join(timeout=1.0)
        released.set()
        t1.join(timeout=1.0)
        assert len(errors) == 1
        assert isinstance(errors[0], ConnectionTimeoutError)
    finally:
        pool.close()


@pytest.mark.parametrize("operation", ["commit", "rollback"])
def test_sqlanywhere_commit_and_rollback_map_dbapi_errors(operation: str) -> None:
    """commit() and rollback() map SqlanywhereError instances to specific SQLSpec exceptions."""
    driver = SqlanywhereDriver(cast("SqlanywhereConnection", FakeConnection()))
    native = SqlanywhereError("Server not found", -100)

    class FailingConnection:
        def commit(self) -> None:
            raise native

        def rollback(self) -> None:
            raise native

    driver.connection = cast("SqlanywhereConnection", FailingConnection())
    with pytest.raises(DatabaseConnectionError) as exc_info:
        getattr(driver, operation)()
    assert exc_info.value.__cause__ is native


@pytest.mark.parametrize(
    ("identifier", "expected"), [('"a]]b"', '"a]]b"'), ('[a""b]', '"a""""b"'), ('"my""col"', '"my""col"')]
)
def test_sqlanywhere_quote_double_identifier_preserves_other_quote_doubling(identifier: str, expected: str) -> None:
    """quote_double_identifier only unescapes the delimiter pair wrapping the identifier."""
    assert sqlanywhere_core.quote_double_identifier(identifier) == expected


def test_sqlanywhere_apply_driver_features_reuses_unchanged_statement_config() -> None:
    """apply_driver_features returns the original StatementConfig when defaults already match."""
    updated, _ = sqlanywhere_core.apply_driver_features(default_statement_config, None)
    assert updated is default_statement_config


def test_sqlanywhere_resolve_column_names_hits_cache_across_distinct_descriptions() -> None:
    """resolve_column_names reuses cached results for distinct description tuples with equal names."""
    cache: dict[tuple[Any, ...], list[str]] = {}
    first = sqlanywhere_core.resolve_column_names([("id",), ("name",)], cache)
    second = sqlanywhere_core.resolve_column_names([("id",), ("name",)], cache)
    assert first == ["id", "name"]
    assert second is first


def test_sqlanywhere_pool_reclaims_dead_thread_permit_and_checked_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """acquire() prunes dead-thread connections before permit acquisition and decrements checked_out."""
    import sqlspec.adapters.sqlanywhere.pool as pool_module

    created: list[FakeConnection] = []

    class _CountingConnectModule:
        def connect(self, **_kwargs: Any) -> FakeConnection:
            conn = FakeConnection(FakeCursor())
            created.append(conn)
            return conn

    monkeypatch.setattr(pool_module, "SQLANYDB_MODULE", _CountingConnectModule())
    pool = SqlanywhereConnectionPool(
        {"user": "dba", "password": "sql", "database": "demo"},
        max_size=1,
        timeout=0.5,
        recycle_seconds=0,
        health_check_interval=0,
    )
    try:

        def _leak_connection() -> None:
            pool.acquire()

        worker = threading.Thread(target=_leak_connection)
        worker.start()
        worker.join(timeout=2.0)
        assert not worker.is_alive()
        assert len(created) == 1
        assert pool.checked_out() == 1

        reclaimed = pool.acquire()
        assert created[0].closed is True
        assert pool.checked_out() == 1
        pool.release(reclaimed)
        assert pool.checked_out() == 0
    finally:
        pool.close()


@pytest.mark.parametrize("use_overrides_dict", [True, False])
def test_sqlanywhere_derive_pool_override_extra_beats_inherited_pool_settings(use_overrides_dict: bool) -> None:
    """Override extra beats inherited pool settings through both derive_pool call forms."""
    primary = SqlanywhereConfig(connection_config={"host": "writer", "pool_max_size": 9})
    if use_overrides_dict:
        derived = primary.derive_pool(connection_config_overrides={"extra": {"pool_max_size": 3}})
    else:
        derived = primary.derive_pool(extra={"pool_max_size": 3})
    assert derived._pool_max_size == 3


def test_sqlanywhere_build_connection_config_stringifies_non_str_and_respects_links() -> None:
    """Non-string values are converted to str and explicit links do not gain a default port."""
    cfg = build_connection_config({
        "links": "tcpip(host=sa.internal;port=2638)",
        "extra": {"Compress": True, "Idle": 60},
    })
    assert cfg["links"] == "tcpip(host=sa.internal;port=2638)"
    assert "host" not in cfg
    assert cfg["Compress"] == "yes"
    assert cfg["Idle"] == "60"


@pytest.mark.parametrize(
    ("base", "overrides", "expected_links"),
    [
        ({"host": "primary:2638"}, {"host": "::1"}, "tcpip(host=::1;port=2638)"),
        ({"host": "::1", "port": 2639}, {"port": 2639}, "tcpip(host=::1;port=2639)"),
        ({"links": "tcpip(host=primary;port=2638)"}, {"port": 2639}, "tcpip(host=primary;port=2639)"),
    ],
)
def test_sqlanywhere_merge_derive_overrides_preserves_ipv6_and_links_host(
    base: dict[str, Any], overrides: dict[str, Any], expected_links: str
) -> None:
    """merge_sqlanywhere_derive_overrides preserves IPv6 literals and inherited links hosts."""
    merged = sqlanywhere_core.merge_sqlanywhere_derive_overrides(base, overrides)
    assert merged["links"] == expected_links


def test_sqlanywhere_build_connection_config_ipv6_and_none_pool_defaults() -> None:
    """IPv6 hosts receive bracketed ports and None pool options fall back to defaults."""
    assert build_connection_config({"host": "::1", "port": 2639})["host"] == "[::1]:2639"
    cfg = SqlanywhereConfig(
        connection_config={
            "host": "sa.internal",
            "pool_min_size": None,
            "pool_max_size": None,
            "pool_timeout": None,
            "pool_recycle_seconds": None,
            "health_check_interval": None,
        }
    )
    assert cfg._pool_min_size == 1
    assert cfg._pool_max_size == 10


def test_sqlanywhere_derive_clears_stale_dbf_and_dsn_and_validates_replica_query() -> None:
    """Deriving with host clears stale dbf/dsn and replica query options are validated."""
    primary = SqlanywhereConfig(connection_config={"dbf": "/tmp/app.db", "dsn": "OldDsn", "uid": "dba"})
    derived = primary.derive_pool(host="reader", port=2639)
    assert "dbf" not in derived.connection_config
    assert "dsn" not in derived.connection_config
    with_query = SqlanywhereConfig(
        connection_config={"host": "writer"}, replicas=["sqlanywhere://reader:2639/app?charset=UTF-8&enc=TLS"]
    )
    replica = with_query.replica_groups["default"].configs[0]
    assert replica.connection_config["charset"] == "UTF-8"
    assert replica.connection_config["enc"] == "TLS"
    with pytest.raises(ImproperConfigurationError):
        SqlanywhereConfig(connection_config={"host": "writer"}, replicas=["sqlanywhere://reader:2639/app?bad=1"])


@pytest.mark.parametrize(
    ("raw_config", "expected_key", "expected_value"),
    [
        ({"database": "top_db", "extra": {"dbn": "fallback_db"}}, "dbn", "top_db"),
        ({"user": "top_u", "extra": {"uid": "fallback_u"}}, "uid", "top_u"),
        ({"password": "top_p", "extra": {"pwd": "fallback_p"}}, "pwd", "top_p"),
        ({"server": "top_eng", "extra": {"eng": "fallback_eng"}}, "eng", "top_eng"),
        ({"database_file": "/top.db", "extra": {"dbf": "/fallback.db"}}, "dbf", "/top.db"),
        ({"links": "tcpip(host=top)", "extra": {"CommLinks": "tcpip(host=fb)"}}, "links", "tcpip(host=top)"),
        ({"charset": "UTF-8", "extra": {"CS": "cp1252"}}, "charset", "UTF-8"),
        ({"encryption": "TLS", "extra": {"ENC": "NONE"}}, "enc", "TLS"),
    ],
)
def test_sqlanywhere_config_extra_alias_precedence_and_canonicalization(
    raw_config: dict[str, Any], expected_key: str, expected_value: str
) -> None:
    """Top-level aliases beat extra canonical/case-variant keys and canonicalize cleanly."""
    original = dict(raw_config)
    original_extra = dict(raw_config["extra"])
    config = SqlanywhereConfig(connection_config=raw_config)
    assert config.connection_config[expected_key] == expected_value
    assert raw_config == original
    assert raw_config["extra"] == original_extra


@pytest.mark.parametrize(
    "bad_config",
    [
        {"host": "sa.internal", "links": "tcpip(host=other)"},
        {"host": "sa.internal", "commlinks": "tcpip(host=other)"},
        {"host": "sa.internal", "extra": {"CommLinks": "tcpip(host=other)"}},
    ],
)
def test_sqlanywhere_rejects_combining_host_with_links_or_commlinks(bad_config: dict[str, Any]) -> None:
    """Combining host with links or commlinks raises ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="cannot combine 'host'"):
        SqlanywhereConfig(connection_config=bad_config)


def test_sqlanywhere_replica_url_with_commlinks_drops_host_and_port() -> None:
    """Replica URLs carrying commlinks drop authority host/port and canonicalize to links."""
    primary = SqlanywhereConfig(
        connection_config={"host": "writer", "port": 2638},
        replicas=["sqlanywhere://u:p@rep1:2638/app?commlinks=tcpip(host=rep1;port=2639)&cs=UTF-8&encryption=TLS"],
    )
    replica = primary.replica_groups["default"].configs[0]
    assert replica.connection_config["links"] == "tcpip(host=rep1;port=2639)"
    assert "host" not in replica.connection_config
    assert "port" not in replica.connection_config
    assert "commlinks" not in replica.connection_config
    assert replica.connection_config["charset"] == "UTF-8"
    assert replica.connection_config["enc"] == "TLS"


def test_sqlanywhere_derive_pool_canonicalizes_commlinks_cs_encryption_and_rejects_host_links() -> None:
    """derive_pool canonicalizes commlinks/cs/encryption and rejects combined host+commlinks."""
    primary = SqlanywhereConfig(
        connection_config={"links": "tcpip(host=w;port=2638)", "charset": "cp1252", "enc": "NONE"}
    )
    derived = primary.derive_pool(commlinks="tcpip(host=r;port=2639)", CS="UTF-8", Encryption="TLS")
    assert derived.connection_config["links"] == "tcpip(host=r;port=2639)"
    assert derived.connection_config["charset"] == "UTF-8"
    assert derived.connection_config["enc"] == "TLS"
    assert "commlinks" not in derived.connection_config
    assert "CS" not in derived.connection_config
    assert "Encryption" not in derived.connection_config
    with pytest.raises(ImproperConfigurationError, match="cannot combine 'host'"):
        primary.derive_pool(host="r", commlinks="tcpip(host=r)")
