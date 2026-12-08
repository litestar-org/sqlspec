"""pymssql extension package tests."""

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from sqlspec.adapters.pymssql.config import PymssqlConfig
from sqlspec.adapters.pymssql.litestar.store import PymssqlStore


def test_event_store_uses_tsql_column_types_and_idempotent_wrappers() -> None:
    """Event queue DDL should use SQL Server types and object-existence guards."""
    from sqlspec.adapters.pymssql.events.store import PymssqlEventQueueStore

    store = PymssqlEventQueueStore(PymssqlConfig(extension_config={"events": {"queue_table": "event_queue"}}))

    statements = store.create_statements()
    assert "payload_json NVARCHAR(MAX)" in statements[0]
    assert "SYSUTCDATETIME()" in statements[0]
    assert "OBJECT_ID(N'[event_queue]', N'U')" in statements[0]
    assert "name = N'idx_event_queue_channel_status'" in statements[1]
    assert "OBJECT_ID(N'[event_queue]')" in statements[1]
    assert store.drop_statements() == ["IF OBJECT_ID(N'[event_queue]', N'U') IS NOT NULL DROP TABLE event_queue;"]


def test_litestar_store_ddl_is_tsql_idempotent() -> None:
    """Litestar store DDL should be SQL Server-specific and idempotent."""
    from sqlspec.adapters.pymssql.litestar.store import PymssqlStore

    store = PymssqlStore(
        PymssqlConfig(extension_config={"litestar": {"session_table": "litestar_session", "manage_schema": False}})
    )
    ddl = store._table_ddl()

    assert "IF NOT EXISTS" in ddl
    assert "CREATE TABLE [dbo].[litestar_session]" in ddl
    assert "VARBINARY(MAX)" in ddl
    assert "SYSUTCDATETIME()" in ddl
    assert "%s" not in ddl


def test_event_and_litestar_stores_escape_single_quotes_in_metadata_probes() -> None:
    """Event and Litestar stores should escape single quotes inside N'...' literals."""
    from sqlspec.adapters.pymssql.events.store import PymssqlEventQueueStore
    from sqlspec.adapters.pymssql.litestar.store import PymssqlStore

    event_store = PymssqlEventQueueStore(
        PymssqlConfig(extension_config={"events": {"queue_table": "app.queue_events"}})
    )
    event_store._table_name = "app.queue's_events"
    event_statements = event_store.create_statements()
    assert "OBJECT_ID(N'[app].[queue''s_events]', N'U')" in event_statements[0]
    assert "OBJECT_ID(N'[app].[queue''s_events]')" in event_statements[1]
    assert "OBJECT_ID(N'[app].[queue''s_events]', N'U')" in event_store.drop_statements()[0]

    litestar_store = PymssqlStore(
        PymssqlConfig(extension_config={"litestar": {"session_table": "litestar_session", "manage_schema": False}})
    )
    litestar_store._table_name = "auth.user's_sessions"
    litestar_ddl = litestar_store._table_ddl()
    assert "SCHEMA_ID(N'auth')" in litestar_ddl
    assert "WHERE name = N'user''s_sessions'" in litestar_ddl
    assert "CREATE TABLE [auth].[user's_sessions]" in litestar_ddl


@pytest.mark.anyio
async def test_litestar_store_async_methods_bridge_sync_operations(monkeypatch: pytest.MonkeyPatch) -> None:
    """The async Litestar interface should bridge to sync methods through async_."""
    from sqlspec.adapters.pymssql.litestar.store import PymssqlStore

    calls: list[str] = []
    monkeypatch.setattr(PymssqlStore, "_create_table", lambda self: calls.append("create"))
    monkeypatch.setattr(PymssqlStore, "reconcile_schema", AsyncMock())
    store = PymssqlStore(PymssqlConfig(extension_config={"litestar": {"session_table": "litestar_session"}}))

    await store.create_table()

    assert calls == ["create"]


@pytest.mark.parametrize(("major", "expected_json_type"), [(16, "NVARCHAR(MAX)"), (17, "JSON")])
def test_adk_store_ddl_uses_tsql_tables_and_json_fallback(
    monkeypatch: pytest.MonkeyPatch, major: int, expected_json_type: str
) -> None:
    """ADK DDL should detect SQL Server version lazily when native_json is not configured."""
    from contextlib import contextmanager
    from unittest.mock import MagicMock

    from sqlspec.adapters.pymssql.adk.store import PymssqlADKStore
    from sqlspec.adapters.pymssql.data_dictionary import MssqlVersionInfo

    config = PymssqlConfig(extension_config={"adk": {}})
    driver = MagicMock()
    driver.data_dictionary.get_version.return_value = MssqlVersionInfo(major=major)

    @contextmanager
    def _fake_session(*_args: Any, **_kwargs: Any) -> Any:
        yield driver

    monkeypatch.setattr(PymssqlConfig, "provide_session", _fake_session)
    store = PymssqlADKStore(config)

    sessions_ddl = store._sessions_table_ddl()
    events_ddl = store._events_table_ddl()

    assert "CREATE TABLE" in sessions_ddl
    assert f"state {expected_json_type} NOT NULL" in sessions_ddl
    assert "SYSUTCDATETIME()" in sessions_ddl
    assert f"event_data {expected_json_type} NOT NULL" in events_ddl
    assert "DATETIME2(6)" in events_ddl


def test_adk_store_can_force_native_json_column_type() -> None:
    """ADK config should allow native SQL Server JSON columns when requested."""
    from sqlspec.adapters.pymssql.adk.store import PymssqlADKStore

    store = PymssqlADKStore(PymssqlConfig(extension_config={"adk": {"native_json": True}}))

    assert "state JSON NOT NULL" in store._sessions_table_ddl()


def test_adk_store_can_force_fallback_json_column_type() -> None:
    """ADK config should allow forcing NVARCHAR(MAX) without opening a session."""
    from sqlspec.adapters.pymssql.adk.store import PymssqlADKStore

    store = PymssqlADKStore(PymssqlConfig(extension_config={"adk": {"native_json": False}}))

    assert "state NVARCHAR(MAX) NOT NULL" in store._sessions_table_ddl()


def test_litestar_merge_holdlock() -> None:
    """Litestar session store MERGE statement uses WITH (HOLDLOCK)."""
    store = PymssqlStore(
        PymssqlConfig(extension_config={"litestar": {"session_table": "litestar_session", "manage_schema": False}})
    )
    mock_cursor = MagicMock()
    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cursor
    store._config = MagicMock()
    store._config.provide_connection.return_value.__enter__.return_value = mock_conn

    store._set("sess-1", b"data", 60)
    executed_sql = mock_cursor.execute.call_args[0][0]
    assert "MERGE INTO [dbo].[litestar_session] WITH (HOLDLOCK) AS target" in executed_sql


def test_litestar_delete_expired_uses_inclusive_boundary() -> None:
    """Litestar session store delete_expired deletes rows with expires_at <= SYSUTCDATETIME()."""
    store = PymssqlStore(
        PymssqlConfig(extension_config={"litestar": {"session_table": "litestar_session", "manage_schema": False}})
    )
    mock_cursor = MagicMock()
    mock_cursor.rowcount = 2
    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cursor
    store._config = MagicMock()
    store._config.provide_connection.return_value.__enter__.return_value = mock_conn

    assert store._delete_expired() == 2
    executed_sql = mock_cursor.execute.call_args[0][0]
    assert "expires_at <= SYSUTCDATETIME()" in executed_sql
