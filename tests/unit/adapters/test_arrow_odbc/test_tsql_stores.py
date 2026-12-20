"""Characterization tests for the SQL Server statements of the arrow-odbc extension stores."""

from datetime import UTC, date, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from sqlspec.utils.module_loader import import_optional

if import_optional("arrow_odbc") is None:
    pytest.skip("arrow_odbc native library unavailable", allow_module_level=True)

from sqlspec.adapters.arrow_odbc import ArrowOdbcConfig
from sqlspec.adapters.arrow_odbc.adk.store import ArrowOdbcADKMemoryStore, ArrowOdbcADKStore, _datetime_value
from sqlspec.adapters.arrow_odbc.core import atomic_store_write
from sqlspec.adapters.arrow_odbc.events.store import ArrowOdbcEventQueueStore
from sqlspec.adapters.arrow_odbc.litestar import ArrowOdbcStore
from sqlspec.adapters.arrow_odbc.litestar.store import _TsqlSessionSql
from sqlspec.exceptions import MigrationError, UniqueViolationError
from sqlspec.extensions.litestar.migrations.reconcile import reconcile as litestar_reconcile
from sqlspec.migrations.context import MigrationContext
from tests.unit.adapters.test_arrow_odbc._db2_fakes import (
    EMPTY_RESULT,
    ISO_TIMESTAMP,
    MSSQL_CONNECTION_STRING,
    FakeArrowOdbcConnection,
    FakeOdbcError,
    ScriptedResponder,
    as_connection,
    normalized_calls,
)

_SESSION_COLUMNS = pa.table({
    name: pa.array([], pa.string()) for name in ("session_id", "data", "expires_at", "created_at", "updated_at")
})
_CHUNK_COLUMNS = pa.table({name: pa.array([], pa.string()) for name in ("session_id", "chunk_index", "data")})
_TSQL_SESSION_DDL = (
    "IF NOT EXISTS ( SELECT 1 FROM sys.tables WHERE name = N'sess' AND schema_id = SCHEMA_ID(N'dbo') ) BEGIN "
    "CREATE TABLE sess ( session_id NVARCHAR(255) PRIMARY KEY, data NVARCHAR(MAX) NULL, expires_at DATETIME2(6) NULL, "
    "created_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME(), updated_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME() ); "
    "CREATE INDEX IX_sess_expires_at ON sess(expires_at) WHERE expires_at IS NOT NULL; END; "
    "IF NOT EXISTS ( SELECT 1 FROM sys.tables WHERE name = N'sess_chunks' AND schema_id = SCHEMA_ID(N'dbo') ) BEGIN "
    "CREATE TABLE sess_chunks ( session_id NVARCHAR(255) NOT NULL, chunk_index INT NOT NULL, data NVARCHAR(3500) NOT NULL, "
    "CONSTRAINT PK_sess_chunks PRIMARY KEY (session_id, chunk_index), CONSTRAINT FK_sess_chunks_session FOREIGN KEY (session_id) "
    "REFERENCES sess(session_id) ON DELETE CASCADE ); END;"
)
_FUTURE = datetime(2999, 1, 1)


def _session_store(connection: FakeArrowOdbcConnection) -> ArrowOdbcStore:
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"litestar": {"session_table": "sess"}},
    )
    return ArrowOdbcStore(config)


async def test_tsql_session_create_table() -> None:
    def responder(sql: str, _parameters: "list[str | None] | None") -> "pa.Table | None":
        if "WHERE 1=0" in sql:
            return _CHUNK_COLUMNS if "sess_chunks" in sql.lower() else _SESSION_COLUMNS
        return None

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)

    await _session_store(connection).create_table()

    assert normalized_calls(connection)[0] == (_TSQL_SESSION_DDL, None)
    assert connection.commit_calls == 1


async def test_tsql_session_drop_statements() -> None:
    store = _session_store(FakeArrowOdbcConnection())

    assert store._drop_table_sql() == [
        "IF OBJECT_ID(N'dbo.sess_chunks', N'U') IS NOT NULL DROP TABLE dbo.sess_chunks;",
        "IF OBJECT_ID(N'dbo.sess', N'U') IS NOT NULL DROP TABLE dbo.sess;",
    ]


async def test_tsql_session_set_inline_inserts() -> None:
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)

    await _session_store(connection).set("k", b"v", 60)

    assert normalized_calls(connection) == [
        ("BEGIN TRANSACTION", None),
        ("SELECT session_id FROM sess WHERE session_id = ?", ["k"]),
        ("INSERT INTO sess (session_id, data, expires_at) VALUES (?, ?, ?)", ["k", "dg==", ISO_TIMESTAMP]),
        ("DELETE FROM sess_chunks WHERE session_id = ?", ["k"]),
        ("COMMIT TRANSACTION", None),
    ]


async def test_tsql_session_set_chunked_updates_existing() -> None:
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(("SELECT session_id FROM sess", pa.table({"session_id": ["k"]}))),
    )

    await _session_store(connection).set("k", b"x" * 3000)

    calls = normalized_calls(connection)
    assert [sql for sql, _ in calls] == [
        "BEGIN TRANSACTION",
        "SELECT session_id FROM sess WHERE session_id = ?",
        "UPDATE sess SET data = ?, expires_at = ?, updated_at = SYSUTCDATETIME() WHERE session_id = ?",
        "DELETE FROM sess_chunks WHERE session_id = ?",
        "INSERT INTO sess_chunks (session_id, chunk_index, data) VALUES (?, ?, ?)",
        "INSERT INTO sess_chunks (session_id, chunk_index, data) VALUES (?, ?, ?)",
        "COMMIT TRANSACTION",
    ]
    assert calls[2][1] == [None, None, "k"]
    assert [parameters[:2] for _, parameters in calls[4:-1] if parameters] == [["k", "0"], ["k", "1"]]
    assert [len(parameters[2] or "") for _, parameters in calls[4:-1] if parameters] == [3500, 500]


async def test_tsql_session_get_renews_expiry() -> None:
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder((
            "SELECT data, expires_at FROM sess",
            pa.table({"data": ["dg=="], "expires_at": [_FUTURE]}),
        )),
    )

    assert await _session_store(connection).get("k", renew_for=60) == b"v"

    assert normalized_calls(connection) == [
        ("SELECT data, expires_at FROM sess WHERE session_id = ?", ["k"]),
        ("UPDATE sess SET expires_at = ?, updated_at = SYSUTCDATETIME() WHERE session_id = ?", [ISO_TIMESTAMP, "k"]),
    ]


async def test_tsql_session_get_reassembles_chunks() -> None:
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(
            (
                "SELECT data, expires_at FROM sess",
                pa.table({"data": pa.array([None], pa.string()), "expires_at": [_FUTURE]}),
            ),
            ("FROM sess_chunks", pa.table({"data": ["dg", "=="]})),
        ),
    )

    assert await _session_store(connection).get("k") == b"v"

    assert normalized_calls(connection)[1] == (
        "SELECT data FROM sess_chunks WHERE session_id = ? ORDER BY chunk_index",
        ["k"],
    )


async def test_tsql_session_delete_and_delete_all() -> None:
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    store = _session_store(connection)

    await store.delete("k")
    await store.delete_all()

    assert normalized_calls(connection) == [
        ("DELETE FROM sess WHERE session_id = ?", ["k"]),
        ("DELETE FROM sess", None),
    ]
    assert connection.commit_calls == 2


async def test_tsql_session_exists_and_expires_in() -> None:
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder(
            ("exists_flag", pa.table({"exists_flag": [1]})),
            (
                "SELECT expires_at FROM sess",
                pa.table({"expires_at": [datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1)]}),
            ),
        ),
    )
    store = _session_store(connection)

    assert await store.exists("k") is True
    remaining = await store.expires_in("k")

    assert remaining is not None and 3500 < remaining <= 3600
    assert normalized_calls(connection) == [
        (
            (
                "SELECT 1 AS exists_flag FROM sess WHERE session_id = ? "
                "AND (expires_at IS NULL OR expires_at > SYSUTCDATETIME())"
            ),
            ["k"],
        ),
        ("SELECT expires_at FROM sess WHERE session_id = ?", ["k"]),
    ]


async def test_tsql_session_delete_expired() -> None:
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT, responder=ScriptedResponder(("expired_count", pa.table({"expired_count": [2]})))
    )

    assert await _session_store(connection).delete_expired() == 2

    assert normalized_calls(connection) == [
        ("BEGIN TRANSACTION", None),
        (
            "SELECT COUNT(*) AS expired_count FROM sess WHERE expires_at IS NOT NULL AND expires_at <= SYSUTCDATETIME()",
            None,
        ),
        ("DELETE FROM sess WHERE expires_at IS NOT NULL AND expires_at <= SYSUTCDATETIME()", None),
        ("COMMIT TRANSACTION", None),
    ]


def test_tsql_event_store_create_and_drop_statements() -> None:
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        extension_config={"events": {"queue_table": "app_events"}},
    )
    store = ArrowOdbcEventQueueStore(config)

    assert store.create_statements() == [
        (
            "IF OBJECT_ID(N'[dbo].[app_events]', N'U') IS NULL BEGIN CREATE TABLE app_events (event_id NVARCHAR(64) "
            "PRIMARY KEY, channel NVARCHAR(128) NOT NULL, payload_json NVARCHAR(MAX) NOT NULL, metadata_json NVARCHAR(MAX), "
            "status NVARCHAR(32) NOT NULL DEFAULT 'pending', available_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME(), "
            "lease_expires_at DATETIME2(6), attempts INT NOT NULL DEFAULT 0, created_at DATETIME2(6) NOT NULL DEFAULT "
            "SYSUTCDATETIME(), acknowledged_at DATETIME2(6)); END"
        ),
        (
            "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_app_events_channel_status' AND object_id = "
            "OBJECT_ID(N'[dbo].[app_events]')) BEGIN CREATE INDEX idx_app_events_channel_status ON "
            "app_events(channel, status, available_at); END"
        ),
    ]
    assert store.drop_statements() == ["IF OBJECT_ID(N'[dbo].[app_events]', N'U') IS NOT NULL DROP TABLE app_events;"]
    assert store._index_existence_target() is None


_ADK_TIME = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC)
_ADK_SESSION_ROW = pa.table({
    "id": ["s1"],
    "app_name": ["app"],
    "user_id": ["u"],
    "state": ['{"a": 1}'],
    "create_time": [_ADK_TIME.replace(tzinfo=None)],
    "update_time": [_ADK_TIME.replace(tzinfo=None)],
})
_ADK_RESPONDER = ScriptedResponder(
    ("row_count", pa.table({"row_count": [3]})),
    ("SELECT TOP 1 state", pa.table({"state": ['{"b": 2}']})),
    ("SELECT TOP 1 value", pa.table({"value": ["v"]})),
    ("SELECT TOP 1 id,", _ADK_SESSION_ROW),
    ("SELECT id, app_name, user_id, state", _ADK_SESSION_ROW),
)
_ADK_EVENT: "Any" = {
    "id": "e1",
    "app_name": "app",
    "user_id": "u",
    "session_id": "s1",
    "invocation_id": "i1",
    "timestamp": _ADK_TIME,
    "event_data": {"x": 1},
}
_TSQL_ADK_SESSION_CALLS = [
    ("BEGIN TRANSACTION", None),
    (
        (
            "INSERT INTO [dbo].[adk_session] ( id, app_name, user_id, [tenant_id], "
            "state, create_time, update_time ) VALUES (?, ?, ?, ?, ?, SYSUTCDATETIME(), "
            "SYSUTCDATETIME())"
        ),
        ["s1", "app", "u", "7", '{"a":1}'],
    ),
    (
        (
            "SELECT TOP 1 id, app_name, user_id, state, create_time, update_time FROM "
            "[dbo].[adk_session] WHERE app_name = ? AND user_id = ? AND id = ?"
        ),
        ["app", "u", "s1"],
    ),
    ("SELECT TOP 1 state FROM [dbo].[adk_app_state] WHERE app_name = ?", ["app"]),
    ("SELECT TOP 1 state FROM [dbo].[adk_user_state] WHERE app_name = ? AND user_id = ?", ["app", "u"]),
    ("COMMIT TRANSACTION", None),
    (
        "UPDATE [dbo].[adk_session] SET update_time = SYSUTCDATETIME() WHERE app_name = ? AND user_id = ? AND id = ?",
        ["app", "u", "s1"],
    ),
    (
        (
            "SELECT TOP 1 id, app_name, user_id, state, create_time, update_time FROM "
            "[dbo].[adk_session] WHERE app_name = ? AND user_id = ? AND id = ?"
        ),
        ["app", "u", "s1"],
    ),
    ("BEGIN TRANSACTION", None),
    (
        (
            "UPDATE [dbo].[adk_session] SET state = ?, update_time = SYSUTCDATETIME() "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        ),
        ['{"a":2}', "app", "u", "s1"],
    ),
    ("COMMIT TRANSACTION", None),
    (
        (
            "SELECT id, app_name, user_id, state, create_time, update_time FROM "
            "[dbo].[adk_session] WHERE app_name = ? AND user_id = ? ORDER BY update_time "
            "DESC, id DESC OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY"
        ),
        ["app", "u"],
    ),
    ("BEGIN TRANSACTION", None),
    ("DELETE FROM [dbo].[adk_session] WHERE app_name = ? AND user_id = ? AND id = ?", ["app", "u", "s1"]),
    ("COMMIT TRANSACTION", None),
    ("BEGIN TRANSACTION", None),
    (
        (
            "SELECT TOP 1 id, app_name, user_id, state, create_time, update_time FROM "
            "[dbo].[adk_session] WHERE app_name = ? AND user_id = ? AND id = ?"
        ),
        ["app", "u", "s1"],
    ),
    (
        (
            "INSERT INTO [dbo].[adk_event] ( id, app_name, user_id, session_id, "
            "invocation_id, timestamp, event_data ) SELECT ?, ?, ?, ?, ?, ?, ? FROM "
            "[dbo].[adk_session] WHERE id = ? AND app_name = ? AND user_id = ?"
        ),
        ["e1", "app", "u", "s1", "i1", "2026-01-02T03:04:05.678901", '{"x":1}', "s1", "app", "u"],
    ),
    ("COMMIT TRANSACTION", None),
    ("BEGIN TRANSACTION", None),
    (
        (
            "UPDATE [dbo].[adk_session] SET state = ?, update_time = SYSUTCDATETIME() "
            "WHERE app_name = ? AND user_id = ? AND id = ?"
        ),
        ['{"a":3}', "app", "u", "s1"],
    ),
    (
        (
            "SELECT TOP 1 id, app_name, user_id, state, create_time, update_time FROM "
            "[dbo].[adk_session] WHERE app_name = ? AND user_id = ? AND id = ?"
        ),
        ["app", "u", "s1"],
    ),
    (
        (
            "INSERT INTO [dbo].[adk_event] ( id, app_name, user_id, session_id, "
            "invocation_id, timestamp, event_data ) VALUES (?, ?, ?, ?, ?, ?, ?)"
        ),
        ["e1", "app", "u", "s1", "i1", "2026-01-02T03:04:05.678901", '{"x":1}'],
    ),
    (("SELECT TOP 1 state FROM [dbo].[adk_app_state] WITH (UPDLOCK, HOLDLOCK) WHERE app_name = ?"), ["app"]),
    (
        ("UPDATE [dbo].[adk_app_state] SET state = ?, update_time = SYSUTCDATETIME() WHERE app_name = ?"),
        ['{"b":2,"g":1}', "app"],
    ),
    (
        ("SELECT TOP 1 state FROM [dbo].[adk_user_state] WITH (UPDLOCK, HOLDLOCK) WHERE app_name = ? AND user_id = ?"),
        ["app", "u"],
    ),
    (
        (
            "UPDATE [dbo].[adk_user_state] SET state = ?, update_time = SYSUTCDATETIME() "
            "WHERE app_name = ? AND user_id = ?"
        ),
        ['{"b":2,"h":2}', "app", "u"],
    ),
    ("COMMIT TRANSACTION", None),
    (
        (
            "SELECT TOP 4 e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, "
            "e.timestamp, e.event_data FROM [dbo].[adk_event] e JOIN [dbo].[adk_session] s "
            "ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            "WHERE s.app_name = ? AND s.user_id = ? AND s.id = ? AND e.timestamp > ? "
            "ORDER BY e.timestamp DESC, e.id DESC"
        ),
        ["app", "u", "s1", "2026-01-02T03:04:05.678901"],
    ),
    (
        (
            "SELECT e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, "
            "e.timestamp, e.event_data FROM [dbo].[adk_event] e JOIN [dbo].[adk_session] s "
            "ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
            "WHERE s.app_name = ? AND s.user_id = ? AND s.id = ? ORDER BY e.timestamp ASC, e.id ASC"
        ),
        ["app", "u", "s1"],
    ),
    ("BEGIN TRANSACTION", None),
    (
        "SELECT COUNT(*) AS row_count FROM [dbo].[adk_event] WHERE timestamp < ? AND app_name = ?",
        ["2026-01-02T03:04:05.678901", "app"],
    ),
    ("DELETE FROM [dbo].[adk_event] WHERE timestamp < ? AND app_name = ?", ["2026-01-02T03:04:05.678901", "app"]),
    ("COMMIT TRANSACTION", None),
    ("BEGIN TRANSACTION", None),
    ("SELECT COUNT(*) AS row_count FROM [dbo].[adk_session] WHERE update_time < ?", ["2026-01-02T03:04:05.678901"]),
    ("DELETE FROM [dbo].[adk_session] WHERE update_time < ?", ["2026-01-02T03:04:05.678901"]),
    ("COMMIT TRANSACTION", None),
    ("BEGIN TRANSACTION", None),
    (
        "SELECT COUNT(*) AS row_count FROM [dbo].[adk_user_state] WHERE update_time < ? AND app_name = ?",
        ["2026-01-02T03:04:05.678901", "app"],
    ),
    (
        "DELETE FROM [dbo].[adk_user_state] WHERE update_time < ? AND app_name = ?",
        ["2026-01-02T03:04:05.678901", "app"],
    ),
    ("COMMIT TRANSACTION", None),
    ("SELECT TOP 1 state FROM [dbo].[adk_app_state] WHERE app_name = ?", ["app"]),
    ("SELECT TOP 1 state FROM [dbo].[adk_user_state] WHERE app_name = ? AND user_id = ?", ["app", "u"]),
    ("BEGIN TRANSACTION", None),
    (
        (
            "MERGE INTO [dbo].[adk_app_state] WITH (HOLDLOCK) AS target USING (SELECT ? "
            "AS [app_name], ? AS state) AS source ON (target.[app_name] = "
            "source.[app_name]) WHEN MATCHED THEN UPDATE SET state = source.state, "
            "update_time = SYSUTCDATETIME() WHEN NOT MATCHED THEN INSERT ([app_name], "
            "[state], [update_time]) VALUES (source.[app_name], source.[state], "
            "SYSUTCDATETIME());"
        ),
        ["app", '{"g":2}'],
    ),
    ("COMMIT TRANSACTION", None),
    ("BEGIN TRANSACTION", None),
    (
        (
            "MERGE INTO [dbo].[adk_user_state] WITH (HOLDLOCK) AS target USING (SELECT ? "
            "AS [app_name], ? AS [user_id], ? AS state) AS source ON (target.[app_name] "
            "= source.[app_name] AND target.[user_id] = source.[user_id]) WHEN MATCHED "
            "THEN UPDATE SET state = source.state, update_time = SYSUTCDATETIME() WHEN "
            "NOT MATCHED THEN INSERT ([app_name], [user_id], [state], [update_time]) "
            "VALUES (source.[app_name], source.[user_id], source.[state], "
            "SYSUTCDATETIME());"
        ),
        ["app", "u", '{"h":3}'],
    ),
    ("COMMIT TRANSACTION", None),
    ("SELECT TOP 1 value FROM [dbo].[adk_internal_metadata] WHERE [key] = ?", ["k"]),
    ("BEGIN TRANSACTION", None),
    (
        (
            "MERGE INTO [dbo].[adk_internal_metadata] WITH (HOLDLOCK) AS target USING "
            "(SELECT ? AS [key], ? AS value) AS source ON (target.[key] = source.[key]) "
            "WHEN MATCHED THEN UPDATE SET value = source.value WHEN NOT MATCHED THEN "
            "INSERT ([key], value) VALUES (source.[key], source.value);"
        ),
        ["k", "v"],
    ),
    ("COMMIT TRANSACTION", None),
]
_TSQL_ADK_DDL = [
    "CREATE TABLE [dbo].[adk_session] ( row_id UNIQUEIDENTIFIER NOT NULL CONSTRAINT [df_adk_session_row_id] DEFAULT NEWSEQUENTIALID(), id NVARCHAR(128) NOT NULL, app_name NVARCHAR(128) NOT NULL, user_id NVARCHAR(128) NOT NULL, tenant_id INTEGER, state NVARCHAR(MAX) NOT NULL, create_time DATETIME2(6) NOT NULL CONSTRAINT [df_adk_session_create_time] DEFAULT SYSUTCDATETIME(), update_time DATETIME2(6) NOT NULL CONSTRAINT [df_adk_session_update_time] DEFAULT SYSUTCDATETIME(), CONSTRAINT [pk_adk_session_row_id] PRIMARY KEY (row_id), CONSTRAINT [uq_adk_session_id] UNIQUE (id) )",
    "CREATE TABLE [dbo].[adk_event] ( row_id UNIQUEIDENTIFIER NOT NULL CONSTRAINT [df_adk_event_row_id] DEFAULT NEWSEQUENTIALID(), id NVARCHAR(128) NOT NULL, app_name NVARCHAR(128) NOT NULL, user_id NVARCHAR(128) NOT NULL, session_id NVARCHAR(128) NOT NULL, invocation_id NVARCHAR(256) NOT NULL, timestamp DATETIME2(6) NOT NULL, event_data NVARCHAR(MAX) NOT NULL, CONSTRAINT [pk_adk_event_row_id] PRIMARY KEY (row_id), CONSTRAINT [uq_adk_event_id] UNIQUE (id), CONSTRAINT [fk_adk_event_session] FOREIGN KEY (session_id) REFERENCES [dbo].[adk_session](id) ON DELETE CASCADE )",
    "CREATE TABLE [dbo].[adk_app_state] ( app_name NVARCHAR(128) NOT NULL, state NVARCHAR(MAX) NOT NULL, update_time DATETIME2(6) NOT NULL CONSTRAINT [df_adk_app_state_update_time] DEFAULT SYSUTCDATETIME(), CONSTRAINT [pk_adk_app_state_app_name] PRIMARY KEY (app_name) )",
    "CREATE TABLE [dbo].[adk_user_state] ( app_name NVARCHAR(128) NOT NULL, user_id NVARCHAR(128) NOT NULL, state NVARCHAR(MAX) NOT NULL, update_time DATETIME2(6) NOT NULL CONSTRAINT [df_adk_user_state_update_time] DEFAULT SYSUTCDATETIME(), CONSTRAINT [pk_adk_user_state_app_user] PRIMARY KEY (app_name, user_id) )",
    "CREATE TABLE [dbo].[adk_internal_metadata] ( [key] NVARCHAR(128) NOT NULL, value NVARCHAR(512) NOT NULL, CONSTRAINT [pk_adk_internal_metadata_key] PRIMARY KEY ([key]) )",
]
_TSQL_ADK_DROPS = [
    "DROP TABLE IF EXISTS [dbo].[adk_internal_metadata]",
    "DROP TABLE IF EXISTS [dbo].[adk_user_state]",
    "DROP TABLE IF EXISTS [dbo].[adk_app_state]",
    "DROP TABLE IF EXISTS [dbo].[adk_event]",
    "DROP TABLE IF EXISTS [dbo].[adk_session]",
]


def _tsql_adk_config(connection: FakeArrowOdbcConnection) -> ArrowOdbcConfig:
    return ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"adk": {"owner_id_column": "tenant_id INTEGER"}},
    )


def test_tsql_adk_session_store_statements() -> None:
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=_ADK_RESPONDER)
    store = ArrowOdbcADKStore(_tsql_adk_config(connection))

    store.create_session("s1", "app", "u", {"a": 1}, owner_id=7)
    store.get_session("app", "u", "s1", renew_for=60)
    store.update_session_state("app", "u", "s1", {"a": 2})
    store.list_sessions("app", "u", limit=5, offset=10)
    store.delete_session("app", "u", "s1")
    store.append_event(_ADK_EVENT)
    store.append_event_and_update_state(
        _ADK_EVENT, "app", "u", "s1", {"a": 3}, app_state_delta={"g": 1}, user_state_delta={"h": 2}
    )
    store.get_events("app", "u", "s1", after_timestamp=_ADK_TIME, limit=4)
    store.get_events("app", "u", "s1")
    store.delete_expired_events(_ADK_TIME, app_name="app")
    store.delete_idle_sessions(_ADK_TIME)
    store.delete_idle_user_states(_ADK_TIME, app_name="app")
    store.get_app_state("app")
    store.get_user_state("app", "u")
    store.upsert_app_state("app", {"g": 2})
    store.upsert_user_state("app", "u", {"h": 3})
    store.get_metadata("k")
    store.set_metadata("k", "v")

    assert normalized_calls(connection) == _TSQL_ADK_SESSION_CALLS


def test_tsql_adk_retries_unique_race_on_scoped_state_and_merges_falsy_values() -> None:
    attempts = 0
    seen_app_reads = 0

    def responder(sql: str, _parameters: "list[str | None] | None") -> "pa.Table | None":
        nonlocal attempts, seen_app_reads
        if "SELECT TOP 1 id," in sql:
            return _ADK_SESSION_ROW
        if "WITH (UPDLOCK, HOLDLOCK)" in sql and "adk_app_state" in sql:
            seen_app_reads += 1
            if seen_app_reads == 1:
                return EMPTY_RESULT
            return pa.table({"state": ['{"app:peer":true}']})
        if sql.startswith("INSERT INTO [dbo].[adk_app_state]") and attempts == 0:
            attempts += 1
            raise UniqueViolationError("duplicate key")
        return None

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=responder)
    store = ArrowOdbcADKStore(_tsql_adk_config(connection))

    updated = store.append_event_and_update_state(
        _ADK_EVENT, "app", "u", "s1", {"a": 3}, app_state_delta={"app:flag": False, "app:cleared": None}
    )

    assert attempts == 1
    assert seen_app_reads == 2
    assert ("ROLLBACK TRANSACTION", None) in normalized_calls(connection)
    assert updated["state"] == {"a": 1, "app:peer": True, "app:flag": False, "app:cleared": None}


def test_tsql_adk_session_store_ddl() -> None:
    store = ArrowOdbcADKStore(_tsql_adk_config(FakeArrowOdbcConnection()))

    ddls = [
        store._sessions_table_ddl(),
        store._events_table_ddl(),
        store._app_states_table_ddl(),
        store._user_states_table_ddl(),
        store._metadata_table_ddl(),
    ]

    assert [" ".join(ddl.split()) for ddl in ddls] == _TSQL_ADK_DDL
    assert store._drop_tables_sql() == _TSQL_ADK_DROPS


def test_tsql_adk_missing_table_reads_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sqlspec.adapters.arrow_odbc.driver.ArrowOdbcError", FakeOdbcError)
    error = FakeOdbcError(
        "State: 42S02, Native error: 208, Message: [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]"
        "Invalid object name 'dbo.adk_app_state'."
    )
    store = ArrowOdbcADKStore(_tsql_adk_config(FakeArrowOdbcConnection(error=error)))

    assert store.get_app_state("app") is None


_TSQL_ADK_MEMORY_CALLS = [
    ("BEGIN TRANSACTION", None),
    ("SELECT TOP 1 id FROM [dbo].[adk_memory] WHERE app_name = ? AND user_id = ? AND event_id = ?", ["app", "u", "e1"]),
    (
        (
            "INSERT INTO [dbo].[adk_memory] ( id, session_id, app_name, user_id, scope, "
            "event_id, author, timestamp, content_json, content_text, metadata_json, "
            "inserted_at, [tenant_id] ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        [
            "m1",
            "s1",
            "app",
            "u",
            "user",
            "e1",
            "a",
            "2026-01-02T03:04:05.678901",
            '{"t":1}',
            "hello",
            None,
            "2026-01-02T03:04:05.678901",
            "7",
        ],
    ),
    ("COMMIT TRANSACTION", None),
    (
        (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, inserted_at FROM "
            "[dbo].[adk_memory] WHERE app_name = ? AND ((scope = 'user' AND user_id = ?) "
            "OR scope = 'app') AND content_text LIKE ? ORDER BY timestamp DESC OFFSET 0 "
            "ROWS FETCH NEXT 3 ROWS ONLY"
        ),
        ["app", "u", "%hello%"],
    ),
    (
        (
            "SELECT id, session_id, app_name, user_id, scope, event_id, author, "
            "timestamp, content_json, content_text, metadata_json, inserted_at FROM "
            "[dbo].[adk_memory] WHERE app_name = ? AND scope = 'app' AND content_text "
            "LIKE ? ORDER BY timestamp DESC OFFSET 0 ROWS FETCH NEXT 20 ROWS ONLY"
        ),
        ["app", "%hello%"],
    ),
    ("BEGIN TRANSACTION", None),
    (
        "SELECT COUNT(*) AS row_count FROM [dbo].[adk_memory] WHERE session_id = ? AND app_name = ? AND user_id = ?",
        ["s1", "app", "user"],
    ),
    ("DELETE FROM [dbo].[adk_memory] WHERE session_id = ? AND app_name = ? AND user_id = ?", ["s1", "app", "user"]),
    ("COMMIT TRANSACTION", None),
    ("BEGIN TRANSACTION", None),
    (
        "SELECT COUNT(*) AS row_count FROM [dbo].[adk_memory] WHERE inserted_at < ? AND app_name = ? AND scope = ?",
        [ISO_TIMESTAMP, "app", "user"],
    ),
    (
        "DELETE FROM [dbo].[adk_memory] WHERE inserted_at < ? AND app_name = ? AND scope = ?",
        [ISO_TIMESTAMP, "app", "user"],
    ),
    ("COMMIT TRANSACTION", None),
]
_TSQL_ADK_MEMORY_DDL = "CREATE TABLE [dbo].[adk_memory] ( id NVARCHAR(128) NOT NULL, session_id NVARCHAR(128) NOT NULL, app_name NVARCHAR(128) NOT NULL, user_id NVARCHAR(128) NOT NULL, scope NVARCHAR(16) NOT NULL DEFAULT 'user', event_id NVARCHAR(128) NOT NULL, author NVARCHAR(256) NULL, timestamp DATETIME2(6) NOT NULL, content_json NVARCHAR(MAX) NOT NULL, content_text NVARCHAR(MAX) NOT NULL, metadata_json NVARCHAR(MAX) NULL, inserted_at DATETIME2(6) NOT NULL, tenant_id INTEGER, CONSTRAINT [pk_adk_memory_id] PRIMARY KEY (id), CONSTRAINT [uq_adk_memory_event_id] UNIQUE (app_name, user_id, event_id) )"
_TSQL_ADK_MEMORY_DROPS = ["DROP TABLE IF EXISTS [dbo].[adk_memory]"]

_ADK_MEMORY_ENTRY: "Any" = {
    "id": "m1",
    "session_id": "s1",
    "app_name": "app",
    "user_id": "u",
    "scope": "user",
    "event_id": "e1",
    "author": "a",
    "timestamp": _ADK_TIME,
    "content_json": {"t": 1},
    "content_text": "hello",
    "metadata_json": None,
    "inserted_at": _ADK_TIME,
    "embedding": None,
}


def test_tsql_adk_memory_store_statements() -> None:
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT, responder=_ADK_RESPONDER)
    store = ArrowOdbcADKMemoryStore(_tsql_adk_config(connection))

    store.insert_memory_entries([_ADK_MEMORY_ENTRY], owner_id=7)
    store.search_entries("hello", "app", "u", limit=3)
    store.search_entries("hello", "app", "u", scope_filter="app")
    store.delete_entries_by_session("s1", "app", "user")
    store.delete_entries_older_than(30, app_name="app", scope="user")

    assert normalized_calls(connection) == _TSQL_ADK_MEMORY_CALLS
    assert " ".join(store._memory_table_ddl().split()) == _TSQL_ADK_MEMORY_DDL
    assert store._drop_memory_table_sql() == _TSQL_ADK_MEMORY_DROPS


def test_tsql_adk_memory_create_tables_and_insert_without_owner() -> None:
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING}, connection_instance=as_connection(connection)
    )
    store = ArrowOdbcADKMemoryStore(config)

    store.create_tables()
    store.insert_memory_entries([_ADK_MEMORY_ENTRY])

    statements = [sql for sql, _ in normalized_calls(connection)]
    assert [sql.split(" (", 1)[0] for sql in statements if sql.startswith("CREATE")] == [
        "CREATE TABLE [dbo].[adk_memory]",
        "CREATE INDEX [idx_adk_memory_app_scope_user_time] ON [dbo].[adk_memory]",
        "CREATE INDEX [idx_adk_memory_scope] ON [dbo].[adk_memory]",
        "CREATE INDEX [idx_adk_memory_session] ON [dbo].[adk_memory]",
        "CREATE INDEX [idx_adk_memory_timestamp] ON [dbo].[adk_memory]",
    ]
    assert statements[-2] == (
        "INSERT INTO [dbo].[adk_memory] ( id, session_id, app_name, user_id, scope, event_id, author, timestamp, "
        "content_json, content_text, metadata_json, inserted_at ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    assert statements[-1] == "COMMIT TRANSACTION"


async def test_tsql_session_get_parses_string_expiry_and_deletes_expired_in_same_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expired string timestamps trigger in-session deletion without opening a nested session."""
    expired_iso = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
    connection = FakeArrowOdbcConnection(
        result=EMPTY_RESULT,
        responder=ScriptedResponder((
            "SELECT data, expires_at FROM sess",
            pa.table({"data": ["dg=="], "expires_at": [expired_iso]}),
        )),
    )
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"litestar": {"session_table": "sess"}},
    )
    store = ArrowOdbcStore(config)
    session_entries = 0
    original_provide_session = ArrowOdbcConfig.provide_session

    def counting_provide_session(self: ArrowOdbcConfig, *args: Any, **kwargs: Any) -> Any:
        nonlocal session_entries
        session_entries += 1
        return original_provide_session(self, *args, **kwargs)

    monkeypatch.setattr(ArrowOdbcConfig, "provide_session", counting_provide_session)

    assert await store.get("k") is None
    assert session_entries == 1
    assert normalized_calls(connection) == [
        ("SELECT data, expires_at FROM sess WHERE session_id = ?", ["k"]),
        ("DELETE FROM sess WHERE session_id = ?", ["k"]),
    ]
    assert connection.commit_calls == 1


def test_tsql_adk_append_event_and_update_state_rolls_back_when_session_missing() -> None:
    """append_event_and_update_state rolls back when the target session does not exist."""
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    store = ArrowOdbcADKStore(_tsql_adk_config(connection))

    with pytest.raises(ValueError, match="Session s1 not found"):
        store.append_event_and_update_state(_ADK_EVENT, "app", "u", "s1", {"a": 3})

    assert any(sql == "ROLLBACK TRANSACTION" for sql, _ in normalized_calls(connection))
    assert connection.commit_calls == 0


def test_tsql_adk_memory_delete_missing_table_returns_zero_and_search_escapes_wildcards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Memory store deletes return 0 on missing table and search_entries escapes LIKE wildcards."""
    monkeypatch.setattr("sqlspec.adapters.arrow_odbc.driver.ArrowOdbcError", FakeOdbcError)
    missing_error = FakeOdbcError("State: 42S02, Native error: 208, Message: Invalid object name 'dbo.adk_memory'.")
    missing_store = ArrowOdbcADKMemoryStore(_tsql_adk_config(FakeArrowOdbcConnection(error=missing_error)))
    assert missing_store.delete_entries_by_session("s1", "app", "user") == 0
    assert missing_store.delete_entries_older_than(7) == 0

    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    store = ArrowOdbcADKMemoryStore(_tsql_adk_config(connection))
    store.search_entries("100%_done[now]", "app", "u", limit=5)
    _, params = normalized_calls(connection)[0]
    assert params == ["app", "u", "%100[%]_done[[]now]_%".replace("_done", "[_]done").replace("]_", "]")]


def test_schema_qualified_tables_across_tsql_stores() -> None:
    """Schema-qualified table names produce valid schema/table splits and bare constraint/index names."""
    connection = FakeArrowOdbcConnection(result=EMPTY_RESULT)
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        connection_instance=as_connection(connection),
        extension_config={"events": {"queue_table": "custom.app_events"}},
    )
    adk_store = ArrowOdbcADKStore(config)
    adk_store._session_table = "custom.adk_session"
    memory_store = ArrowOdbcADKMemoryStore(config)
    memory_store._memory_table = "custom.adk_memory"
    litestar_store = ArrowOdbcStore(config)
    litestar_store._sql = _TsqlSessionSql("custom.sess")
    event_store = ArrowOdbcEventQueueStore(config)

    session_ddl = adk_store._sessions_table_ddl()
    assert "[custom].[adk_session]" in session_ddl
    assert "[pk_adk_session_row_id]" in session_ddl

    memory_ddl = memory_store._memory_table_ddl()
    assert "[custom].[adk_memory]" in memory_ddl
    assert "[pk_adk_memory_id]" in memory_ddl

    litestar_ddl = litestar_store._table_ddl()
    assert "SCHEMA_ID(N'custom')" in litestar_ddl
    assert "IX_sess_expires_at" in litestar_ddl

    event_ddls = event_store.create_statements()
    assert "OBJECT_ID(N'[custom].[app_events]', N'U')" in event_ddls[0]
    assert "OBJECT_ID(N'[custom].[app_events]')" in event_ddls[1]
    assert "idx_custom_app_events_channel_status" in event_ddls[1]


def test_datetime_value_accepts_date_and_rejects_invalid_types() -> None:
    """_datetime_value converts datetime.date to midnight UTC and raises TypeError on invalid types."""
    assert _datetime_value(date(2026, 5, 10)) == datetime(2026, 5, 10, 0, 0, tzinfo=UTC)
    with pytest.raises(TypeError, match="Unsupported datetime value"):
        _datetime_value(12345)


def test_atomic_write_rolls_back_on_failure_with_default_autocommit() -> None:
    """_atomic_write rolls back on failure even with default autocommit=True."""

    class MockDriver:
        def __init__(self) -> None:
            self._connection_autocommit = True
            self._dialect = "mssql"
            self.begun = False
            self.rolled_back = False
            self.committed = False

        def _connection_in_transaction(self) -> bool:
            return self.begun

        def begin(self) -> None:
            self.begun = True

        def rollback(self) -> None:
            self.rolled_back = True
            self.begun = False

        def commit(self) -> None:
            self.committed = True
            self.begun = False

    driver = MockDriver()
    with pytest.raises(RuntimeError, match="second statement failed"):
        with atomic_store_write(driver):
            assert driver.begun is True
            raise RuntimeError("second statement failed")

    assert driver.rolled_back is True
    assert driver.committed is False


def test_arrow_odbc_store_targets_session_then_chunks() -> None:
    """ArrowOdbcStore exposes session and chunk targets in FK order without altering _table_ddl."""
    store = _session_store(FakeArrowOdbcConnection())

    targets = store.get_schema_targets()
    indexes = store.get_companion_indexes()

    assert [target.table_name for target in targets] == ["sess", "sess_chunks"]
    assert [target.schema for target in targets] == ["dbo", "dbo"]
    assert [col.name for col in targets[0].create_table.columns] == [
        "session_id",
        "data",
        "expires_at",
        "created_at",
        "updated_at",
    ]
    assert targets[0].constraint_columns == frozenset({"session_id"})
    assert [col.name for col in targets[1].create_table.columns] == ["session_id", "chunk_index", "data"]
    assert targets[1].constraint_columns == frozenset({"session_id", "chunk_index"})
    assert len(indexes) == 1
    assert indexes[0].name == "IX_sess_expires_at"
    assert indexes[0].table == "sess"
    assert indexes[0].schema == "dbo"
    assert " ".join(store._table_ddl().split()) == _TSQL_SESSION_DDL


def test_arrow_odbc_reconcile_creates_missing_chunks_table_and_index_when_primary_exists() -> None:
    """Reconcile creates missing sess_chunks table and IX_sess_expires_at index in order without committing."""
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        extension_config={"litestar": {"session_table": "sess", "migration_mode": "reconcile"}},
    )
    session_columns = [
        {"column_name": "session_id", "data_type": "nvarchar", "nullable": False},
        {"column_name": "data", "data_type": "nvarchar", "nullable": True},
        {"column_name": "expires_at", "data_type": "datetime2", "nullable": True},
        {"column_name": "created_at", "data_type": "datetime2", "nullable": False},
        {"column_name": "updated_at", "data_type": "datetime2", "nullable": False},
    ]
    driver = MagicMock()
    driver.dialect = "tsql"
    driver.data_dictionary.get_tables.return_value = [{"table_name": "sess", "schema_name": "dbo"}]
    driver.data_dictionary.get_columns.return_value = session_columns
    driver.data_dictionary.get_indexes.return_value = []

    assert litestar_reconcile(MigrationContext(config=config, driver=driver)) is None

    scripts = [str(call.args[0]) for call in driver.execute_script.call_args_list]
    assert len(scripts) == 2
    assert "CREATE TABLE sess_chunks" in scripts[0]
    assert "CREATE INDEX IX_sess_expires_at" in scripts[1]
    driver.commit.assert_not_called()


def test_arrow_odbc_reconcile_strict_refuses_incomplete_chunks_table() -> None:
    """Strict reconcile refuses incomplete chunk tables before running companion index DDL."""
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        extension_config={"litestar": {"session_table": "sess", "migration_mode": "reconcile"}},
    )
    session_columns = [
        {"column_name": "session_id", "data_type": "nvarchar", "nullable": False},
        {"column_name": "data", "data_type": "nvarchar", "nullable": True},
        {"column_name": "expires_at", "data_type": "datetime2", "nullable": True},
        {"column_name": "created_at", "data_type": "datetime2", "nullable": False},
        {"column_name": "updated_at", "data_type": "datetime2", "nullable": False},
    ]
    incomplete_chunk_columns = [{"column_name": "session_id", "data_type": "nvarchar", "nullable": False}]

    def mock_get_columns(_driver: Any, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        del schema
        return incomplete_chunk_columns if table == "sess_chunks" else session_columns

    driver = MagicMock()
    driver.dialect = "tsql"
    driver.data_dictionary.get_tables.return_value = [
        {"table_name": "sess", "schema_name": "dbo"},
        {"table_name": "sess_chunks", "schema_name": "dbo"},
    ]
    driver.data_dictionary.get_columns.side_effect = mock_get_columns

    with pytest.raises(MigrationError, match="sess_chunks"):
        litestar_reconcile(MigrationContext(config=config, driver=driver))

    driver.execute_script.assert_not_called()
    driver.data_dictionary.get_indexes.assert_not_called()
    driver.commit.assert_not_called()


@pytest.mark.parametrize(
    ("session_table", "expected_chunk_table", "expected_schema", "expected_table"),
    [
        ("sess", "sess_chunks", "dbo", "sess"),
        ("custom.sess", "custom.sess_chunks", "custom", "sess"),
        ("[custom].[sess]", "[custom].[sess_chunks]", "custom", "sess"),
        ('"App"."MixedSess"', '"App"."MixedSess_chunks"', "App", "MixedSess"),
    ],
)
def test_arrow_odbc_tsql_qualified_session_table_and_chunk_names(
    session_table: str, expected_chunk_table: str, expected_schema: str, expected_table: str
) -> None:
    """ArrowOdbcStore accepts validated 1-2 part names and renders bracket/quote-safe chunk table names."""
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        extension_config={"litestar": {"session_table": session_table}},
    )
    store = ArrowOdbcStore(config)

    assert store._chunk_table_name == expected_chunk_table
    targets = store.get_schema_targets()
    indexes = store.get_companion_indexes()
    assert [(target.schema, target.table_name) for target in targets] == [
        (expected_schema, expected_table),
        (expected_schema, f"{expected_table}_chunks"),
    ]
    assert f"CREATE TABLE {expected_chunk_table}" in store._table_ddl()
    assert indexes[0].schema == expected_schema
    assert indexes[0].table == expected_table
    assert indexes[0].name == f"IX_{expected_table}_expires_at"


@pytest.mark.parametrize(
    "invalid_name",
    ["", "   ", "a.b.c", "app..sess", ".sess", "sess.", "[unclosed", '"unclosed', "bad;name", "[bad;name]", "x" * 64],
)
def test_arrow_odbc_store_rejects_invalid_qualified_session_table_names(invalid_name: str) -> None:
    """ArrowOdbcStore raises ValueError on empty, unclosed, 3-part, or unsafe session_table names."""
    config = ArrowOdbcConfig(
        connection_config={"connection_string": MSSQL_CONNECTION_STRING},
        extension_config={"litestar": {"session_table": invalid_name}},
    )
    with pytest.raises(ValueError):
        ArrowOdbcStore(config)
