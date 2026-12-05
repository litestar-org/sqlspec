"""Unit tests for pg8000 built-in extension schema reconciliation and downgrade flows."""

from typing import Any, cast

import pytest

pytest.importorskip("pg8000")

from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.extensions.adk.migrations.reconcile import downgrade as downgrade_adk
from sqlspec.extensions.adk.migrations.reconcile import reconcile as reconcile_adk
from sqlspec.extensions.events.migrations.reconcile import downgrade as downgrade_events
from sqlspec.extensions.events.migrations.reconcile import reconcile as reconcile_events
from sqlspec.extensions.litestar.migrations.reconcile import downgrade as downgrade_litestar
from sqlspec.extensions.litestar.migrations.reconcile import reconcile as reconcile_litestar
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.utils import validate_builtin_reconcile_adapter
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection

__all__ = ()


class _RecordingDataDictionary:
    """In-memory data dictionary double recording catalog introspection calls."""

    def __init__(
        self,
        *,
        tables: list[dict[str, Any]] | None = None,
        columns: dict[str, list[dict[str, Any]]] | None = None,
        indexes: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self._tables = list(tables) if tables else []
        self._columns = {key: list(value) for key, value in (columns or {}).items()}
        self._indexes = {key: list(value) for key, value in (indexes or {}).items()}
        self.table_calls: list[str | None] = []
        self.column_calls: list[tuple[str, str | None]] = []
        self.index_calls: list[tuple[str | None, str | None]] = []

    def get_tables(self, _driver: Any, schema: str | None = None) -> list[dict[str, Any]]:
        """Return configured table metadata rows and record the requested schema."""
        self.table_calls.append(schema)
        return list(self._tables)

    def get_columns(self, _driver: Any, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        """Return configured column metadata rows for a table."""
        self.column_calls.append((table, schema))
        return list(self._columns.get(table, []))

    def get_indexes(self, _driver: Any, *, table: str | None = None, schema: str | None = None) -> list[dict[str, Any]]:
        """Return configured index metadata rows for a table."""
        self.index_calls.append((schema, table))
        if table is None:
            return []
        return list(self._indexes.get(table, []))


class _RecordingSyncDriver:
    """Synchronous migration driver double recording DDL scripts, statements, and commits."""

    def __init__(
        self,
        *,
        tables: list[dict[str, Any]] | None = None,
        columns: dict[str, list[dict[str, Any]]] | None = None,
        indexes: dict[str, list[dict[str, Any]]] | None = None,
        connection: Any = None,
    ) -> None:
        self.data_dictionary = _RecordingDataDictionary(tables=tables, columns=columns, indexes=indexes)
        self.connection = connection
        self.executed_scripts: list[str] = []
        self.executed_statements: list[Any] = []
        self.commit_calls: int = 0

    def execute_script(self, script: str) -> None:
        """Record a raw SQL DDL script execution."""
        self.executed_scripts.append(script)

    def execute(self, statement: Any, *args: Any, **kwargs: Any) -> None:
        """Record a single statement execution."""
        del args, kwargs
        self.executed_statements.append(statement)

    def commit(self) -> None:
        """Record an explicit commit call."""
        self.commit_calls += 1


def _make_context(config: Pg8000Config, driver: _RecordingSyncDriver) -> MigrationContext:
    """Build a synchronous PostgreSQL MigrationContext bound to a recording driver."""
    return MigrationContext(config=config, dialect="postgres", driver=cast("Any", driver))


def _litestar_session_columns() -> list[dict[str, Any]]:
    """Return full PostgreSQL column metadata matching the Litestar session table."""
    return [
        {"column_name": "session_id", "data_type": "text", "is_nullable": "NO"},
        {"column_name": "data", "data_type": "bytea", "is_nullable": "NO"},
        {"column_name": "expires_at", "data_type": "timestamp with time zone", "is_nullable": "YES"},
        {"column_name": "created_at", "data_type": "timestamp with time zone", "is_nullable": "NO"},
        {"column_name": "updated_at", "data_type": "timestamp with time zone", "is_nullable": "NO"},
    ]


@pytest.mark.parametrize("target", [Pg8000Config(), Pg8000Config], ids=["instance", "class"])
def test_validate_builtin_reconcile_adapter_accepts_pg8000(target: object) -> None:
    """Verify validate_builtin_reconcile_adapter returns 'pg8000' for Pg8000Config."""
    assert validate_builtin_reconcile_adapter(target) == "pg8000"


@pytest.mark.parametrize(
    ("events_settings", "expected_table", "expected_index", "expected_with_clause"),
    [
        ({}, "sqlspec_event_queue", "idx_sqlspec_event_queue_channel_status", None),
        (
            {"queue_table": "custom_events", "fillfactor": 75},
            "custom_events",
            "idx_custom_events_channel_status",
            "WITH (fillfactor = 75)",
        ),
    ],
    ids=["default_queue", "custom_queue_with_fillfactor"],
)
def test_pg8000_events_reconcile_and_downgrade(
    events_settings: dict[str, Any], expected_table: str, expected_index: str, expected_with_clause: str | None
) -> None:
    """Verify Events built-in reconcile creates queue table/index without committing and downgrade drops cleanly."""
    config = Pg8000Config(extension_config={"events": cast("Any", {"migration_mode": "reconcile", **events_settings})})
    driver = _RecordingSyncDriver()

    assert reconcile_events(_make_context(config, driver)) is None

    assert len(driver.executed_scripts) == 2
    table_ddl, index_ddl = driver.executed_scripts
    assert f"CREATE TABLE IF NOT EXISTS {expected_table} (" in table_ddl
    assert "payload_json JSONB NOT NULL" in table_ddl
    assert "TIMESTAMPTZ" in table_ddl
    if expected_with_clause is not None:
        assert expected_with_clause in table_ddl
    assert (
        index_ddl == f"CREATE INDEX IF NOT EXISTS {expected_index} ON {expected_table}(channel, status, available_at)"
    )
    assert driver.executed_statements == []
    assert driver.commit_calls == 0

    downgrade_driver = _RecordingSyncDriver()
    assert downgrade_events(_make_context(config, downgrade_driver)) is None
    assert downgrade_driver.executed_scripts == [f"DROP TABLE IF EXISTS {expected_table}"]
    assert downgrade_driver.commit_calls == 0


def test_pg8000_events_reconcile_and_downgrade_respect_manage_schema_false() -> None:
    """Verify Events reconcile and downgrade are no-ops when manage_schema is False."""
    config = Pg8000Config(extension_config={"events": {"migration_mode": "reconcile", "manage_schema": False}})
    driver = _RecordingSyncDriver()

    assert reconcile_events(_make_context(config, driver)) is None
    assert downgrade_events(_make_context(config, driver)) is None
    assert driver.executed_scripts == []
    assert driver.executed_statements == []
    assert driver.commit_calls == 0


@pytest.mark.parametrize(
    ("litestar_settings", "expected_table", "expected_index"),
    [
        ({}, "litestar_session", "idx_litestar_session_expires_at"),
        ({"session_table": "app_sessions"}, "app_sessions", "idx_app_sessions_expires_at"),
    ],
    ids=["default_session_table", "custom_session_table"],
)
def test_pg8000_litestar_reconcile_and_downgrade(
    litestar_settings: dict[str, Any], expected_table: str, expected_index: str
) -> None:
    """Verify Litestar reconcile creates table and partial index without committing and downgrade drops index first."""
    config = Pg8000Config(
        extension_config={"litestar": cast("Any", {"migration_mode": "reconcile", **litestar_settings})}
    )
    driver = _RecordingSyncDriver()

    assert reconcile_litestar(_make_context(config, driver)) is None

    assert len(driver.executed_scripts) == 2
    table_ddl, companion_index_ddl = driver.executed_scripts
    assert f"CREATE TABLE IF NOT EXISTS {expected_table} (" in table_ddl
    assert "data BYTEA NOT NULL" in table_ddl
    assert "WITH (fillfactor = 80" in table_ddl
    assert f"CREATE INDEX IF NOT EXISTS {expected_index}" in companion_index_ddl
    assert "WHERE expires_at IS NOT NULL" in companion_index_ddl
    assert driver.data_dictionary.index_calls == [(None, expected_table)]
    assert driver.executed_statements == []
    assert driver.commit_calls == 0

    downgrade_driver = _RecordingSyncDriver()
    assert downgrade_litestar(_make_context(config, downgrade_driver)) is None
    assert downgrade_driver.executed_scripts == [
        f"DROP INDEX IF EXISTS {expected_index}",
        f"DROP TABLE IF EXISTS {expected_table}",
    ]
    assert downgrade_driver.commit_calls == 0


@pytest.mark.parametrize(
    ("existing_indexes", "expect_index_ddl"),
    [([], True), ([{"table_name": "litestar_session", "index_name": "idx_litestar_session_expires_at"}], False)],
    ids=["missing_index_repaired", "present_index_skipped"],
)
def test_pg8000_litestar_reconcile_companion_index_repair_and_skip(
    existing_indexes: list[dict[str, Any]], expect_index_ddl: bool
) -> None:
    """Verify Litestar reconcile repairs a missing partial index and skips DDL when already present."""
    config = Pg8000Config(extension_config={"litestar": {"migration_mode": "reconcile"}})
    driver = _RecordingSyncDriver(
        tables=[{"table_name": "litestar_session"}],
        columns={"litestar_session": _litestar_session_columns()},
        indexes={"litestar_session": existing_indexes},
    )

    assert reconcile_litestar(_make_context(config, driver)) is None

    if expect_index_ddl:
        assert len(driver.executed_scripts) == 1
        assert "CREATE INDEX IF NOT EXISTS idx_litestar_session_expires_at" in driver.executed_scripts[0]
        assert "WHERE expires_at IS NOT NULL" in driver.executed_scripts[0]
    else:
        assert driver.executed_scripts == []
    assert driver.executed_statements == []
    assert driver.commit_calls == 0


@pytest.mark.parametrize(
    ("enable_bm25", "expected_extensions"),
    [
        (False, ["CREATE EXTENSION IF NOT EXISTS vector"]),
        (True, ["CREATE EXTENSION IF NOT EXISTS vector", "CREATE EXTENSION IF NOT EXISTS pg_textsearch"]),
    ],
    ids=["vector_only", "vector_and_bm25"],
)
def test_pg8000_adk_reconcile_and_downgrade_with_memory_enabled(
    monkeypatch: pytest.MonkeyPatch, enable_bm25: bool, expected_extensions: list[str]
) -> None:
    """Verify ADK reconcile runs prepare, table creation, companion indexes, and finalize without inner commits."""
    registered_connections: list[Any] = []
    monkeypatch.setattr("sqlspec.adapters.pg8000.adk._memory.register_pgvector", registered_connections.append)

    config = Pg8000Config(
        driver_features={"enable_pgvector": True, "enable_pg_textsearch": True},
        extension_config={
            "adk": cast(
                "Any",
                {
                    "migration_mode": "reconcile",
                    "enable_memory": True,
                    "enable_bm25": enable_bm25,
                    "memory_use_fts": True,
                },
            )
        },
    )
    conn = FakePg8000Connection()
    driver = _RecordingSyncDriver(connection=conn)

    assert reconcile_adk(_make_context(config, driver)) is None

    ext_count = len(expected_extensions)
    assert driver.executed_scripts[:ext_count] == expected_extensions

    table_scripts = driver.executed_scripts[ext_count : ext_count + 6]
    assert "CREATE TABLE IF NOT EXISTS adk_session" in table_scripts[0]
    assert "CREATE TABLE IF NOT EXISTS adk_event" in table_scripts[1]
    assert "CREATE TABLE IF NOT EXISTS adk_app_state" in table_scripts[2]
    assert "CREATE TABLE IF NOT EXISTS adk_user_state" in table_scripts[3]
    assert "CREATE TABLE IF NOT EXISTS adk_internal_metadata" in table_scripts[4]
    assert "CREATE TABLE IF NOT EXISTS adk_memory" in table_scripts[5]

    companion_scripts = driver.executed_scripts[ext_count + 6 :]
    assert any("idx_adk_session_app_user" in stmt for stmt in companion_scripts)
    assert any("idx_adk_session_update_time" in stmt for stmt in companion_scripts)
    assert any("idx_adk_session_state" in stmt for stmt in companion_scripts)
    assert any("idx_adk_event_session" in stmt for stmt in companion_scripts)
    assert any("idx_adk_event_app_timestamp" in stmt for stmt in companion_scripts)
    assert any("idx_adk_memory_app_scope_user_time" in stmt for stmt in companion_scripts)
    assert any("idx_adk_memory_fts" in stmt for stmt in companion_scripts)
    assert any("idx_adk_memory_hnsw" in stmt for stmt in companion_scripts)
    assert any("idx_adk_memory_bm25" in stmt for stmt in companion_scripts) is enable_bm25

    assert config._pgvector_available is True
    assert config._pg_textsearch_available is enable_bm25
    assert registered_connections == [conn]
    assert driver.executed_statements == []
    assert driver.commit_calls == 0
    assert conn.commit_calls == 0

    downgrade_driver = _RecordingSyncDriver(connection=conn)
    assert downgrade_adk(_make_context(config, downgrade_driver)) is None

    expected_drops = [
        "DROP TABLE IF EXISTS adk_memory",
        "DROP TABLE IF EXISTS adk_internal_metadata",
        "DROP TABLE IF EXISTS adk_user_state",
        "DROP TABLE IF EXISTS adk_app_state",
        "DROP TABLE IF EXISTS adk_event",
        "DROP TABLE IF EXISTS adk_session",
    ]
    assert downgrade_driver.executed_scripts == expected_drops
    assert downgrade_driver.executed_scripts.index(
        "DROP TABLE IF EXISTS adk_memory"
    ) < downgrade_driver.executed_scripts.index("DROP TABLE IF EXISTS adk_session")
    assert downgrade_driver.executed_scripts.index(
        "DROP TABLE IF EXISTS adk_event"
    ) < downgrade_driver.executed_scripts.index("DROP TABLE IF EXISTS adk_session")
    assert downgrade_driver.commit_calls == 0
    assert conn.commit_calls == 0


def test_pg8000_adk_reconcile_and_downgrade_disable_memory_short_circuit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify ADK reconcile and downgrade skip memory hooks, extensions, and table when enable_memory=False."""
    registered_connections: list[Any] = []
    monkeypatch.setattr("sqlspec.adapters.pg8000.adk._memory.register_pgvector", registered_connections.append)

    config = Pg8000Config(
        driver_features={"enable_pgvector": True},
        extension_config={"adk": {"migration_mode": "reconcile", "enable_memory": False}},
    )
    conn = FakePg8000Connection()
    driver = _RecordingSyncDriver(connection=conn)

    assert reconcile_adk(_make_context(config, driver)) is None

    assert not any("CREATE EXTENSION" in stmt for stmt in driver.executed_scripts)
    assert not any("adk_memory" in stmt for stmt in driver.executed_scripts)

    table_scripts = driver.executed_scripts[:5]
    assert "CREATE TABLE IF NOT EXISTS adk_session" in table_scripts[0]
    assert "CREATE TABLE IF NOT EXISTS adk_event" in table_scripts[1]
    assert "CREATE TABLE IF NOT EXISTS adk_app_state" in table_scripts[2]
    assert "CREATE TABLE IF NOT EXISTS adk_user_state" in table_scripts[3]
    assert "CREATE TABLE IF NOT EXISTS adk_internal_metadata" in table_scripts[4]

    companion_scripts = driver.executed_scripts[5:]
    assert len(companion_scripts) == 5
    assert any("idx_adk_session_app_user" in stmt for stmt in companion_scripts)
    assert any("idx_adk_event_session" in stmt for stmt in companion_scripts)
    assert registered_connections == []
    assert driver.executed_statements == []
    assert driver.commit_calls == 0
    assert conn.commit_calls == 0

    downgrade_driver = _RecordingSyncDriver(connection=conn)
    assert downgrade_adk(_make_context(config, downgrade_driver)) is None

    assert downgrade_driver.executed_scripts == [
        "DROP TABLE IF EXISTS adk_internal_metadata",
        "DROP TABLE IF EXISTS adk_user_state",
        "DROP TABLE IF EXISTS adk_app_state",
        "DROP TABLE IF EXISTS adk_event",
        "DROP TABLE IF EXISTS adk_session",
    ]
    assert downgrade_driver.commit_calls == 0
    assert conn.commit_calls == 0
