"""Unit tests for migration tracker behavior using real embedded SQLite/aiosqlite and minimal dialect probes."""

import asyncio
import logging
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec.adapters.adbc.driver import AdbcDriver
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.cockroach_asyncpg.driver import CockroachAsyncpgDriver
from sqlspec.adapters.cockroach_psycopg.driver import CockroachPsycopgSyncDriver
from sqlspec.adapters.databricks.migrations import DatabricksSyncMigrationTracker
from sqlspec.adapters.mssql_python.core import create_mapped_exception as mssql_python_map_exception
from sqlspec.adapters.mssql_python.core import default_statement_config as mssql_python_statement_config
from sqlspec.adapters.oracledb.migrations import OracleAsyncMigrationTracker, OracleSyncMigrationTracker
from sqlspec.adapters.pymssql.core import create_mapped_exception as pymssql_map_exception
from sqlspec.adapters.pymssql.core import default_statement_config as pymssql_statement_config
from sqlspec.adapters.snowflake.migrations import SnowflakeSyncMigrationTracker
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.core import SQL, StatementConfig
from sqlspec.core.result import SQLResult
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import MigrationError, SQLSpecError
from sqlspec.migrations.checksum import MigrationChecksums
from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands
from sqlspec.migrations.tracker import AsyncMigrationTracker, SyncMigrationTracker
from sqlspec.observability import ObservabilityConfig, StatementEvent

try:
    from sqlspec.adapters.arrow_odbc.driver import ArrowOdbcDriver as _ArrowOdbcDriver
except (ImportError, OSError):
    _ArrowOdbcDriver = None


class _IdleTransactionProbes:
    """Driver transaction probes reporting no open transaction; dialect stubs override the probe they model."""

    def _connection_in_transaction(self) -> bool:
        return False

    def _has_implicit_transaction(self) -> bool:
        return False

    async def _connection_in_transaction_async(self) -> bool:
        return False


class _SyncColumnSpy:
    """Minimal data dictionary recording get_columns calls without unittest.mock."""

    def __init__(self, columns: list[dict[str, str]], tables: list[dict[str, str]] | None = None) -> None:
        self._columns = columns
        self._tables = tables or []
        self.column_calls: list[tuple[str, str | None]] = []

    def get_columns(self, driver: Any, table_name: str, *, schema: str | None = None) -> list[dict[str, str]]:
        _ = driver
        self.column_calls.append((table_name, schema))
        return list(self._columns)

    def get_tables(self, driver: Any, *, schema: str | None = None) -> list[dict[str, str]]:
        _ = driver, schema
        return list(self._tables)


class _AsyncColumnSpy:
    """Minimal async data dictionary recording get_columns calls without unittest.mock."""

    def __init__(self, columns: list[dict[str, str]]) -> None:
        self._columns = columns
        self.column_calls: list[tuple[str, str | None]] = []

    async def get_columns(self, driver: Any, table_name: str, *, schema: str | None = None) -> list[dict[str, str]]:
        _ = driver
        self.column_calls.append((table_name, schema))
        return list(self._columns)


class _SyncIntrospectionDriver:
    """Minimal sync driver probe for dialect-specific identifier introspection tests."""

    def __init__(self, columns: list[dict[str, str]], dialect: str = "sqlite") -> None:
        self.dialect = dialect
        self.driver_features: dict[str, Any] = {}
        self.data_dictionary = _SyncColumnSpy(columns)
        self.executed: list[Any] = []
        self.rollback_calls = 0

    def execute(self, statement: Any, *args: Any, **kwargs: Any) -> SQLResult:
        _ = args, kwargs
        self.executed.append(statement)
        return SQLResult()

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        self.rollback_calls += 1


class _AsyncIntrospectionDriver:
    """Minimal async driver probe for dialect-specific identifier introspection tests."""

    def __init__(self, columns: list[dict[str, str]], dialect: str = "sqlite") -> None:
        self.dialect = dialect
        self.driver_features: dict[str, Any] = {}
        self.data_dictionary = _AsyncColumnSpy(columns)
        self.executed: list[Any] = []
        self.rollback_calls = 0

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> SQLResult:
        _ = args, kwargs
        self.executed.append(statement)
        return SQLResult()

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        self.rollback_calls += 1


class _FakeAdbcConnection:
    """Minimal ADBC connection holder exposing implicit-transaction attributes."""

    _commit_supported = True
    _autocommit = False
    adbc_connection = None


def test_sync_update_version_record_success(tmp_path: Path) -> None:
    """Sync update_version_record renames an applied timestamp version to sequential and persists it."""
    db_path = tmp_path / "sync_update.db"
    config = SqliteConfig(connection_config={"database": str(db_path)})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "20251011120000", "init", 10, "a" * 64)
            tracker.update_version_record(driver, "20251011120000", "0001")
    finally:
        config.close_pool()

    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT version_num, version_type FROM ddl_migrations").fetchall()
    assert rows == [("0001", "sequential")]


def test_sync_tracker_qualifies_table_sql_when_schema_is_configured() -> None:
    """The base tracker should render the tracking table in the configured schema."""
    tracker = SyncMigrationTracker(version_table_name="ddl_migrations", version_table_schema="history")

    assert tracker.version_table == "history.ddl_migrations"
    rendered_statements = [
        str(tracker._tracking_table_ddl()),
        str(tracker._current_version_query()),
        str(tracker._applied_migrations_query()),
        str(tracker._next_execution_sequence_query()),
        str(tracker._record_migration_statement("0001", "sequential", 1, "init", 10, "abc", "tester")),
        str(tracker._remove_migration_statement("0001")),
        str(tracker._update_version_statement("20250101000000", "0001", "sequential")),
        str(tracker._delete_versions_statement(["0001"])),
        str(
            tracker._record_squashed_migration_statement("0002", "sequential", 2, "squash", 0, "def", "tester", "0001")
        ),
    ]

    assert all('"history"."ddl_migrations"' in statement for statement in rendered_statements)


def test_sync_tracker_keeps_bare_table_sql_without_schema() -> None:
    """Existing migration tracker SQL should stay unqualified by default."""
    tracker = SyncMigrationTracker(version_table_name="ddl_migrations")

    assert tracker.version_table == "ddl_migrations"
    assert "history.ddl_migrations" not in str(tracker._tracking_table_ddl())


def test_sync_tracker_introspects_bare_table_name_with_schema() -> None:
    """Qualified tracker SQL should not leak into data-dictionary table-name arguments."""
    tracker = SyncMigrationTracker(version_table_name="ddl_migrations", version_table_schema="history")
    columns = [{"column_name": column.name} for column in tracker._tracking_table_ddl().columns]
    driver = _SyncIntrospectionDriver(columns)

    tracker._migrate_schema_if_needed(cast("Any", driver))

    assert driver.data_dictionary.column_calls == [("ddl_migrations", "history")]
    assert driver.executed == []


@pytest.mark.anyio
async def test_async_tracker_introspects_bare_table_name_with_schema() -> None:
    """Async qualified tracker SQL should keep introspection table/schema separate."""
    tracker = AsyncMigrationTracker(version_table_name="ddl_migrations", version_table_schema="history")
    columns = [{"column_name": column.name} for column in tracker._tracking_table_ddl().columns]
    driver = _AsyncIntrospectionDriver(columns)

    await tracker._migrate_schema_if_needed(cast("Any", driver))

    assert driver.data_dictionary.column_calls == [("ddl_migrations", "history")]
    assert driver.executed == []


def test_oracle_tracker_quotes_lowercase_qualified_tracking_table() -> None:
    """Oracle tracker should normalize lowercase names before quoting them."""
    tracker = OracleSyncMigrationTracker(version_table_name="ddl_migrations", version_table_schema="app_owner")

    assert tracker.version_table == '"APP_OWNER"."DDL_MIGRATIONS"'
    assert tracker.version_table_schema == "app_owner"
    assert tracker.version_table_name == "ddl_migrations"


def test_oracle_tracker_preserves_mixed_case_qualified_tracking_table() -> None:
    """Oracle tracker should preserve mixed-case schema/table names as quoted identifiers."""
    tracker = OracleSyncMigrationTracker(version_table_name="DdlMigrations", version_table_schema="AppOwner")

    assert tracker.version_table == '"AppOwner"."DdlMigrations"'
    assert tracker.version_table_schema == "AppOwner"
    assert tracker.version_table_name == "DdlMigrations"


@pytest.mark.parametrize("tracker_type", [OracleSyncMigrationTracker, OracleAsyncMigrationTracker])
def test_oracle_tracking_ddl_preserves_explicit_case(tracker_type: Any) -> None:
    """Oracle tracking DDL preserves explicit mixed-case quoted schema and table identifiers."""
    tracker = tracker_type(version_table_name='"app"."Migration Tracker"')
    ddl = tracker._tracking_table_ddl().to_statement(StatementConfig(dialect="oracle"))

    assert tracker.version_table == '"app"."Migration Tracker"'
    assert tracker.version_table_name == "Migration Tracker"
    assert tracker.version_table_schema == "app"
    assert ddl.sql.startswith('CREATE TABLE "app"."Migration Tracker" (')
    query = tracker._current_version_query().to_statement(StatementConfig(dialect="oracle"))
    assert 'FROM "app"."Migration Tracker"' in query.sql


def test_oracle_sync_tracker_introspects_unmodified_table_name_with_schema() -> None:
    """Oracle data-dictionary calls should preserve mixed-case configured identifiers."""
    tracker = OracleSyncMigrationTracker(version_table_name="DdlMigrations", version_table_schema="AppOwner")
    columns = [{"column_name": column.name} for column in tracker._tracking_table_ddl().columns]
    driver = _SyncIntrospectionDriver(columns, dialect="oracle")

    tracker._migrate_schema_if_needed(cast("Any", driver))

    assert driver.data_dictionary.column_calls == [("DdlMigrations", "AppOwner")]
    assert driver.executed == []


@pytest.mark.anyio
async def test_oracle_async_tracker_introspects_unmodified_table_name_with_schema() -> None:
    """Oracle async data-dictionary calls should preserve mixed-case configured identifiers."""
    tracker = OracleAsyncMigrationTracker(version_table_name="DdlMigrations", version_table_schema="AppOwner")
    columns = [{"column_name": column.name} for column in tracker._tracking_table_ddl().columns]
    driver = _AsyncIntrospectionDriver(columns, dialect="oracle")

    await tracker._migrate_schema_if_needed(cast("Any", driver))

    assert driver.data_dictionary.column_calls == [("DdlMigrations", "AppOwner")]
    assert driver.executed == []


def test_sync_driver_migration_schema_hook_logs_noop(caplog: pytest.LogCaptureFixture) -> None:
    """Base sync drivers should accept migration schema configuration as a no-op hook."""
    caplog.set_level(logging.DEBUG, logger="sqlspec.driver")

    SyncDriverAdapterBase.set_migration_session_schema(cast("Any", object()), "app_schema")

    records = [record for record in caplog.records if record.getMessage() == "migration.schema.noop"]
    assert records
    assert getattr(records[0], "extra_fields") == {"schema": "app_schema", "driver": "object"}


@pytest.mark.anyio
async def test_async_driver_migration_schema_hook_logs_noop(caplog: pytest.LogCaptureFixture) -> None:
    """Base async drivers should accept migration schema configuration as a no-op hook."""
    caplog.set_level(logging.DEBUG, logger="sqlspec.driver")

    await AsyncDriverAdapterBase.set_migration_session_schema(cast("Any", object()), "app_schema")

    records = [record for record in caplog.records if record.getMessage() == "migration.schema.noop"]
    assert records
    assert getattr(records[0], "extra_fields") == {"schema": "app_schema", "driver": "object"}


def test_sync_update_version_record_idempotent_when_already_updated() -> None:
    """Sync update_version_record succeeds without error when the new version is already applied."""
    events: list[StatementEvent] = []
    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        observability_config=ObservabilityConfig(statement_observers=(events.append,)),
    )
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "0001", "init", 10, "a" * 64)
            tracker.record_migration(driver, "0002", "next", 10, "b" * 64)
            events.clear()

            tracker.update_version_record(driver, "20251011120000", "0001")

            assert len(events) == 2
            assert [row["version_num"] for row in tracker.get_applied_migrations(driver)] == ["0001", "0002"]
    finally:
        config.close_pool()


def test_sync_update_version_record_reuses_known_applied_versions() -> None:
    """A fix batch supplying applied_versions should not re-query all applied rows on a 0-row update."""
    events: list[StatementEvent] = []
    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        observability_config=ObservabilityConfig(statement_observers=(events.append,)),
    )
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "0001", "init", 10, "a" * 64)
            events.clear()

            tracker.update_version_record(driver, "20251011120000", "0001", applied_versions={"20251011120000", "0001"})

            assert len(events) == 1
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_async_update_version_record_reuses_known_applied_versions() -> None:
    """Async fix batches supplying applied_versions avoid re-querying all applied rows."""
    events: list[StatementEvent] = []
    config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        observability_config=ObservabilityConfig(statement_observers=(events.append,)),
    )
    tracker = AsyncMigrationTracker()
    try:
        async with config.provide_session() as driver:
            await tracker.ensure_tracking_table(driver)
            await tracker.record_migration(driver, "0001", "init", 10, "a" * 64)
            events.clear()

            await tracker.update_version_record(
                driver, "20251011120000", "0001", applied_versions={"20251011120000", "0001"}
            )

            assert len(events) == 1
    finally:
        await config.close_pool()


def test_sync_update_version_record_raises_when_neither_version_exists() -> None:
    """Sync update_version_record raises ValueError when neither old nor new version exists."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "0002", "other", 10, "b" * 64)

            with pytest.raises(ValueError, match="Migration version 20251011120000 not found in database"):
                tracker.update_version_record(driver, "20251011120000", "0001")
    finally:
        config.close_pool()


def test_sync_update_version_record_empty_database() -> None:
    """Sync update_version_record raises ValueError when the tracking table is empty."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)

            with pytest.raises(ValueError, match="Migration version 20251011120000 not found in database"):
                tracker.update_version_record(driver, "20251011120000", "0001")
    finally:
        config.close_pool()


def test_sync_update_version_record_commits_after_success(tmp_path: Path) -> None:
    """Sync update_version_record commits the update immediately so external connections observe it."""
    db_path = tmp_path / "commit_check.db"
    config = SqliteConfig(connection_config={"database": str(db_path)})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "20251011120000", "init", 10, "a" * 64)
            tracker.update_version_record(driver, "20251011120000", "0001")

            with sqlite3.connect(db_path) as external_conn:
                observed = external_conn.execute("SELECT version_num FROM ddl_migrations").fetchall()
            assert observed == [("0001",)]
    finally:
        config.close_pool()


def test_sync_update_version_record_no_commit_on_idempotent_path(tmp_path: Path) -> None:
    """Sync update_version_record leaves an active caller transaction uncommitted on the idempotent path."""
    db_path = tmp_path / "idempotent_no_commit.db"
    config = SqliteConfig(connection_config={"database": str(db_path)})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "0001", "init", 10, "a" * 64)
            driver.execute("CREATE TABLE probe (id INTEGER)")
            driver.commit()

            driver.begin()
            driver.execute("INSERT INTO probe (id) VALUES (42)")
            tracker.update_version_record(driver, "20251011120000", "0001")
            assert driver.connection.in_transaction is True
            driver.rollback()

            assert driver.select("SELECT id FROM probe") == []
    finally:
        config.close_pool()


def test_sync_schema_migration_rolls_back_on_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sync schema migration rolls back after a failed schema update without leaving partial changes."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()

    def _fail_ensure(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr("sqlspec.migrations.tracker.ensure_schema_sync", _fail_ensure)
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE probe (id INTEGER)")
            driver.commit()
            driver.begin()
            driver.execute("INSERT INTO probe (id) VALUES (1)")
            tracker._migrate_schema_if_needed(driver)
            assert driver.connection.in_transaction is False
            assert driver.select("SELECT id FROM probe") == []
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_async_update_version_record_success(tmp_path: Path) -> None:
    """Async update_version_record renames an applied timestamp version to sequential and persists it."""
    db_path = tmp_path / "async_update.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    tracker = AsyncMigrationTracker()
    try:
        async with config.provide_session() as driver:
            await tracker.ensure_tracking_table(driver)
            await tracker.record_migration(driver, "20251011120000", "init", 10, "a" * 64)
            await tracker.update_version_record(driver, "20251011120000", "0001")
    finally:
        await config.close_pool()

    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT version_num, version_type FROM ddl_migrations").fetchall()
    assert rows == [("0001", "sequential")]


@pytest.mark.anyio
async def test_async_update_version_record_idempotent_when_already_updated() -> None:
    """Async update_version_record succeeds idempotently when the new version already exists."""
    events: list[StatementEvent] = []
    config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        observability_config=ObservabilityConfig(statement_observers=(events.append,)),
    )
    tracker = AsyncMigrationTracker()
    try:
        async with config.provide_session() as driver:
            await tracker.ensure_tracking_table(driver)
            await tracker.record_migration(driver, "0001", "init", 10, "a" * 64)
            await tracker.record_migration(driver, "0002", "next", 10, "b" * 64)
            events.clear()

            await tracker.update_version_record(driver, "20251011120000", "0001")

            assert len(events) == 2
            assert [row["version_num"] for row in await tracker.get_applied_migrations(driver)] == ["0001", "0002"]
    finally:
        await config.close_pool()


@pytest.mark.anyio
async def test_async_schema_migration_rolls_back_on_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Async schema migration rolls back after a failed schema update."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    tracker = AsyncMigrationTracker()

    async def _fail_ensure(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr("sqlspec.migrations.tracker.ensure_schema_async", _fail_ensure)
    try:
        async with config.provide_session() as driver:
            await driver.execute("CREATE TABLE probe (id INTEGER)")
            await driver.commit()
            await driver.begin()
            await driver.execute("INSERT INTO probe (id) VALUES (1)")
            await tracker._migrate_schema_if_needed(driver)
            assert driver.connection.in_transaction is False
            assert await driver.select("SELECT id FROM probe") == []
    finally:
        await config.close_pool()


@pytest.mark.anyio
async def test_async_update_version_record_raises_when_neither_version_exists() -> None:
    """Async update_version_record raises ValueError when neither old nor new version exists."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    tracker = AsyncMigrationTracker()
    try:
        async with config.provide_session() as driver:
            await tracker.ensure_tracking_table(driver)
            await tracker.record_migration(driver, "0002", "other", 10, "b" * 64)

            with pytest.raises(ValueError, match="Migration version 20251011120000 not found in database"):
                await tracker.update_version_record(driver, "20251011120000", "0001")
    finally:
        await config.close_pool()


@pytest.mark.anyio
async def test_async_update_version_record_empty_database() -> None:
    """Async update_version_record raises ValueError when the tracking table is empty."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    tracker = AsyncMigrationTracker()
    try:
        async with config.provide_session() as driver:
            await tracker.ensure_tracking_table(driver)

            with pytest.raises(ValueError, match="Migration version 20251011120000 not found in database"):
                await tracker.update_version_record(driver, "20251011120000", "0001")
    finally:
        await config.close_pool()


@pytest.mark.anyio
async def test_async_update_version_record_commits_after_success(tmp_path: Path) -> None:
    """Async update_version_record commits immediately so an external connection observes the new version."""
    db_path = tmp_path / "async_commit_check.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    tracker = AsyncMigrationTracker()
    try:
        async with config.provide_session() as driver:
            await tracker.ensure_tracking_table(driver)
            await tracker.record_migration(driver, "20251011120000", "init", 10, "a" * 64)
            await tracker.update_version_record(driver, "20251011120000", "0001")

            with sqlite3.connect(db_path) as external_conn:
                observed = external_conn.execute("SELECT version_num FROM ddl_migrations").fetchall()
            assert observed == [("0001",)]
    finally:
        await config.close_pool()


@pytest.mark.anyio
async def test_async_update_version_record_no_commit_on_idempotent_path(tmp_path: Path) -> None:
    """Async update_version_record leaves an active caller transaction uncommitted on the idempotent path."""
    db_path = tmp_path / "async_idempotent_no_commit.db"
    config = AiosqliteConfig(connection_config={"database": str(db_path)})
    tracker = AsyncMigrationTracker()
    try:
        async with config.provide_session() as driver:
            await tracker.ensure_tracking_table(driver)
            await tracker.record_migration(driver, "0001", "init", 10, "a" * 64)
            await driver.execute("CREATE TABLE probe (id INTEGER)")
            await driver.commit()

            await driver.begin()
            await driver.execute("INSERT INTO probe (id) VALUES (42)")
            await tracker.update_version_record(driver, "20251011120000", "0001")
            assert driver.connection.in_transaction is True
            await driver.rollback()

            assert await driver.select("SELECT id FROM probe") == []
    finally:
        await config.close_pool()


def test_sync_update_version_preserves_sequential_type() -> None:
    """Sync update_version_record updates version_type to sequential when renaming a timestamp."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "20251011120000", "init", 10, "a" * 64)
            tracker.update_version_record(driver, "20251011120000", "0001")
            rows = tracker.get_applied_migrations(driver)
            assert rows[0]["version_num"] == "0001"
            assert rows[0]["version_type"] == "sequential"
    finally:
        config.close_pool()


def test_sync_update_version_handles_extension_versions() -> None:
    """Sync update_version_record renames extension-prefixed timestamp versions cleanly."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "ext_litestar_20251011120000", "ext init", 10, "a" * 64)
            tracker.update_version_record(driver, "ext_litestar_20251011120000", "ext_litestar_0001")
            rows = tracker.get_applied_migrations(driver)
            assert [row["version_num"] for row in rows] == ["ext_litestar_0001"]
    finally:
        config.close_pool()


@pytest.mark.anyio
@pytest.mark.parametrize("use_logger", [False, True])
@pytest.mark.parametrize("is_async", [False, True])
async def test_tracker_schema_output_initializes_console_on_demand(
    tmp_path: Path,
    use_logger: bool,
    is_async: bool,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Schema updates retain their output routing and reuse the first console across repeated upgrades."""
    import rich.console as rich_console_module

    from sqlspec.migrations import tracker as tracker_module

    original_console = rich_console_module.Console
    console_calls = 0

    def _counting_console(*args: Any, **kwargs: Any) -> Any:
        nonlocal console_calls
        console_calls += 1
        return original_console(*args, **kwargs)

    monkeypatch.setattr(rich_console_module, "Console", _counting_console)
    monkeypatch.setattr(tracker_module, "_console", None)

    legacy_ddl = (
        "CREATE TABLE ddl_migrations ("
        "version_num VARCHAR(32) PRIMARY KEY, "
        "version_type VARCHAR(16), "
        "execution_sequence INTEGER, "
        "description TEXT, "
        "applied_at TIMESTAMP, "
        "execution_time_ms INTEGER, "
        "applied_by VARCHAR(255), "
        "replaces VARCHAR(255), "
        "down_checksum VARCHAR(64))"
    )

    tracker: SyncMigrationTracker | AsyncMigrationTracker = (
        AsyncMigrationTracker() if is_async else SyncMigrationTracker()
    )
    tracker.set_output_policy(use_logger=use_logger, echo=True, summary_only=False)

    with caplog.at_level(logging.INFO, logger="sqlspec.migrations.tracker"):
        for idx in range(2):
            db_path = tmp_path / f"schema_out_{is_async}_{use_logger}_{idx}.db"
            with sqlite3.connect(db_path) as conn:
                conn.execute(legacy_ddl)
            if is_async:
                cfg_async = AiosqliteConfig(connection_config={"database": str(db_path)})
                try:
                    async with cfg_async.provide_session() as driver:
                        await cast("AsyncMigrationTracker", tracker)._migrate_schema_if_needed(driver)
                finally:
                    await cfg_async.close_pool()
            else:
                cfg_sync = SqliteConfig(connection_config={"database": str(db_path)})
                try:
                    with cfg_sync.provide_session() as driver:
                        cast("SyncMigrationTracker", tracker)._migrate_schema_if_needed(driver)
                finally:
                    cfg_sync.close_pool()

    assert console_calls == (0 if use_logger else 1)
    assert sum(getattr(record, "extra_fields", {}).get("status") == "column_added" for record in caplog.records) == 2
    output = capsys.readouterr().out
    if use_logger:
        assert output == ""
    else:
        assert output.count("Migration tracking table schema updated successfully") == 2
        assert "adding columns: checksum" in output


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("dialect", "expects_single_insert"),
    [("postgres", True), ("mysql", True), ("sqlite", True), ("duckdb", True), ("oracle", False), ("snowflake", False)],
)
async def test_tracker_sequenced_insert_vs_two_statement_path(
    is_async: bool, dialect: str, expects_single_insert: bool
) -> None:
    """Stock trackers use one INSERT ... SELECT for supported dialects and two statements outside the set."""
    recorded_sql: list[str] = []

    def _run(_self: Any, stmt: Any) -> SQLResult:
        rendered = stmt.build(dialect=dialect).sql if hasattr(stmt, "build") else str(stmt)
        recorded_sql.append(rendered)
        return SQLResult(data=[{"next_seq": 3}])

    async def _run_async(_self: Any, stmt: Any) -> SQLResult:
        return _run(_self, stmt)

    async def _commit_async(_self: Any) -> None:
        return None

    driver_cls = type(
        "_SequenceDialectDriver",
        (),
        {
            "dialect": dialect,
            "driver_features": {"autocommit": False},
            "execute": _run_async if is_async else _run,
            "commit": _commit_async if is_async else (lambda _self: None),
        },
    )
    driver: Any = driver_cls()

    checksum = "a" * 64
    if is_async:
        tracker = AsyncMigrationTracker()
        await tracker.record_migration(driver, "0003", "add items", 15, checksum)
        await tracker.replace_with_squash(driver, "0003", ["0001", "0002"], "squash", checksum)
    else:
        sync_tracker = SyncMigrationTracker()
        sync_tracker.record_migration(driver, "0003", "add items", 15, checksum)
        sync_tracker.replace_with_squash(driver, "0003", ["0001", "0002"], "squash", checksum)

    if expects_single_insert:
        assert len(recorded_sql) == 3
        record_sql = recorded_sql[0]
        squash_insert_sql = recorded_sql[2]
        assert "INSERT INTO" in record_sql
        assert "seq_src" in record_sql
        assert "COALESCE(MAX(" in record_sql
        assert "INSERT INTO" in squash_insert_sql
        assert "seq_src" in squash_insert_sql
    else:
        assert len(recorded_sql) == 5
        assert "SELECT" in recorded_sql[0]
        assert "COALESCE(MAX(" in recorded_sql[0]
        assert "SELECT" in recorded_sql[3]
        assert "COALESCE(MAX(" in recorded_sql[3]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_tracker_real_sqlite_sequenced_insert_increments_execution_sequence(
    tmp_path: Path, is_async: bool
) -> None:
    """Single-statement INSERT ... SELECT increments execution_sequence cleanly on SQLite."""
    db_path = tmp_path / "seq.db"
    checksum = "b" * 64
    if is_async:
        cfg_async = AiosqliteConfig(connection_config={"database": str(db_path)})
        tracker_async = AsyncMigrationTracker()
        try:
            async with cfg_async.provide_session() as driver:
                await tracker_async.ensure_tracking_table(driver)
                await tracker_async.record_migration(driver, "0001", "first", 5, checksum)
                await tracker_async.record_migration(driver, "0002", "second", 7, checksum)
                rows = await tracker_async.get_applied_migrations(driver)
            assert [row["execution_sequence"] for row in rows] == [1, 2]
        finally:
            await cfg_async.close_pool()
        return

    cfg_sync = SqliteConfig(connection_config={"database": str(db_path)})
    tracker_sync = SyncMigrationTracker()
    try:
        with cfg_sync.provide_session() as driver:
            tracker_sync.ensure_tracking_table(driver)
            tracker_sync.record_migration(driver, "0001", "first", 5, checksum)
            tracker_sync.record_migration(driver, "0002", "second", 7, checksum)
            rows = tracker_sync.get_applied_migrations(driver)
        assert [row["execution_sequence"] for row in rows] == [1, 2]
    finally:
        cfg_sync.close_pool()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("dialect", "expected_enter_fragment", "expected_exit_fragment"),
    [
        ("postgres", "pg_try_advisory_lock", "pg_advisory_unlock"),
        ("mysql", "GET_LOCK", "RELEASE_LOCK"),
        ("tsql", "sp_getapplock", "sp_releaseapplock"),
        ("sqlite", "BEGIN IMMEDIATE", None),
        ("unknownsql", None, None),
    ],
)
async def test_tracker_acquire_lock_dialect_statements_and_release_on_error(
    is_async: bool, dialect: str, expected_enter_fragment: str | None, expected_exit_fragment: str | None
) -> None:
    """acquire_lock issues dialect-appropriate lock acquire and release statements even when the body raises."""
    executed: list[tuple[str, Any]] = []
    lifecycle: list[str] = []
    tx_state = {"active": False}

    def _exec(_self: Any, stmt: Any, params: Any = None) -> SQLResult:
        sql_text = str(stmt)
        executed.append((sql_text, params))
        if sql_text == "BEGIN IMMEDIATE":
            tx_state["active"] = True
        if "current_schema()" in sql_text:
            return SQLResult(data=[{"schema_name": "public"}])
        if "pg_try_advisory_lock" in sql_text:
            return SQLResult(data=[{"acquired": True}])
        if "sp_getapplock" in sql_text:
            return SQLResult(data=[{"res": 0}])
        return SQLResult()

    async def _exec_async(_self: Any, stmt: Any, params: Any = None) -> SQLResult:
        return _exec(_self, stmt, params)

    def _select_value(_self: Any, stmt: Any, params: Any = None) -> int:
        executed.append((str(stmt), params))
        return 1

    async def _select_value_async(_self: Any, stmt: Any, params: Any = None) -> int:
        return _select_value(_self, stmt, params)

    def _commit(_self: Any) -> None:
        tx_state["active"] = False
        lifecycle.append("commit")

    async def _commit_async(_self: Any) -> None:
        _commit(_self)

    def _rollback(_self: Any) -> None:
        tx_state["active"] = False
        lifecycle.append("rollback")

    async def _rollback_async(_self: Any) -> None:
        _rollback(_self)

    attrs: dict[str, Any] = {
        "dialect": dialect,
        "execute": _exec_async if is_async else _exec,
        "select_value": _select_value_async if is_async else _select_value,
        "commit": _commit_async if is_async else _commit,
        "rollback": _rollback_async if is_async else _rollback,
        "_connection_in_transaction": lambda _self: tx_state["active"],
    }
    driver_cls = type(f"_Fake{dialect.title()}Driver", (_IdleTransactionProbes,), attrs)
    driver: Any = driver_cls()

    if is_async:
        tracker_async = AsyncMigrationTracker(version_table_name="ddl_migrations")
        async with tracker_async.acquire_lock(driver):
            pass
        if dialect == "sqlite":
            assert lifecycle == ["commit"]
        executed.clear()
        lifecycle.clear()
        with pytest.raises(RuntimeError, match="step failed"):
            async with tracker_async.acquire_lock(driver):
                raise RuntimeError("step failed")
    else:
        tracker_sync = SyncMigrationTracker(version_table_name="ddl_migrations")
        with tracker_sync.acquire_lock(driver):
            pass
        if dialect == "sqlite":
            assert lifecycle == ["commit"]
        executed.clear()
        lifecycle.clear()
        with pytest.raises(RuntimeError, match="step failed"):
            with tracker_sync.acquire_lock(driver):
                raise RuntimeError("step failed")

    if expected_enter_fragment is None:
        assert executed == []
    else:
        assert expected_enter_fragment in executed[0][0]
    if expected_exit_fragment is not None:
        assert expected_exit_fragment in executed[-1][0]
    elif dialect == "sqlite":
        assert lifecycle == ["rollback"]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_tracker_acquire_lock_skips_cockroachdb_and_raises_on_lock_timeout(is_async: bool) -> None:
    """CockroachDB drivers take a lease, not an advisory lock; MySQL and SQL Server timeouts raise MigrationError."""
    cockroach_driver: Any = (
        CockroachAsyncpgDriver(cast("Any", object())) if is_async else CockroachPsycopgSyncDriver(cast("Any", object()))
    )
    assert SyncMigrationTracker()._resolve_lock_backend(cockroach_driver) == "lease"

    async def _mysql_timeout_async(_self: Any, stmt: Any, params: Any = None) -> int:
        _ = stmt, params
        return 0

    async def _noop_async(_self: Any, *_args: Any, **_kwargs: Any) -> SQLResult:
        return SQLResult()

    mysql_cls = type(
        "_TimeoutMySQLDriver",
        (),
        {
            "dialect": "mysql",
            "select_value": _mysql_timeout_async if is_async else (lambda _self, _s, _p=None: 0),
            "execute": _noop_async if is_async else (lambda _self, *_a, **_kw: SQLResult()),
        },
    )
    mysql_driver: Any = mysql_cls()
    with pytest.raises(MigrationError, match="Failed to acquire MySQL migration lock"):
        if is_async:
            async with AsyncMigrationTracker().acquire_lock(mysql_driver, timeout_seconds=1):
                pass
        else:
            with SyncMigrationTracker().acquire_lock(mysql_driver, timeout_seconds=1):
                pass

    async def _mssql_timeout_async(_self: Any, stmt: Any, params: Any = None) -> SQLResult:
        _ = stmt, params
        return SQLResult(data=[{"res": -1}])

    mssql_cls = type(
        "_TimeoutMssqlDriver",
        (),
        {
            "dialect": "tsql",
            "execute": _mssql_timeout_async if is_async else (lambda _self, _s, _p=None: SQLResult(data=[{"res": -1}])),
        },
    )
    mssql_driver: Any = mssql_cls()
    with pytest.raises(MigrationError, match="Failed to acquire SQL Server migration lock"):
        if is_async:
            async with AsyncMigrationTracker().acquire_lock(mssql_driver, timeout_seconds=1):
                pass
        else:
            with SyncMigrationTracker().acquire_lock(mssql_driver, timeout_seconds=1):
                pass


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("is_async", "error_msg", "expected_exc"),
    [
        (False, "Migration lock acquisition failed", MigrationError),
        (True, "Migration lock acquisition failed", MigrationError),
        (False, "connection terminated unexpectedly", SQLSpecError),
        (True, "connection terminated unexpectedly", SQLSpecError),
    ],
)
async def test_mssql_acquire_lock_translates_throw_error_and_reraises_unrelated(
    is_async: bool, error_msg: str, expected_exc: type[Exception]
) -> None:
    """SQL Server THROW 51000 errors become MigrationError while unrelated SQLSpecError propagates."""

    def _raise_sync(_self: Any, _stmt: Any, _params: Any = None) -> SQLResult:
        raise SQLSpecError(error_msg)

    async def _raise_async(_self: Any, _stmt: Any, _params: Any = None) -> SQLResult:
        raise SQLSpecError(error_msg)

    mssql_cls = type("_ThrowMssqlDriver", (), {"dialect": "tsql", "execute": _raise_async if is_async else _raise_sync})
    driver: Any = mssql_cls()

    with pytest.raises(expected_exc):
        if is_async:
            async with AsyncMigrationTracker().acquire_lock(driver, timeout_seconds=1):
                pass
        else:
            with SyncMigrationTracker().acquire_lock(driver, timeout_seconds=1):
                pass


@pytest.mark.anyio
@pytest.mark.parametrize(("is_async", "unlock_raises"), [(False, False), (False, True), (True, False), (True, True)])
async def test_postgres_acquire_lock_rolls_back_before_unlock_and_preserves_primary_error(
    is_async: bool, unlock_raises: bool
) -> None:
    """PostgreSQL acquire_lock rolls back an open transaction before unlocking and preserves caller exceptions."""
    events: list[str] = []
    tx_state = {"active": False}

    def _exec_sync(_self: Any, stmt: Any, _params: Any = None) -> SQLResult:
        sql_text = str(stmt)
        if "current_schema()" in sql_text:
            return SQLResult(data=[{"schema_name": "public"}])
        if "pg_try_advisory_lock" in sql_text:
            tx_state["active"] = True
            events.append("lock")
            return SQLResult(data=[{"acquired": True}])
        if "pg_advisory_unlock" in sql_text:
            events.append("unlock")
            if unlock_raises:
                raise RuntimeError("unlock socket failure")
        return SQLResult()

    async def _exec_async(_self: Any, stmt: Any, _params: Any = None) -> SQLResult:
        return _exec_sync(_self, stmt, _params)

    def _rollback_sync(_self: Any) -> None:
        events.append("rollback")
        tx_state["active"] = False

    async def _rollback_async(_self: Any) -> None:
        _rollback_sync(_self)

    pg_cls = type(
        "_PgUnwindDriver",
        (_IdleTransactionProbes,),
        {
            "dialect": "postgres",
            "execute": _exec_async if is_async else _exec_sync,
            "rollback": _rollback_async if is_async else _rollback_sync,
            "_connection_in_transaction": lambda _self: tx_state["active"],
        },
    )
    driver: Any = pg_cls()

    with pytest.raises(ValueError, match="migration statement error"):
        if is_async:
            async with AsyncMigrationTracker().acquire_lock(driver):
                raise ValueError("migration statement error")
        else:
            with SyncMigrationTracker().acquire_lock(driver):
                raise ValueError("migration statement error")

    assert events == ["lock", "rollback", "unlock"]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_sqlite_migration_lock_persists_across_ensure_tracking_table_and_steps(
    tmp_path: Path, is_async: bool
) -> None:
    """SQLite BEGIN IMMEDIATE stays held across ensure_tracking_table, migrations, and partial-failure savepoints."""
    db_path = tmp_path / "locked_mig.db"
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    probe_file = tmp_path / "probe.txt"

    (migrations_dir / "0001_good.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items_one (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    (migrations_dir / "0002_probe.py").write_text(
        f"""import sqlite3
from pathlib import Path

def up(context=None):
    conn = sqlite3.connect({str(db_path)!r}, timeout=0.01)
    try:
        try:
            conn.execute("BEGIN IMMEDIATE")
            Path({str(probe_file)!r}).write_text("unlocked", encoding="utf-8")
        except sqlite3.OperationalError:
            Path({str(probe_file)!r}).write_text("locked", encoding="utf-8")
    finally:
        conn.close()
    return ["CREATE TABLE items_two (id INTEGER PRIMARY KEY);"]
""",
        encoding="utf-8",
    )
    (migrations_dir / "0003_bad.sql").write_text(
        "-- name: migrate-0003-up\nINSERT INTO nonexistent_table VALUES (1);\n", encoding="utf-8"
    )

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_async = AsyncMigrationCommands(cfg_async)
        orig_ensure_async = cmds_async.tracker.ensure_tracking_table

        async def _check_after_ensure_async(driver: Any) -> None:
            await orig_ensure_async(driver)
            assert driver._connection_in_transaction() is True
            probe_conn = sqlite3.connect(str(db_path), timeout=0.01)
            try:
                with pytest.raises(sqlite3.OperationalError):
                    probe_conn.execute("BEGIN IMMEDIATE")
            finally:
                probe_conn.close()

        cmds_async.tracker.ensure_tracking_table = _check_after_ensure_async
        try:
            with pytest.raises(MigrationError):
                await cmds_async.upgrade(echo=False)
            assert probe_file.read_text(encoding="utf-8") == "locked"
            async with cfg_async.provide_session() as verify_driver:
                tables = {
                    row["name"]
                    for row in await verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
                applied_rows = await verify_driver.select(
                    "SELECT version_num FROM ddl_migrations ORDER BY execution_sequence"
                )
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_sync = SyncMigrationCommands(cfg_sync)
        orig_ensure_sync = cmds_sync.tracker.ensure_tracking_table

        def _check_after_ensure_sync(driver: Any) -> None:
            orig_ensure_sync(driver)
            assert driver._connection_in_transaction() is True
            probe_conn = sqlite3.connect(str(db_path), timeout=0.01)
            try:
                with pytest.raises(sqlite3.OperationalError):
                    probe_conn.execute("BEGIN IMMEDIATE")
            finally:
                probe_conn.close()

        cmds_sync.tracker.ensure_tracking_table = _check_after_ensure_sync
        try:
            with pytest.raises(MigrationError):
                cmds_sync.upgrade(echo=False)
            assert probe_file.read_text(encoding="utf-8") == "locked"
            with cfg_sync.provide_session() as verify_driver:
                tables = {
                    row["name"] for row in verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
                applied_rows = verify_driver.select(
                    "SELECT version_num FROM ddl_migrations ORDER BY execution_sequence"
                )
        finally:
            cfg_sync.close_pool()

    assert {"items_one", "items_two"}.issubset(tables)
    assert [row["version_num"] for row in applied_rows] == ["0001", "0002"]

    post_conn = sqlite3.connect(str(db_path), timeout=0.5)
    try:
        post_conn.execute("BEGIN IMMEDIATE")
        post_conn.rollback()
    finally:
        post_conn.close()


class _SyntheticMssqlLockError(Exception):
    number: int

    def __init__(self, message: str, number: int = 51000) -> None:
        super().__init__(message)
        self.number = number


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("is_async", "stmt_config", "map_exception"),
    [
        (False, StatementConfig(dialect="tsql"), mssql_python_map_exception),
        (False, mssql_python_statement_config, mssql_python_map_exception),
        (False, pymssql_statement_config, pymssql_map_exception),
        (True, StatementConfig(dialect="tsql"), mssql_python_map_exception),
        (True, mssql_python_statement_config, mssql_python_map_exception),
        (True, pymssql_statement_config, pymssql_map_exception),
    ],
    ids=["sync-tsql", "sync-mssql-python", "sync-pymssql", "async-tsql", "async-mssql-python", "async-pymssql"],
)
async def test_mssql_acquire_lock_compiles_with_tsql_configs_and_translates_mapped_51000_error(
    is_async: bool, stmt_config: StatementConfig, map_exception: Any
) -> None:
    """SQL Server lock acquisition compiles cleanly under T-SQL configs and maps error 51000 to MigrationError."""
    tracker = SyncMigrationTracker()
    compiled_sql, compiled_params = SQL(
        tracker._MSSQL_ACQUIRE_LOCK_SQL,
        {"lock_name": "sqlspec_mig_ddl_migrations", "timeout_ms": 5000},
        statement_config=stmt_config,
    ).compile()

    assert "sp_getapplock" in compiled_sql
    assert "@sqlspec_res" in compiled_sql
    if isinstance(compiled_params, dict):
        assert compiled_params == {"lock_name": "sqlspec_mig_ddl_migrations", "timeout_ms": 5000}
    else:
        assert list(compiled_params) == ["sqlspec_mig_ddl_migrations", 5000]

    mapped_exc = map_exception(_SyntheticMssqlLockError("Migration lock acquisition failed", number=51000))
    assert isinstance(mapped_exc, SQLSpecError)
    assert "Migration lock acquisition failed" in str(mapped_exc)

    def _raise_sync(_self: Any, _stmt: Any, _params: Any = None) -> SQLResult:
        raise mapped_exc

    async def _raise_async(_self: Any, _stmt: Any, _params: Any = None) -> SQLResult:
        raise mapped_exc

    mssql_cls = type(
        "_MappedThrowMssqlDriver", (), {"dialect": "tsql", "execute": _raise_async if is_async else _raise_sync}
    )
    driver: Any = mssql_cls()

    with pytest.raises(MigrationError, match="Failed to acquire SQL Server migration lock"):
        if is_async:
            async with AsyncMigrationTracker().acquire_lock(driver, timeout_seconds=2):
                pass
        else:
            with SyncMigrationTracker().acquire_lock(driver, timeout_seconds=2):
                pass


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("is_async", "simulate_schema_error"),
    [(False, False), (False, True), (True, False), (True, True)],
    ids=["sync-schema-upgrade", "sync-schema-rollback", "async-schema-upgrade", "async-schema-rollback"],
)
async def test_sqlite_locked_schema_migration_and_rollback_keep_outer_write_lock(
    tmp_path: Path, is_async: bool, simulate_schema_error: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQLite tracker schema savepoints add missing columns or roll back errors without losing BEGIN IMMEDIATE."""
    db_path = tmp_path / f"locked_schema_{is_async}_{simulate_schema_error}.db"
    seed_conn = sqlite3.connect(str(db_path))
    try:
        seed_conn.execute(
            """
            CREATE TABLE ddl_migrations (
                version_num TEXT PRIMARY KEY,
                version_type TEXT,
                execution_sequence INTEGER,
                description TEXT,
                applied_at TIMESTAMP,
                execution_time_ms INTEGER,
                checksum TEXT,
                applied_by TEXT
            )
            """
        )
        seed_conn.commit()
    finally:
        seed_conn.close()

    migrations_dir = tmp_path / f"migrations_schema_{is_async}_{simulate_schema_error}"
    migrations_dir.mkdir()
    (migrations_dir / "0001_first.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE locked_items (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )

    def _raise_schema_target() -> Any:
        msg = "simulated tracking schema error"
        raise RuntimeError(msg)

    lock_checks: list[bool] = []

    def _assert_write_lock_held() -> None:
        probe_conn = sqlite3.connect(str(db_path), timeout=0.01)
        try:
            with pytest.raises(sqlite3.OperationalError):
                probe_conn.execute("BEGIN IMMEDIATE")
            lock_checks.append(True)
        finally:
            probe_conn.close()

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_async = AsyncMigrationCommands(cfg_async)
        orig_migrate_async = cmds_async.tracker._migrate_schema_if_needed

        async def _wrapped_migrate_async(driver: Any) -> None:
            await orig_migrate_async(driver)
            assert driver._connection_in_transaction() is True
            _assert_write_lock_held()

        monkeypatch.setattr(cmds_async.tracker, "_migrate_schema_if_needed", _wrapped_migrate_async)
        if simulate_schema_error:
            monkeypatch.setattr(cmds_async.tracker, "_tracking_schema_target", _raise_schema_target)
        try:
            await cmds_async.upgrade(echo=False)
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_sync = SyncMigrationCommands(cfg_sync)
        orig_migrate_sync = cmds_sync.tracker._migrate_schema_if_needed

        def _wrapped_migrate_sync(driver: Any) -> None:
            orig_migrate_sync(driver)
            assert driver._connection_in_transaction() is True
            _assert_write_lock_held()

        monkeypatch.setattr(cmds_sync.tracker, "_migrate_schema_if_needed", _wrapped_migrate_sync)
        if simulate_schema_error:
            monkeypatch.setattr(cmds_sync.tracker, "_tracking_schema_target", _raise_schema_target)
        try:
            cmds_sync.upgrade(echo=False)
        finally:
            cfg_sync.close_pool()

    assert lock_checks == [True]
    inspect_conn = sqlite3.connect(str(db_path))
    try:
        cols = {row[1] for row in inspect_conn.execute("PRAGMA table_info(ddl_migrations)").fetchall()}
        applied = [
            row[0]
            for row in inspect_conn.execute("SELECT version_num FROM ddl_migrations ORDER BY version_num").fetchall()
        ]
    finally:
        inspect_conn.close()
    assert ("replaces" in cols) is (not simulate_schema_error)
    assert applied == ["0001"]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_sqlite_locked_downgrade_persists_completed_steps_on_partial_failure(
    tmp_path: Path, is_async: bool
) -> None:
    """SQLite downgrade commits completed step reverts via savepoint recovery when a later step fails."""
    db_path = tmp_path / f"locked_downgrade_{is_async}.db"
    migrations_dir = tmp_path / f"migrations_downgrade_{is_async}"
    migrations_dir.mkdir()
    (migrations_dir / "0001_one.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE step_one (id INTEGER PRIMARY KEY);\n"
        "-- name: migrate-0001-down\nDROP TABLE step_one;\n",
        encoding="utf-8",
    )
    (migrations_dir / "0002_two.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE step_two (id INTEGER PRIMARY KEY);\n"
        "-- name: migrate-0002-down\nDROP TABLE nonexistent_step_two_target;\n",
        encoding="utf-8",
    )
    (migrations_dir / "0003_three.sql").write_text(
        "-- name: migrate-0003-up\nCREATE TABLE step_three (id INTEGER PRIMARY KEY);\n"
        "-- name: migrate-0003-down\nDROP TABLE step_three;\n",
        encoding="utf-8",
    )

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_async = AsyncMigrationCommands(cfg_async)
        try:
            await cmds_async.upgrade(echo=False)
            with pytest.raises(MigrationError):
                await cmds_async.downgrade("0001", echo=False)
            async with cfg_async.provide_session() as verify_driver:
                tables = {
                    row["name"]
                    for row in await verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
                applied_rows = await verify_driver.select(
                    "SELECT version_num FROM ddl_migrations ORDER BY execution_sequence"
                )
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_sync = SyncMigrationCommands(cfg_sync)
        try:
            cmds_sync.upgrade(echo=False)
            with pytest.raises(MigrationError):
                cmds_sync.downgrade("0001", echo=False)
            with cfg_sync.provide_session() as verify_driver:
                tables = {
                    row["name"] for row in verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
                applied_rows = verify_driver.select(
                    "SELECT version_num FROM ddl_migrations ORDER BY execution_sequence"
                )
        finally:
            cfg_sync.close_pool()

    assert "step_two" in tables
    assert "step_three" not in tables
    assert [row["version_num"] for row in applied_rows] == ["0001", "0002"]

    post_conn = sqlite3.connect(str(db_path), timeout=0.5)
    try:
        post_conn.execute("BEGIN IMMEDIATE")
        post_conn.rollback()
    finally:
        post_conn.close()


def test_tracker_lock_backend_kind_skips_instance_slots_and_preserves_unique_long_keys() -> None:
    """Bridge drivers with slotted instance dialects stay excluded and long version table lock keys do not collide."""

    class _InstanceDialectDriver:
        __slots__ = ("dialect",)

        def __init__(self, dialect: str) -> None:
            self.dialect = dialect

    assert SyncMigrationTracker._resolve_lock_backend(_InstanceDialectDriver("sqlite")) == ""
    assert SyncMigrationTracker._resolve_lock_backend(object()) == ""

    prefix = "tenant_organization_billing_schema.custom_ddl_migrations_"
    tracker_a = SyncMigrationTracker(version_table_name=f"{prefix}v1")
    tracker_b = SyncMigrationTracker(version_table_name=f"{prefix}v2")
    name_a, id_a = tracker_a._migration_lock_key()
    name_b, id_b = tracker_b._migration_lock_key()
    assert len(name_a) <= 64
    assert len(name_b) <= 64
    assert name_a != name_b
    assert id_a != id_b


@pytest.mark.anyio
@pytest.mark.parametrize(("is_async", "locked"), [(False, True), (False, False), (True, True), (True, False)])
async def test_tracker_migrate_schema_cleans_up_savepoint_and_tx_on_cancellation(
    is_async: bool, locked: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """BaseException interrupts roll back and release schema savepoints before propagating."""
    events: list[tuple[str, str | None]] = []

    class _Driver:
        def create_savepoint(self, name: str) -> None:
            events.append(("create_sp", name))

        def rollback_to_savepoint(self, name: str) -> None:
            events.append(("rollback_sp", name))

        def release_savepoint(self, name: str) -> None:
            events.append(("release_sp", name))

        def rollback(self) -> None:
            events.append(("rollback", None))

    class _AsyncDriver:
        async def create_savepoint(self, name: str) -> None:
            events.append(("create_sp", name))

        async def rollback_to_savepoint(self, name: str) -> None:
            events.append(("rollback_sp", name))

        async def release_savepoint(self, name: str) -> None:
            events.append(("release_sp", name))

        async def rollback(self) -> None:
            events.append(("rollback", None))

    def _interrupt_sync(*_args: Any, **_kwargs: Any) -> Any:
        raise KeyboardInterrupt

    async def _interrupt_async(*_args: Any, **_kwargs: Any) -> Any:
        raise asyncio.CancelledError

    if is_async:
        tracker_async = AsyncMigrationTracker()
        driver_async = _AsyncDriver()
        if locked:
            tracker_async._sqlite_lock_owners.add(id(driver_async))
        monkeypatch.setattr("sqlspec.migrations.tracker.ensure_schema_async", _interrupt_async)
        with pytest.raises(asyncio.CancelledError):
            await tracker_async._migrate_schema_if_needed(cast("Any", driver_async))
    else:
        tracker_sync = SyncMigrationTracker()
        driver_sync = _Driver()
        if locked:
            tracker_sync._sqlite_lock_owners.add(id(driver_sync))
        monkeypatch.setattr("sqlspec.migrations.tracker.ensure_schema_sync", _interrupt_sync)
        with pytest.raises(KeyboardInterrupt):
            tracker_sync._migrate_schema_if_needed(cast("Any", driver_sync))

    if locked:
        assert events == [
            ("create_sp", "sqlspec_tracker_schema"),
            ("rollback_sp", "sqlspec_tracker_schema"),
            ("release_sp", "sqlspec_tracker_schema"),
        ]
    else:
        assert events == [("rollback", None)]


@pytest.mark.anyio
@pytest.mark.parametrize("dialect", ["postgres", "mysql", "mssql", "sqlite"])
async def test_async_acquire_lock_uses_transaction_open_and_unlocks_on_cancellation(dialect: str) -> None:
    """Async lock context manager consults the awaited transaction probe and releases locks on CancelledError."""
    events: list[str] = []
    open_tx = {"active": False}

    class _AsyncLockDriver(_IdleTransactionProbes):
        dialect = ""

        async def _connection_in_transaction_async(self) -> bool:
            events.append("tx_open")
            return open_tx["active"]

        async def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
            sql_text = str(stmt)
            events.append(f"exec:{sql_text}")
            if "current_schema()" in sql_text:
                return SQLResult(data=[{"schema_name": "public"}])
            if "pg_try_advisory_lock" in sql_text:
                open_tx["active"] = True
                return SQLResult(data=[{"acquired": True}])
            if sql_text == "BEGIN IMMEDIATE":
                open_tx["active"] = True
            if "sp_getapplock" in sql_text:
                return SQLResult(data=[{"res": 0}])
            return SQLResult()

        async def select_value(self, stmt: Any, _params: Any = None) -> int:
            events.append(f"select:{stmt}")
            return 1

        async def rollback(self) -> None:
            events.append("rollback")
            open_tx["active"] = False

        async def commit(self) -> None:
            events.append("commit")
            open_tx["active"] = False

    driver_cls = type(f"_Async{dialect.title()}LockDriver", (_AsyncLockDriver,), {"dialect": dialect})
    driver: Any = driver_cls()
    tracker = AsyncMigrationTracker(version_table_name="ddl_migrations")

    with pytest.raises(asyncio.CancelledError):
        async with tracker.acquire_lock(driver):
            raise asyncio.CancelledError

    assert tracker.holds_transaction_scoped_lock(driver) is False
    if dialect == "postgres":
        assert "tx_open" in events
        assert "rollback" in events
        assert any("pg_advisory_unlock" in ev for ev in events)
        assert events.index("rollback") < next(i for i, ev in enumerate(events) if "pg_advisory_unlock" in ev)
    elif dialect == "mysql":
        assert any("RELEASE_LOCK" in ev for ev in events)
    elif dialect == "mssql":
        assert any("sp_releaseapplock" in ev for ev in events)
    else:
        assert "tx_open" in events
        assert "rollback" in events


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
async def test_lock_context_chains_commit_error_over_step_error(tmp_path: Path, is_async: bool) -> None:
    """Savepoint recovery commit failures chain the original step error as __cause__."""
    step_error = RuntimeError("step failure")
    commit_error = OSError("commit failure")
    tx_state = {"active": False}

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(tmp_path / "chain_async.db")},
            migration_config={"script_location": str(tmp_path / "mig_async")},
        )
        cmds_async = AsyncMigrationCommands(cfg_async)

        class _AsyncCommitFailDriver(_IdleTransactionProbes):
            dialect = "sqlite"

            async def _connection_in_transaction_async(self) -> bool:
                return tx_state["active"]

            async def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
                if str(stmt) == "BEGIN IMMEDIATE":
                    tx_state["active"] = True
                return SQLResult()

            async def commit(self) -> None:
                raise commit_error

            async def rollback(self) -> None:
                tx_state["active"] = False

        driver_async: Any = _AsyncCommitFailDriver()
        try:
            with pytest.raises(OSError, match="commit failure") as exc_info:
                async with cmds_async._hold_migration_lock(driver_async):
                    cmds_async.runner._savepoint_recovered_drivers.add(id(driver_async))
                    raise step_error
            assert exc_info.value.__cause__ is step_error
        finally:
            await cfg_async.close_pool()
        return

    cfg_sync = SqliteConfig(
        connection_config={"database": str(tmp_path / "chain_sync.db")},
        migration_config={"script_location": str(tmp_path / "mig_sync")},
    )
    cmds_sync = SyncMigrationCommands(cfg_sync)

    class _SyncCommitFailDriver(_IdleTransactionProbes):
        dialect = "sqlite"

        def _connection_in_transaction(self) -> bool:
            return tx_state["active"]

        def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
            if str(stmt) == "BEGIN IMMEDIATE":
                tx_state["active"] = True
            return SQLResult()

        def commit(self) -> None:
            raise commit_error

        def rollback(self) -> None:
            tx_state["active"] = False

    driver_sync: Any = _SyncCommitFailDriver()
    try:
        with pytest.raises(OSError, match="commit failure") as exc_info:
            with cmds_sync._hold_migration_lock(driver_sync):
                cmds_sync.runner._savepoint_recovered_drivers.add(id(driver_sync))
                raise step_error
        assert exc_info.value.__cause__ is step_error
    finally:
        cfg_sync.close_pool()


@pytest.mark.anyio
@pytest.mark.parametrize("backend", ["postgres", "sqlite"])
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_lock_exit_tx_probe_failure_preserves_caller_error_and_unlocks(backend: str, is_async: bool) -> None:
    """Failing transaction-state checks during error unwind must not mask the primary error or skip unlock."""
    executed: list[str] = []
    probe_state = {"fail": False}

    if is_async:
        async_tracker = AsyncMigrationTracker()

        class _BrokenAsyncDriver(_IdleTransactionProbes):
            dialect = backend

            async def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
                sql_text = str(stmt)
                executed.append(sql_text)
                if "current_schema()" in sql_text:
                    return SQLResult(data=[{"schema_name": "public"}])
                if "pg_try_advisory_lock" in sql_text:
                    return SQLResult(data=[{"acquired": True}])
                return SQLResult()

            async def rollback(self) -> None:
                raise AssertionError("rollback should not run when tx probe fails")

            async def _connection_in_transaction_async(self) -> bool:
                if probe_state["fail"]:
                    raise RuntimeError("tx probe boom")
                return False

        driver_async: Any = _BrokenAsyncDriver()
        with pytest.raises(ValueError, match="caller boom"):
            async with async_tracker.acquire_lock(driver_async):
                probe_state["fail"] = True
                raise ValueError("caller boom")
        if backend == "postgres":
            assert any("pg_advisory_unlock" in sql for sql in executed)
        else:
            assert not async_tracker.holds_transaction_scoped_lock(driver_async)
        return

    sync_tracker = SyncMigrationTracker()

    class _BrokenSyncDriver(_IdleTransactionProbes):
        dialect = backend

        def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
            sql_text = str(stmt)
            executed.append(sql_text)
            if "current_schema()" in sql_text:
                return SQLResult(data=[{"schema_name": "public"}])
            if "pg_try_advisory_lock" in sql_text:
                return SQLResult(data=[{"acquired": True}])
            return SQLResult()

        def rollback(self) -> None:
            raise AssertionError("rollback should not run when tx probe fails")

        def _connection_in_transaction(self) -> bool:
            if probe_state["fail"]:
                raise RuntimeError("tx probe boom")
            return False

    driver_sync: Any = _BrokenSyncDriver()
    with pytest.raises(ValueError, match="caller boom"):
        with sync_tracker.acquire_lock(driver_sync):
            probe_state["fail"] = True
            raise ValueError("caller boom")
    if backend == "postgres":
        assert any("pg_advisory_unlock" in sql for sql in executed)
    else:
        assert not sync_tracker.holds_transaction_scoped_lock(driver_sync)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_sqlite_nontransactional_failure_rolls_back_via_savepoint_and_preserves_prior_steps(
    tmp_path: Path, is_async: bool
) -> None:
    """A failing -- transactional: false migration under SQLite BEGIN IMMEDIATE must not commit partial DDL."""
    db_path = tmp_path / f"nontx_partial_{is_async}.db"
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_good.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items_good (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    (migrations_dir / "0002_nontx_bad.sql").write_text(
        "-- transactional: false\n"
        "-- name: migrate-0002-up\n"
        "CREATE TABLE partial_leak (id INTEGER PRIMARY KEY);\n"
        "THIS IS INVALID SQL;\n",
        encoding="utf-8",
    )

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_async = AsyncMigrationCommands(cfg_async)
        try:
            with pytest.raises(MigrationError):
                await cmds_async.upgrade(echo=False)
            async with cfg_async.provide_session() as verify_driver:
                tables = {
                    row["name"]
                    for row in await verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
                applied = await verify_driver.select("SELECT version_num FROM ddl_migrations")
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_sync = SyncMigrationCommands(cfg_sync)
        try:
            with pytest.raises(MigrationError):
                cmds_sync.upgrade(echo=False)
            with cfg_sync.provide_session() as verify_driver:
                tables = {
                    row["name"] for row in verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
                applied = verify_driver.select("SELECT version_num FROM ddl_migrations")
        finally:
            cfg_sync.close_pool()

    assert "items_good" in tables
    assert "partial_leak" not in tables
    assert [row["version_num"] for row in applied] == ["0001"]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_sqlite_unrecovered_savepoint_failure_rolls_back_outer_transaction(
    tmp_path: Path, is_async: bool
) -> None:
    """When step savepoint rollback fails under SQLite outer lock, _hold_migration_lock rolls back the outer tx."""
    db_path = tmp_path / f"unrecovered_{is_async}.db"
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_nontx_bad.sql").write_text(
        "-- transactional: false\n"
        "-- name: migrate-0001-up\n"
        "CREATE TABLE partial_leak (id INTEGER PRIMARY KEY);\n"
        "THIS IS INVALID SQL;\n",
        encoding="utf-8",
    )

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_async = AsyncMigrationCommands(cfg_async)

        async def _broken_savepoint_rollback_async(_driver: Any, _savepoint: str, *, schema_active: bool) -> None:
            _ = schema_active
            cmds_async.runner._unrecovered_step_drivers.add(id(_driver))

        cmds_async.runner._recover_failed_savepoint = _broken_savepoint_rollback_async
        try:
            with pytest.raises(MigrationError):
                await cmds_async.upgrade(echo=False)
            async with cfg_async.provide_session() as verify_driver:
                tables = {
                    row["name"]
                    for row in await verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_sync = SyncMigrationCommands(cfg_sync)

        def _broken_savepoint_rollback_sync(_driver: Any, _savepoint: str, *, schema_active: bool) -> None:
            _ = schema_active
            cmds_sync.runner._unrecovered_step_drivers.add(id(_driver))

        cmds_sync.runner._recover_failed_savepoint = _broken_savepoint_rollback_sync
        try:
            with pytest.raises(MigrationError):
                cmds_sync.upgrade(echo=False)
            with cfg_sync.provide_session() as verify_driver:
                tables = {
                    row["name"] for row in verify_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
                }
        finally:
            cfg_sync.close_pool()

    assert "partial_leak" not in tables


@pytest.mark.parametrize(
    ("driver_kind", "dialect", "expected_backend", "expected_lock_sql"),
    [
        ("adbc", "postgres", "postgres", "pg_try_advisory_lock"),
        ("adbc", "mysql", "mysql", "GET_LOCK"),
        ("adbc", "tsql", "mssql", "sp_getapplock"),
        ("adbc", "sqlite", "lease", None),
        ("adbc", "cockroachdb", "lease", None),
        ("arrow_odbc", "postgres", "postgres", "pg_try_advisory_lock"),
        ("arrow_odbc", "mysql", "mysql", "GET_LOCK"),
        ("arrow_odbc", "tsql", "mssql", "sp_getapplock"),
        ("arrow_odbc", "sqlite", "lease", None),
    ],
)
def test_bridge_driver_migration_advisory_lock_classification_and_sqlite_exclusion(
    driver_kind: str,
    dialect: str,
    expected_backend: str,
    expected_lock_sql: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bridge drivers acquire advisory locks for postgres/mysql/mssql while excluding sqlite and cockroachdb."""
    executed: list[str] = []
    tracker = SyncMigrationTracker()

    if driver_kind == "adbc":
        driver: Any = AdbcDriver(cast("Any", object()), dialect=dialect)
    else:
        if _ArrowOdbcDriver is None:
            pytest.skip("arrow_odbc native library unavailable")
        dbms_names = {"postgres": "PostgreSQL", "mysql": "MySQL", "tsql": "Microsoft SQL Server", "sqlite": "SQLite"}
        driver = _ArrowOdbcDriver(
            cast("Any", object()),
            statement_config=StatementConfig(dialect=dialect),
            driver_features={"dbms_name": dbms_names[dialect]},
        )

    assert tracker._resolve_lock_backend(driver) == expected_backend
    if expected_backend == "lease":
        return

    def _capture_execute(_self: Any, stmt: Any, _params: Any = None) -> SQLResult:
        sql_text = str(stmt)
        executed.append(sql_text)
        if "current_schema()" in sql_text:
            return SQLResult(data=[{"schema_name": "public"}])
        if "pg_try_advisory_lock" in sql_text:
            return SQLResult(data=[{"acquired": True}])
        if "GET_LOCK" in sql_text:
            return SQLResult(data=[{"acquired": 1}])
        if "sp_getapplock" in sql_text:
            return SQLResult(data=[{"res": 0}])
        return SQLResult()

    def _capture_select_value(_self: Any, stmt: Any, _params: Any = None) -> int:
        executed.append(str(stmt))
        return 1

    monkeypatch.setattr(type(driver), "execute", _capture_execute)
    monkeypatch.setattr(type(driver), "select_value", _capture_select_value)

    with tracker.acquire_lock(driver):
        pass

    if expected_lock_sql is None:
        assert executed == []
        assert not tracker.holds_transaction_scoped_lock(driver)
    else:
        assert any(expected_lock_sql in sql for sql in executed)


def test_adbc_postgres_lock_error_unwind_rolls_back_implicit_transaction(monkeypatch: pytest.MonkeyPatch) -> None:
    """PostgreSQL advisory lock exit on AdbcDriver rolls back active implicit transactions before unlock."""
    events: list[str] = []
    driver = AdbcDriver(cast("Any", _FakeAdbcConnection()), dialect="postgres")
    driver._transaction_active = False
    assert driver._has_implicit_transaction() is True

    def _capture_execute(_self: Any, stmt: Any, _params: Any = None) -> SQLResult:
        sql_text = str(stmt)
        events.append(f"execute:{sql_text}")
        if "current_schema()" in sql_text:
            return SQLResult(data=[{"schema_name": "public"}])
        if "pg_try_advisory_lock" in sql_text:
            return SQLResult(data=[{"acquired": True}])
        return SQLResult()

    monkeypatch.setattr(AdbcDriver, "execute", _capture_execute)
    monkeypatch.setattr(AdbcDriver, "rollback", lambda _self: events.append("rollback"))

    tracker = SyncMigrationTracker()
    with pytest.raises(RuntimeError, match="step failed"):
        with tracker.acquire_lock(driver):
            raise RuntimeError("step failed")

    assert any(item == "rollback" for item in events)
    assert events.index("rollback") < next(i for i, item in enumerate(events) if "pg_advisory_unlock" in item)


@pytest.mark.parametrize(
    ("version_table_name", "version_table_schema", "should_raise", "expected_table"),
    [
        ("audit.ddl_migrations", "public", True, ""),
        ('"Audit".ddl_migrations', "public", True, ""),
        ("Sales.ddl_migrations", "sales", False, "sales.ddl_migrations"),
        ('"Sales".ddl_migrations', "sales", True, ""),
        ("Sales.ddl_migrations", '"sales"', True, ""),
        ("audit.ddl_migrations", "audit", False, "audit.ddl_migrations"),
        ('"Audit"."DdlMigrations"', "Audit", False, '"Audit"."DdlMigrations"'),
        ("audit.ddl_migrations", None, False, "audit.ddl_migrations"),
        ("audit.ddl_migrations", "   ", False, "audit.ddl_migrations"),
    ],
)
def test_tracker_rejects_conflicting_embedded_and_explicit_version_table_schemas(
    version_table_name: str, version_table_schema: str | None, should_raise: bool, expected_table: str
) -> None:
    """Conflicting schema prefixes between version_table_name and version_table_schema raise MigrationError."""
    if should_raise:
        with pytest.raises(MigrationError, match="Conflicting migration version table schemas"):
            SyncMigrationTracker(version_table_name=version_table_name, version_table_schema=version_table_schema)
        return
    tracker = SyncMigrationTracker(version_table_name=version_table_name, version_table_schema=version_table_schema)
    assert tracker.version_table == expected_table


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("probe_rows", "expected_error_match"),
    [
        ([], None),
        ([{"relkind": "r", "has_user_triggers": False}], None),
        ([{"relkind": "p", "has_user_triggers": False}], None),
        ([{"relkind": "v", "has_user_triggers": False}], "ordinary or partitioned table"),
        ([{"relkind": "f", "has_user_triggers": False}], "ordinary or partitioned table"),
        ([{"relkind": "r", "has_user_triggers": True}], "non-internal triggers"),
    ],
    ids=["absent", "ordinary-table", "partitioned-table", "view", "foreign-table", "user-trigger"],
)
async def test_postgres_ensure_tracking_table_validates_relation_kind_and_triggers(
    is_async: bool, probe_rows: list[dict[str, Any]], expected_error_match: str | None
) -> None:
    """PostgreSQL ensure_tracking_table validates pre-existing relation kind and trigger state."""

    def _exec_probe(stmt: Any) -> SQLResult:
        sql_text = str(stmt)
        if "current_schema()" in sql_text:
            return SQLResult(data=[{"schema_name": "public"}])
        if "pg_catalog.pg_class" in sql_text:
            return SQLResult(data=probe_rows)
        return SQLResult()

    if is_async:
        tracker_async = AsyncMigrationTracker()
        cols = [{"column_name": col.name} for col in tracker_async._tracking_table_ddl().columns]

        class _PgAsyncProbeDriver:
            dialect = "postgres"
            driver_features = {"autocommit": True}
            data_dictionary = _AsyncColumnSpy(cols)

            async def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
                return _exec_probe(stmt)

            async def commit(self) -> None:
                return None

        driver_async: Any = _PgAsyncProbeDriver()
        if expected_error_match is not None:
            with pytest.raises(MigrationError, match=expected_error_match):
                await tracker_async.ensure_tracking_table(driver_async)
            return
        await tracker_async.ensure_tracking_table(driver_async)
        return

    tracker_sync = SyncMigrationTracker()
    cols = [{"column_name": col.name} for col in tracker_sync._tracking_table_ddl().columns]

    class _PgSyncProbeDriver:
        dialect = "postgres"
        driver_features = {"autocommit": True}
        data_dictionary = _SyncColumnSpy(cols)

        def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
            return _exec_probe(stmt)

        def commit(self) -> None:
            return None

    driver_sync: Any = _PgSyncProbeDriver()
    if expected_error_match is not None:
        with pytest.raises(MigrationError, match=expected_error_match):
            tracker_sync.ensure_tracking_table(driver_sync)
        return
    tracker_sync.ensure_tracking_table(driver_sync)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_postgres_acquire_lock_retries_until_acquired(is_async: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    """PostgreSQL acquire_lock polls pg_try_advisory_lock until lock ownership succeeds."""
    outcomes = iter([False, False, True])
    executed: list[str] = []
    sleeps: list[float] = []

    def _next_result(sql_text: str) -> SQLResult:
        executed.append(sql_text)
        if "current_schema()" in sql_text:
            return SQLResult(data=[{"schema_name": "public"}])
        if "pg_try_advisory_lock" in sql_text:
            return SQLResult(data=[{"acquired": next(outcomes)}])
        return SQLResult()

    clock = iter([0.0, 0.01, 0.02])
    monkeypatch.setattr("sqlspec.migrations.tracker._monotonic", lambda: next(clock))
    monkeypatch.setattr("sqlspec.migrations.tracker._sleep", lambda duration: sleeps.append(duration))

    async def _async_sleep(duration: float) -> None:
        sleeps.append(duration)

    monkeypatch.setattr("sqlspec.migrations.tracker._async_sleep", _async_sleep)

    if is_async:

        class _RetryAsyncDriver:
            dialect = "postgres"

            async def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
                return _next_result(str(stmt))

            async def _connection_in_transaction_async(self) -> bool:
                return False

        driver_async: Any = _RetryAsyncDriver()
        async with AsyncMigrationTracker().acquire_lock(driver_async, timeout_seconds=1):
            pass
    else:

        class _RetrySyncDriver:
            dialect = "postgres"

            def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
                return _next_result(str(stmt))

            def _connection_in_transaction(self) -> bool:
                return False

        driver_sync: Any = _RetrySyncDriver()
        with SyncMigrationTracker().acquire_lock(driver_sync, timeout_seconds=1):
            pass

    assert sum("pg_try_advisory_lock" in sql for sql in executed) == 3
    assert any("pg_advisory_unlock" in sql for sql in executed)
    assert len(sleeps) == 2


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("timeout_seconds", [0, 2], ids=["zero-timeout", "positive-timeout"])
async def test_postgres_acquire_lock_timeout_raises_migration_error(
    is_async: bool, timeout_seconds: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PostgreSQL acquire_lock raises MigrationError when pg_try_advisory_lock never succeeds before deadline."""
    executed: list[str] = []
    clock_ticks = iter([10.0, 10.5, 12.5])

    monkeypatch.setattr("sqlspec.migrations.tracker._monotonic", lambda: next(clock_ticks, 99.0))
    monkeypatch.setattr("sqlspec.migrations.tracker._sleep", lambda _duration: None)

    async def _async_sleep(_duration: float) -> None:
        return None

    monkeypatch.setattr("sqlspec.migrations.tracker._async_sleep", _async_sleep)

    if is_async:

        class _BusyAsyncDriver:
            dialect = "postgres"

            async def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
                executed.append(str(stmt))
                return SQLResult(data=[{"acquired": False}])

            async def _connection_in_transaction_async(self) -> bool:
                return False

        driver_async: Any = _BusyAsyncDriver()
        with pytest.raises(MigrationError, match="Failed to acquire PostgreSQL migration lock"):
            async with AsyncMigrationTracker().acquire_lock(driver_async, timeout_seconds=timeout_seconds):
                pass
    else:

        class _BusySyncDriver:
            dialect = "postgres"

            def execute(self, stmt: Any, _params: Any = None) -> SQLResult:
                executed.append(str(stmt))
                return SQLResult(data=[{"acquired": False}])

            def _connection_in_transaction(self) -> bool:
                return False

        driver_sync: Any = _BusySyncDriver()
        with pytest.raises(MigrationError, match="Failed to acquire PostgreSQL migration lock"):
            with SyncMigrationTracker().acquire_lock(driver_sync, timeout_seconds=timeout_seconds):
                pass

    expected_attempts = 1 if timeout_seconds == 0 else 2
    assert sum("pg_try_advisory_lock" in sql for sql in executed) == expected_attempts
    assert not any("pg_advisory_unlock" in sql for sql in executed)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_tracker_migrates_missing_down_checksum_column(tmp_path: Path, is_async: bool) -> None:
    """Tracker self-healing adds down_checksum when existing tracking tables predate it."""
    db_path = tmp_path / f"legacy_{'async' if is_async else 'sync'}.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "CREATE TABLE ddl_migrations ("
            "version_num VARCHAR(32) PRIMARY KEY, "
            "version_type VARCHAR(16), "
            "execution_sequence INTEGER, "
            "description TEXT, "
            "applied_at TIMESTAMP, "
            "execution_time_ms INTEGER, "
            "checksum VARCHAR(64), "
            "applied_by VARCHAR(255), "
            "replaces VARCHAR(255))"
        )

    if is_async:
        config_async = AiosqliteConfig(connection_config={"database": str(db_path)})
        try:
            async with config_async.provide_session() as driver_async:
                await AsyncMigrationTracker().ensure_tracking_table(driver_async)
        finally:
            await config_async.close_pool()
    else:
        config_sync = SqliteConfig(connection_config={"database": str(db_path)})
        try:
            with config_sync.provide_session() as driver_sync:
                SyncMigrationTracker().ensure_tracking_table(driver_sync)
        finally:
            config_sync.close_pool()

    with sqlite3.connect(db_path) as connection:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(ddl_migrations)").fetchall()}
    assert "down_checksum" in columns


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_tracker_update_checksum_updates_down_checksum_and_description(tmp_path: Path, is_async: bool) -> None:
    """update_checksum updates checksum, down_checksum, and optional description."""
    db_path = tmp_path / f"update_{'async' if is_async else 'sync'}.db"
    if is_async:
        config_async = AiosqliteConfig(connection_config={"database": str(db_path)})
        tracker_async = AsyncMigrationTracker()
        try:
            async with config_async.provide_session() as driver_async:
                await tracker_async.ensure_tracking_table(driver_async)
                await tracker_async.record_migration(driver_async, "0001", "initial", 1, "0" * 64)
                await tracker_async.update_checksum(
                    driver_async, "0001", "a" * 64, down_checksum="b" * 64, description="updated_desc"
                )
        finally:
            await config_async.close_pool()
    else:
        config_sync = SqliteConfig(connection_config={"database": str(db_path)})
        tracker_sync = SyncMigrationTracker()
        try:
            with config_sync.provide_session() as driver_sync:
                tracker_sync.ensure_tracking_table(driver_sync)
                tracker_sync.record_migration(driver_sync, "0001", "initial", 1, "0" * 64)
                tracker_sync.update_checksum(
                    driver_sync, "0001", "a" * 64, down_checksum="b" * 64, description="updated_desc"
                )
        finally:
            config_sync.close_pool()

    with sqlite3.connect(db_path) as connection:
        row = connection.execute(
            "SELECT checksum, down_checksum, description FROM ddl_migrations WHERE version_num = '0001'"
        ).fetchone()
    assert row == ("a" * 64, "b" * 64, "updated_desc")


@pytest.mark.parametrize(
    "tracker_cls",
    [OracleSyncMigrationTracker, DatabricksSyncMigrationTracker, SnowflakeSyncMigrationTracker],
    ids=["oracle", "databricks", "snowflake"],
)
def test_explicit_column_trackers_toggle_down_checksum_in_select(
    tmp_path: Path, tracker_cls: type[SyncMigrationTracker]
) -> None:
    """Explicit-column trackers omit down_checksum on legacy tables and select it when present."""
    tracker = tracker_cls()
    assert tracker.uses_explicit_applied_columns is True

    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    sql_body = "-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n"
    (migrations_dir / "0001_init.sql").write_text(sql_body, encoding="utf-8")
    expected_checksum = MigrationChecksums.from_content(sql_body, dialect="sqlite").up

    executed_queries: list[str] = []

    class _ExplicitColumnDriver:
        dialect = "sqlite"
        driver_features: dict[str, Any] = {}
        data_dictionary = _SyncColumnSpy(
            columns=[{"column_name": "version_num"}, {"column_name": "checksum"}],
            tables=[{"table_name": tracker.version_table_name}],
        )

        def execute(self, stmt: Any, *_args: Any, **_kwargs: Any) -> SQLResult:
            executed_queries.append(str(stmt))
            return SQLResult(data=[{"version_num": "0001", "checksum": expected_checksum}])

    driver: Any = _ExplicitColumnDriver()

    tracker.get_applied_migrations(driver, include_down_checksum=True)
    with_down = executed_queries[-1]
    tracker.get_applied_migrations(driver, include_down_checksum=False)
    without_down = executed_queries[-1]

    assert "down_checksum" in with_down.lower()
    assert "down_checksum" not in without_down.lower()

    @contextmanager
    def _session_ctx() -> Iterator[Any]:
        yield driver

    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        migration_config={"script_location": str(migrations_dir), "enabled": True},
    )
    commands = SyncMigrationCommands(config)
    commands.tracker = tracker
    executed_queries.clear()
    config.provide_session = _session_ctx

    report = commands.verify(echo=False)

    assert report["valid"] is True
    assert "down_checksum" not in executed_queries[-1].lower()
