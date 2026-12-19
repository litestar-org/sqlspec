"""Registry-driven migration tracker contracts across all 10 adapters with custom trackers."""

import logging
from inspect import isawaitable
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

from sqlspec.migrations.tracker import AsyncMigrationTracker, SyncMigrationTracker
from tests.unit.adapters._contracts._registry import (
    AdapterVariantSpec,
    load_adapter_attr,
    load_adapter_module,
    migration_variants,
)

__all__ = ()

_MIGRATION_VARIANTS = migration_variants()

_TRACK_RECORD_TRACKERS: tuple[tuple[str, str], ...] = (
    ("sybase", "SybaseSyncMigrationTracker"),
    ("sqlanywhere", "SqlanywhereSyncMigrationTracker"),
    ("pymssql", "PymssqlSyncMigrationTracker"),
    ("mssql_python", "MssqlPythonSyncMigrationTracker"),
    ("oracledb", "OracleSyncMigrationTracker"),
    ("oracledb", "OracleAsyncMigrationTracker"),
)


class _FakeSyncMigrationDriver:
    """Minimal sync driver double recording migration scripts and commits."""

    def __init__(self, driver_features: dict[str, Any] | None = None) -> None:
        self.scripts: list[str] = []
        self.executed: list[Any] = []
        self.commits = 0
        self.data_dictionary = MagicMock()
        self.data_dictionary.get_columns.return_value = [
            {"column_name": "VERSION_NUM"},
            {"column_name": "VERSION_TYPE"},
            {"column_name": "EXECUTION_SEQUENCE"},
            {"column_name": "DESCRIPTION"},
            {"column_name": "APPLIED_AT"},
            {"column_name": "EXECUTION_TIME_MS"},
            {"column_name": "CHECKSUM"},
            {"column_name": "DOWN_CHECKSUM"},
            {"column_name": "APPLIED_BY"},
            {"column_name": "REPLACES"},
        ]
        if driver_features is not None:
            self.driver_features = driver_features

    def execute_script(self, statement: str) -> None:
        self.scripts.append(statement)

    def execute(self, statement: Any, *args: Any, **kwargs: Any) -> MagicMock:
        self.executed.append(statement)
        result = MagicMock()
        result.rows_affected = 1
        result.data = [{"version_num": "0001", "next_seq": 1}]
        result.get_data.return_value = [{"version_num": "0001", "next_seq": 1}]
        return result

    def select(self, _statement: Any, **_kwargs: Any) -> list[dict[str, str]]:
        return [{"column_name": "version_num"}, {"column_name": "version_type"}]

    def commit(self) -> None:
        self.commits += 1


def _make_track_driver(*, is_async: bool, rows_affected: int = 1) -> Any:
    sequence_result = MagicMock()
    sequence_result.data = [{"next_seq": 1}]
    sequence_result.rows_affected = rows_affected
    sequence_result.get_data.return_value = [{"next_seq": 1}]
    driver = MagicMock()
    if is_async:
        driver.execute = AsyncMock(return_value=sequence_result)
        driver.commit = AsyncMock()
    else:
        driver.execute.return_value = sequence_result
    return driver


def _track_operations(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.__dict__["extra_fields"]["operation"]
        for record in caplog.records
        if record.name == "sqlspec.migrations.tracker" and record.getMessage() == "migration.track"
    ]


@pytest.mark.parametrize("variant", _MIGRATION_VARIANTS, ids=lambda v: v.id)
def test_migration_tracker_inheritance_and_config_wiring(variant: AdapterVariantSpec) -> None:
    """Every adapter custom migration tracker subclasses Sync/AsyncMigrationTracker and binds to its Config."""
    assert variant.migration_tracker_class is not None
    tracker_cls = load_adapter_attr(variant.adapter, "migrations", variant.migration_tracker_class)
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)

    expected_base = AsyncMigrationTracker if variant.is_async else SyncMigrationTracker
    assert issubclass(tracker_cls, expected_base)
    assert config_cls.migration_tracker_type is tracker_cls

    default_tracker = tracker_cls()
    assert isinstance(default_tracker.version_table, str)
    assert len(default_tracker.version_table) > 0

    custom_tracker = tracker_cls(version_table_name="custom_migrations")
    assert "custom_migrations" in custom_tracker.version_table.lower()


@pytest.mark.parametrize(
    ("adapter_name", "tracker_name", "config_name"),
    [
        ("mssql_python", "MssqlPythonSyncMigrationTracker", "MssqlPythonConfig"),
        ("pymssql", "PymssqlSyncMigrationTracker", "PymssqlConfig"),
    ],
    ids=["mssql_python", "pymssql"],
)
def test_mssql_family_tsql_migration_tracker_contract(adapter_name: str, tracker_name: str, config_name: str) -> None:
    """MSSQL adapters emit idempotent T-SQL DDL, bracket-quote identifiers, and respect autocommit."""
    tracker_cls = load_adapter_attr(adapter_name, "migrations", tracker_name)
    config_cls = load_adapter_attr(adapter_name, "config", config_name)
    split_schema_and_table = load_adapter_attr(adapter_name, "core", "split_schema_and_table")

    assert config_cls.migration_tracker_type is tracker_cls
    assert split_schema_and_table("[dbo.schema].[migration.table]") == ("dbo.schema", "migration.table")

    driver = _FakeSyncMigrationDriver()
    tracker = tracker_cls(version_table_name="__migrations_test")
    tracker.ensure_tracking_table(cast("Any", driver))

    ddl = "\n".join(driver.scripts)
    assert "IF NOT EXISTS (SELECT 1 FROM sys.tables" in ddl
    assert "SCHEMA_ID('dbo')" in ddl
    assert "CREATE TABLE [__migrations_test]" in ddl
    assert "NVARCHAR(32)" in ddl
    assert "DATETIME2(6)" in ddl
    assert "TIMESTAMP" not in ddl
    assert driver.commits >= 1

    qualified = tracker_cls(version_table_name="custom.migrations")
    assert (
        qualified._add_column_statement_text("execution_sequence")
        == "ALTER TABLE [custom].[migrations] ADD [execution_sequence] INT NULL;"
    )
    assert (
        qualified._add_column_statement_text("applied_at")
        == "ALTER TABLE [custom].[migrations] ADD [applied_at] DATETIME2(6) DEFAULT SYSUTCDATETIME() NOT NULL;"
    )

    autocommit_driver = _FakeSyncMigrationDriver(driver_features={"autocommit": True})
    tracker.ensure_tracking_table(cast("Any", autocommit_driver))
    assert autocommit_driver.commits == 0


@pytest.mark.anyio
async def test_oracle_sync_and_async_migration_trackers_ddl_quoting_and_queries() -> None:
    """Oracle sync and async trackers normalize uppercase identifiers, emit ORA-00955 PL/SQL, and migrate missing columns."""
    migrations_mod = load_adapter_module("oracledb", "migrations")
    sync_tracker = migrations_mod.OracleSyncMigrationTracker(
        version_table_name="ddl_migrations", version_table_schema="app_schema"
    )
    assert sync_tracker.version_table == '"APP_SCHEMA"."DDL_MIGRATIONS"'

    create_script = sync_tracker._create_tracking_table_script()
    assert "IF SQLCODE = -955 THEN" in create_script
    assert "VARCHAR2(32) PRIMARY KEY" in create_script
    assert '"APP_SCHEMA"."DDL_MIGRATIONS"' in create_script

    assert "ALTER TABLE" in (sync_tracker._add_column_sql("replaces") or "")
    assert sync_tracker._add_column_sql("nonexistent_column") is None

    sync_driver = _FakeSyncMigrationDriver()
    sync_driver.data_dictionary.get_columns.return_value = [{"column_name": "VERSION_NUM"}]
    sync_tracker.ensure_tracking_table(cast("Any", sync_driver))
    assert len(sync_driver.scripts) == 1
    assert sync_driver.commits >= 2
    assert any("ALTER TABLE" in str(stmt) for stmt in sync_driver.executed)
    assert sync_tracker.get_current_version(cast("Any", sync_driver)) == "0001"
    applied = sync_tracker.get_applied_migrations(cast("Any", sync_driver))
    assert applied == [{"version_num": "0001", "next_seq": 1}]

    async_tracker = migrations_mod.OracleAsyncMigrationTracker(version_table_name="ddl_migrations")
    assert async_tracker.version_table == '"DDL_MIGRATIONS"'
    async_driver = MagicMock()
    async_driver.execute_script = AsyncMock(return_value=None)
    async_driver.commit = AsyncMock(return_value=None)
    async_driver.data_dictionary = MagicMock()
    async_driver.data_dictionary.get_columns = AsyncMock(return_value=[{"column_name": "VERSION_NUM"}])
    exec_result = MagicMock()
    exec_result.data = [{"version_num": "0002", "next_seq": 2}]
    exec_result.rows_affected = 1
    exec_result.get_data.return_value = [{"version_num": "0002", "next_seq": 2}]
    async_driver.execute = AsyncMock(return_value=exec_result)

    await async_tracker.ensure_tracking_table(async_driver)
    assert async_driver.execute_script.await_count == 1
    assert async_driver.commit.await_count >= 2
    assert await async_tracker.get_current_version(async_driver) == "0002"
    assert await async_tracker.get_applied_migrations(async_driver) == [{"version_num": "0002", "next_seq": 2}]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("adapter_name", "class_name"), _TRACK_RECORD_TRACKERS, ids=[name for _, name in _TRACK_RECORD_TRACKERS]
)
async def test_record_migration_emits_track_record(
    adapter_name: str, class_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Custom migration trackers emit the standard migration.track structured log on record_migration."""
    tracker = load_adapter_attr(adapter_name, "migrations", class_name)()
    driver = _make_track_driver(is_async=class_name.startswith("OracleAsync"))
    caplog.set_level(logging.DEBUG, logger="sqlspec.migrations.tracker")

    result = tracker.record_migration(driver, "0001", "init", 5, "checksum")
    if isawaitable(result):
        await result

    assert _track_operations(caplog) == ["record"]


@pytest.mark.anyio
@pytest.mark.parametrize("class_name", ["OracleSyncMigrationTracker", "OracleAsyncMigrationTracker"])
async def test_oracle_remove_and_update_version_emit_track_records(
    class_name: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Oracle migration trackers emit migration.track on remove and version_update, skipping no-op updates."""
    tracker = load_adapter_attr("oracledb", "migrations", class_name)()
    is_async = class_name.startswith("OracleAsync")

    caplog.set_level(logging.DEBUG, logger="sqlspec.migrations.tracker")
    driver_remove = _make_track_driver(is_async=is_async)
    res_remove = tracker.remove_migration(driver_remove, "0001")
    if isawaitable(res_remove):
        await res_remove
    assert _track_operations(caplog) == ["remove"]

    caplog.clear()
    caplog.set_level(logging.INFO, logger="sqlspec.migrations.tracker")
    driver_update = _make_track_driver(is_async=is_async, rows_affected=1)
    res_update = tracker.update_version_record(driver_update, "20260101000000", "0001")
    if isawaitable(res_update):
        await res_update
    assert _track_operations(caplog) == ["version_update"]

    caplog.clear()
    caplog.set_level(logging.DEBUG, logger="sqlspec.migrations.tracker")
    driver_noop = _make_track_driver(is_async=is_async, rows_affected=0)
    res_noop = tracker.update_version_record(driver_noop, "20260101000000", "0001", applied_versions={"0001"})
    if isawaitable(res_noop):
        await res_noop
    assert _track_operations(caplog) == []
