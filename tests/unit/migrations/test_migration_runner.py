"""Unit tests for SyncMigrationRunner and AsyncMigrationRunner."""

import asyncio
import gc
import json
import os
import sys
import time
import warnings
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple, cast

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.core import SQL
from sqlspec.exceptions import MigrationError
from sqlspec.loader import SQLFileLoader as CoreSQLFileLoader
from sqlspec.migrations import MigrationLoadError
from sqlspec.migrations import runner as runner_module
from sqlspec.migrations.base import ExtensionReconcilerDescriptor, LoadedMigrationMetadata
from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.loaders import SQLFileLoader as MigrationSQLFileLoader
from sqlspec.migrations.runner import AsyncMigrationRunner, SyncMigrationRunner
from sqlspec.migrations.version import parse_version
from sqlspec.observability import ObservabilityRuntime


class _RunnerConfig:
    supports_transactional_ddl = True
    supports_migration_schemas = True

    def __init__(self, migration_config: dict[str, Any]) -> None:
        self.migration_config = migration_config


class _AsyncMigrationLoader:
    async def get_up_sql(self, _file_path: Path) -> list[str]:
        return ["CREATE TABLE example (id INTEGER)"]

    async def get_down_sql(self, _file_path: Path) -> list[str]:
        return ["DROP TABLE example"]


class _StaticLoader:
    """Minimal migration loader returning configured up/down SQL or raising configured errors."""

    def __init__(
        self,
        *,
        up_sql: list[str] | None = None,
        down_sql: list[str] | None = None,
        up_error: BaseException | None = None,
        down_error: BaseException | None = None,
    ) -> None:
        self._up_sql = up_sql
        self._down_sql = down_sql
        self._up_error = up_error
        self._down_error = down_error

    async def get_up_sql(self, _file_path: Path) -> list[str] | None:
        if self._up_error is not None:
            raise self._up_error
        return self._up_sql

    async def get_down_sql(self, _file_path: Path) -> list[str] | None:
        if self._down_error is not None:
            raise self._down_error
        return self._down_sql


def _dispatch_effect(effects: dict[str, Any], name: str, *args: Any) -> Any:
    if name not in effects:
        return None
    effect = effects[name]
    if isinstance(effect, list):
        if not effect:
            return None
        current = effect.pop(0)
        if isinstance(current, BaseException):
            raise current
        if callable(current):
            return current(*args)
        return current
    if isinstance(effect, BaseException):
        raise effect
    if callable(effect):
        return effect(*args)
    return effect


class _RecordingSyncDriver:
    """Typed sync driver recorder for verifying exact transaction, schema, and savepoint call sequences."""

    def __init__(self, *, has_schema_result: bool = True, in_transaction: bool = False) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.side_effects: dict[str, Any] = {}
        self.has_schema_result = has_schema_result
        self.in_transaction = in_transaction
        self.events: list[str] = []

    def _connection_in_transaction(self) -> bool:
        return self.in_transaction

    def _has_implicit_transaction(self) -> bool:
        return False

    def record_event(self, name: str) -> None:
        self.events.append(name)

    def has_schema(self, schema: str) -> bool:
        self.calls.append(("has_schema", schema))
        if "has_schema" in self.side_effects:
            return bool(_dispatch_effect(self.side_effects, "has_schema", schema))
        return self.has_schema_result

    def begin(self) -> None:
        self.calls.append(("begin",))
        _dispatch_effect(self.side_effects, "begin")

    def commit(self) -> None:
        self.calls.append(("commit",))
        _dispatch_effect(self.side_effects, "commit")

    def rollback(self) -> None:
        self.calls.append(("rollback",))
        _dispatch_effect(self.side_effects, "rollback")

    def execute_script(self, sql: str) -> None:
        self.calls.append(("execute_script", sql))
        _dispatch_effect(self.side_effects, "execute_script", sql)

    def set_migration_session_schema(self, schema: str) -> None:
        self.calls.append(("set_migration_session_schema", schema))
        _dispatch_effect(self.side_effects, "set_migration_session_schema", schema)

    def set_migration_non_transactional_schema(self, schema: str) -> None:
        self.calls.append(("set_migration_non_transactional_schema", schema))
        _dispatch_effect(self.side_effects, "set_migration_non_transactional_schema", schema)

    def reset_migration_session_schema(self) -> None:
        self.calls.append(("reset_migration_session_schema",))
        _dispatch_effect(self.side_effects, "reset_migration_session_schema")

    def create_savepoint(self, name: str) -> None:
        self.calls.append(("create_savepoint", name))
        _dispatch_effect(self.side_effects, "create_savepoint", name)

    def rollback_to_savepoint(self, name: str) -> None:
        self.calls.append(("rollback_to_savepoint", name))
        _dispatch_effect(self.side_effects, "rollback_to_savepoint", name)

    def release_savepoint(self, name: str) -> None:
        self.calls.append(("release_savepoint", name))
        _dispatch_effect(self.side_effects, "release_savepoint", name)


class _RecordingAsyncDriver:
    """Typed async driver recorder for verifying exact transaction, schema, and savepoint call sequences."""

    def __init__(self, *, has_schema_result: bool = True, in_transaction: bool = False) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.side_effects: dict[str, Any] = {}
        self.has_schema_result = has_schema_result
        self.in_transaction = in_transaction
        self.events: list[str] = []

    def _connection_in_transaction(self) -> bool:
        return self.in_transaction

    def _has_implicit_transaction(self) -> bool:
        return False

    async def _connection_in_transaction_async(self) -> bool:
        return self.in_transaction

    def record_event(self, name: str) -> None:
        self.events.append(name)

    async def has_schema(self, schema: str) -> bool:
        self.calls.append(("has_schema", schema))
        if "has_schema" in self.side_effects:
            result = _dispatch_effect(self.side_effects, "has_schema", schema)
            if asyncio.iscoroutine(result):
                return bool(await result)
            return bool(result)
        return self.has_schema_result

    async def begin(self) -> None:
        self.calls.append(("begin",))
        result = _dispatch_effect(self.side_effects, "begin")
        if asyncio.iscoroutine(result):
            await result

    async def commit(self) -> None:
        self.calls.append(("commit",))
        result = _dispatch_effect(self.side_effects, "commit")
        if asyncio.iscoroutine(result):
            await result

    async def rollback(self) -> None:
        self.calls.append(("rollback",))
        result = _dispatch_effect(self.side_effects, "rollback")
        if asyncio.iscoroutine(result):
            await result

    async def execute_script(self, sql: str) -> None:
        self.calls.append(("execute_script", sql))
        result = _dispatch_effect(self.side_effects, "execute_script", sql)
        if asyncio.iscoroutine(result):
            await result

    async def set_migration_session_schema(self, schema: str) -> None:
        self.calls.append(("set_migration_session_schema", schema))
        result = _dispatch_effect(self.side_effects, "set_migration_session_schema", schema)
        if asyncio.iscoroutine(result):
            await result

    async def set_migration_non_transactional_schema(self, schema: str) -> None:
        self.calls.append(("set_migration_non_transactional_schema", schema))
        result = _dispatch_effect(self.side_effects, "set_migration_non_transactional_schema", schema)
        if asyncio.iscoroutine(result):
            await result

    async def reset_migration_session_schema(self) -> None:
        self.calls.append(("reset_migration_session_schema",))
        result = _dispatch_effect(self.side_effects, "reset_migration_session_schema")
        if asyncio.iscoroutine(result):
            await result

    async def create_savepoint(self, name: str) -> None:
        self.calls.append(("create_savepoint", name))
        result = _dispatch_effect(self.side_effects, "create_savepoint", name)
        if asyncio.iscoroutine(result):
            await result

    async def rollback_to_savepoint(self, name: str) -> None:
        self.calls.append(("rollback_to_savepoint", name))
        result = _dispatch_effect(self.side_effects, "rollback_to_savepoint", name)
        if asyncio.iscoroutine(result):
            await result

    async def release_savepoint(self, name: str) -> None:
        self.calls.append(("release_savepoint", name))
        result = _dispatch_effect(self.side_effects, "release_savepoint", name)
        if asyncio.iscoroutine(result):
            await result


def _migration(file_path: Path, loader: Any, schema: str | None = None) -> LoadedMigrationMetadata:
    return cast(
        "LoadedMigrationMetadata",
        {
            "version": "0001",
            "file_path": file_path,
            "loader": loader,
            "has_upgrade": True,
            "has_downgrade": True,
            "schema": schema,
        },
    )


def _sync_runner(tmp_path: Path, migration_config: dict[str, Any]) -> SyncMigrationRunner:
    context = MigrationContext(config=cast("Any", _RunnerConfig(migration_config)))
    return SyncMigrationRunner(tmp_path, {}, context, {})


def _async_runner(tmp_path: Path, migration_config: dict[str, Any]) -> AsyncMigrationRunner:
    context = MigrationContext(config=cast("Any", _RunnerConfig(migration_config)))
    return AsyncMigrationRunner(tmp_path, {}, context, {})


def _write_basic_sql(path: Path, version: str, body: str = "SELECT 1;") -> None:
    path.write_text(
        f"""
-- name: migrate-{version}-up
{body}

-- name: migrate-{version}-down
{body}
""".strip(),
        encoding="utf-8",
    )


def test_error_span_uses_one_duration_value(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Span and log metadata should share one elapsed-time measurement."""
    span_durations: list[int] = []
    log_durations: list[int] = []

    class _SpanRuntime:
        def end_migration_span(self, _span: Any, *, duration_ms: int, **_kwargs: Any) -> None:
            span_durations.append(duration_ms)

        def increment_metric(self, _name: str, _amount: float = 1.0) -> None:
            return None

    runner = SyncMigrationRunner(tmp_path, runtime=cast("Any", _SpanRuntime()))
    migration = cast("LoadedMigrationMetadata", {"version": "0001"})
    ticks = iter([10.0, 11.0])
    monkeypatch.setattr(runner_module.time, "perf_counter", lambda: next(ticks))
    monkeypatch.setattr(runner, "_log_migration_event", lambda *_a, **kw: log_durations.append(kw["duration_ms"]))

    runner._finish_migration_span_error(
        object(), object(), migration, "upgrade", "migration.apply", 9.0, RuntimeError("boom")
    )

    assert len(span_durations) == 1
    assert span_durations == log_durations


def test_sync_execute_upgrade_sets_migration_schema_after_begin(tmp_path: Path) -> None:
    """Configured migration schemas should be applied inside the migration transaction."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingSyncDriver()

    runner.execute_upgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=True
    )

    assert driver.calls[:4] == [
        ("begin",),
        ("set_migration_session_schema", "app_schema"),
        ("execute_script", "CREATE TABLE example (id INTEGER)"),
        ("commit",),
    ]


def test_sync_execute_upgrade_skips_migration_schema_when_unset(tmp_path: Path) -> None:
    """Back-compat path should not call the schema hook when default_schema is unset."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {})
    driver = _RecordingSyncDriver()

    runner.execute_upgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=True
    )

    assert not any(c[0] == "set_migration_session_schema" for c in driver.calls)


def test_sync_execute_downgrade_sets_migration_schema_after_begin(tmp_path: Path) -> None:
    """Downgrades should use the same schema setup order as upgrades."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingSyncDriver()

    runner.execute_downgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=True
    )

    assert driver.calls[:4] == [
        ("begin",),
        ("set_migration_session_schema", "app_schema"),
        ("execute_script", "DROP TABLE example"),
        ("commit",),
    ]


def test_sync_execute_upgrade_sets_and_resets_non_transactional_schema(tmp_path: Path) -> None:
    """Non-transactional migrations need session-level schema setup and cleanup."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingSyncDriver()

    runner.execute_upgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=False
    )

    assert driver.calls[:3] == [
        ("set_migration_non_transactional_schema", "app_schema"),
        ("execute_script", "CREATE TABLE example (id INTEGER)"),
        ("reset_migration_session_schema",),
    ]
    assert not any(c[0] in ("begin", "set_migration_session_schema") for c in driver.calls)


def test_sync_execute_downgrade_sets_and_resets_non_transactional_schema(tmp_path: Path) -> None:
    """Non-transactional downgrades should clean up session-level schema state."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingSyncDriver()

    runner.execute_downgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=False
    )

    assert driver.calls[:3] == [
        ("set_migration_non_transactional_schema", "app_schema"),
        ("execute_script", "DROP TABLE example"),
        ("reset_migration_session_schema",),
    ]
    assert not any(c[0] in ("begin", "set_migration_session_schema") for c in driver.calls)


async def test_async_execute_upgrade_sets_migration_schema_after_begin(tmp_path: Path) -> None:
    """Async migrations should await the schema hook inside the transaction."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _async_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingAsyncDriver()

    await runner.execute_upgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=True
    )

    assert driver.calls[:4] == [
        ("begin",),
        ("set_migration_session_schema", "app_schema"),
        ("execute_script", "CREATE TABLE example (id INTEGER)"),
        ("commit",),
    ]


async def test_async_execute_upgrade_sets_and_resets_non_transactional_schema(tmp_path: Path) -> None:
    """Async non-transactional migrations need session-level schema setup and cleanup."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _async_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingAsyncDriver()

    await runner.execute_upgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=False
    )

    assert driver.calls[:3] == [
        ("set_migration_non_transactional_schema", "app_schema"),
        ("execute_script", "CREATE TABLE example (id INTEGER)"),
        ("reset_migration_session_schema",),
    ]
    assert not any(c[0] in ("begin", "set_migration_session_schema") for c in driver.calls)


async def test_async_execute_downgrade_sets_and_resets_non_transactional_schema(tmp_path: Path) -> None:
    """Async non-transactional downgrades should clean up session-level schema state."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _async_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingAsyncDriver()

    await runner.execute_downgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=False
    )

    assert driver.calls[:3] == [
        ("set_migration_non_transactional_schema", "app_schema"),
        ("execute_script", "DROP TABLE example"),
        ("reset_migration_session_schema",),
    ]
    assert not any(c[0] in ("begin", "set_migration_session_schema") for c in driver.calls)


async def test_async_execute_upgrade_skips_migration_schema_when_unset(tmp_path: Path) -> None:
    """Async back-compat path should not call the schema hook when default_schema is unset."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _async_runner(tmp_path, {})
    driver = _RecordingAsyncDriver()

    await runner.execute_upgrade(
        cast("Any", driver), _migration(migration_file, _AsyncMigrationLoader()), use_transaction=True
    )

    assert not any(c[0] == "set_migration_session_schema" for c in driver.calls)


def test_load_migration_metadata_uses_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Ensure metadata caching prevents redundant checksum calculations."""
    file_path = tmp_path / "0001_cached.sql"
    _write_basic_sql(file_path, "0001")
    runner = SyncMigrationRunner(tmp_path, {}, None, {})

    checksum_calls = 0
    original_checksums = runner_module.SyncMigrationRunner.calculate_checksums

    def _tracked_checksums(self: Any, content: str, *, suffix: str = ".sql") -> Any:
        nonlocal checksum_calls
        checksum_calls += 1
        return original_checksums(self, content, suffix=suffix)

    monkeypatch.setattr(runner_module.SyncMigrationRunner, "calculate_checksums", _tracked_checksums)

    runner.load_migration(file_path)
    runner.load_migration(file_path)

    assert checksum_calls == 1


def test_load_migration_metadata_invalidates_on_change(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Metadata cache invalidates when file content changes."""
    file_path = tmp_path / "0001_mutated.sql"
    _write_basic_sql(file_path, "0001")
    runner = SyncMigrationRunner(tmp_path, {}, None, {})

    checksum_calls = 0
    original_checksums = runner_module.SyncMigrationRunner.calculate_checksums

    def _tracked_checksums(self: Any, content: str, *, suffix: str = ".sql") -> Any:
        nonlocal checksum_calls
        checksum_calls += 1
        return original_checksums(self, content, suffix=suffix)

    monkeypatch.setattr(runner_module.SyncMigrationRunner, "calculate_checksums", _tracked_checksums)

    runner.load_migration(file_path)
    time.sleep(0.01)
    _write_basic_sql(file_path, "0001", body="SELECT 2;")
    runner.load_migration(file_path)

    assert checksum_calls == 2


def test_migration_runner_initialization(tmp_path: Path) -> None:
    """Test basic SyncMigrationRunner initialization."""
    runner = SyncMigrationRunner(tmp_path)

    assert runner.migrations_path == tmp_path
    assert runner.loader is not None
    assert runner.project_root is None


def test_migration_runner_with_project_root(tmp_path: Path) -> None:
    """Test SyncMigrationRunner with explicit project_root set."""
    project_root = tmp_path / "project"
    migrations_path = project_root / "migrations"
    runner = SyncMigrationRunner(migrations_path)
    runner.project_root = project_root

    assert runner.migrations_path == migrations_path
    assert runner.project_root == project_root


def test_get_migration_files_sorting(tmp_path: Path) -> None:
    """Test that migration files are properly sorted by version."""
    (tmp_path / "0003_add_indexes.sql").write_text("-- Migration 3")
    (tmp_path / "0001_initial.sql").write_text("-- Migration 1")
    (tmp_path / "0010_final_touches.sql").write_text("-- Migration 10")
    (tmp_path / "0002_add_users.sql").write_text("-- Migration 2")

    runner = SyncMigrationRunner(tmp_path)
    files = runner.get_migration_files()

    assert [version for version, _ in files] == ["0001", "0002", "0003", "0010"]


def test_get_migration_files_mixed_extensions(tmp_path: Path) -> None:
    """Test migration file discovery with mixed SQL and Python files."""
    (tmp_path / "0001_schema.sql").write_text("-- SQL Migration")
    (tmp_path / "0002_data.py").write_text("def up():\n    return ['SELECT 1']\n")
    (tmp_path / "0003_more_schema.sql").write_text("-- Another SQL Migration")
    (tmp_path / "README.md").write_text("# README")

    runner = SyncMigrationRunner(tmp_path)
    files = runner.get_migration_files()

    assert [v for v, _ in files] == ["0001", "0002", "0003"]
    assert [p.suffix for _, p in files] == [".sql", ".py", ".sql"]


def test_load_migration_metadata_integration(tmp_path: Path) -> None:
    """Test full migration metadata loading directly against a real SQL migration file."""
    migration_file = tmp_path / "0001_create_users.sql"
    migration_file.write_text(
        """
-- name: migrate-0001-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- name: migrate-0001-down
DROP TABLE users;
""",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(tmp_path)
    metadata = runner.load_migration(migration_file)

    assert metadata["version"] == "0001"
    assert metadata["description"] == "create_users"
    assert metadata["file_path"] == migration_file
    assert metadata["has_upgrade"] is True
    assert metadata["has_downgrade"] is True
    assert isinstance(metadata["checksum"], str)
    assert len(metadata["checksum"]) == 64
    assert "loader" in metadata


def test_load_migration_metadata_prefers_sql_description(tmp_path: Path) -> None:
    """SQL header Description comment takes precedence over filename description."""
    migration_file = tmp_path / "0001_custom.sql"
    migration_file.write_text(
        """
-- SQLSpec Migration
-- Description: Custom summary
-- Author: Example

-- name: migrate-0001-up
SELECT 1;
""",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(tmp_path)
    metadata = runner.load_migration(migration_file)

    assert metadata["description"] == "Custom summary"


def test_load_migration_metadata_prefers_python_docstring(tmp_path: Path) -> None:
    """Python module docstring Description line takes precedence over filename description."""
    migration_file = tmp_path / "0002_feature.py"
    migration_file.write_text('"""Description: Add feature"""\n\ndef up():\n    return "SELECT 1"\n', encoding="utf-8")

    runner = SyncMigrationRunner(tmp_path)
    metadata = runner.load_migration(migration_file)

    assert metadata["description"] == "Add feature"


def test_sync_loads_sql_from_registered_extension_directory(tmp_path: Path) -> None:
    """Sync runner loads SQL statements from registered extension directories."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    extension_dir = tmp_path / "widgets"
    extension_dir.mkdir()
    migration_file = extension_dir / "0001_create_widgets.sql"
    _write_basic_sql(migration_file, "0001", "CREATE TABLE widgets (id INTEGER PRIMARY KEY);")
    runner = SyncMigrationRunner(migrations_dir, {"widgets": extension_dir})

    version, discovered_file = runner.get_migration_files()[0]
    migration = runner.load_migration(discovered_file, version)

    assert migration["version"] == "ext_widgets_0001"
    assert migration["has_upgrade"] is True
    assert migration["has_downgrade"] is True
    assert runner._migration_sql(migration, "up") == ["CREATE TABLE widgets (id INTEGER PRIMARY KEY);"]


async def test_async_loads_sql_from_registered_extension_directory(tmp_path: Path) -> None:
    """Async runner loads SQL statements from registered extension directories."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    extension_dir = tmp_path / "widgets"
    extension_dir.mkdir()
    migration_file = extension_dir / "0001_create_widgets.sql"
    _write_basic_sql(migration_file, "0001", "CREATE TABLE widgets (id INTEGER PRIMARY KEY);")
    runner = AsyncMigrationRunner(migrations_dir, {"widgets": extension_dir})

    version, discovered_file = (await runner.get_migration_files())[0]
    migration = await runner.load_migration(discovered_file, version)

    assert migration["version"] == "ext_widgets_0001"
    assert migration["has_upgrade"] is True
    assert migration["has_downgrade"] is True
    assert await runner._migration_sql(migration, "up") == ["CREATE TABLE widgets (id INTEGER PRIMARY KEY);"]


def test_sync_load_all_migrations_isolates_registered_extension_queries(tmp_path: Path) -> None:
    """Sync load_all_migrations isolates query namespaces across extensions."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    alpha_dir = tmp_path / "alpha"
    alpha_dir.mkdir()
    beta_dir = tmp_path / "beta"
    beta_dir.mkdir()
    _write_basic_sql(alpha_dir / "0001_create_alpha.sql", "0001", "SELECT 'alpha';")
    _write_basic_sql(beta_dir / "0001_create_beta.sql", "0001", "SELECT 'beta';")
    runner = SyncMigrationRunner(migrations_dir, {"alpha": alpha_dir, "beta": beta_dir})

    queries = runner.load_all_migrations()

    assert queries["migrate-ext_alpha_0001-up"].raw_sql == "SELECT 'alpha';"
    assert queries["migrate-ext_beta_0001-up"].raw_sql == "SELECT 'beta';"


async def test_async_load_all_migrations_isolates_registered_extension_queries(tmp_path: Path) -> None:
    """Async load_all_migrations isolates query namespaces across extensions."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    alpha_dir = tmp_path / "alpha"
    alpha_dir.mkdir()
    beta_dir = tmp_path / "beta"
    beta_dir.mkdir()
    _write_basic_sql(alpha_dir / "0001_create_alpha.sql", "0001", "SELECT 'alpha';")
    _write_basic_sql(beta_dir / "0001_create_beta.sql", "0001", "SELECT 'beta';")
    runner = AsyncMigrationRunner(migrations_dir, {"alpha": alpha_dir, "beta": beta_dir})

    queries = await runner.load_all_migrations()

    assert queries["migrate-ext_alpha_0001-up"].raw_sql == "SELECT 'alpha';"
    assert queries["migrate-ext_beta_0001-up"].raw_sql == "SELECT 'beta';"


def test_sync_load_all_migrations_skips_load_sql_when_query_is_loaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """load_all_migrations skips load_sql when the query is already cached in the loader."""
    migration_file = tmp_path / "0001_init.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {})
    load_calls: list[Path] = []

    monkeypatch.setattr(runner, "get_migration_files", lambda: [("0001", migration_file)])
    monkeypatch.setattr(type(runner.loader), "has_query", lambda _loader, _query: True)
    monkeypatch.setattr(type(runner.loader), "load_sql", lambda _loader, file_path: load_calls.append(file_path))
    monkeypatch.setattr(type(runner.loader), "list_queries", lambda _loader: ["migrate-0001-up"])
    monkeypatch.setattr(type(runner.loader), "get_sql", lambda _loader, _query: SQL("SELECT 1"))

    queries = runner.load_all_migrations()

    assert load_calls == []
    assert "migrate-0001-up" in queries


def test_sync_load_all_migrations_loads_sql_once_for_new_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """load_all_migrations calls load_sql once for an unloaded SQL migration file."""
    migration_file = tmp_path / "0001_init.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {})
    load_calls: list[Path] = []

    monkeypatch.setattr(runner, "get_migration_files", lambda: [("0001", migration_file)])
    monkeypatch.setattr(type(runner.loader), "has_query", lambda _loader, _query: False)
    monkeypatch.setattr(type(runner.loader), "load_sql", lambda _loader, file_path: load_calls.append(file_path))
    monkeypatch.setattr(type(runner.loader), "list_queries", lambda _loader: ["migrate-0001-up"])
    monkeypatch.setattr(type(runner.loader), "get_sql", lambda _loader, _query: SQL("SELECT 1"))

    runner.load_all_migrations()

    assert load_calls == [migration_file]


def test_sync_load_all_migrations_only_loads_missing_sql_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """load_all_migrations only loads SQL files whose queries are not yet cached."""
    first_file = tmp_path / "0001_init.sql"
    second_file = tmp_path / "0002_more.sql"
    _write_basic_sql(first_file, "0001")
    _write_basic_sql(second_file, "0002")
    runner = _sync_runner(tmp_path, {})
    load_calls: list[Path] = []

    monkeypatch.setattr(runner, "get_migration_files", lambda: [("0001", first_file), ("0002", second_file)])
    monkeypatch.setattr(type(runner.loader), "has_query", lambda _loader, query: query == "migrate-0001-up")
    monkeypatch.setattr(type(runner.loader), "load_sql", lambda _loader, file_path: load_calls.append(file_path))
    monkeypatch.setattr(type(runner.loader), "list_queries", lambda _loader: ["migrate-0001-up", "migrate-0002-up"])
    monkeypatch.setattr(type(runner.loader), "get_sql", lambda _loader, _query: SQL("SELECT 1"))

    runner.load_all_migrations()

    assert load_calls == [second_file]


async def test_async_load_all_migrations_skips_load_sql_when_query_is_loaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Async load_all_migrations skips load_sql when the query is already cached."""
    migration_file = tmp_path / "0001_init.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _async_runner(tmp_path, {})
    load_calls: list[Path] = []

    async def get_files() -> list[tuple[str, Path]]:
        return [("0001", migration_file)]

    monkeypatch.setattr(runner, "get_migration_files", get_files)
    monkeypatch.setattr(type(runner.loader), "has_query", lambda _loader, _query: True)
    monkeypatch.setattr(type(runner.loader), "load_sql", lambda _loader, file_path: load_calls.append(file_path))
    monkeypatch.setattr(type(runner.loader), "list_queries", lambda _loader: ["migrate-0001-up"])
    monkeypatch.setattr(type(runner.loader), "get_sql", lambda _loader, _query: SQL("SELECT 1"))

    queries = await runner.load_all_migrations()

    assert load_calls == []
    assert "migrate-0001-up" in queries


async def test_async_load_all_migrations_loads_sql_once_for_new_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Async load_all_migrations calls load_sql once for an unloaded SQL migration file."""
    migration_file = tmp_path / "0001_init.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _async_runner(tmp_path, {})
    load_calls: list[Path] = []

    async def get_files() -> list[tuple[str, Path]]:
        return [("0001", migration_file)]

    monkeypatch.setattr(runner, "get_migration_files", get_files)
    monkeypatch.setattr(type(runner.loader), "has_query", lambda _loader, _query: False)
    monkeypatch.setattr(type(runner.loader), "load_sql", lambda _loader, file_path: load_calls.append(file_path))
    monkeypatch.setattr(type(runner.loader), "list_queries", lambda _loader: ["migrate-0001-up"])
    monkeypatch.setattr(type(runner.loader), "get_sql", lambda _loader, _query: SQL("SELECT 1"))

    await runner.load_all_migrations()

    assert load_calls == [migration_file]


def test_load_migration_metadata_python_file(tmp_path: Path) -> None:
    """Test real metadata loading for Python migration files without mocks."""
    migration_file = tmp_path / "0001_data_migration.py"
    migration_file.write_text(
        '''
def up():
    """Upgrade migration."""
    return [
        "INSERT INTO users (name, email) VALUES ('admin', 'admin@example.com')",
        "UPDATE settings SET initialized = true"
    ]

def down():
    """Downgrade migration."""
    return [
        "UPDATE settings SET initialized = false",
        "DELETE FROM users WHERE name = 'admin'"
    ]
''',
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(tmp_path)
    metadata = runner.load_migration(migration_file)

    assert metadata["version"] == "0001"
    assert metadata["description"] == "data_migration"
    assert metadata["has_upgrade"] is True
    assert metadata["has_downgrade"] is True


def test_migration_sql_upgrade_success(tmp_path: Path) -> None:
    """Test successful upgrade SQL loading."""
    runner = SyncMigrationRunner(tmp_path)
    migration = _migration(
        tmp_path / "0001_test.sql", _StaticLoader(up_sql=["CREATE TABLE test (id INTEGER PRIMARY KEY);"])
    )

    result = runner._migration_sql(migration, "up")
    assert result == ["CREATE TABLE test (id INTEGER PRIMARY KEY);"]


def test_migration_sql_downgrade_success(tmp_path: Path) -> None:
    """Test successful downgrade SQL loading."""
    runner = SyncMigrationRunner(tmp_path)
    migration = _migration(tmp_path / "0001_test.sql", _StaticLoader(down_sql=["DROP TABLE test;"]))

    result = runner._migration_sql(migration, "down")
    assert result == ["DROP TABLE test;"]


def test_migration_sql_no_downgrade_warning(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test warning event logged when no downgrade is available."""
    runner = SyncMigrationRunner(tmp_path)
    logged: list[tuple[Any, ...]] = []
    monkeypatch.setattr(runner, "_log_migration_event", lambda *a, **kw: logged.append((a, kw)))
    migration = _migration(tmp_path / "0001_test.sql", _StaticLoader())
    migration["has_downgrade"] = False

    result = runner._migration_sql(migration, "down")

    assert result is None
    assert len(logged) == 1


def test_migration_sql_no_upgrade_error(tmp_path: Path) -> None:
    """Test ValueError when a migration has no upgrade query."""
    runner = SyncMigrationRunner(tmp_path)
    migration = _migration(tmp_path / "0001_test.sql", _StaticLoader())
    migration["has_upgrade"] = False

    with pytest.raises(ValueError, match="Migration 0001 has no upgrade query"):
        runner._migration_sql(migration, "up")


def test_migration_sql_loader_exception_upgrade(tmp_path: Path) -> None:
    """Test ValueError wrapping when loader raises during upgrade SQL loading."""
    runner = SyncMigrationRunner(tmp_path)
    migration = _migration(
        tmp_path / "0001_test.sql", _StaticLoader(up_error=RuntimeError("Loader failed to parse migration"))
    )

    with pytest.raises(ValueError, match="Failed to load upgrade for migration 0001"):
        runner._migration_sql(migration, "up")


def test_migration_sql_loader_exception_downgrade(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Test downgrade returns None and logs when loader raises during downgrade SQL loading."""
    runner = SyncMigrationRunner(tmp_path)
    logged: list[tuple[Any, ...]] = []
    monkeypatch.setattr(runner, "_log_migration_event", lambda *a, **kw: logged.append((a, kw)))
    migration = _migration(
        tmp_path / "0001_test.sql", _StaticLoader(down_error=RuntimeError("Downgrade loader failed"))
    )

    result = runner._migration_sql(migration, "down")

    assert result is None
    assert len(logged) == 1


def test_migration_sql_empty_statements(tmp_path: Path) -> None:
    """Test handling when migration loader returns an empty list."""
    runner = SyncMigrationRunner(tmp_path)
    migration = _migration(tmp_path / "0001_test.sql", _StaticLoader(up_sql=[]))

    assert runner._migration_sql(migration, "up") == []


def test_migration_sql_none_statements(tmp_path: Path) -> None:
    """Test handling when migration loader returns None."""
    runner = SyncMigrationRunner(tmp_path)
    migration = _migration(tmp_path / "0001_test.sql", _StaticLoader(up_sql=None))

    assert runner._migration_sql(migration, "up") is None


def test_invalid_migration_version_handling(tmp_path: Path) -> None:
    """Files without a valid migration version prefix are ignored during discovery."""
    (tmp_path / "invalid_version_format.sql").write_text("CREATE TABLE test (id INTEGER);")

    runner = SyncMigrationRunner(tmp_path)
    assert runner.get_migration_files() == []


def test_corrupted_migration_file_handling(tmp_path: Path) -> None:
    """Corrupted SQL migration files without migrate-*-up raise MigrationLoadError."""
    corrupted_file = tmp_path / "0001_corrupted.sql"
    corrupted_file.write_text("This is not a valid migration file content", encoding="utf-8")

    runner = SyncMigrationRunner(tmp_path)
    with pytest.raises(MigrationLoadError):
        runner.load_migration(corrupted_file)


def test_missing_migrations_directory(tmp_path: Path) -> None:
    """Discovery returns an empty list when the migrations directory does not exist."""
    runner = SyncMigrationRunner(tmp_path / "nonexistent")
    assert runner.get_migration_files() == []


def test_large_migration_file_handling(tmp_path: Path) -> None:
    """Loading a real 1000-statement SQL migration produces valid metadata and a 64-char checksum."""
    large_file = tmp_path / "0001_large_migration.sql"
    parts = [
        "-- name: migrate-0001-up\nCREATE TABLE large_table (id INTEGER PRIMARY KEY, data TEXT);",
        *(f"INSERT INTO large_table (data) VALUES ('data_{i:04d}');" for i in range(1000)),
        "-- name: migrate-0001-down\nDROP TABLE large_table;",
    ]
    large_file.write_text("\n".join(parts), encoding="utf-8")

    runner = SyncMigrationRunner(tmp_path)
    metadata = runner.load_migration(large_file)

    assert metadata["version"] == "0001"
    assert metadata["description"] == "large_migration"
    assert len(metadata["checksum"]) == 64


def test_many_migration_files_performance(tmp_path: Path) -> None:
    """Discovery sorts 100 migration files cleanly in sequential order."""
    for i in range(100):
        (tmp_path / f"{i + 1:04d}_migration_{i}.sql").write_text(
            f"-- name: migrate-{i + 1:04d}-up\nCREATE TABLE test_table_{i} (id INTEGER PRIMARY KEY);\n"
            f"-- name: migrate-{i + 1:04d}-down\nDROP TABLE test_table_{i};\n",
            encoding="utf-8",
        )

    runner = SyncMigrationRunner(tmp_path)
    files = runner.get_migration_files()

    assert len(files) == 100
    assert [version for version, _ in files] == [f"{i + 1:04d}" for i in range(100)]


async def test_sql_loader_caches_files(tmp_path: Path) -> None:
    """SQLFileLoader retains cached file entries across validate, get_up_sql, and get_down_sql."""
    migration_file = tmp_path / "0001_test_migration.sql"
    migration_file.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE test (id INTEGER PRIMARY KEY);\n"
        "-- name: migrate-0001-down\nDROP TABLE test;\n",
        encoding="utf-8",
    )

    sql_loader = MigrationSQLFileLoader()
    sql_loader.validate_migration_file(migration_file)
    path_str = str(migration_file)
    assert path_str in sql_loader.sql_loader._files
    assert sql_loader.sql_loader.has_query("migrate-0001-up")
    assert sql_loader.sql_loader.has_query("migrate-0001-down")

    await sql_loader.get_up_sql(migration_file)
    assert path_str in sql_loader.sql_loader._files

    await sql_loader.get_down_sql(migration_file)
    assert path_str in sql_loader.sql_loader._files


async def test_no_duplicate_loading_during_migration_execution(tmp_path: Path) -> None:
    """SQL migration files are loaded once during validation and reused for up/down SQL lookup."""
    migration_file = tmp_path / "0001_create_users.sql"
    migration_file.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY, username TEXT NOT NULL);\n"
        "-- name: migrate-0001-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )

    sql_loader = MigrationSQLFileLoader()
    sql_loader.validate_migration_file(migration_file)
    path_str = str(migration_file)
    assert path_str in sql_loader.sql_loader._files
    file_count_after_validation = len(sql_loader.sql_loader._files)

    await sql_loader.get_up_sql(migration_file)
    assert len(sql_loader.sql_loader._files) == file_count_after_validation

    await sql_loader.get_down_sql(migration_file)
    assert len(sql_loader.sql_loader._files) == file_count_after_validation


def test_sql_file_loader_counter_accuracy_single_file(tmp_path: Path) -> None:
    """CoreSQLFileLoader caches a single file and does not re-add queries on repeat load."""
    test_file = tmp_path / "test_queries.sql"
    test_file.write_text(
        "-- name: get_user\nSELECT * FROM users WHERE id = :id;\n"
        "-- name: list_users\nSELECT * FROM users;\n"
        "-- name: delete_user\nDELETE FROM users WHERE id = :id;\n",
        encoding="utf-8",
    )

    loader = CoreSQLFileLoader()
    loader.load_sql(test_file)
    assert str(test_file) in loader._files
    assert len(loader._queries) == 3

    loader.load_sql(test_file)
    assert len(loader._queries) == 3
    assert len(loader._files) == 1


def test_sql_file_loader_counter_accuracy_directory(tmp_path: Path) -> None:
    """CoreSQLFileLoader caches all files in a directory and does not reload on repeat load."""
    (tmp_path / "queries1.sql").write_text("-- name: query1\nSELECT 1;\n", encoding="utf-8")
    (tmp_path / "queries2.sql").write_text("-- name: query2\nSELECT 2;\n", encoding="utf-8")

    loader = CoreSQLFileLoader()
    loader.load_sql(tmp_path)
    assert len(loader._files) == 2
    assert len(loader._queries) == 2

    loader.load_sql(tmp_path)
    assert len(loader._files) == 2
    assert len(loader._queries) == 2


async def test_migration_workflow_single_load_design(tmp_path: Path) -> None:
    """Validate, get_up_sql, and get_down_sql all reuse the same cached file entry."""
    migration_file = tmp_path / "0001_test.sql"
    migration_file.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE test_table (id INTEGER);\n"
        "-- name: migrate-0001-down\nDROP TABLE test_table;\n",
        encoding="utf-8",
    )

    sql_loader = MigrationSQLFileLoader()
    sql_loader.validate_migration_file(migration_file)
    file_count = len(sql_loader.sql_loader._files)

    up_sql = await sql_loader.get_up_sql(migration_file)
    assert len(sql_loader.sql_loader._files) == file_count
    assert len(up_sql) == 1
    assert "CREATE TABLE test_table" in up_sql[0]

    down_sql = await sql_loader.get_down_sql(migration_file)
    assert len(sql_loader.sql_loader._files) == file_count
    assert down_sql is not None
    assert "DROP TABLE test_table" in down_sql[0]


async def test_migration_loader_does_not_reload_on_get_sql_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """get_up_sql and get_down_sql do not trigger CoreSQLFileLoader.load_sql after validation."""
    migration_file = tmp_path / "0001_schema.sql"
    migration_file.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE products (id INTEGER, name TEXT);\n"
        "-- name: migrate-0001-down\nDROP TABLE products;\n",
        encoding="utf-8",
    )

    sql_loader = MigrationSQLFileLoader()
    load_calls = 0
    original_load_sql = CoreSQLFileLoader.load_sql

    def counting_load_sql(self: CoreSQLFileLoader, *args: Any, **kwargs: Any) -> None:
        nonlocal load_calls
        load_calls += 1
        return original_load_sql(self, *args, **kwargs)

    monkeypatch.setattr(CoreSQLFileLoader, "load_sql", counting_load_sql)

    sql_loader.validate_migration_file(migration_file)
    assert load_calls == 1

    await sql_loader.get_up_sql(migration_file)
    assert load_calls == 1

    await sql_loader.get_down_sql(migration_file)
    assert load_calls == 1


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("ext_litestar_0001_init.sql", "ext_litestar_0001"),
        ("ext_litestar_queues_0001_init.sql", "ext_litestar_queues_0001"),
        ("ext_litestar_queues_0002_add_index.sql", "ext_litestar_queues_0002"),
        ("ext_adk_20251011120000_seed.sql", "ext_adk_20251011120000"),
        ("0001_core.sql", "0001"),
        ("20251011120000_core.sql", "20251011120000"),
    ],
)
def test_extract_version_handles_multi_underscore_extension_names(tmp_path: Path, filename: str, expected: str) -> None:
    """Extension names containing underscores keep their numeric version."""
    runner = SyncMigrationRunner(tmp_path)
    assert runner._extract_version(filename) == expected


def test_extract_version_result_parses_for_multi_underscore_extension(tmp_path: Path) -> None:
    """The extracted version parses rather than falling back to raw string sorting."""
    runner = SyncMigrationRunner(tmp_path)
    version = runner._extract_version("ext_litestar_queues_0001_init.sql")
    assert version is not None
    parsed = parse_version(version)
    assert parsed.extension == "litestar_queues"
    assert parsed.sequence == 1


def test_migration_context_resolves_multi_underscore_extension_settings(tmp_path: Path) -> None:
    """Per-migration context carries the settings of an underscore-named extension."""
    ext_dir = tmp_path / "vendor"
    ext_dir.mkdir()
    settings = {"table_name": "queue_tasks"}
    runner = SyncMigrationRunner(
        tmp_path, {"litestar_queues": ext_dir}, MigrationContext(dialect="sqlite"), {"litestar_queues": settings}
    )

    context = runner._migration_context(ext_dir / "ext_litestar_queues_0001_init.sql")
    assert context is not None
    assert context.extension_config == settings


class _EmptyMigrationLoader:
    async def get_up_sql(self, _file_path: Path) -> list[str]:
        return []

    async def get_down_sql(self, _file_path: Path) -> list[str]:
        return []


def _write_python_migration(path: Path, body: str) -> None:
    path.write_text(body.strip() + "\n", encoding="utf-8")


def test_finalize_migration_sql_distinguishes_absent_from_empty(tmp_path: Path) -> None:
    """None means the direction is absent; an empty list is a real no-op."""
    runner = _sync_runner(tmp_path, {})

    assert runner._finalize_migration_sql(None) is None
    assert runner._finalize_migration_sql([]) == []
    assert runner._finalize_migration_sql(["SELECT 1"]) == ["SELECT 1"]


def test_sync_execute_upgrade_records_empty_statement_list(tmp_path: Path) -> None:
    """An upgrade returning no statements still fires on_success against a real SQLite driver."""
    migration_file = tmp_path / "0001_noop.sql"
    _write_basic_sql(migration_file, "0001")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(tmp_path, context=MigrationContext.from_config(config))
    recorded: list[int] = []
    try:
        with config.provide_session() as driver:
            _, execution_time = runner.execute_upgrade(
                driver,
                _migration(migration_file, _EmptyMigrationLoader()),
                use_transaction=True,
                on_success=recorded.append,
            )
    finally:
        config.close_pool()

    assert len(recorded) == 1
    assert recorded[0] >= 0
    assert execution_time >= 0


def test_sync_execute_downgrade_records_empty_statement_list(tmp_path: Path) -> None:
    """A present-but-empty downgrade still fires the tracking callback on a real SQLite driver."""
    migration_file = tmp_path / "0001_noop.sql"
    _write_basic_sql(migration_file, "0001")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(tmp_path, context=MigrationContext.from_config(config))
    recorded: list[int] = []
    try:
        with config.provide_session() as driver:
            _, execution_time = runner.execute_downgrade(
                driver,
                _migration(migration_file, _EmptyMigrationLoader()),
                use_transaction=True,
                on_success=recorded.append,
            )
    finally:
        config.close_pool()

    assert len(recorded) == 1
    assert recorded[0] >= 0
    assert execution_time >= 0


def test_sync_execute_downgrade_skips_absent_direction(tmp_path: Path) -> None:
    """A migration flagged without a downgrade must not invoke on_success."""
    migration_file = tmp_path / "0001_noop.sql"
    _write_basic_sql(migration_file, "0001")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(tmp_path, context=MigrationContext.from_config(config))
    recorded: list[int] = []
    migration = _migration(migration_file, _EmptyMigrationLoader())
    migration["has_downgrade"] = False
    try:
        with config.provide_session() as driver:
            result = runner.execute_downgrade(driver, migration, use_transaction=True, on_success=recorded.append)
    finally:
        config.close_pool()

    assert result == (None, 0)
    assert recorded == []


async def test_async_execute_upgrade_records_empty_statement_list(tmp_path: Path) -> None:
    """Async upgrades returning no statements still fire on_success on a real aiosqlite driver."""
    migration_file = tmp_path / "0001_noop.sql"
    _write_basic_sql(migration_file, "0001")
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    runner = AsyncMigrationRunner(tmp_path, context=MigrationContext.from_config(config))
    recorded: list[int] = []

    async def on_success(ms: int) -> None:
        recorded.append(ms)

    try:
        async with config.provide_session() as driver:
            _, execution_time = await runner.execute_upgrade(
                driver, _migration(migration_file, _EmptyMigrationLoader()), use_transaction=True, on_success=on_success
            )
    finally:
        await config.close_pool()

    assert len(recorded) == 1
    assert recorded[0] >= 0
    assert execution_time >= 0


async def test_async_execute_downgrade_records_empty_statement_list(tmp_path: Path) -> None:
    """Async present-but-empty downgrades still fire the tracking callback on a real aiosqlite driver."""
    migration_file = tmp_path / "0001_noop.sql"
    _write_basic_sql(migration_file, "0001")
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    runner = AsyncMigrationRunner(tmp_path, context=MigrationContext.from_config(config))
    recorded: list[int] = []

    async def on_success(ms: int) -> None:
        recorded.append(ms)

    try:
        async with config.provide_session() as driver:
            _, execution_time = await runner.execute_downgrade(
                driver, _migration(migration_file, _EmptyMigrationLoader()), use_transaction=True, on_success=on_success
            )
    finally:
        await config.close_pool()

    assert len(recorded) == 1
    assert recorded[0] >= 0
    assert execution_time >= 0


async def test_async_execute_downgrade_skips_absent_direction(tmp_path: Path) -> None:
    """Async downgrades on a flagged-absent direction return the missing sentinel without invoking on_success."""
    migration_file = tmp_path / "0001_noop.sql"
    _write_basic_sql(migration_file, "0001")
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    runner = AsyncMigrationRunner(tmp_path, context=MigrationContext.from_config(config))
    recorded: list[int] = []

    async def on_success(ms: int) -> None:
        recorded.append(ms)

    migration = _migration(migration_file, _EmptyMigrationLoader())
    migration["has_downgrade"] = False
    try:
        async with config.provide_session() as driver:
            result = await runner.execute_downgrade(driver, migration, use_transaction=True, on_success=on_success)
    finally:
        await config.close_pool()

    assert result == (None, 0)
    assert recorded == []


def test_load_migration_flags_empty_python_downgrade_as_present(tmp_path: Path) -> None:
    """A Python down() returning an empty list is a reversible no-op."""
    migration_file = tmp_path / "0001_empty_down.py"
    _write_python_migration(
        migration_file,
        """
def up() -> list[str]:
    return ["CREATE TABLE example (id INTEGER)"]


def down() -> list[str]:
    return []
""",
    )
    runner = _sync_runner(tmp_path, {})
    assert runner.load_migration(migration_file)["has_downgrade"] is True


def test_load_migration_flags_missing_python_downgrade_as_absent(tmp_path: Path) -> None:
    """A Python migration without down() stays irreversible."""
    migration_file = tmp_path / "0001_no_down.py"
    _write_python_migration(migration_file, 'def up() -> list[str]:\n    return ["CREATE TABLE example (id INTEGER)"]')
    runner = _sync_runner(tmp_path, {})
    assert runner.load_migration(migration_file)["has_downgrade"] is False


def test_load_migration_flags_missing_sql_downgrade_as_absent(tmp_path: Path) -> None:
    """A SQL migration without a down block stays irreversible."""
    migration_file = tmp_path / "0001_up_only.sql"
    migration_file.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    runner = _sync_runner(tmp_path, {})
    migration = runner.load_migration(migration_file)
    assert migration["has_upgrade"] is True
    assert migration["has_downgrade"] is False


async def test_async_load_migration_flags_empty_python_downgrade_as_present(tmp_path: Path) -> None:
    """The async runner agrees that an empty down() is a present direction."""
    migration_file = tmp_path / "0001_empty_down.py"
    _write_python_migration(
        migration_file,
        """
def up() -> list[str]:
    return ["CREATE TABLE example (id INTEGER)"]


def down() -> list[str]:
    return []
""",
    )
    runner = _async_runner(tmp_path, {})
    assert (await runner.load_migration(migration_file))["has_downgrade"] is True


def test_load_metadata_parses_schema_directive(tmp_path: Path) -> None:
    """Load metadata should extract the schema directive from SQL comments."""
    migration_file = tmp_path / "0001_directive.sql"
    migration_file.write_text(
        "-- schema: custom_schema\n-- transactional: true\n-- name: migrate-0001-up\nCREATE TABLE foo (id INT);\n",
        encoding="utf-8",
    )
    runner = _sync_runner(tmp_path, {})
    assert runner._load_metadata(migration_file)["schema"] == "custom_schema"


def test_load_metadata_leaves_schema_none_without_directive(tmp_path: Path) -> None:
    """Load metadata should have schema as None when no directive is present."""
    migration_file = tmp_path / "0001_no_directive.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {})
    assert runner._load_metadata(migration_file)["schema"] is None


def test_load_metadata_rejects_invalid_schema_directive(tmp_path: Path) -> None:
    """Load metadata should raise MigrationError for invalid schema names."""
    migration_file = tmp_path / "0001_bad_schema.sql"
    migration_file.write_text(
        "-- schema: bad-schema;\n-- name: migrate-0001-up\nCREATE TABLE foo (id INT);\n", encoding="utf-8"
    )
    runner = _sync_runner(tmp_path, {})
    with pytest.raises(MigrationError, match="Invalid schema directive"):
        runner._load_metadata(migration_file)


def test_sync_execute_upgrade_prefers_migration_schema_directive(tmp_path: Path) -> None:
    """Migration schema directive overrides configured default schema."""
    migration_file = tmp_path / "0001_override.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {"default_schema": "configured_schema"})
    driver = _RecordingSyncDriver(has_schema_result=True)

    migration = _migration(migration_file, _AsyncMigrationLoader(), schema="directive_schema")
    runner.execute_upgrade(cast("Any", driver), migration, use_transaction=True)

    assert ("has_schema", "directive_schema") in driver.calls
    assert ("set_migration_session_schema", "directive_schema") in driver.calls


def test_sync_execute_upgrade_resets_schema_after_commit(tmp_path: Path) -> None:
    """Migration schema session should be reset after transaction commit."""
    migration_file = tmp_path / "0001_schema.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingSyncDriver(has_schema_result=True)

    migration = _migration(migration_file, _AsyncMigrationLoader(), schema="tenant")
    runner.execute_upgrade(cast("Any", driver), migration, use_transaction=True)

    assert driver.calls.index(("reset_migration_session_schema",)) > driver.calls.index(("commit",))


def test_sync_execute_upgrade_rejects_missing_directive_schema(tmp_path: Path) -> None:
    """Execution fails when directive schema does not exist in database."""
    migration_file = tmp_path / "0001_missing.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _sync_runner(tmp_path, {})
    driver = _RecordingSyncDriver(has_schema_result=False)

    migration = _migration(migration_file, _AsyncMigrationLoader(), schema="missing_schema")
    with pytest.raises(MigrationError, match="Migration schema 'missing_schema' does not exist"):
        runner.execute_upgrade(cast("Any", driver), migration, use_transaction=True)

    assert driver.calls == [("has_schema", "missing_schema")]


def test_sync_execute_upgrade_rejects_directive_when_adapter_lacks_support(tmp_path: Path) -> None:
    """Execution fails when adapter does not support migration schemas."""
    migration_file = tmp_path / "0001_unsupported.sql"
    _write_basic_sql(migration_file, "0001")
    config = _RunnerConfig({})
    config.supports_migration_schemas = False
    runner = SyncMigrationRunner(tmp_path, {}, MigrationContext(config=cast("Any", config)), {})
    driver = _RecordingSyncDriver()

    migration = _migration(migration_file, _AsyncMigrationLoader(), schema="directive_schema")
    with pytest.raises(MigrationError, match="does not support migration schema directives"):
        runner.execute_upgrade(cast("Any", driver), migration, use_transaction=True)


_MIGRATION_STATEMENT = "CREATE TABLE example (id INTEGER)"


class _FailureCase(NamedTuple):
    use_transaction: bool
    migration_config: dict[str, Any]
    side_effects: dict[str, Any]
    expected_calls: list[tuple[Any, ...]]


_TRANSACTION_FAILURE_CALLS: list[tuple[Any, ...]] = [
    ("begin",),
    ("set_migration_session_schema", "app_schema"),
    ("execute_script", _MIGRATION_STATEMENT),
    ("rollback",),
    ("reset_migration_session_schema",),
]

_FAILURE_CASES = {
    "transaction_statement_fails": _FailureCase(
        True, {"default_schema": "app_schema"}, {"execute_script": ValueError("boom")}, _TRANSACTION_FAILURE_CALLS
    ),
    "rollback_fails": _FailureCase(
        True,
        {"default_schema": "app_schema"},
        {"execute_script": ValueError("boom"), "rollback": RuntimeError("rollback failed")},
        _TRANSACTION_FAILURE_CALLS,
    ),
    "reset_fails": _FailureCase(
        True,
        {"default_schema": "app_schema"},
        {"execute_script": ValueError("boom"), "reset_migration_session_schema": RuntimeError("reset failed")},
        _TRANSACTION_FAILURE_CALLS,
    ),
    "commit_fails": _FailureCase(
        True,
        {"default_schema": "app_schema"},
        {"commit": ValueError("boom")},
        [
            ("begin",),
            ("set_migration_session_schema", "app_schema"),
            ("execute_script", _MIGRATION_STATEMENT),
            ("commit",),
            ("rollback",),
            ("reset_migration_session_schema",),
        ],
    ),
    "no_schema": _FailureCase(
        True,
        {},
        {"execute_script": ValueError("boom")},
        [("begin",), ("execute_script", _MIGRATION_STATEMENT), ("rollback",)],
    ),
    "non_transactional_statement_fails": _FailureCase(
        False,
        {"default_schema": "app_schema"},
        {"execute_script": ValueError("boom")},
        [
            ("set_migration_non_transactional_schema", "app_schema"),
            ("execute_script", _MIGRATION_STATEMENT),
            ("reset_migration_session_schema",),
        ],
    ),
    "non_transactional_connection_aborted": _FailureCase(
        False,
        {"default_schema": "app_schema"},
        {"execute_script": ValueError("boom"), "reset_migration_session_schema": [RuntimeError("aborted"), None]},
        [
            ("set_migration_non_transactional_schema", "app_schema"),
            ("execute_script", _MIGRATION_STATEMENT),
            ("reset_migration_session_schema",),
            ("rollback",),
            ("reset_migration_session_schema",),
        ],
    ),
    "non_transactional_no_schema": _FailureCase(
        False, {}, {"execute_script": ValueError("boom")}, [("execute_script", _MIGRATION_STATEMENT)]
    ),
}


def _apply_side_effects(driver: _RecordingSyncDriver | _RecordingAsyncDriver, side_effects: dict[str, Any]) -> None:
    for method_name, effect in side_effects.items():
        driver.side_effects[method_name] = list(effect) if isinstance(effect, list) else effect


def _failing_migration(tmp_path: Path) -> LoadedMigrationMetadata:
    migration_file = tmp_path / "0001_fails.sql"
    _write_basic_sql(migration_file, "0001")
    return _migration(migration_file, _AsyncMigrationLoader())


class _RunnerMode:
    """Build the sync or async runner, typed recording driver, and callback for shared tests."""

    def __init__(self, is_async: bool) -> None:
        self.is_async = is_async

    def runner(self, tmp_path: Path, context_or_config: "MigrationContext | dict[str, Any]") -> Any:
        context = (
            context_or_config
            if isinstance(context_or_config, MigrationContext)
            else MigrationContext(config=cast("Any", _RunnerConfig(context_or_config)))
        )
        runner_class = AsyncMigrationRunner if self.is_async else SyncMigrationRunner
        return runner_class(tmp_path, {}, context, {})

    def driver(
        self, *, has_schema_result: bool = True, in_transaction: bool = False
    ) -> _RecordingSyncDriver | _RecordingAsyncDriver:
        if self.is_async:
            return _RecordingAsyncDriver(has_schema_result=has_schema_result, in_transaction=in_transaction)
        return _RecordingSyncDriver(has_schema_result=has_schema_result, in_transaction=in_transaction)

    def callback(self, *, error: BaseException | None = None) -> tuple[Callable[[int], Any], list[int]]:
        calls: list[int] = []
        if self.is_async:

            async def _async_cb(ms: int) -> None:
                calls.append(ms)
                if error is not None:
                    raise error

            return _async_cb, calls

        def _sync_cb(ms: int) -> None:
            calls.append(ms)
            if error is not None:
                raise error

        return _sync_cb, calls

    async def call(self, function: "Callable[..., Any]", *args: Any, **kwargs: Any) -> Any:
        result = function(*args, **kwargs)
        return await result if self.is_async else result


@pytest.fixture(params=[False, True], ids=["sync", "async"])
def runner_mode(request: pytest.FixtureRequest) -> _RunnerMode:
    return _RunnerMode(bool(request.param))


@pytest.mark.parametrize("case", _FAILURE_CASES.values(), ids=_FAILURE_CASES.keys())
async def test_failure_recovery_order_keeps_original_error(
    tmp_path: Path, runner_mode: _RunnerMode, case: _FailureCase
) -> None:
    """A failed migration rolls back, resets, and raises the migration's own error."""
    runner = runner_mode.runner(tmp_path, case.migration_config)
    driver = runner_mode.driver()
    _apply_side_effects(driver, case.side_effects)

    with pytest.raises(ValueError, match="boom"):
        await runner_mode.call(
            runner.execute_upgrade, driver, _failing_migration(tmp_path), use_transaction=case.use_transaction
        )

    assert driver.calls == case.expected_calls


async def test_missing_directive_schema_skips_begin_and_rollback(tmp_path: Path, runner_mode: _RunnerMode) -> None:
    """A missing directive schema raises before a transaction exists, so nothing is rolled back."""
    runner = runner_mode.runner(tmp_path, {})
    driver = runner_mode.driver(has_schema_result=False)
    migration = _migration(tmp_path / "0001_missing.sql", _AsyncMigrationLoader(), schema="missing_schema")

    with pytest.raises(MigrationError, match="Migration schema 'missing_schema' does not exist"):
        await runner_mode.call(runner.execute_upgrade, driver, migration, use_transaction=True)

    assert driver.calls == [("has_schema", "missing_schema")]


async def test_begin_failure_runs_no_recovery(tmp_path: Path, runner_mode: _RunnerMode) -> None:
    """A failed begin raises unchanged because the runner owns no transaction yet."""
    runner = runner_mode.runner(tmp_path, {"default_schema": "app_schema"})
    driver = runner_mode.driver()
    driver.side_effects["begin"] = ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await runner_mode.call(runner.execute_upgrade, driver, _failing_migration(tmp_path), use_transaction=True)

    assert driver.calls == [("begin",)]


async def test_on_success_failure_rolls_back_without_second_reset(tmp_path: Path, runner_mode: _RunnerMode) -> None:
    """A failed ledger callback rolls back, and the schema it already reset is not reset again."""
    runner = runner_mode.runner(tmp_path, {"default_schema": "app_schema"})
    driver = runner_mode.driver()
    on_success, _ = runner_mode.callback(error=ValueError("boom"))

    with pytest.raises(ValueError, match="boom"):
        await runner_mode.call(
            runner.execute_upgrade, driver, _failing_migration(tmp_path), use_transaction=True, on_success=on_success
        )

    assert sum(1 for c in driver.calls if c == ("reset_migration_session_schema",)) == 1
    assert driver.calls[-2:] == [("reset_migration_session_schema",), ("rollback",)]


async def test_reset_failure_before_on_success_retries_after_rollback(tmp_path: Path, runner_mode: _RunnerMode) -> None:
    """A reset that fails before the ledger callback is retried after rollback, and its error surfaces."""
    runner = runner_mode.runner(tmp_path, {"default_schema": "app_schema"})
    driver = runner_mode.driver()
    driver.side_effects["reset_migration_session_schema"] = [RuntimeError("reset failed"), None]
    on_success, cb_calls = runner_mode.callback()

    with pytest.raises(RuntimeError, match="reset failed"):
        await runner_mode.call(
            runner.execute_upgrade, driver, _failing_migration(tmp_path), use_transaction=True, on_success=on_success
        )

    assert cb_calls == []
    assert driver.calls[-3:] == [
        ("reset_migration_session_schema",),
        ("rollback",),
        ("reset_migration_session_schema",),
    ]


@pytest.mark.parametrize("use_transaction", [True, False], ids=["transactional", "non_transactional"])
async def test_post_success_reset_failure_is_raised(
    tmp_path: Path, runner_mode: _RunnerMode, use_transaction: bool
) -> None:
    """A reset failing after the migration finished stays visible to the caller."""
    runner = runner_mode.runner(tmp_path, {"default_schema": "app_schema"})
    driver = runner_mode.driver()
    driver.side_effects["reset_migration_session_schema"] = RuntimeError("reset failed")

    with pytest.raises(RuntimeError, match="reset failed"):
        await runner_mode.call(
            runner.execute_upgrade, driver, _failing_migration(tmp_path), use_transaction=use_transaction
        )

    assert ("rollback",) not in driver.calls


async def test_async_cancellation_runs_recovery(tmp_path: Path) -> None:
    """Task cancellation during a migration still rolls back and resets before propagating."""
    runner = _async_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingAsyncDriver()
    driver.side_effects["execute_script"] = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await runner.execute_upgrade(cast("Any", driver), _failing_migration(tmp_path), use_transaction=True)

    assert driver.calls[-2:] == [("rollback",), ("reset_migration_session_schema",)]


async def test_downgrade_failure_rolls_back_before_reset(tmp_path: Path, runner_mode: _RunnerMode) -> None:
    """A failed downgrade follows the same recovery order as an upgrade."""
    runner = runner_mode.runner(tmp_path, {"default_schema": "app_schema"})
    driver = runner_mode.driver()
    driver.side_effects["execute_script"] = ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await runner_mode.call(runner.execute_downgrade, driver, _failing_migration(tmp_path), use_transaction=True)

    assert driver.calls == [
        ("begin",),
        ("set_migration_session_schema", "app_schema"),
        ("execute_script", "DROP TABLE example"),
        ("rollback",),
        ("reset_migration_session_schema",),
    ]


def test_failed_recovery_step_logs_warning(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """A failed recovery step is logged as a warning, even with migration logging off."""
    runner = _sync_runner(tmp_path, {"default_schema": "app_schema"})
    driver = _RecordingSyncDriver()
    driver.side_effects["execute_script"] = ValueError("boom")
    driver.side_effects["rollback"] = RuntimeError("rollback failed")

    with caplog.at_level("WARNING", logger="sqlspec.migrations.runner"), pytest.raises(ValueError, match="boom"):
        runner.execute_upgrade(cast("Any", driver), _failing_migration(tmp_path), use_transaction=True)

    assert [record.getMessage() for record in caplog.records] == ["migration.recovery.failed"]


async def test_execute_upgrade_rejects_default_schema_when_adapter_lacks_support(
    tmp_path: Path, runner_mode: _RunnerMode
) -> None:
    """A configured default schema raises before any driver call on an unsupported adapter."""
    config = _RunnerConfig({"default_schema": "app_schema"})
    config.supports_migration_schemas = False
    runner = runner_mode.runner(tmp_path, MigrationContext(config=cast("Any", config)))
    driver = runner_mode.driver()

    with pytest.raises(MigrationError, match="does not support migration default schemas"):
        await runner_mode.call(runner.execute_upgrade, driver, _failing_migration(tmp_path), use_transaction=True)

    assert driver.calls == []


async def test_async_execute_downgrade_prefers_migration_schema_directive(tmp_path: Path) -> None:
    """Async downgrade prioritizes migration schema directive over default schema."""
    migration_file = tmp_path / "0001_override.sql"
    _write_basic_sql(migration_file, "0001")
    runner = _async_runner(tmp_path, {"default_schema": "configured_schema"})
    driver = _RecordingAsyncDriver(has_schema_result=True)

    migration = _migration(migration_file, _AsyncMigrationLoader(), schema="directive_schema")
    await runner.execute_downgrade(cast("Any", driver), migration, use_transaction=True)

    assert ("has_schema", "directive_schema") in driver.calls
    assert ("set_migration_session_schema", "directive_schema") in driver.calls


class _NonTransactionalDdlConfig(_RunnerConfig):
    supports_transactional_ddl = False


@pytest.mark.parametrize(
    ("directive", "expected"), [(True, True), (False, False)], ids=["explicit-true", "explicit-false"]
)
def test_explicit_transactional_directive_overrides_capability(tmp_path: Path, directive: bool, expected: bool) -> None:
    """A migration that names its transaction mode wins over the backend capability flag."""
    runner = _sync_runner(tmp_path, {})
    config = _NonTransactionalDdlConfig({})
    migration = cast("LoadedMigrationMetadata", {**_migration(tmp_path / "0001.sql", None), "transactional": directive})

    assert runner.should_use_transaction(migration, cast("Any", config)) is expected


def test_capability_still_decides_without_a_directive(tmp_path: Path) -> None:
    """With no per-migration directive the backend capability flag governs."""
    runner = _sync_runner(tmp_path, {})
    migration = _migration(tmp_path / "0001.sql", None)

    assert runner.should_use_transaction(migration, cast("Any", _NonTransactionalDdlConfig({}))) is False
    assert runner.should_use_transaction(migration, cast("Any", _RunnerConfig({}))) is True


def test_sync_execute_reconciliation_passes_isolated_context(tmp_path: Path) -> None:
    """Sync callback receives an isolated MigrationContext with deep-copied extension_config."""
    log_file = tmp_path / "context_log.json"
    log_file.write_text("[]", encoding="utf-8")
    reconcile_path = tmp_path / "reconcile.py"
    reconcile_path.write_text(
        f"""
import json
from pathlib import Path

def reconcile(context):
    log_path = Path({str(log_file)!r})
    entries = json.loads(log_path.read_text(encoding="utf-8"))
    entries.append({{
        "has_driver": context.driver is not None,
        "dialect": context.dialect,
        "nested_k": context.extension_config["nested"]["k"],
        "metadata_keys": sorted(context.metadata.keys()),
    }})
    log_path.write_text(json.dumps(entries), encoding="utf-8")
    context.extension_config["nested"]["k"] = "mutated"
    context.metadata["tmp"] = 1
""",
        encoding="utf-8",
    )

    config = SqliteConfig(connection_config={"database": ":memory:"})
    ext_configs: dict[str, dict[str, Any]] = {"litestar": {"nested": {"k": "original"}}}
    runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(config), ext_configs)
    descriptor = ExtensionReconcilerDescriptor(name="litestar", module_path=reconcile_path)

    try:
        with config.provide_session() as driver:
            elapsed_first = runner.execute_reconciliation(driver, descriptor)
            elapsed_second = runner.execute_reconciliation(driver, descriptor)
    finally:
        config.close_pool()

    assert isinstance(elapsed_first, int) and elapsed_first >= 0
    assert isinstance(elapsed_second, int) and elapsed_second >= 0
    assert ext_configs["litestar"]["nested"]["k"] == "original"
    recorded = json.loads(log_file.read_text(encoding="utf-8"))
    assert recorded == [
        {"has_driver": True, "dialect": "sqlite", "nested_k": "original", "metadata_keys": []},
        {"has_driver": True, "dialect": "sqlite", "nested_k": "original", "metadata_keys": []},
    ]


async def test_async_execute_reconciliation_supports_async_and_sync_callbacks(tmp_path: Path) -> None:
    """AsyncMigrationRunner supports both async def and plain def reconcile callbacks."""
    async_path = tmp_path / "async_reconcile.py"
    async_path.write_text(
        'async def reconcile(context):\n    await context.driver.execute("CREATE TABLE async_cb (id INTEGER PRIMARY KEY)")\n',
        encoding="utf-8",
    )
    sync_path = tmp_path / "sync_reconcile.py"
    sync_path.write_text('def reconcile(context):\n    context.metadata["ran_sync"] = True\n', encoding="utf-8")

    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_cb.db")})
    runner = AsyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(config), {"adk": {}, "events": {}})

    try:
        async with config.provide_session() as driver:
            elapsed_async = await runner.execute_reconciliation(
                driver, ExtensionReconcilerDescriptor(name="adk", module_path=async_path)
            )
            elapsed_sync = await runner.execute_reconciliation(
                driver, ExtensionReconcilerDescriptor(name="events", module_path=sync_path)
            )
            tables = await driver.select("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'async_cb'")
    finally:
        await config.close_pool()

    assert isinstance(elapsed_async, int) and elapsed_async >= 0
    assert isinstance(elapsed_sync, int) and elapsed_sync >= 0
    assert len(tables) == 1


def test_sync_execute_reconciliation_rejects_async_callback_without_loop_or_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SyncMigrationRunner closes unawaited coroutines and raises MigrationError without spawning a loop."""
    reconcile_path = tmp_path / "reconcile.py"
    reconcile_path.write_text("async def reconcile(context):\n    return None\n", encoding="utf-8")

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(config), {})
    descriptor = ExtensionReconcilerDescriptor(name="litestar", module_path=reconcile_path)

    def _forbid_new_loop(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("unexpected new_event_loop")

    def _forbid_run(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("unexpected asyncio.run")

    monkeypatch.setattr(asyncio, "new_event_loop", _forbid_new_loop)
    monkeypatch.setattr(asyncio, "run", _forbid_run)

    try:
        with config.provide_session() as driver, warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with pytest.raises(MigrationError) as exc_info:
                runner.execute_reconciliation(driver, descriptor)
            gc.collect()
    finally:
        config.close_pool()

    message = str(exc_info.value)
    assert "litestar" in message
    assert str(reconcile_path) in message
    assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []


async def test_execute_reconciliation_rejects_non_none_return_without_payload_leak(tmp_path: Path) -> None:
    """Sync and async runners reject non-None return values without interpolating secret payloads."""
    sync_path = tmp_path / "sync_ret.py"
    sync_path.write_text('def reconcile(context):\n    return ["CREATE TABLE t (id INT)"]\n', encoding="utf-8")
    async_path = tmp_path / "async_ret.py"
    async_path.write_text('async def reconcile(context):\n    return {"pw": "topsecret_value"}\n', encoding="utf-8")

    sync_cfg = SqliteConfig(connection_config={"database": ":memory:"})
    sync_runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(sync_cfg), {})
    try:
        with sync_cfg.provide_session() as sync_driver, pytest.raises(MigrationError) as sync_exc:
            sync_runner.execute_reconciliation(
                sync_driver, ExtensionReconcilerDescriptor(name="litestar", module_path=sync_path)
            )
    finally:
        sync_cfg.close_pool()
    assert "litestar" in str(sync_exc.value)
    assert str(sync_path) in str(sync_exc.value)
    assert "list" in str(sync_exc.value)

    async_cfg = AiosqliteConfig(connection_config={"database": ":memory:"})
    async_runner = AsyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(async_cfg), {})
    try:
        async with async_cfg.provide_session() as async_driver:
            with pytest.raises(MigrationError) as async_exc:
                await async_runner.execute_reconciliation(
                    async_driver, ExtensionReconcilerDescriptor(name="adk", module_path=async_path)
                )
    finally:
        await async_cfg.close_pool()
    assert "adk" in str(async_exc.value)
    assert str(async_path) in str(async_exc.value)
    assert "dict" in str(async_exc.value)
    assert "topsecret_value" not in str(async_exc.value)


@pytest.mark.parametrize(
    ("case_id", "source", "expected_cause"),
    [
        ("missing_file", None, OSError),
        ("syntax_error", "def reconcile(:\n", SyntaxError),
        ("missing_symbol", "VALUE = 1\n", None),
        ("non_callable", 'reconcile = "not_callable"\n', None),
    ],
)
def test_load_reconcile_callable_rejects_invalid_modules_and_cleans_sys_modules(
    tmp_path: Path, case_id: str, source: str | None, expected_cause: type[BaseException] | None
) -> None:
    """Invalid reconcile modules raise MigrationError and leave zero temporary sys.modules entries."""
    reconcile_path = tmp_path / f"{case_id}_reconcile.py"
    if source is not None:
        reconcile_path.write_text(source, encoding="utf-8")

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(config), {})
    descriptor = ExtensionReconcilerDescriptor(name="events", module_path=reconcile_path)

    try:
        with config.provide_session() as driver, pytest.raises(MigrationError) as exc_info:
            runner.execute_reconciliation(driver, descriptor)
    finally:
        config.close_pool()

    assert "events" in str(exc_info.value)
    assert str(reconcile_path) in str(exc_info.value)
    if expected_cause is not None:
        assert isinstance(exc_info.value.__cause__, expected_cause)
    assert [name for name in sys.modules if name.startswith("_sqlspec_reconcile_")] == []


def test_execute_reconciliation_reloads_fresh_source_with_preserved_mtime_and_size(tmp_path: Path) -> None:
    """Rewriting reconcile.py with identical byte length and mtime executes the updated code."""
    out_file = tmp_path / "version.txt"
    reconcile_path = tmp_path / "reconcile.py"
    source_v1 = f'from pathlib import Path\ndef reconcile(context):\n    Path({str(out_file)!r}).write_text("v1")\n'
    source_v2 = f'from pathlib import Path\ndef reconcile(context):\n    Path({str(out_file)!r}).write_text("v2")\n'
    assert len(source_v1.encode("utf-8")) == len(source_v2.encode("utf-8"))

    reconcile_path.write_text(source_v1, encoding="utf-8")
    stat_before = reconcile_path.stat()

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(config), {})
    descriptor = ExtensionReconcilerDescriptor(name="litestar", module_path=reconcile_path)
    try:
        with config.provide_session() as driver:
            runner.execute_reconciliation(driver, descriptor)
            assert out_file.read_text(encoding="utf-8") == "v1"

            reconcile_path.write_text(source_v2, encoding="utf-8")
            os.utime(reconcile_path, ns=(stat_before.st_atime_ns, stat_before.st_mtime_ns))

            runner.execute_reconciliation(driver, descriptor)
            assert out_file.read_text(encoding="utf-8") == "v2"
    finally:
        config.close_pool()


async def test_execute_reconciliation_resolves_project_root_and_honors_configured_root(tmp_path: Path) -> None:
    """Reconcilers resolve project_root via marker search or migration_config and restore sys.path and sys.modules."""
    auto_root = tmp_path / "auto_project"
    nested_dir = auto_root / "pkg" / "migrations"
    nested_dir.mkdir(parents=True)
    (auto_root / "pyproject.toml").write_text("[project]\nname = 'demo'\n", encoding="utf-8")
    (auto_root / "sibling_auto_helper.py").write_text("MARKER = 'auto_ok'\n", encoding="utf-8")
    auto_reconcile = nested_dir / "reconcile.py"
    auto_reconcile.write_text(
        """
import sys
import sibling_auto_helper

def reconcile(context):
    assert "None" not in sys.path
    assert sibling_auto_helper.MARKER == "auto_ok"
""",
        encoding="utf-8",
    )

    configured_root = tmp_path / "configured_root"
    configured_root.mkdir()
    (configured_root / "configured_helper.py").write_text("MARKER = 'configured_ok'\n", encoding="utf-8")
    separate_dir = tmp_path / "separate_reconcilers"
    separate_dir.mkdir()
    configured_reconcile = separate_dir / "reconcile.py"
    configured_reconcile.write_text(
        """
import sys
import configured_helper

def reconcile(context):
    assert "None" not in sys.path
    assert configured_helper.MARKER == "configured_ok"
""",
        encoding="utf-8",
    )

    auto_cfg = SqliteConfig(connection_config={"database": ":memory:"})
    sync_cfg = SqliteConfig(
        connection_config={"database": ":memory:"},
        migration_config={"script_location": str(tmp_path / "migs"), "project_root": str(configured_root)},
    )
    async_cfg = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        migration_config={"script_location": str(tmp_path / "migs"), "project_root": str(configured_root)},
    )
    try:
        runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(auto_cfg), {})
        assert runner.project_root is None
        with auto_cfg.provide_session() as auto_driver:
            runner.execute_reconciliation(
                auto_driver, ExtensionReconcilerDescriptor(name="litestar", module_path=auto_reconcile)
            )
        assert str(auto_root) not in sys.path
        assert "None" not in sys.path

        sync_cmds = SyncMigrationCommands(sync_cfg)
        assert sync_cmds.runner.project_root == configured_root
        with sync_cfg.provide_session() as sync_driver:
            sync_cmds.runner.execute_reconciliation(
                sync_driver, ExtensionReconcilerDescriptor(name="litestar", module_path=configured_reconcile)
            )
        assert str(configured_root) not in sys.path

        async_cmds = AsyncMigrationCommands(async_cfg)
        assert async_cmds.runner.project_root == configured_root
        async with async_cfg.provide_session() as async_driver:
            await async_cmds.runner.execute_reconciliation(
                async_driver, ExtensionReconcilerDescriptor(name="litestar", module_path=configured_reconcile)
            )
        assert str(configured_root) not in sys.path
    finally:
        sys.modules.pop("sibling_auto_helper", None)
        sys.modules.pop("configured_helper", None)
        auto_cfg.close_pool()
        sync_cfg.close_pool()
        await async_cfg.close_pool()


async def test_execute_reconciliation_exception_wrapping_passthrough_and_cancellation(tmp_path: Path) -> None:
    """Non-MigrationError exceptions sanitize messages and chain __cause__; MigrationError and CancelledError propagate."""
    secret_path = tmp_path / "secret_err.py"
    secret_path.write_text('def reconcile(context):\n    raise ValueError("secret_dsn_password")\n', encoding="utf-8")

    guard_path = tmp_path / "guard_err.py"
    guard_path.write_text(
        'from sqlspec.exceptions import MigrationError\ndef reconcile(context):\n    raise MigrationError("explicit guard")\n',
        encoding="utf-8",
    )

    cancel_path = tmp_path / "cancel_err.py"
    cancel_path.write_text(
        "import asyncio\nasync def reconcile(context):\n    raise asyncio.CancelledError()\n", encoding="utf-8"
    )

    sync_cfg = SqliteConfig(connection_config={"database": ":memory:"})
    sync_runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(sync_cfg), {})
    try:
        with sync_cfg.provide_session() as sync_driver:
            with pytest.raises(MigrationError) as secret_exc:
                sync_runner.execute_reconciliation(
                    sync_driver, ExtensionReconcilerDescriptor(name="adk", module_path=secret_path)
                )
            assert "adk" in str(secret_exc.value)
            assert str(secret_path) in str(secret_exc.value)
            assert "ValueError" in str(secret_exc.value)
            assert "secret_dsn_password" not in str(secret_exc.value)
            assert isinstance(secret_exc.value.__cause__, ValueError)

            with pytest.raises(MigrationError, match="explicit guard"):
                sync_runner.execute_reconciliation(
                    sync_driver, ExtensionReconcilerDescriptor(name="adk", module_path=guard_path)
                )
    finally:
        sync_cfg.close_pool()

    async_runner = _async_runner(tmp_path, {"default_schema": "app"})
    async_driver = _RecordingAsyncDriver()
    with pytest.raises(asyncio.CancelledError):
        await async_runner.execute_reconciliation(
            cast("Any", async_driver), ExtensionReconcilerDescriptor(name="adk", module_path=cancel_path)
        )
    assert async_driver.calls == [
        ("begin",),
        ("set_migration_session_schema", "app"),
        ("rollback",),
        ("reset_migration_session_schema",),
    ]


async def test_execute_reconciliation_transactional_call_order_and_failure_recovery(
    tmp_path: Path, runner_mode: _RunnerMode
) -> None:
    """Transactional reconcile commits before reset_schema on success and rolls back before reset_schema on failure."""
    ok_path = tmp_path / "ok_reconcile.py"
    ok_path.write_text('def reconcile(context):\n    context.driver.record_event("callback")\n', encoding="utf-8")
    fail_path = tmp_path / "fail_reconcile.py"
    fail_path.write_text(
        'def reconcile(context):\n    context.driver.record_event("callback")\n    raise RuntimeError("boom")\n',
        encoding="utf-8",
    )

    runner = runner_mode.runner(tmp_path, {"default_schema": "app"})
    driver_ok = runner_mode.driver()
    driver_ok.side_effects["begin"] = lambda: driver_ok.events.append("begin")
    driver_ok.side_effects["set_migration_session_schema"] = lambda s: driver_ok.events.append(f"set_schema:{s}")
    driver_ok.side_effects["commit"] = lambda: driver_ok.events.append("commit")
    driver_ok.side_effects["reset_migration_session_schema"] = lambda: driver_ok.events.append("reset_schema")

    await runner_mode.call(
        runner.execute_reconciliation, driver_ok, ExtensionReconcilerDescriptor(name="litestar", module_path=ok_path)
    )
    assert driver_ok.events == ["begin", "set_schema:app", "callback", "commit", "reset_schema"]
    assert ("rollback",) not in driver_ok.calls

    driver_fail = runner_mode.driver()
    driver_fail.side_effects["begin"] = lambda: driver_fail.events.append("begin")
    driver_fail.side_effects["set_migration_session_schema"] = lambda s: driver_fail.events.append(f"set_schema:{s}")
    driver_fail.side_effects["rollback"] = lambda: driver_fail.events.append("rollback")
    driver_fail.side_effects["reset_migration_session_schema"] = lambda: driver_fail.events.append("reset_schema")

    with pytest.raises(MigrationError) as exc_info:
        await runner_mode.call(
            runner.execute_reconciliation,
            driver_fail,
            ExtensionReconcilerDescriptor(name="litestar", module_path=fail_path),
        )
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert driver_fail.events == ["begin", "set_schema:app", "callback", "rollback", "reset_schema"]
    assert ("commit",) not in driver_fail.calls


async def test_execute_reconciliation_secondary_recovery_failure_preserves_primary_cause(
    tmp_path: Path, runner_mode: _RunnerMode
) -> None:
    """Rollback or schema-reset errors during recovery never mask the primary callback error."""
    fail_path = tmp_path / "primary_fail.py"
    fail_path.write_text('def reconcile(context):\n    raise ValueError("primary_err")\n', encoding="utf-8")

    runner = runner_mode.runner(tmp_path, {"default_schema": "app"})
    driver = runner_mode.driver()
    driver.side_effects["rollback"] = RuntimeError("conn lost")
    driver.side_effects["reset_migration_session_schema"] = RuntimeError("conn lost")

    with pytest.raises(MigrationError) as exc_info:
        await runner_mode.call(
            runner.execute_reconciliation, driver, ExtensionReconcilerDescriptor(name="events", module_path=fail_path)
        )
    assert isinstance(exc_info.value.__cause__, ValueError)


async def test_execute_reconciliation_rejects_unsupported_default_schema_before_begin(
    tmp_path: Path, runner_mode: _RunnerMode
) -> None:
    """Unsupported default_schema fails before driver.begin(), schema switching, or callback loading."""
    config = _RunnerConfig({"default_schema": "app"})
    config.supports_migration_schemas = False
    runner = runner_mode.runner(tmp_path, MigrationContext(config=cast("Any", config)))
    driver = runner_mode.driver()
    missing_path = tmp_path / "does_not_exist.py"

    with pytest.raises(MigrationError, match="does not support migration default schemas"):
        await runner_mode.call(
            runner.execute_reconciliation,
            driver,
            ExtensionReconcilerDescriptor(name="litestar", module_path=missing_path),
        )
    assert driver.calls == []


async def test_execute_reconciliation_nontransactional_and_duckdb(tmp_path: Path, runner_mode: _RunnerMode) -> None:
    """Non-transactional mode skips begin/commit/rollback while persisting DDL and DML on DuckDB."""
    nontx_path = tmp_path / "nontx_cb.py"
    nontx_path.write_text('def reconcile(context):\n    context.driver.record_event("callback")\n', encoding="utf-8")

    runner = runner_mode.runner(tmp_path, {"transactional": False, "default_schema": "app"})
    driver = runner_mode.driver()
    driver.side_effects["set_migration_non_transactional_schema"] = lambda s: driver.events.append(
        f"set_non_tx_schema:{s}"
    )
    driver.side_effects["reset_migration_session_schema"] = lambda: driver.events.append("reset_schema")

    await runner_mode.call(
        runner.execute_reconciliation, driver, ExtensionReconcilerDescriptor(name="litestar", module_path=nontx_path)
    )
    assert driver.events == ["set_non_tx_schema:app", "callback", "reset_schema"]
    assert not any(c[0] in ("begin", "commit", "rollback") for c in driver.calls)

    if not runner_mode.is_async:
        duck_db_file = tmp_path / "reconcile_duck.ddb"
        duck_path = tmp_path / "duck_reconcile.py"
        duck_path.write_text(
            "def reconcile(context):\n"
            '    context.driver.execute("CREATE TABLE IF NOT EXISTS duck_items (id INTEGER, name VARCHAR)")\n'
            "    context.driver.execute(\"INSERT INTO duck_items VALUES (1, 'persisted')\")\n",
            encoding="utf-8",
        )
        duck_cfg = DuckDBConfig(
            connection_config={"database": str(duck_db_file)}, migration_config={"transactional": False}
        )
        duck_runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(duck_cfg), {"events": {}})
        try:
            with duck_cfg.provide_session() as duck_driver:
                duck_runner.execute_reconciliation(
                    duck_driver, ExtensionReconcilerDescriptor(name="events", module_path=duck_path)
                )
            with duck_cfg.provide_session() as duck_driver:
                rows = duck_driver.select("SELECT id, name FROM duck_items")
        finally:
            duck_cfg.close_pool()
        assert rows == [{"id": 1, "name": "persisted"}]


async def test_execute_reconciliation_nontransactional_implicit_tx_and_psycopg_fallback(
    tmp_path: Path, runner_mode: _RunnerMode
) -> None:
    """Non-transactional mode commits active implicit DBAPI transactions and falls back to rollback+reset on INERROR."""
    ok_path = tmp_path / "implicit_ok.py"
    ok_path.write_text('def reconcile(context):\n    context.driver.record_event("callback")\n', encoding="utf-8")
    fail_path = tmp_path / "implicit_fail.py"
    fail_path.write_text(
        'def reconcile(context):\n    context.driver.record_event("callback")\n    raise RuntimeError("aborted")\n',
        encoding="utf-8",
    )

    runner_no_schema = runner_mode.runner(tmp_path, {"transactional": False})
    driver_implicit = runner_mode.driver(in_transaction=True)

    await runner_mode.call(
        runner_no_schema.execute_reconciliation,
        driver_implicit,
        ExtensionReconcilerDescriptor(name="adk", module_path=ok_path),
    )
    assert ("begin",) not in driver_implicit.calls
    assert sum(1 for c in driver_implicit.calls if c == ("commit",)) == 1
    assert ("rollback",) not in driver_implicit.calls

    driver_implicit_fail = runner_mode.driver(in_transaction=True)
    with pytest.raises(MigrationError):
        await runner_mode.call(
            runner_no_schema.execute_reconciliation,
            driver_implicit_fail,
            ExtensionReconcilerDescriptor(name="adk", module_path=fail_path),
        )
    assert sum(1 for c in driver_implicit_fail.calls if c == ("rollback",)) == 1

    runner_with_schema = runner_mode.runner(tmp_path, {"transactional": False, "default_schema": "app"})
    driver_schema_ok = runner_mode.driver(in_transaction=True)
    await runner_mode.call(
        runner_with_schema.execute_reconciliation,
        driver_schema_ok,
        ExtensionReconcilerDescriptor(name="adk", module_path=ok_path),
    )
    assert sum(1 for c in driver_schema_ok.calls if c == ("commit",)) == 2
    assert sum(1 for c in driver_schema_ok.calls if c == ("reset_migration_session_schema",)) == 1

    driver_psycopg = runner_mode.driver()
    driver_psycopg.side_effects["set_migration_non_transactional_schema"] = lambda s: driver_psycopg.events.append(
        f"set_non_tx_schema:{s}"
    )
    reset_attempts = 0

    def _reset_side_effect() -> None:
        nonlocal reset_attempts
        reset_attempts += 1
        if reset_attempts == 1:
            driver_psycopg.events.append("reset_schema(fail)")
            msg = "current transaction is aborted"
            raise RuntimeError(msg)
        driver_psycopg.events.append("reset_schema(ok)")

    driver_psycopg.side_effects["reset_migration_session_schema"] = _reset_side_effect
    driver_psycopg.side_effects["rollback"] = lambda: driver_psycopg.events.append("rollback")

    with pytest.raises(MigrationError):
        await runner_mode.call(
            runner_with_schema.execute_reconciliation,
            driver_psycopg,
            ExtensionReconcilerDescriptor(name="adk", module_path=fail_path),
        )
    assert driver_psycopg.events == [
        "set_non_tx_schema:app",
        "callback",
        "reset_schema(fail)",
        "rollback",
        "reset_schema(ok)",
    ]


def test_execute_reconciliation_sqlite_atomic_rollback_and_zero_ledger_writes(tmp_path: Path) -> None:
    """Failed transactional reconcile rolls back atomically on SQLite and successful runs never create ddl_migrations."""
    db_path = tmp_path / "atomic_sqlite.db"
    cfg = SqliteConfig(connection_config={"database": str(db_path)})
    try:
        with cfg.provide_session() as driver:
            driver.execute("CREATE TABLE seed_rows (id INTEGER PRIMARY KEY, label TEXT)")
            driver.commit()

        fail_reconcile = tmp_path / "fail_sqlite.py"
        fail_reconcile.write_text(
            "def reconcile(context):\n"
            "    context.driver.execute(\"INSERT INTO seed_rows (id, label) VALUES (1, 'rolled_back')\")\n"
            '    raise RuntimeError("boom")\n',
            encoding="utf-8",
        )
        ok_reconcile = tmp_path / "ok_sqlite.py"
        ok_reconcile.write_text(
            'def reconcile(context):\n    context.driver.execute("CREATE TABLE ext_reconciled (id INTEGER PRIMARY KEY)")\n',
            encoding="utf-8",
        )

        runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(cfg), {"litestar": {}})
        with cfg.provide_session() as driver, pytest.raises(MigrationError):
            runner.execute_reconciliation(
                driver, ExtensionReconcilerDescriptor(name="litestar", module_path=fail_reconcile)
            )

        with cfg.provide_session() as driver:
            assert driver.select("SELECT id FROM seed_rows") == []
            runner.execute_reconciliation(
                driver, ExtensionReconcilerDescriptor(name="litestar", module_path=ok_reconcile)
            )

        with cfg.provide_session() as driver:
            tables = {row["name"] for row in driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")}
    finally:
        cfg.close_pool()

    assert "ext_reconciled" in tables
    assert "ddl_migrations" not in tables


def test_execute_reconciliation_records_observability_metrics(tmp_path: Path) -> None:
    """ObservabilityRuntime records invocations, applied, duration_ms, and errors for reconcile operations."""
    ok_path = tmp_path / "obs_ok.py"
    ok_path.write_text("def reconcile(context):\n    return None\n", encoding="utf-8")
    fail_path = tmp_path / "obs_fail.py"
    fail_path.write_text('def reconcile(context):\n    raise RuntimeError("fail")\n', encoding="utf-8")

    cfg = SqliteConfig(connection_config={"database": ":memory:"})
    runtime = ObservabilityRuntime(config_name="test_cfg")
    runner = SyncMigrationRunner(tmp_path, {}, MigrationContext.from_config(cfg), {"litestar": {}}, runtime=runtime)
    try:
        with cfg.provide_session() as driver:
            runner.execute_reconciliation(driver, ExtensionReconcilerDescriptor(name="litestar", module_path=ok_path))
            with pytest.raises(MigrationError):
                runner.execute_reconciliation(
                    driver, ExtensionReconcilerDescriptor(name="litestar", module_path=fail_path)
                )
    finally:
        cfg.close_pool()

    snapshot = runtime.metrics_snapshot()
    assert snapshot["test_cfg.migrations.reconcile.invocations"] == 2.0
    assert snapshot["test_cfg.migrations.reconcile.applied"] == 1.0
    assert snapshot["test_cfg.migrations.reconcile.errors"] == 1.0
    assert "test_cfg.migrations.reconcile.duration_ms" in snapshot


@pytest.mark.parametrize("default_schema", [None, "tenant_a"], ids=["no-schema", "with-schema"])
async def test_nontransactional_failure_rolls_back_active_implicit_transaction(
    tmp_path: Path, runner_mode: _RunnerMode, default_schema: str | None
) -> None:
    """Failing non-transactional migrations and reconcilers roll back active implicit transactions regardless of schema."""
    cfg: dict[str, Any] = {"transactional": False}
    if default_schema is not None:
        cfg["default_schema"] = default_schema
    runner = runner_mode.runner(tmp_path, cfg)

    sql_driver = runner_mode.driver(in_transaction=True)
    sql_driver.side_effects["execute_script"] = ValueError("sql boom")

    with pytest.raises(ValueError, match="sql boom"):
        await runner_mode.call(runner.execute_upgrade, sql_driver, _failing_migration(tmp_path), use_transaction=False)

    expected_sql_calls = (
        [
            ("set_migration_non_transactional_schema", "tenant_a"),
            ("execute_script", _MIGRATION_STATEMENT),
            ("rollback",),
            ("reset_migration_session_schema",),
        ]
        if default_schema is not None
        else [("execute_script", _MIGRATION_STATEMENT), ("rollback",)]
    )
    assert sql_driver.calls == expected_sql_calls

    fail_reconcile = tmp_path / "fail_reconcile_implicit.py"
    fail_reconcile.write_text(
        'def reconcile(context):\n    context.driver.record_event("reconciler_ran_work")\n    raise RuntimeError("boom")\n',
        encoding="utf-8",
    )
    rec_driver = runner_mode.driver(in_transaction=True)
    rec_driver.side_effects["set_migration_non_transactional_schema"] = lambda schema: rec_driver.events.append(
        f"set_schema:{schema}"
    )
    rec_driver.side_effects["rollback"] = lambda: rec_driver.events.append("rollback")
    rec_driver.side_effects["reset_migration_session_schema"] = lambda: rec_driver.events.append("reset_schema")

    with pytest.raises(MigrationError, match="failed with RuntimeError"):
        await runner_mode.call(
            runner.execute_reconciliation,
            rec_driver,
            ExtensionReconcilerDescriptor(name="adk", module_path=fail_reconcile),
        )

    expected_events = (
        ["set_schema:tenant_a", "reconciler_ran_work", "rollback", "reset_schema"]
        if default_schema is not None
        else ["reconciler_ran_work", "rollback"]
    )
    assert rec_driver.events == expected_events


async def test_step_savepoints_isolate_nontransactional_reconciler_with_savepoint(
    tmp_path: Path, runner_mode: _RunnerMode
) -> None:
    """Non-transactional reconcilers under use_step_savepoints use savepoints and do not commit the outer transaction."""
    runner = runner_mode.runner(tmp_path, {"transactional": False})
    ok_path = tmp_path / "ok_outer_rec.py"
    ok_path.write_text('def reconcile(context):\n    context.driver.record_event("ok")\n', encoding="utf-8")
    fail_path = tmp_path / "fail_outer_rec.py"
    fail_path.write_text(
        'def reconcile(context):\n    context.driver.record_event("fail")\n    raise RuntimeError("boom")\n',
        encoding="utf-8",
    )

    driver = runner_mode.driver()
    with runner.use_step_savepoints(driver):
        await runner_mode.call(
            runner.execute_reconciliation, driver, ExtensionReconcilerDescriptor(name="adk", module_path=ok_path)
        )
        assert ("commit",) not in driver.calls
        with pytest.raises(MigrationError):
            await runner_mode.call(
                runner.execute_reconciliation, driver, ExtensionReconcilerDescriptor(name="adk", module_path=fail_path)
            )
    assert ("rollback",) not in driver.calls
    assert runner.pop_savepoint_recovered(driver) is True
    assert ("create_savepoint", "sqlspec_reconcile_step") in driver.calls
    assert ("rollback_to_savepoint", "sqlspec_reconcile_step") in driver.calls
    assert ("release_savepoint", "sqlspec_reconcile_step") in driver.calls


@pytest.mark.parametrize(
    ("first_name", "second_name"),
    [("0001_first.sql", "0001_second.sql"), ("0001_first.sql", "0001_first.py")],
    ids=["two-sql-same-version", "sql-and-py-same-version"],
)
def test_duplicate_migration_versions_raise_migration_error(tmp_path: Path, first_name: str, second_name: str) -> None:
    """Loading migration files raises MigrationError when two files share a version."""
    (tmp_path / first_name).write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    (tmp_path / second_name).write_text(
        "def up():\n    return ['SELECT 1;']\n"
        if second_name.endswith(".py")
        else "-- name: migrate-0001-up\nSELECT 1;\n",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(tmp_path)
    with pytest.raises(MigrationError, match="Duplicate migration version '0001'"):
        runner.get_migration_files()


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_sqlite_explicit_non_transactional_migration_runs_vacuum_and_pragma(
    tmp_path: Path, is_async: bool
) -> None:
    """Explicit -- transactional: false releases and re-acquires SQLite BEGIN IMMEDIATE so VACUUM succeeds."""
    from sqlspec.adapters.aiosqlite import AiosqliteConfig
    from sqlspec.adapters.sqlite import SqliteConfig
    from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands

    migrations_dir = tmp_path / "vacuum_migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_init.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    (migrations_dir / "0002_vacuum.sql").write_text(
        "-- transactional: false\n"
        "-- name: migrate-0002-up\n"
        "PRAGMA foreign_keys = OFF;\n"
        "VACUUM;\n"
        "PRAGMA foreign_keys = ON;\n",
        encoding="utf-8",
    )
    db_path = tmp_path / f"vacuum_{is_async}.db"
    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        try:
            await AsyncMigrationCommands(cfg_async).upgrade(echo=False)
            async with cfg_async.provide_session() as driver:
                rows = await driver.select("SELECT version_num FROM ddl_migrations ORDER BY version_num")
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        try:
            SyncMigrationCommands(cfg_sync).upgrade(echo=False)
            with cfg_sync.provide_session() as driver:
                rows = driver.select("SELECT version_num FROM ddl_migrations ORDER BY version_num")
        finally:
            cfg_sync.close_pool()

    assert [row["version_num"] for row in rows] == ["0001", "0002"]


def test_directive_scanning_restricted_to_leading_sql_header_comments(tmp_path: Path) -> None:
    """-- transactional: and -- schema: are ignored inside string literals, -down sections, and .py files."""
    from sqlspec.migrations.squash import _extract_sql_directives

    sql_path = tmp_path / "0001_body_comments.sql"
    sql_path.write_text(
        "-- name: migrate-0001-up\n"
        "SELECT '\n"
        "-- transactional: false\n"
        "-- schema: bad_schema\n"
        "';\n"
        "-- name: migrate-0001-down\n"
        "-- transactional: false\n"
        "-- schema: other_schema\n"
        "SELECT 1;\n",
        encoding="utf-8",
    )
    py_path = tmp_path / "0002_python.py"
    py_path.write_text(
        '"""\n-- transactional: false\n-- schema: py_schema\n"""\ndef up() -> list[str]:\n    return ["SELECT 1"]\n',
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(tmp_path)
    sql_meta = runner.load_migration(sql_path, "0001")
    py_meta = runner.load_migration(py_path, "0002")

    assert sql_meta["transactional"] is None
    assert sql_meta["schema"] is None
    assert _extract_sql_directives(sql_path) == (None, None)
    assert py_meta["transactional"] is None
    assert py_meta["schema"] is None


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_failed_migration_refreshes_runner_cache_for_retry(tmp_path: Path, is_async: bool) -> None:
    """Editing a failing .sql migration and retrying upgrade on the same config loads the updated SQL."""
    from sqlspec.adapters.aiosqlite import AiosqliteConfig
    from sqlspec.adapters.sqlite import SqliteConfig
    from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands

    migrations_dir = tmp_path / "retry_migrations"
    migrations_dir.mkdir()
    mig_file = migrations_dir / "0001_fixable.sql"
    mig_file.write_text("-- name: migrate-0001-up\nTHIS IS INVALID SQL;\n", encoding="utf-8")
    db_path = tmp_path / f"retry_{is_async}.db"

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
        )
        cmds_async = AsyncMigrationCommands(cfg_async)
        try:
            with pytest.raises(MigrationError):
                await cmds_async.upgrade(echo=False)
            mig_file.write_text("-- name: migrate-0001-up\nCREATE TABLE fixed_items (id INT);\n", encoding="utf-8")
            await cmds_async.upgrade(echo=False)
            async with cfg_async.provide_session() as driver:
                tables = await driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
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
            mig_file.write_text("-- name: migrate-0001-up\nCREATE TABLE fixed_items (id INT);\n", encoding="utf-8")
            cmds_sync.upgrade(echo=False)
            with cfg_sync.provide_session() as driver:
                tables = driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
        finally:
            cfg_sync.close_pool()

    assert "fixed_items" in {row["name"] for row in tables}


@pytest.mark.parametrize(
    ("is_async", "rollback_fails"),
    [(False, False), (False, True), (True, False), (True, True)],
    ids=["sync-rollback-ok", "sync-rollback-fail", "async-rollback-ok", "async-rollback-fail"],
)
async def test_non_transactional_sqlite_step_rolls_back_and_marks_unrecovered_on_failure(
    tmp_path: Path, is_async: bool, rollback_fails: bool
) -> None:
    """Failed explicit non-transactional SQLite steps roll back open transactions and mark failed rollbacks unrecovered."""

    class _FakeSyncDriver:
        def __init__(self) -> None:
            self.in_tx = True
            self.rollback_calls = 0
            self.commit_calls = 0
            self.executed: list[str] = []
            self.schema_resets = 0

        def _connection_in_transaction(self) -> bool:
            return self.in_tx

        def _has_implicit_transaction(self) -> bool:
            return False

        def commit(self) -> None:
            self.commit_calls += 1
            self.in_tx = False

        def rollback(self) -> None:
            self.rollback_calls += 1
            if rollback_fails:
                raise RuntimeError("rollback failed")
            self.in_tx = False

        def set_migration_non_transactional_schema(self, schema: str) -> None:
            self.executed.append(f"schema:{schema}")

        def reset_migration_session_schema(self) -> None:
            self.schema_resets += 1

        def execute_script(self, sql: str) -> None:
            self.in_tx = True
            raise RuntimeError("script boom")

        def execute(self, sql: str) -> None:
            self.executed.append(sql)
            if sql == "BEGIN IMMEDIATE":
                self.in_tx = True

    class _FakeAsyncDriver:
        def __init__(self) -> None:
            self.in_tx = True
            self.rollback_calls = 0
            self.commit_calls = 0
            self.executed: list[str] = []
            self.schema_resets = 0

        def _connection_in_transaction(self) -> bool:
            return self.in_tx

        async def _connection_in_transaction_async(self) -> bool:
            return self.in_tx

        async def commit(self) -> None:
            self.commit_calls += 1
            self.in_tx = False

        async def rollback(self) -> None:
            self.rollback_calls += 1
            if rollback_fails:
                raise RuntimeError("rollback failed")
            self.in_tx = False

        async def set_migration_non_transactional_schema(self, schema: str) -> None:
            self.executed.append(f"schema:{schema}")

        async def reset_migration_session_schema(self) -> None:
            self.schema_resets += 1

        async def execute_script(self, sql: str) -> None:
            self.in_tx = True
            raise RuntimeError("script boom")

        async def execute(self, sql: str) -> None:
            self.executed.append(sql)
            if sql == "BEGIN IMMEDIATE":
                self.in_tx = True

    if is_async:
        async_runner = AsyncMigrationRunner(tmp_path)
        async_driver = _FakeAsyncDriver()
        with async_runner.use_step_savepoints(async_driver), pytest.raises(RuntimeError, match="script boom"):
            await async_runner._execute_non_transactional_under_sqlite_lock(
                cast("Any", async_driver),
                ["INSERT INTO t VALUES (1);"],
                default_schema="aux",
                on_success=None,
                start_time=0.0,
            )
        assert async_driver.rollback_calls == 1
        assert async_driver.schema_resets == 1
        assert async_runner.pop_unrecovered_step_failure(async_driver) is rollback_fails
        if not rollback_fails:
            assert "BEGIN IMMEDIATE" in async_driver.executed
    else:
        sync_runner = SyncMigrationRunner(tmp_path)
        sync_driver = _FakeSyncDriver()
        with sync_runner.use_step_savepoints(sync_driver), pytest.raises(RuntimeError, match="script boom"):
            sync_runner._execute_non_transactional_under_sqlite_lock(
                cast("Any", sync_driver),
                ["INSERT INTO t VALUES (1);"],
                default_schema="aux",
                on_success=None,
                start_time=0.0,
            )
        assert sync_driver.rollback_calls == 1
        assert sync_driver.schema_resets == 1
        assert sync_runner.pop_unrecovered_step_failure(sync_driver) is rollback_fails
        if not rollback_fails:
            assert "BEGIN IMMEDIATE" in sync_driver.executed
