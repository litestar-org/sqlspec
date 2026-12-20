"""Unit tests for migration execution using real SQLite and aiosqlite sessions."""

import ast
import os
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.builder._ddl import CreateTable
from sqlspec.exceptions import MigrationError
from sqlspec.migrations import MigrationLoadError
from sqlspec.migrations._backup import create_backup, restore_backup
from sqlspec.migrations.commands import SyncMigrationCommands
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.fix import MigrationFixer
from sqlspec.migrations.loaders import PythonFileLoader, find_project_root
from sqlspec.migrations.runner import SyncMigrationRunner
from sqlspec.migrations.schema import SchemaTarget, ensure_schema_async, ensure_schema_sync
from sqlspec.migrations.squash import MigrationSquasher, SquashPlan
from sqlspec.migrations.templates import build_template_settings
from sqlspec.migrations.tracker import SyncMigrationTracker
from sqlspec.migrations.utils import create_migration_file
from sqlspec.migrations.validation import validate_squash_idempotency, validate_squash_range
from sqlspec.migrations.version import extract_migration_version, parse_version
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime


@pytest.fixture
def temp_workspace_with_migrations(tmp_path: Path) -> Path:
    """Create a temporary workspace with a migrations directory."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    return tmp_path


def test_tracking_table_sql_generation() -> None:
    """Test migration tracking table SQL generation."""
    tracker = SyncMigrationTracker("test_migrations")

    create_sql = tracker._tracking_table_ddl()

    assert hasattr(create_sql, "to_statement")
    stmt = create_sql.to_statement()
    assert "CREATE TABLE" in stmt.raw_sql.upper()
    assert "test_migrations" in stmt.raw_sql
    assert "version_num" in stmt.raw_sql
    assert "description" in stmt.raw_sql
    assert "applied_at" in stmt.raw_sql
    assert "execution_time_ms" in stmt.raw_sql
    assert "checksum" in stmt.raw_sql
    assert "applied_by" in stmt.raw_sql


def test_current_version_sql_generation() -> None:
    """Test current version query SQL generation."""
    tracker = SyncMigrationTracker("test_migrations")

    version_sql = tracker._current_version_query()

    assert hasattr(version_sql, "to_statement")
    stmt = version_sql.to_statement()
    assert "SELECT" in stmt.raw_sql.upper()
    assert "version_num" in stmt.raw_sql
    assert "test_migrations" in stmt.raw_sql
    assert "ORDER BY" in stmt.raw_sql.upper()
    assert "LIMIT" in stmt.raw_sql.upper()


def test_applied_migrations_sql_generation() -> None:
    """Test applied migrations query SQL generation."""
    tracker = SyncMigrationTracker("test_migrations")

    applied_sql = tracker._applied_migrations_query()

    assert hasattr(applied_sql, "to_statement")
    stmt = applied_sql.to_statement()
    assert "SELECT" in stmt.raw_sql.upper()
    assert "*" in stmt.raw_sql
    assert "test_migrations" in stmt.raw_sql.lower()
    assert "ORDER BY" in stmt.raw_sql.upper()
    assert "execution_sequence" in stmt.raw_sql.lower()


def test_record_migration_sql_generation() -> None:
    """Test migration recording SQL generation."""
    tracker = SyncMigrationTracker("test_migrations")

    record_sql = tracker._record_migration_statement(
        version="0001",
        version_type="sequential",
        execution_sequence=1,
        description="test migration",
        execution_time_ms=250,
        checksum="abc123",
        applied_by="test_user",
    )

    assert hasattr(record_sql, "to_statement")
    stmt = record_sql.to_statement()
    assert "INSERT INTO" in stmt.raw_sql.upper()
    assert "test_migrations" in stmt.raw_sql
    assert "VALUES" in stmt.raw_sql.upper()

    params = stmt.parameters
    assert "0001" in str(params) or "0001" in stmt.raw_sql
    assert "test migration" in str(params) or "test migration" in stmt.raw_sql


def test_remove_migration_sql_generation() -> None:
    """Test migration removal SQL generation."""
    tracker = SyncMigrationTracker("test_migrations")

    remove_sql = tracker._remove_migration_statement("0001")

    assert hasattr(remove_sql, "to_statement")
    stmt = remove_sql.to_statement()
    assert "DELETE" in stmt.raw_sql.upper()
    assert "test_migrations" in stmt.raw_sql
    assert "WHERE" in stmt.raw_sql.upper()
    assert "version_num" in stmt.raw_sql


def test_single_migration_upgrade_execution(temp_workspace_with_migrations: Path) -> None:
    """Test execution of a single migration upgrade against a real SQLite database."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    migration_file = migrations_dir / "0001_create_users.sql"
    migration_file.write_text(
        """
-- name: migrate-0001-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE NOT NULL
);

-- name: migrate-0001-down
DROP TABLE users;
""",
        encoding="utf-8",
    )

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(migrations_dir, context=MigrationContext.from_config(config))
    migration = runner.load_migration(migration_file)
    try:
        with config.provide_session() as driver:
            _, elapsed_ms = runner.execute_upgrade(driver, migration)
            assert elapsed_ms >= 0
            tables = {row["name"] for row in driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")}
            assert "users" in tables
    finally:
        config.close_pool()


def test_single_migration_downgrade_execution(temp_workspace_with_migrations: Path) -> None:
    """Test execution of a single migration downgrade against a real SQLite database."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    migration_file = migrations_dir / "0001_create_users.sql"
    migration_file.write_text(
        """
-- name: migrate-0001-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE NOT NULL
);

-- name: migrate-0001-down
DROP TABLE users;
""",
        encoding="utf-8",
    )

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(migrations_dir, context=MigrationContext.from_config(config))
    migration = runner.load_migration(migration_file)
    try:
        with config.provide_session() as driver:
            runner.execute_upgrade(driver, migration)
            _, elapsed_ms = runner.execute_downgrade(driver, migration)
            assert elapsed_ms >= 0
            tables = {row["name"] for row in driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")}
            assert "users" not in tables
    finally:
        config.close_pool()


def test_multiple_migrations_execution_order(temp_workspace_with_migrations: Path) -> None:
    """Test discovery ordering and sequential execution of multiple migrations on SQLite."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    migrations = [
        ("0003_add_indexes.sql", "CREATE INDEX idx_users_email ON users(email);", "DROP INDEX idx_users_email;"),
        (
            "0001_create_users.sql",
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT);",
            "DROP TABLE users;",
        ),
        (
            "0002_add_products.sql",
            "CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, price REAL);",
            "DROP TABLE products;",
        ),
    ]
    for filename, up_sql, down_sql in migrations:
        version = filename.split("_")[0]
        (migrations_dir / filename).write_text(
            f"-- name: migrate-{version}-up\n{up_sql}\n\n-- name: migrate-{version}-down\n{down_sql}\n",
            encoding="utf-8",
        )

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(migrations_dir, context=MigrationContext.from_config(config))
    migration_files = runner.get_migration_files()
    assert [version for version, _ in migration_files] == ["0001", "0002", "0003"]

    try:
        with config.provide_session() as driver:
            for _, file_path in migration_files:
                migration = runner.load_migration(file_path)
                runner.execute_upgrade(driver, migration)
            objects = {
                (row["type"], row["name"])
                for row in driver.select("SELECT type, name FROM sqlite_master WHERE type IN ('table', 'index')")
            }
            assert ("table", "users") in objects
            assert ("table", "products") in objects
            assert ("index", "idx_users_email") in objects
    finally:
        config.close_pool()


def test_migration_with_no_downgrade(temp_workspace_with_migrations: Path) -> None:
    """Test migration execution when no downgrade query is defined."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    migration_file = migrations_dir / "0001_irreversible.sql"
    migration_file.write_text(
        """
-- name: migrate-0001-up
CREATE TABLE irreversible_data (id INTEGER PRIMARY KEY);
""",
        encoding="utf-8",
    )

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(migrations_dir, context=MigrationContext.from_config(config))
    migration = runner.load_migration(migration_file)

    assert migration["has_upgrade"] is True
    assert migration["has_downgrade"] is False

    try:
        with config.provide_session() as driver:
            runner.execute_upgrade(driver, migration)
            result = runner.execute_downgrade(driver, migration)
            assert result == (None, 0)
            tables = {row["name"] for row in driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")}
            assert "irreversible_data" in tables
    finally:
        config.close_pool()


def test_migration_state_recording() -> None:
    """Test recording migration state in a real SQLite tracking table."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(
                driver, version="0001", description="create users table", execution_time_ms=150, checksum="abc123def456"
            )
            applied_migrations = tracker.get_applied_migrations(driver)
            assert len(applied_migrations) == 1
            migration = applied_migrations[0]
            assert migration["version_num"] == "0001"
            assert migration["description"] == "create users table"
            assert migration["execution_time_ms"] == 150
            assert migration["checksum"] == "abc123def456"
    finally:
        config.close_pool()


def test_current_version_tracking() -> None:
    """Test current version tracking across multiple recorded migrations in SQLite."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            assert tracker.get_current_version(driver) is None
            for version, desc, time_ms, checksum in [
                ("0001", "initial schema", 100, "hash1"),
                ("0002", "add users", 150, "hash2"),
                ("0003", "add indexes", 75, "hash3"),
            ]:
                tracker.record_migration(driver, version, desc, time_ms, checksum)
            assert tracker.get_current_version(driver) == "0003"
    finally:
        config.close_pool()


def test_migration_removal() -> None:
    """Test migration removal from a real SQLite tracking table."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "0001", "first", 100, "hash1")
            tracker.record_migration(driver, "0002", "second", 150, "hash2")
            tracker.record_migration(driver, "0003", "third", 75, "hash3")

            assert len(tracker.get_applied_migrations(driver)) == 3
            assert tracker.get_current_version(driver) == "0003"

            tracker.remove_migration(driver, "0003")
            assert len(tracker.get_applied_migrations(driver)) == 2
            assert tracker.get_current_version(driver) == "0002"

            tracker.remove_migration(driver, "0001")
            remaining = tracker.get_applied_migrations(driver)
            assert [row["version_num"] for row in remaining] == ["0002"]
    finally:
        config.close_pool()


def test_applied_migrations_ordering() -> None:
    """Test that applied migrations are returned ordered by execution_sequence."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            for version, desc in [
                ("0003", "third migration"),
                ("0001", "first migration"),
                ("0002", "second migration"),
            ]:
                tracker.record_migration(driver, version, desc, 100, f"hash_{version}")
            applied = tracker.get_applied_migrations(driver)
            assert [m["version_num"] for m in applied] == ["0003", "0001", "0002"]
    finally:
        config.close_pool()


def test_migration_execution_failure(temp_workspace_with_migrations: Path) -> None:
    """Test that invalid SQL inside an upgrade migration fails and rolls back on SQLite."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    migration_file = migrations_dir / "0001_broken.sql"
    migration_file.write_text(
        """
-- name: migrate-0001-up
CREATE TABLE should_rollback (id INTEGER PRIMARY KEY);
INVALID SQL STATEMENT THAT SHOULD FAIL;

-- name: migrate-0001-down
DROP TABLE IF EXISTS nonexistent_table;
""",
        encoding="utf-8",
    )

    config = SqliteConfig(connection_config={"database": ":memory:"})
    runner = SyncMigrationRunner(migrations_dir, context=MigrationContext.from_config(config))
    migration = runner.load_migration(migration_file)
    try:
        with config.provide_session() as driver:
            with pytest.raises(Exception):
                runner.execute_upgrade(driver, migration, use_transaction=True)
            tables = {row["name"] for row in driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")}
            assert "should_rollback" not in tables
    finally:
        config.close_pool()


def test_missing_upgrade_migration(temp_workspace_with_migrations: Path) -> None:
    """Test handling of migration files missing the required up query."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    migration_file = migrations_dir / "0001_downgrade_only.sql"
    migration_file.write_text(
        """
-- name: migrate-0001-down
DROP TABLE legacy_table;
""",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(migrations_dir)
    with pytest.raises(MigrationLoadError, match="missing required 'up' query"):
        runner.load_migration(migration_file)


def test_corrupted_migration_file(temp_workspace_with_migrations: Path) -> None:
    """Test handling of corrupted migration files with no valid migrate-*-up query."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    migration_file = migrations_dir / "0001_corrupted.sql"
    migration_file.write_text(
        """
This is not a valid migration file format.
It has no proper named query structure.
-- name: incomplete
SELECT * FROM
""",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(migrations_dir)
    with pytest.raises(MigrationLoadError):
        runner.load_migration(migration_file)


def test_duplicate_version_detection(temp_workspace_with_migrations: Path) -> None:
    """Test detection of duplicate migration versions."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    (migrations_dir / "0001_first.sql").write_text("-- name: migrate-0001-up\nCREATE TABLE first (id INTEGER);\n")
    (migrations_dir / "0001_second.sql").write_text("-- name: migrate-0001-up\nCREATE TABLE second (id INTEGER);\n")

    runner = SyncMigrationRunner(migrations_dir)
    with pytest.raises(MigrationError, match="Duplicate migration version '0001'"):
        runner.get_migration_files()


def test_upgrade_records_migration_returning_no_statements(temp_workspace_with_migrations: Path) -> None:
    """A migration whose up() returns no statements is recorded in real SQLite and never re-applied."""
    migrations_dir = temp_workspace_with_migrations / "migrations"
    (migrations_dir / "0001_create_table.py").write_text(
        '"""Create the example table."""\n\n\n'
        "def up() -> list[str]:\n"
        '    return ["CREATE TABLE example (id INTEGER)"]\n\n\n'
        "def down() -> list[str]:\n"
        '    return ["DROP TABLE example"]\n',
        encoding="utf-8",
    )
    (migrations_dir / "0002_conditional_noop.py").write_text(
        '"""Conditional migration with nothing to do."""\n\n\n'
        "def up() -> list[str]:\n"
        "    return []\n\n\n"
        "def down() -> list[str]:\n"
        "    return []\n",
        encoding="utf-8",
    )

    db_path = temp_workspace_with_migrations / "noop_migration.db"
    config = SqliteConfig(
        connection_config={"database": str(db_path)}, migration_config={"script_location": str(migrations_dir)}
    )
    commands = SyncMigrationCommands(config)
    try:
        commands.upgrade(echo=False)

        with config.provide_session() as driver:
            applied = {record["version_num"] for record in commands.tracker.get_applied_migrations(driver)}
        assert applied == {"0001", "0002"}

        commands.upgrade(echo=False)

        with config.provide_session() as driver:
            all_migrations = commands.runner.get_migration_files()
            applied_after = {record["version_num"] for record in commands.tracker.get_applied_migrations(driver)}
            pending = commands._collect_pending_migrations(all_migrations, applied_after, "head")
        assert applied_after == {"0001", "0002"}
        assert pending == []

        commands.downgrade("0001", echo=False)

        with config.provide_session() as driver:
            remaining = {record["version_num"] for record in commands.tracker.get_applied_migrations(driver)}
        assert remaining == {"0001"}
    finally:
        config.close_pool()


def test_squash_update_database_reads_target_file_and_retains_backup_until_commit(tmp_path: Path) -> None:
    """Verify squash(update_database=True) updates real SQLite tracking records and creates the squashed file."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_first.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE t1 (id INTEGER PRIMARY KEY);\n-- name: migrate-0001-down\nDROP TABLE t1;\n",
        encoding="utf-8",
    )
    (migrations_dir / "0002_second.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE t2 (id INTEGER PRIMARY KEY);\n-- name: migrate-0002-down\nDROP TABLE t2;\n",
        encoding="utf-8",
    )

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "squash.db")},
        migration_config={"script_location": str(migrations_dir)},
    )
    commands = SyncMigrationCommands(config)
    try:
        commands.upgrade(echo=False)
        commands.squash("0001", "0002", "release", yes=True, update_database=True)

        assert (migrations_dir / "0001_release.sql").exists()
        assert not (migrations_dir / "0002_second.sql").exists()
        with config.provide_session() as driver:
            rows = commands.tracker.get_applied_migrations(driver)
        assert [row["version_num"] for row in rows] == ["0001"]
        assert rows[0]["replaces"] == "0001,0002"
    finally:
        config.close_pool()


def test_stamp_records_all_ancestor_migrations_and_supports_base(tmp_path: Path) -> None:
    """Verify stamp(revision) records all ancestor migrations in SQLite and stamp('base') clears them."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_first.sql").write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    (migrations_dir / "0002_second.sql").write_text("-- name: migrate-0002-up\nSELECT 2;\n", encoding="utf-8")
    (migrations_dir / "0003_third.sql").write_text("-- name: migrate-0003-up\nSELECT 3;\n", encoding="utf-8")

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "stamp.db")},
        migration_config={"script_location": str(migrations_dir)},
    )
    commands = SyncMigrationCommands(config)
    try:
        commands.stamp("0002")
        with config.provide_session() as driver:
            recorded = [row["version_num"] for row in commands.tracker.get_applied_migrations(driver)]
        assert recorded == ["0001", "0002"]

        commands.stamp("base")
        with config.provide_session() as driver:
            after_base = commands.tracker.get_applied_migrations(driver)
        assert after_base == []
    finally:
        config.close_pool()


def test_calculate_checksum_strips_version_headers_across_fix(tmp_path: Path) -> None:
    """Verify calculate_checksum produces identical checksum before and after fix rewrites -- Version:."""
    settings = build_template_settings({})
    mig_file = create_migration_file(tmp_path, "20251011120000", "init_schema", "sql", template_settings=settings)
    runner = SyncMigrationRunner(tmp_path)
    before_checksum = runner.calculate_checksum(mig_file.read_text(encoding="utf-8"))

    fixer = MigrationFixer(tmp_path)
    fixer.update_file_content(mig_file, "20251011120000", "0001")
    after_checksum = runner.calculate_checksum(mig_file.read_text(encoding="utf-8"))
    assert before_checksum == after_checksum


def test_migration_version_equality_and_ordering_antisymmetry() -> None:
    """Verify parse_version('1') and parse_version('0001') are equal and preserve antisymmetry."""
    v1 = parse_version("1")
    v2 = parse_version("0001")
    assert v1 == v2
    assert hash(v1) == hash(v2)
    assert not (v1 < v2)
    assert not (v1 > v2)
    assert v1 <= v2
    assert v1 >= v2


def test_downgrade_aborts_when_migration_lacks_downgrade(tmp_path: Path) -> None:
    """Verify downgrade aborts and leaves SQLite tracking records intact when a migration has no down SQL."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_first.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE t1 (id INT);\n-- name: migrate-0001-down\nDROP TABLE t1;\n",
        encoding="utf-8",
    )
    (migrations_dir / "0002_second.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE t2 (id INT);\n", encoding="utf-8"
    )

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "no_down.db")},
        migration_config={"script_location": str(migrations_dir)},
    )
    commands = SyncMigrationCommands(config)
    try:
        commands.upgrade(echo=False)
        with pytest.raises(MigrationError):
            commands.downgrade(revision="base", echo=False)
        with config.provide_session() as driver:
            applied = [row["version_num"] for row in commands.tracker.get_applied_migrations(driver)]
        assert applied == ["0001", "0002"]
    finally:
        config.close_pool()


def test_execute_migration_sql_resets_session_schema_before_on_success(tmp_path: Path) -> None:
    """Verify _execute_migration_sql resets session schema before invoking on_success."""
    call_order: list[str] = []

    class _SchemaConfig:
        supports_migration_schemas = True
        supports_transactional_ddl = True
        migration_config: dict[str, Any] = {}

    class _SchemaRecordingDriver:
        def has_schema(self, schema: str) -> bool:
            call_order.append(f"has:{schema}")
            return True

        def begin(self) -> None:
            call_order.append("begin")

        def set_migration_session_schema(self, schema: str) -> None:
            call_order.append(f"set:{schema}")

        def execute_script(self, sql: str) -> None:
            call_order.append(f"exec:{sql}")

        def reset_migration_session_schema(self) -> None:
            call_order.append("reset")

        def commit(self) -> None:
            call_order.append("commit")

        def rollback(self) -> None:
            call_order.append("rollback")

    runner = SyncMigrationRunner(tmp_path, context=MigrationContext(config=cast("Any", _SchemaConfig())))
    migration: Any = {"version": "0001", "schema": "custom_schema"}
    runner._execute_migration_sql(
        cast("Any", _SchemaRecordingDriver()),
        ["CREATE TABLE t (id INT)"],
        migration=migration,
        use_transaction=True,
        on_success=lambda _: call_order.append("on_success"),
        start_time=0.0,
    )
    assert call_order.index("reset") < call_order.index("on_success")


def test_upgrade_failure_logs_failed_summary_and_records_partial_metrics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify upgrade logs status='failed' when a real SQLite migration fails."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_broken.sql").write_text(
        "-- name: migrate-0001-up\nINVALID SQL SYNTAX FOR FAILURE TEST;\n", encoding="utf-8"
    )

    recorded_summaries: list[dict[str, Any]] = []

    def _capture_summary(*_args: Any, **kwargs: Any) -> None:
        recorded_summaries.append(kwargs)

    monkeypatch.setattr("sqlspec.migrations.commands._log_command_summary", _capture_summary)

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "fail_summary.db")},
        migration_config={"script_location": str(migrations_dir)},
    )
    commands = SyncMigrationCommands(config)
    try:
        with pytest.raises(MigrationError):
            commands.upgrade(echo=False)
        assert recorded_summaries
        assert recorded_summaries[-1]["status"] == "failed"
        assert recorded_summaries[-1]["error"] is not None
    finally:
        config.close_pool()


def test_synchronize_version_records_reconciles_with_pending_timestamp_present(tmp_path: Path) -> None:
    """Verify upgrade reconciliation renames fixed migrations in SQLite even when another timestamp exists."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    f1 = migrations_dir / "0001_init.sql"
    f1.write_text("-- name: migrate-0001-up\nCREATE TABLE t1 (id INT);\n", encoding="utf-8")
    (migrations_dir / "20251011150000_new.sql").write_text(
        "-- name: migrate-20251011150000-up\nCREATE TABLE t2 (id INT);\n", encoding="utf-8"
    )

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "sync_versions.db")},
        migration_config={"script_location": str(migrations_dir)},
    )
    commands = SyncMigrationCommands(config)
    checksum_0001 = commands.runner.calculate_checksum(f1.read_text(encoding="utf-8"))
    try:
        with config.provide_session() as driver:
            commands.tracker.ensure_tracking_table(driver)
            commands.tracker.record_migration(driver, "20251011120000", "init", 10, checksum_0001)
            commands._synchronized_applied_versions(
                driver, auto_sync=True, dry_run=False, use_logger=False, echo=False, summary_only=False
            )
            versions = [row["version_num"] for row in commands.tracker.get_applied_migrations(driver)]
        assert versions == ["0001"]
    finally:
        config.close_pool()


def test_squash_when_target_filename_matches_first_source_file(tmp_path: Path) -> None:
    """Verify apply_squash and validate_squash_idempotency succeed when target_path == source_migrations[0]."""
    f1 = tmp_path / "0001_initial.sql"
    f1.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    f2 = tmp_path / "0002_users.sql"
    f2.write_text("-- name: migrate-0002-up\nSELECT 2;\n", encoding="utf-8")

    assert validate_squash_idempotency([f1, f2], f1) == "ready"

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("0001", "0002", "initial")
    squasher.apply_squash(plans)

    assert f1.exists()
    assert not f2.exists()


def test_downgrade_to_core_revision_does_not_revert_extension_migrations(tmp_path: Path) -> None:
    """Verify _collect_revert_migrations('0001') ignores applied ext_* migrations."""
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, migration_config={"script_location": str(tmp_path)}
    )
    commands = SyncMigrationCommands(config)
    try:
        applied: list[Any] = [{"version_num": "0001"}, {"version_num": "0002"}, {"version_num": "ext_adk_0001"}]
        to_revert = commands._collect_revert_migrations(applied, "0001")
        assert [m["version_num"] for m in to_revert] == ["0002"]
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_python_squash_with_none_downgrade_loads_cleanly(tmp_path: Path) -> None:
    """Verify generate_python_squash with down_sql=[] emits valid Python that PythonFileLoader loads."""
    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    target = tmp_path / "0001_squash.py"
    plan = SquashPlan(
        source_migrations=[("0001", tmp_path / "0001_a.sql")],
        target_version="0001",
        target_path=target,
        description="squash",
        source_versions=["0001"],
    )
    content = squasher.generate_python_squash(plan, up_sql=["SELECT 1;"], down_sql=[])
    target.write_text(content, encoding="utf-8")
    ast.parse(content)

    loader = PythonFileLoader(tmp_path)
    assert await loader.get_up_sql(target) == ["SELECT 1;"]
    assert await loader.get_down_sql(target) is None
    assert loader.has_downgrade(target) is False


def test_load_migration_does_not_execute_python_down_function(tmp_path: Path) -> None:
    """Verify SyncMigrationRunner.load_migration inspects has_downgrade without invoking down()."""
    py_file = tmp_path / "0001_side_effect.py"
    py_file.write_text(
        "def up():\n    return 'SELECT 1'\ndef down():\n    raise RuntimeError('down should not be called during load_migration')\n",
        encoding="utf-8",
    )
    runner = SyncMigrationRunner(tmp_path)
    metadata = runner.load_migration(py_file, "0001")
    assert metadata["has_downgrade"] is True


def test_is_squash_already_applied_raises_on_partial_overlap() -> None:
    """Verify SyncMigrationTracker.is_squash_already_applied raises MigrationError on partial overlap in SQLite."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    tracker = SyncMigrationTracker()
    try:
        with config.provide_session() as driver:
            tracker.ensure_tracking_table(driver)
            tracker.record_migration(driver, "0001", "first", 10, "a" * 64)
            with pytest.raises(MigrationError, match="Partial squash state detected"):
                tracker.is_squash_already_applied(driver, "0001", ["0001", "0002"])
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_ensure_schema_respects_autocommit() -> None:
    """Verify ensure_schema_sync and ensure_schema_async skip commit when autocommit=True."""
    ddl = CreateTable("test_tbl").column("id", "INTEGER")
    target = SchemaTarget("test_tbl", ddl)

    class _SyncCommitProxy:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.driver_features = {**inner.driver_features, "autocommit": True}
            self.commits = 0

        def commit(self) -> None:
            self.commits += 1
            self._inner.commit()

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    class _AsyncCommitProxy:
        def __init__(self, inner: Any) -> None:
            self._inner = inner
            self.driver_features = {**inner.driver_features, "autocommit": True}
            self.commits = 0

        async def commit(self) -> None:
            self.commits += 1
            await self._inner.commit()

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    sync_config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with sync_config.provide_session() as sync_driver:
            sync_proxy = _SyncCommitProxy(sync_driver)
            ensure_schema_sync(cast("Any", sync_proxy), [target], manage_schema=True, create_schema=True)
            assert sync_proxy.commits == 0
            assert "test_tbl" in {
                row["name"] for row in sync_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
            }
    finally:
        sync_config.close_pool()

    async_config = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        async with async_config.provide_session() as async_driver:
            async_proxy = _AsyncCommitProxy(async_driver)
            await ensure_schema_async(cast("Any", async_proxy), [target], manage_schema=True, create_schema=True)
            assert async_proxy.commits == 0
            assert "test_tbl" in {
                row["name"] for row in await async_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
            }
    finally:
        await async_config.close_pool()


def test_squash_preserves_transactional_and_schema_directives_and_extension_versions(tmp_path: Path) -> None:
    """Verify MigrationSquasher groups by transactional/schema directives and supports ext_* versions."""
    f1 = tmp_path / "ext_adk_0001_a.sql"
    f1.write_text("-- transactional: false\n-- schema: custom\n-- name: migrate-ext_adk_0001-up\nSELECT 1;\n")
    f2 = tmp_path / "ext_adk_0002_b.sql"
    f2.write_text("-- transactional: false\n-- schema: custom\n-- name: migrate-ext_adk_0002-up\nSELECT 2;\n")

    migrations = [("ext_adk_0001", f1), ("ext_adk_0002", f2)]
    in_range = validate_squash_range(migrations, "ext_adk_0001", "ext_adk_0002")
    assert len(in_range) == 2

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("ext_adk_0001", "ext_adk_0002", "release")
    assert len(plans) == 1
    content = squasher.generate_squashed_content(plans[0], ["SELECT 1;"], [])
    assert "-- transactional: false" in content
    assert "-- schema: custom" in content


def test_load_all_migrations_joins_multi_statement_python_migrations(tmp_path: Path) -> None:
    """Verify load_all_migrations joins multi-statement Python migrations instead of truncating to up_sql[0]."""
    py_file = tmp_path / "0001_multi.py"
    py_file.write_text("def up():\n    return ['SELECT 1', 'SELECT 2']\n", encoding="utf-8")
    runner = SyncMigrationRunner(tmp_path)
    all_queries = runner.load_all_migrations()
    assert "SELECT 2" in all_queries["migrate-0001-up"].sql


def test_extract_migration_version_zero_pads_extension_versions() -> None:
    """Verify extract_migration_version zero-pads sequential extension versions."""
    assert extract_migration_version("ext_adk_1_init") == "ext_adk_0001"
    assert extract_migration_version("1_init") == "0001"


@pytest.mark.anyio
async def test_python_loader_accepts_context_when_none_and_handles_keyword_only(tmp_path: Path) -> None:
    """Verify PythonFileLoader passes None to required positional context and skips keyword-only defaults."""
    f1 = tmp_path / "0001_ctx.py"
    f1.write_text(
        "def up(context):\n    return 'SELECT 1' if context is None else 'SELECT 2'\n"
        "def down(*, dry_run: bool = False):\n    return 'DROP TABLE t'\n",
        encoding="utf-8",
    )
    loader = PythonFileLoader(tmp_path, context=None)
    assert await loader.get_up_sql(f1) == ["SELECT 1"]
    assert await loader.get_down_sql(f1) == ["DROP TABLE t"]


def test_downgrade_records_reverted_metric(tmp_path: Path) -> None:
    """Verify downgrade records the 'reverted' metric on a real SQLite migration lifecycle."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_first.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE metric_t (id INTEGER PRIMARY KEY);\n"
        "-- name: migrate-0001-down\nDROP TABLE metric_t;\n",
        encoding="utf-8",
    )

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "reverted_metric.db")},
        migration_config={"script_location": str(migrations_dir)},
        observability_config=ObservabilityConfig(),
    )
    runtime = ObservabilityRuntime(config_name="downgrade_metric_test")
    commands = SyncMigrationCommands(config)
    commands._runtime = runtime
    try:
        commands.upgrade(echo=False)
        commands.downgrade(revision="-1", echo=False)
        metrics = runtime.metrics_snapshot()
        assert any(key.endswith(".reverted") and value == 1.0 for key, value in metrics.items())
    finally:
        config.close_pool()


def test_load_metadata_cache_hit_respects_explicit_version(tmp_path: Path) -> None:
    """Verify BaseMigrationRunner._load_metadata updates version on cache hit when explicit version is passed."""
    f1 = tmp_path / "0001_init.sql"
    f1.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    runner = SyncMigrationRunner(tmp_path)
    meta1 = runner._load_metadata(f1, None)
    assert meta1["version"] == "0001"
    meta2 = runner._load_metadata(f1, "ext_adk_0001")
    assert meta2["version"] == "ext_adk_0001"


def test_fixer_rollback_deletes_backup_and_create_backup_avoids_same_second_collision(tmp_path: Path) -> None:
    """Verify MigrationFixer.rollback deletes backup and create_backup handles multiple calls in same second."""
    mig_dir = tmp_path / "migrations"
    mig_dir.mkdir()
    (mig_dir / "0001_init.sql").write_text("SELECT 1;\n", encoding="utf-8")

    b1 = create_backup(mig_dir)
    b2 = create_backup(mig_dir)
    assert b1 != b2
    restore_backup(mig_dir, b1, delete_backup=True)
    restore_backup(mig_dir, b2, delete_backup=True)

    fixer = MigrationFixer(mig_dir)
    backup_path = fixer.create_backup()
    assert backup_path.exists()
    fixer.rollback()
    assert not backup_path.exists()
    assert fixer.backup_path is None


def test_find_project_root_stops_before_foreign_uid_ancestor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """find_project_root stops climbing on POSIX before entering a different non-root UID directory."""
    if not hasattr(os, "getuid"):
        pytest.skip("POSIX os.getuid required")

    foreign_root = tmp_path / "foreign_workspace"
    user_parent = foreign_root / "team"
    migrations_dir = user_parent / "migrations"
    migrations_dir.mkdir(parents=True)
    (foreign_root / "pyproject.toml").write_text("[project]\nname = 'foreign'\n", encoding="utf-8")

    current_uid = os.getuid()
    foreign_uid = current_uid + 1000
    resolved_foreign = foreign_root.resolve()
    orig_stat = Path.stat

    def _mock_stat(self_path: Path, *, follow_symlinks: bool = True) -> Any:
        result = orig_stat(self_path, follow_symlinks=follow_symlinks)
        if self_path == resolved_foreign:
            return SimpleNamespace(st_uid=foreign_uid, st_mode=result.st_mode)
        return SimpleNamespace(st_uid=current_uid, st_mode=result.st_mode)

    monkeypatch.setattr(Path, "stat", _mock_stat)
    assert find_project_root(migrations_dir) == user_parent.resolve()

    user_migrations_directly_under_foreign = foreign_root / "direct_migrations"
    user_migrations_directly_under_foreign.mkdir()
    assert find_project_root(user_migrations_directly_under_foreign) == user_migrations_directly_under_foreign.resolve()

    root_owned_workspace = tmp_path / "root_workspace"
    child_dir = root_owned_workspace / "migrations"
    child_dir.mkdir(parents=True)
    (root_owned_workspace / "pyproject.toml").write_text("[project]\nname = 'rootpkg'\n", encoding="utf-8")
    resolved_root_ws = root_owned_workspace.resolve()

    def _mock_stat_root(self_path: Path, *, follow_symlinks: bool = True) -> Any:
        result = orig_stat(self_path, follow_symlinks=follow_symlinks)
        if self_path == resolved_root_ws:
            return SimpleNamespace(st_uid=0, st_mode=result.st_mode)
        return SimpleNamespace(st_uid=current_uid, st_mode=result.st_mode)

    monkeypatch.setattr(Path, "stat", _mock_stat_root)
    assert find_project_root(child_dir) == resolved_root_ws


def _override_stat(monkeypatch: pytest.MonkeyPatch, overrides: "dict[tuple[Path, bool], dict[str, int]]") -> None:
    """Replace selected ``os.stat`` fields, keyed by ``(path, follow_symlinks)``."""
    real_stat = os.stat

    def _fake_stat(path: Any, *args: Any, **kwargs: Any) -> Any:
        result = real_stat(path, *args, **kwargs)
        if not isinstance(path, (str, os.PathLike)):
            return result
        fields = overrides.get((Path(path), kwargs.get("follow_symlinks", True)))
        if fields is None:
            return result
        base = {"st_uid": result.st_uid, "st_mode": result.st_mode, "st_nlink": result.st_nlink}
        return SimpleNamespace(**{**base, **fields})

    monkeypatch.setattr(os, "stat", _fake_stat)


def _build_project(tmp_path: Path, *, marker: "str | None" = "pyproject.toml") -> "tuple[Path, Path]":
    """Create ``project/migrations`` under ``tmp_path`` and return the resolved project and migrations paths."""
    project = (tmp_path / "project").resolve()
    migrations_dir = project / "migrations"
    migrations_dir.mkdir(parents=True)
    if marker is not None:
        (project / marker).write_text("[project]\nname = 'app'\n", encoding="utf-8")
    return project, migrations_dir


def test_find_project_root_accepts_symlinked_marker_owned_by_user(tmp_path: Path) -> None:
    """A symlinked project marker counts when the link and its target belong to the current user."""
    project, migrations_dir = _build_project(tmp_path, marker=None)
    outside = tmp_path / "outside.toml"
    outside.write_text("[project]\nname = 'outside'\n", encoding="utf-8")
    (project / "pyproject.toml").symlink_to(outside)

    assert find_project_root(migrations_dir) == project


@pytest.mark.parametrize("marker_mode", [0o644, 0o666], ids=["private-file", "world-writable-file"])
def test_find_project_root_discovers_marker_in_user_owned_world_writable_tree(tmp_path: Path, marker_mode: int) -> None:
    """The project root is found from the migrations directory when the user's own tree is mode 0777."""
    project, migrations_dir = _build_project(tmp_path)
    os.chmod(project / "pyproject.toml", marker_mode)
    os.chmod(migrations_dir, 0o777)
    os.chmod(project, 0o777)

    try:
        assert find_project_root(migrations_dir) == project
    finally:
        os.chmod(migrations_dir, 0o755)
        os.chmod(project, 0o755)


def test_find_project_root_falls_back_to_user_owned_world_writable_parent(tmp_path: Path) -> None:
    """Without any marker, a mode 0777 parent owned by the current user is the fallback root."""
    project, migrations_dir = _build_project(tmp_path, marker=None)
    os.chmod(project, 0o777)

    try:
        assert find_project_root(migrations_dir) == project
    finally:
        os.chmod(project, 0o755)


def test_find_project_root_discovers_marker_without_posix_ownership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without os.getuid, mode bits are ignored and the marker in a 0777 parent is found."""
    project, migrations_dir = _build_project(tmp_path)
    monkeypatch.delattr(os, "getuid", raising=False)
    world_writable_dir = {"st_uid": 0, "st_mode": stat.S_IFDIR | 0o777}
    _override_stat(
        monkeypatch,
        {
            (migrations_dir, False): world_writable_dir,
            (project, False): world_writable_dir,
            (project / "pyproject.toml", False): {"st_uid": 0, "st_mode": stat.S_IFREG | 0o666},
        },
    )

    assert find_project_root(migrations_dir) == project


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="POSIX ownership model required")
def test_find_project_root_refuses_foreign_marker_in_world_writable_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A marker planted by another user in a world-writable parent is refused and logged."""
    project, migrations_dir = _build_project(tmp_path)
    marker = project / "pyproject.toml"
    foreign_uid = os.getuid() + 1000
    _override_stat(
        monkeypatch, {(project, False): {"st_mode": stat.S_IFDIR | 0o777}, (marker, False): {"st_uid": foreign_uid}}
    )

    assert find_project_root(migrations_dir) == migrations_dir
    assert f"Refusing project marker {marker}: it is owned by another user (uid {foreign_uid})" in caplog.text


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="POSIX ownership model required")
@pytest.mark.parametrize(
    ("marker_fields", "reason"),
    [
        ({}, None),
        ({"st_mode": stat.S_IFREG | 0o666}, "world-writable inside a shared world-writable directory"),
        ({"st_nlink": 2}, "several hard links inside a shared world-writable directory"),
    ],
    ids=["private-file", "world-writable-file", "hard-linked-file"],
)
def test_find_project_root_in_root_owned_world_writable_parent_requires_private_marker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    marker_fields: "dict[str, int]",
    reason: "str | None",
) -> None:
    """In a root-owned world-writable directory, only a singly linked, non-world-writable marker is used."""
    project, migrations_dir = _build_project(tmp_path)
    marker = project / "pyproject.toml"
    _override_stat(
        monkeypatch, {(project, False): {"st_uid": 0, "st_mode": stat.S_IFDIR | 0o777}, (marker, False): marker_fields}
    )

    if reason is None:
        assert find_project_root(migrations_dir) == project
        assert caplog.text == ""
    else:
        assert find_project_root(migrations_dir) == migrations_dir
        assert f"Refusing project marker {marker}" in caplog.text
        assert reason in caplog.text


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="POSIX ownership model required")
@pytest.mark.parametrize("nested", [False, True], ids=["parent", "grandparent"])
def test_find_project_root_never_uses_sticky_world_writable_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, nested: bool
) -> None:
    """A sticky world-writable directory holding a trusted marker is not used as the project root."""
    shared, migrations_dir = _build_project(tmp_path)
    expected = migrations_dir
    if nested:
        migrations_dir = migrations_dir / "versions"
        migrations_dir.mkdir()
    _override_stat(monkeypatch, {(shared, False): {"st_uid": 0, "st_mode": stat.S_IFDIR | 0o1777}})

    assert find_project_root(migrations_dir) == expected
    assert f"Ignoring the project marker in {shared}" in caplog.text


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="POSIX ownership model required")
def test_find_project_root_never_falls_back_to_shared_world_writable_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Without any marker, a sticky world-writable parent is not used as the project root."""
    project, migrations_dir = _build_project(tmp_path, marker=None)
    _override_stat(monkeypatch, {(project, False): {"st_uid": 0, "st_mode": stat.S_IFDIR | 0o1777}})

    assert find_project_root(migrations_dir) == migrations_dir
    assert f"parent directory {project} is a shared world-writable directory" in caplog.text


@pytest.mark.skipif(not hasattr(os, "getuid"), reason="POSIX ownership model required")
def test_find_project_root_falls_back_without_warning_in_a_tree_owned_by_another_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A source tree mounted from another user, as in a container, ends the search without a warning."""
    project, migrations_dir = _build_project(tmp_path)
    foreign_uid = os.getuid() + 1000
    _override_stat(
        monkeypatch, {(project, False): {"st_uid": foreign_uid}, (migrations_dir, False): {"st_uid": foreign_uid}}
    )

    with caplog.at_level("DEBUG", logger="sqlspec.migrations.loaders"):
        assert find_project_root(migrations_dir) == migrations_dir

    assert {record.levelname for record in caplog.records} == {"DEBUG"}
    assert f"directory is owned by another user (uid {foreign_uid})" in caplog.text
