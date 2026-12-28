"""Unit tests for migration squash execution, commands, backups, and tracker reconciliation."""

import asyncio
import sqlite3
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.core import StatementConfig
from sqlspec.exceptions import MigrationError, SquashValidationError
from sqlspec.migrations.checksum import MigrationChecksums
from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.loaders import _load_migration_sql
from sqlspec.migrations.runner import AsyncMigrationRunner, SyncMigrationRunner
from sqlspec.migrations.squash import MigrationSquasher, SquashPlan
from sqlspec.migrations.tracker import AsyncMigrationTracker, SyncMigrationTracker
from sqlspec.observability import ObservabilityConfig, StatementEvent


def _table_shape(connection: sqlite3.Connection, table: str) -> tuple[object, object]:
    return (
        connection.execute(f'PRAGMA table_info("{table}")').fetchall(),
        connection.execute(f'PRAGMA foreign_key_list("{table}")').fetchall(),
    )


def _write_users_posts_migrations(migrations_dir: Path) -> None:
    migrations_dir.mkdir(exist_ok=True)
    (migrations_dir / "0001_users.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\n"
        "INSERT INTO users (id, name) VALUES (1, 'seed');\n\n"
        "-- name: migrate-0001-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )
    (migrations_dir / "0002_email.sql").write_text(
        "-- name: migrate-0002-up\nALTER TABLE users ADD COLUMN email TEXT;\n"
        "UPDATE users SET email = 'seed@example.com';\n\n"
        "-- name: migrate-0002-down\nALTER TABLE users DROP COLUMN email;\n",
        encoding="utf-8",
    )
    (migrations_dir / "0003_posts.sql").write_text(
        "-- name: migrate-0003-up\n"
        "CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users(id), body TEXT);\n\n"
        "-- name: migrate-0003-down\nDROP TABLE posts;\n",
        encoding="utf-8",
    )


def _schema_and_rows(db_path: Path) -> tuple[list[tuple[str, str]], list[tuple[str, str | None]], list[Any]]:
    with sqlite3.connect(db_path) as connection:
        schema = connection.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='table' AND name != 'ddl_migrations' ORDER BY name"
        ).fetchall()
        tracking = connection.execute(
            "SELECT version_num, replaces FROM ddl_migrations ORDER BY version_num"
        ).fetchall()
        users = connection.execute("SELECT id, name, email FROM users").fetchall()
    return schema, tracking, users


def test_apply_squash_dry_run_and_idempotency_guards(tmp_path: Path) -> None:
    """apply_squash respects dry_run, skips already-completed plans, and rejects partial or cross-extension plans."""
    dry_dir = tmp_path / "dry"
    dry_dir.mkdir()
    f1 = dry_dir / "0001_initial.sql"
    f2 = dry_dir / "0002_users.sql"
    f1.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    f2.write_text("-- name: migrate-0002-up\nSELECT 2;\n", encoding="utf-8")
    squasher = MigrationSquasher(dry_dir, SyncMigrationRunner(dry_dir))
    plan = SquashPlan(
        source_migrations=[("0001", f1), ("0002", f2)],
        target_version="0001",
        target_path=dry_dir / "0001_release.sql",
        description="release",
        source_versions=["0001", "0002"],
    )
    squasher.apply_squash([plan], dry_run=True)
    assert f1.exists() and f2.exists() and not (dry_dir / "0001_release.sql").exists()

    done_dir = tmp_path / "done"
    done_dir.mkdir()
    done_target = done_dir / "0001_release.sql"
    done_target.write_text("-- already squashed", encoding="utf-8")
    done_plan = SquashPlan(
        source_migrations=[("0001", done_dir / "0001_initial.sql")],
        target_version="0001",
        target_path=done_target,
        description="release",
        source_versions=["0001"],
    )
    MigrationSquasher(done_dir, SyncMigrationRunner(done_dir)).apply_squash([done_plan])
    assert done_target.read_text(encoding="utf-8") == "-- already squashed"

    partial_dir = tmp_path / "partial"
    partial_dir.mkdir()
    p_src = partial_dir / "0001_initial.sql"
    p_tgt = partial_dir / "0001_release.sql"
    p_src.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    p_tgt.write_text("-- partial", encoding="utf-8")
    with pytest.raises(SquashValidationError, match="partially applied"):
        MigrationSquasher(partial_dir, SyncMigrationRunner(partial_dir)).apply_squash([
            SquashPlan(
                source_migrations=[("0001", p_src)],
                target_version="0001",
                target_path=p_tgt,
                description="release",
                source_versions=["0001"],
            )
        ])

    ext_dir = tmp_path / "ext"
    ext_dir.mkdir()
    ext_a = ext_dir / "ext_a_0001.sql"
    ext_b = ext_dir / "ext_b_0001.sql"
    ext_a.write_text("-- name: migrate-ext_a_0001-up\nSELECT 1;\n", encoding="utf-8")
    ext_b.write_text("-- name: migrate-ext_b_0001-up\nSELECT 2;\n", encoding="utf-8")
    with pytest.raises(SquashValidationError, match="different extensions"):
        MigrationSquasher(ext_dir, SyncMigrationRunner(ext_dir)).apply_squash([
            SquashPlan(
                source_migrations=[("ext_a_0001", ext_a), ("ext_b_0001", ext_b)],
                target_version="ext_a_0001",
                target_path=ext_dir / "ext_a_0001_release.sql",
                description="release",
                source_versions=["ext_a_0001", "ext_b_0001"],
            )
        ])


def test_apply_squash_writes_target_deletes_sources_and_cleans_backup(tmp_path: Path) -> None:
    """apply_squash writes the combined file, deletes sources, and removes temporary backups on success."""
    f1 = tmp_path / "0001_initial.sql"
    f2 = tmp_path / "0002_users.sql"
    f1.write_text("-- name: migrate-0001-up\nCREATE TABLE t1 (id INT);\n-- name: migrate-0001-down\nDROP TABLE t1;\n")
    f2.write_text("-- name: migrate-0002-up\nCREATE TABLE t2 (id INT);\n-- name: migrate-0002-down\nDROP TABLE t2;\n")

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("0001", "0002", "release")
    squasher.apply_squash(plans, dry_run=False)

    target = tmp_path / "0001_release.sql"
    assert target.exists()
    content = target.read_text(encoding="utf-8")
    assert "CREATE TABLE t1" in content
    assert "CREATE TABLE t2" in content
    assert not f1.exists()
    assert not f2.exists()
    assert list(tmp_path.glob(".backup_*")) == []


def test_backup_cleanup_and_file_restore_after_apply_failure(tmp_path: Path) -> None:
    """Failed apply_squash restores original source files and deletes the temporary backup directory."""
    f1 = tmp_path / "0001_first.sql"
    f2 = tmp_path / "0002_second.py"
    f1.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    f2.write_text('def up():\n    raise RuntimeError("test failure")\n', encoding="utf-8")

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("0001", "0002", "restore_test", single_file=True)

    with pytest.raises(RuntimeError, match="test failure"):
        squasher.apply_squash(plans)

    assert [p for p in tmp_path.iterdir() if p.is_dir() and p.name.startswith(".backup_")] == []
    assert squasher.backup_path is None
    assert f1.read_text(encoding="utf-8") == "-- name: migrate-0001-up\nSELECT 1;\n"
    assert f2.exists()


def test_apply_squash_strategy_ddl_folds_create_and_alter_into_net_ddl(tmp_path: Path) -> None:
    """strategy='ddl' folds CREATE + ALTER into one CREATE TABLE whose up/down replay identically on SQLite."""
    (tmp_path / "0001_initial.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY, temp_col TEXT);\n\n"
        "-- name: migrate-0001-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )
    (tmp_path / "0002_alter_users.sql").write_text(
        "-- name: migrate-0002-up\nALTER TABLE users ADD COLUMN email TEXT NOT NULL DEFAULT '';\n"
        "ALTER TABLE users DROP COLUMN temp_col;\n",
        encoding="utf-8",
    )
    sequential = sqlite3.connect(":memory:")
    sequential.executescript(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, temp_col TEXT);"
        "ALTER TABLE users ADD COLUMN email TEXT NOT NULL DEFAULT '';"
        "ALTER TABLE users DROP COLUMN temp_col;"
    )

    runner = SyncMigrationRunner(tmp_path, context=MigrationContext(dialect="sqlite"))
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("0001", "0002", "initial_schema", strategy="ddl")
    squasher.apply_squash(plans)
    runner.clear_caches()

    target_file = tmp_path / "0001_initial_schema.sql"
    loaded = runner.load_migration(target_file, "0001")
    up_sql = _load_migration_sql(loaded["loader"], target_file, "up") or []
    down_sql = _load_migration_sql(loaded["loader"], target_file, "down") or []
    assert sorted(path.name for path in tmp_path.iterdir()) == ["0001_initial_schema.sql"]
    assert "ALTER TABLE" not in target_file.read_text(encoding="utf-8")

    folded = sqlite3.connect(":memory:")
    folded.executescript("\n".join(up_sql))
    assert _table_shape(folded, "users") == _table_shape(sequential, "users")
    folded.executescript("\n".join(down_sql))
    assert folded.execute("SELECT name FROM sqlite_master").fetchall() == []


def test_apply_squash_strategy_schema_emits_live_database_ddl(tmp_path: Path) -> None:
    """strategy='schema' emits live DDL excluding the tracking table and round-trips cleanly."""
    (tmp_path / "0001_initial.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL);\n",
        encoding="utf-8",
    )
    (tmp_path / "0002_invoices.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE invoices (id INTEGER PRIMARY KEY, account_id INTEGER REFERENCES accounts (id));\n",
        encoding="utf-8",
    )

    db_path = tmp_path / "live.sqlite"
    config = SqliteConfig(connection_config={"database": str(db_path)})
    try:
        with config.provide_session() as driver:
            driver.execute_script(
                "CREATE TABLE custom_versions (version_num VARCHAR(32) PRIMARY KEY);"
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL);"
                "CREATE TABLE invoices (id INTEGER PRIMARY KEY, account_id INTEGER REFERENCES accounts (id));"
            )
            context = MigrationContext.from_config(config)
            context.driver = driver
            runner = SyncMigrationRunner(tmp_path, context=context)
            squasher = MigrationSquasher(tmp_path, runner, strategy="schema", version_table="custom_versions")
            plans = squasher.plan_squash("0001", "0002", "schema_baseline")
            up_sql, down_sql = squasher.extract_plan_sql(plans[0])
            squasher.apply_squash(plans)
    finally:
        config.close_pool()

    live = sqlite3.connect(db_path)
    replay = sqlite3.connect(":memory:")
    replay.executescript("\n".join(up_sql))
    for table in ("accounts", "invoices"):
        assert _table_shape(replay, table) == _table_shape(live, table)
    assert replay.execute("SELECT name FROM sqlite_master WHERE name = 'custom_versions'").fetchall() == []
    replay.executescript("\n".join(down_sql))
    assert replay.execute("SELECT name FROM sqlite_master").fetchall() == []
    assert (tmp_path / "0001_schema_baseline.sql").exists()


def test_apply_squash_strategy_concat_omits_down_when_constituent_is_irreversible(tmp_path: Path) -> None:
    """strategy='concat' omits the down block and adds a note when any constituent lacks down."""
    (tmp_path / "0001_t1.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE t1 (id INT);\n-- name: migrate-0001-down\nDROP TABLE t1;\n",
        encoding="utf-8",
    )
    (tmp_path / "0002_irreversible.sql").write_text(
        "-- name: migrate-0002-up\nDELETE FROM t1 WHERE id < 0;\n", encoding="utf-8"
    )
    (tmp_path / "0003_t2.sql").write_text(
        "-- name: migrate-0003-up\nCREATE TABLE t2 (id INT);\n-- name: migrate-0003-down\nDROP TABLE t2;\n",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("0001", "0003", "concat_safe", strategy="concat")
    squasher.apply_squash(plans)

    content = (tmp_path / "0001_concat_safe.sql").read_text(encoding="utf-8")
    assert "-- name: migrate-0001-up" in content
    assert "-- name: migrate-0001-down" not in content
    assert "Irreversible squash (missing down in 0002)" in content


def test_plan_squash_timestamp_range_and_single_file_mixed_migrations(tmp_path: Path) -> None:
    """plan_squash assigns 0001 to initial timestamp ranges and folds mixed migrations with single_file=True."""
    (tmp_path / "20251011120000_init.sql").write_text(
        "-- transactional: false\n-- name: migrate-20251011120000-up\nCREATE TABLE items (id INT PRIMARY KEY);\n",
        encoding="utf-8",
    )
    (tmp_path / "20251012153000_add_name.py").write_text(
        "def up():\n    return ['ALTER TABLE items ADD COLUMN name VARCHAR(64);']\n", encoding="utf-8"
    )

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("20251011120000", "20251012153000", "initial_schema", single_file=True, strategy="ddl")
    assert len(plans) == 1
    assert plans[0].target_version == "0001"
    assert plans[0].target_path == tmp_path / "0001_initial_schema.sql"
    assert plans[0].source_versions == ["20251011120000", "20251012153000"]

    squasher.apply_squash(plans)
    content = (tmp_path / "0001_initial_schema.sql").read_text(encoding="utf-8")
    assert "CREATE TABLE items" in content
    assert "name VARCHAR(64)" in content
    assert "ALTER TABLE" not in content


def test_python_squash_emits_replaces_attribute_and_ddl_refuses_out_of_range_dml(tmp_path: Path) -> None:
    """Python squashes emit __replaces__; concat notes irreversible squashes and ddl refuses out-of-range DML."""
    py_dir = tmp_path / "py_migrations"
    py_dir.mkdir()
    (py_dir / "0001_init.py").write_text(
        "def up():\n    return ['CREATE TABLE t_py (id INT PRIMARY KEY);']\n\ndef down():\n    return ['DROP TABLE t_py;']\n",
        encoding="utf-8",
    )
    (py_dir / "0002_extra.py").write_text(
        "def up():\n    return ['ALTER TABLE t_py ADD COLUMN label VARCHAR(32);']\n\ndef down():\n    return ['ALTER TABLE t_py DROP COLUMN label;']\n",
        encoding="utf-8",
    )

    py_runner = SyncMigrationRunner(py_dir)
    py_squasher = MigrationSquasher(py_dir, py_runner)
    py_squasher.apply_squash(py_squasher.plan_squash("0001", "0002", "py_release"))

    target_py = py_dir / "0001_py_release.py"
    assert "__replaces__ = ['0001', '0002']" in target_py.read_text(encoding="utf-8")
    assert py_runner.load_migration(target_py, "0001")["replaces"] == ["0001", "0002"]

    sql_dir = tmp_path / "sql_migrations"
    sql_dir.mkdir()
    (sql_dir / "0001_seed.sql").write_text(
        "-- name: migrate-0001-up\nDELETE FROM audit_log WHERE 1 = 0;\n", encoding="utf-8"
    )
    (sql_dir / "0002_cleanup.sql").write_text(
        "-- name: migrate-0002-up\nUPDATE audit_log SET processed = 1;\n-- name: migrate-0002-down\nUPDATE audit_log SET processed = 0;\n",
        encoding="utf-8",
    )

    sql_runner = SyncMigrationRunner(sql_dir)
    sql_squasher = MigrationSquasher(sql_dir, sql_runner)
    with pytest.raises(SquashValidationError, match="audit_log, which is not a table created within the squash range"):
        sql_squasher.apply_squash(sql_squasher.plan_squash("0001", "0002", "ddl_irreversible", strategy="ddl"))
    assert sorted(path.name for path in sql_dir.iterdir()) == ["0001_seed.sql", "0002_cleanup.sql"]

    sql_squasher.apply_squash(sql_squasher.plan_squash("0001", "0002", "concat_irreversible"))
    sql_content = (sql_dir / "0001_concat_irreversible.sql").read_text(encoding="utf-8")
    assert "-- name: migrate-0001-up" in sql_content
    assert "-- name: migrate-0001-down" not in sql_content
    assert "Irreversible squash (missing down in 0001)" in sql_content


def test_concat_squash_preserves_trigger_and_plpgsql_and_round_trips_on_sqlite(tmp_path: Path) -> None:
    """Concat keeps triggers and PL/pgSQL functions verbatim and round-trips SQLite triggers."""
    sqlite_dir = tmp_path / "sqlite_trig"
    sqlite_dir.mkdir()
    trigger_block = (
        "CREATE TRIGGER trg_events_audit AFTER INSERT ON events\n"
        "BEGIN\n"
        "    INSERT INTO audit (event_id, note) VALUES (new.id, 'created');\n"
        "    UPDATE events SET seen = 1 WHERE id = new.id;\n"
        "END;"
    )
    (sqlite_dir / "0001_tables.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE events (id INTEGER PRIMARY KEY, seen INTEGER DEFAULT 0);\n"
        "CREATE TABLE audit (event_id INTEGER, note TEXT);\n"
        "-- name: migrate-0001-down\nDROP TABLE audit;\nDROP TABLE events;\n",
        encoding="utf-8",
    )
    (sqlite_dir / "0002_trigger.sql").write_text(
        f"-- name: migrate-0002-up\n{trigger_block}\n-- name: migrate-0002-down\nDROP TRIGGER trg_events_audit;\n",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(sqlite_dir)
    squasher = MigrationSquasher(sqlite_dir, runner)
    squasher.apply_squash(squasher.plan_squash("0001", "0002", "release"))
    runner.clear_caches()

    squashed = sqlite_dir / "0001_release.sql"
    loaded = runner.load_migration(squashed, "0001")
    up_sql = _load_migration_sql(loaded["loader"], squashed, "up") or []
    assert trigger_block in "\n".join(up_sql)

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "concat.db")},
        migration_config={"script_location": str(sqlite_dir)},
    )
    try:
        commands = SyncMigrationCommands(config)
        commands.upgrade(echo=False)
        with config.provide_session() as driver:
            driver.execute("INSERT INTO events (id) VALUES (7)")
            assert driver.select("SELECT event_id, note FROM audit") == [{"event_id": 7, "note": "created"}]
            assert driver.select_value("SELECT seen FROM events WHERE id = 7") == 1
        commands.downgrade(revision="base", echo=False)
        with config.provide_session() as driver:
            remaining = driver.select(
                "SELECT name FROM sqlite_master WHERE name IN ('events', 'audit', 'trg_events_audit')"
            )
        assert remaining == []
    finally:
        config.close_pool()

    pg_dir = tmp_path / "pg_func"
    pg_dir.mkdir()
    function_block = (
        "CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$\n"
        "BEGIN\n"
        "    NEW.updated_at := now();\n"
        "    RETURN NEW;\n"
        "END;\n"
        "$$ LANGUAGE plpgsql;"
    )
    table_block = "CREATE TABLE widgets (id SERIAL PRIMARY KEY, updated_at timestamptz);"
    (pg_dir / "0001_widgets.sql").write_text(
        f"-- name: migrate-0001-up\n{table_block}\n-- name: migrate-0001-down\nDROP TABLE widgets;\n", encoding="utf-8"
    )
    (pg_dir / "0002_function.sql").write_text(
        f"-- name: migrate-0002-up\n{function_block}\n-- name: migrate-0002-down\nDROP FUNCTION touch_updated_at();\n",
        encoding="utf-8",
    )
    pg_runner = SyncMigrationRunner(pg_dir, context=MigrationContext(dialect="postgres"))
    MigrationSquasher(pg_dir, pg_runner).apply_squash(
        MigrationSquasher(pg_dir, pg_runner).plan_squash("0001", "0002", "release")
    )
    pg_content = (pg_dir / "0001_release.sql").read_text(encoding="utf-8")
    assert f"-- name: migrate-0001-up\n{table_block}\n{function_block}\n" in pg_content
    assert "-- name: migrate-0001-down\nDROP FUNCTION touch_updated_at();\nDROP TABLE widgets;\n" in pg_content


def test_runner_clear_caches_and_overlapping_multi_plan_target(tmp_path: Path) -> None:
    """clear_caches reloads rewritten migrations and multi-plan apply_squash handles overlapping targets."""
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    original = cache_dir / "0001_first.sql"
    original.write_text("-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n", encoding="utf-8")
    runner = SyncMigrationRunner(cache_dir)
    runner.load_migration(original, "0001")
    original.unlink()
    renamed = cache_dir / "0001_renamed.sql"
    renamed.write_text("-- name: migrate-0001-up\nCREATE TABLE b (id INT);\n", encoding="utf-8")
    runner.clear_caches()
    loaded = runner.load_migration(renamed, "0001")
    assert _load_migration_sql(loaded["loader"], renamed, "up") == ["CREATE TABLE b (id INT);"]

    overlap_dir = tmp_path / "overlap"
    overlap_dir.mkdir()
    f1 = overlap_dir / "0001_initial.sql"
    f2 = overlap_dir / "0002_release.sql"
    f3 = overlap_dir / "0003_extra.py"
    f1.write_text("-- name: migrate-0001-up\nCREATE TABLE t1 (id INT);\n", encoding="utf-8")
    f2.write_text("-- name: migrate-0002-up\nCREATE TABLE t2 (id INT);\n", encoding="utf-8")
    f3.write_text("def up():\n    return ['CREATE TABLE t3 (id INT);']\n", encoding="utf-8")

    o_runner = SyncMigrationRunner(overlap_dir)
    o_squasher = MigrationSquasher(overlap_dir, o_runner)
    plan1 = SquashPlan(
        source_migrations=[("0001", f1), ("0002", f2)],
        target_version="0001",
        target_path=overlap_dir / "0001_release.sql",
        description="release",
        source_versions=["0001", "0002"],
    )
    plan2 = SquashPlan(
        source_migrations=[("0003", f3)],
        target_version="0002",
        target_path=f2,
        description="release",
        source_versions=["0003"],
    )
    o_squasher.apply_squash([plan1, plan2])
    assert (overlap_dir / "0001_release.sql").exists()
    assert f2.exists()
    assert "CREATE TABLE t3" in f2.read_text(encoding="utf-8")
    assert not f1.exists() and not f3.exists()


async def test_sync_and_async_commands_squash_validation_dry_run_and_prompts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sync and async MigrationCommands squash validate ranges, honor dry_run, skip DB on update_database=False, and prompt when needed."""
    mig_dir = tmp_path / "migs"
    mig_dir.mkdir()
    (mig_dir / "0001_initial.sql").write_text("-- name: migrate-0001-up\nCREATE TABLE t1 (id INT);\n")
    (mig_dir / "0002_users.sql").write_text("-- name: migrate-0002-up\nCREATE TABLE t2 (id INT);\n")
    (mig_dir / "0003_posts.sql").write_text("-- name: migrate-0003-up\nCREATE TABLE t3 (id INT);\n")

    sync_events: list[StatementEvent] = []
    sync_cfg = SqliteConfig(
        connection_config={"database": str(tmp_path / "cmds_sync.db")},
        migration_config={"script_location": str(mig_dir)},
        observability_config=ObservabilityConfig(statement_observers=(sync_events.append,)),
    )
    try:
        cmds = SyncMigrationCommands(sync_cfg)
        cmds.squash(start_version="0001", end_version="0003", description="release_1", dry_run=True)
        cmds.squash(description="all_squashed", dry_run=True)
        cmds.squash(
            start_version="0001", end_version="0002", description="release", update_database=False, dry_run=True
        )
        assert sync_events == []
        assert (mig_dir / "0001_initial.sql").exists() and (mig_dir / "0002_users.sql").exists()

        with pytest.raises(SquashValidationError, match="Invalid range"):
            cmds.squash(start_version="0003", end_version="0001", description="release")

        prompt_calls: list[str] = []

        def _prompt_ask(*_args: Any, **_kwargs: Any) -> str:
            prompt_calls.append("ask")
            return "prompted"

        monkeypatch.setattr("rich.prompt.Prompt.ask", _prompt_ask)
        cmds.squash(start_version="0001", end_version="0001", dry_run=True)
        assert len(prompt_calls) == 1
    finally:
        sync_cfg.close_pool()

    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    empty_cfg = SqliteConfig(
        connection_config={"database": ":memory:"}, migration_config={"script_location": str(empty_dir)}
    )
    try:
        SyncMigrationCommands(empty_cfg).squash(description="empty", dry_run=True)
    finally:
        empty_cfg.close_pool()

    async_cfg = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "cmds_async.db")},
        migration_config={"script_location": str(mig_dir), "project_root": str(tmp_path)},
    )
    try:
        async_cmds = AsyncMigrationCommands(async_cfg)
        await async_cmds.squash(start_version="0001", end_version="0002", description="release", dry_run=True)
        with pytest.raises(SquashValidationError, match="Invalid range"):
            await async_cmds.squash(start_version="0003", end_version="0001", description="release")
    finally:
        await async_cfg.close_pool()


async def test_async_squash_runner_receives_context_and_project_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Async squash passes a real MigrationContext and configured project_root to its sync squash runner."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_initial.py").write_text("def up(context):\n    return ['SELECT 1']\n", encoding="utf-8")

    created_runners: list[SyncMigrationRunner] = []

    class _TrackingRunner(SyncMigrationRunner):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created_runners.append(self)

    monkeypatch.setattr("sqlspec.migrations.commands.SyncMigrationRunner", _TrackingRunner)
    config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        migration_config={"script_location": str(migrations_dir), "project_root": str(tmp_path)},
    )
    try:
        commands = AsyncMigrationCommands(config)
        await commands.squash(start_version="0001", end_version="0001", description="release", dry_run=True)
    finally:
        await config.close_pool()

    assert len(created_runners) == 1
    assert isinstance(created_runners[0].context, MigrationContext)
    assert created_runners[0].project_root == tmp_path


def test_sync_squash_auto_discovers_timestamp_migrations_and_defaults_description_with_yes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Omitting range and description with yes=True squashes timestamps without prompting."""
    (tmp_path / "20251011120000_init.sql").write_text(
        "-- name: migrate-20251011120000-up\nCREATE TABLE widgets (id INT PRIMARY KEY);\n", encoding="utf-8"
    )
    (tmp_path / "20251012153000_alter.sql").write_text(
        "-- name: migrate-20251012153000-up\nALTER TABLE widgets ADD COLUMN label VARCHAR(80);\n", encoding="utf-8"
    )

    def _forbid_prompt(*_args: Any, **_kwargs: Any) -> str:
        raise AssertionError("Prompt.ask should not be called when yes=True")

    monkeypatch.setattr("rich.prompt.Prompt.ask", _forbid_prompt)
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, migration_config={"script_location": str(tmp_path)}
    )
    try:
        SyncMigrationCommands(config).squash(yes=True, update_database=False)
    finally:
        config.close_pool()

    assert sorted(p.name for p in tmp_path.glob("*.sql")) == ["0001_initial_schema.sql"]
    content = (tmp_path / "0001_initial_schema.sql").read_text(encoding="utf-8")
    up_body = content.split("-- name: migrate-0001-up", 1)[1].split("-- name:", 1)[0]
    with sqlite3.connect(":memory:") as replay:
        replay.executescript(up_body)
        assert [row[1] for row in replay.execute("PRAGMA table_info(widgets)")] == ["id", "label"]


def test_sync_default_concat_squash_round_trip(tmp_path: Path) -> None:
    """Default squash keeps DML/DDL order; fresh, full, and partial SQLite DBs behave per contract."""
    migrations_dir = tmp_path / "migrations"
    _write_users_posts_migrations(migrations_dir)

    configs: list[SqliteConfig] = []

    def commands_for(name: str) -> SyncMigrationCommands:
        cfg = SqliteConfig(
            connection_config={"database": str(tmp_path / f"{name}.db")},
            migration_config={"script_location": str(migrations_dir), "enabled": True},
        )
        configs.append(cfg)
        return SyncMigrationCommands(cfg)

    try:
        reference = commands_for("reference")
        reference.upgrade(echo=False)
        expected_schema, _, expected_users = _schema_and_rows(tmp_path / "reference.db")
        commands_for("full").upgrade(echo=False)
        commands_for("partial").upgrade(revision="0002", echo=False)

        reference.squash(yes=True)
        assert sorted(p.name for p in migrations_dir.glob("*.sql")) == ["0001_initial_schema.sql"]
        assert _schema_and_rows(tmp_path / "reference.db")[1] == [("0001", "0001,0002,0003")]

        commands_for("fresh").upgrade(echo=False)
        fresh_schema, fresh_tracking, fresh_users = _schema_and_rows(tmp_path / "fresh.db")
        assert fresh_schema == expected_schema
        assert fresh_users == expected_users == [(1, "seed", "seed@example.com")]
        assert fresh_tracking == [("0001", "0001,0002,0003")]

        commands_for("full").upgrade(echo=False)
        full_schema, full_tracking, _ = _schema_and_rows(tmp_path / "full.db")
        assert full_schema == expected_schema
        assert full_tracking == [("0001", "0001,0002,0003")]

        with pytest.raises(SquashValidationError, match="Cannot reconcile squashed migration 0001"):
            commands_for("partial").upgrade(echo=False)
        assert _schema_and_rows(tmp_path / "partial.db")[1] == [("0001", None), ("0002", None)]

        commands_for("fresh").downgrade(revision="base", echo=False)
        with sqlite3.connect(tmp_path / "fresh.db") as connection:
            remaining = connection.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()
        assert remaining == [("ddl_migrations",)]
    finally:
        for cfg in configs:
            cfg.close_pool()


async def test_async_default_concat_squash_round_trip(tmp_path: Path) -> None:
    """Async squash with the default strategy reconciles a fully applied DB and rebuilds a fresh one."""
    migrations_dir = tmp_path / "migrations"
    _write_users_posts_migrations(migrations_dir)

    def config_for(name: str) -> AiosqliteConfig:
        return AiosqliteConfig(
            connection_config={"database": str(tmp_path / f"{name}.db")},
            migration_config={"script_location": str(migrations_dir), "enabled": True},
        )

    author_config = config_for("author")
    try:
        author = AsyncMigrationCommands(author_config)
        await author.upgrade(echo=False)
        expected_schema, _, expected_users = _schema_and_rows(tmp_path / "author.db")
        await author.squash(yes=True)
    finally:
        await author_config.close_pool()

    fresh_config = config_for("fresh")
    try:
        await AsyncMigrationCommands(fresh_config).upgrade(echo=False)
    finally:
        await fresh_config.close_pool()

    assert _schema_and_rows(tmp_path / "author.db")[1] == [("0001", "0001,0002,0003")]
    assert _schema_and_rows(tmp_path / "fresh.db") == (expected_schema, [("0001", "0001,0002,0003")], expected_users)


async def test_squash_and_fix_restore_backups_on_cancellation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """BaseException interrupts during squash or fix restore backup files instead of leaving partial edits."""
    squash_dir = tmp_path / "squash_migrations"
    _write_users_posts_migrations(squash_dir)
    squash_cfg = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "squash_cancel.db")},
        migration_config={"script_location": str(squash_dir), "enabled": True},
    )
    try:
        squash_cmds = AsyncMigrationCommands(squash_cfg)
        await squash_cmds.upgrade(echo=False)

        async def _cancel_replace(*_args: Any, **_kwargs: Any) -> None:
            raise asyncio.CancelledError

        monkeypatch.setattr(squash_cmds.tracker, "replace_with_squash", _cancel_replace)
        with pytest.raises(asyncio.CancelledError):
            await squash_cmds.squash(yes=True)
    finally:
        await squash_cfg.close_pool()

    assert sorted(p.name for p in squash_dir.glob("*.sql")) == ["0001_users.sql", "0002_email.sql", "0003_posts.sql"]

    fix_dir = tmp_path / "fix_migrations"
    fix_dir.mkdir()
    (fix_dir / "20250101120000_first.sql").write_text(
        "-- name: migrate-20250101120000-up\nCREATE TABLE a (id INT);", encoding="utf-8"
    )
    fix_cfg = SqliteConfig(
        connection_config={"database": str(tmp_path / "fix_cancel.db")},
        migration_config={"script_location": str(fix_dir), "enabled": True},
    )
    try:
        fix_cmds = SyncMigrationCommands(fix_cfg)

        def _interrupt_ensure(*_args: Any, **_kwargs: Any) -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr(fix_cmds.tracker, "ensure_tracking_table", _interrupt_ensure)
        with pytest.raises(KeyboardInterrupt):
            fix_cmds.fix(yes=True)
    finally:
        fix_cfg.close_pool()

    assert sorted(p.name for p in fix_dir.glob("*.sql")) == ["20250101120000_first.sql"]


def test_tracker_squash_ddl_and_where_in_query() -> None:
    """Tracking table includes nullable replaces column and _check_versions_query uses WHERE IN."""
    tracker = SyncMigrationTracker()
    create_sql = tracker._tracking_table_ddl()
    replaces_col = next((col for col in create_sql.columns if col.name.lower() == "replaces"), None)
    assert replaces_col is not None
    assert not replaces_col.not_null

    query = str(tracker._check_versions_query(["0001", "0002"])).upper()
    assert "WHERE" in query
    assert "IN" in query
    assert "SELECT *" not in query


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_tracker_replace_with_squash_and_is_squash_already_applied_on_sqlite(is_async: bool) -> None:
    """Sync and async trackers delete replaced rows, insert squashed record, and detect applied/fresh/partial states."""
    events: list[StatementEvent] = []
    obs = ObservabilityConfig(statement_observers=(events.append,))

    if is_async:
        cfg_async = AiosqliteConfig(connection_config={"database": ":memory:"}, observability_config=obs)
        tracker_async = AsyncMigrationTracker()
        try:
            async with cfg_async.provide_session() as driver:
                await tracker_async.ensure_tracking_table(driver)
                assert await tracker_async.is_squash_already_applied(driver, "0001", ["0001", "0002", "0003"]) is False

                await tracker_async.record_migration(driver, "0001", "a", 1, "1" * 64)
                with pytest.raises(MigrationError, match="Partial squash state detected"):
                    await tracker_async.is_squash_already_applied(driver, "0001", ["0001", "0002"])

                await tracker_async.record_migration(driver, "0002", "b", 1, "2" * 64)
                await tracker_async.record_migration(driver, "0003", "c", 1, "3" * 64)
                events.clear()
                assert await tracker_async.is_squash_already_applied(driver, "0009", ["0001", "0002", "0003"]) is True
                assert "WHERE" in events[-1].sql.upper() and "IN" in events[-1].sql.upper()

                await tracker_async.replace_with_squash(driver, "0001", ["0001", "0002", "0003"], "release", "f" * 64)
                applied = await tracker_async.get_applied_migrations(driver)
                assert [(r["version_num"], r["replaces"]) for r in applied] == [("0001", "0001,0002,0003")]
        finally:
            await cfg_async.close_pool()
        return

    cfg_sync = SqliteConfig(connection_config={"database": ":memory:"}, observability_config=obs)
    tracker_sync = SyncMigrationTracker()
    try:
        with cfg_sync.provide_session() as driver:
            tracker_sync.ensure_tracking_table(driver)
            assert tracker_sync.is_squash_already_applied(driver, "0001", ["0001", "0002", "0003"]) is False

            tracker_sync.record_migration(driver, "0001", "a", 1, "1" * 64)
            with pytest.raises(MigrationError, match="Partial squash state detected"):
                tracker_sync.is_squash_already_applied(driver, "0001", ["0001", "0002"])

            tracker_sync.record_migration(driver, "0002", "b", 1, "2" * 64)
            tracker_sync.record_migration(driver, "0003", "c", 1, "3" * 64)
            events.clear()
            assert tracker_sync.is_squash_already_applied(driver, "0009", ["0001", "0002", "0003"]) is True
            assert "WHERE" in events[-1].sql.upper() and "IN" in events[-1].sql.upper()

            tracker_sync.replace_with_squash(driver, "0001", ["0001", "0002", "0003"], "release", "f" * 64)
            applied = tracker_sync.get_applied_migrations(driver)
            assert [(r["version_num"], r["replaces"]) for r in applied] == [("0001", "0001,0002,0003")]
    finally:
        cfg_sync.close_pool()


async def test_runner_load_migration_extracts_replaces_from_sql_and_python_files(tmp_path: Path) -> None:
    """Sync and async runners populate replaces metadata from SQL headers, Python docstrings, and __replaces__."""
    sql_file = tmp_path / "0001_initial_schema.sql"
    sql_file.write_text(
        "-- SQLSpec Migration\n-- Version: 0001\n-- Description: initial_schema\n"
        "-- Squashed from: 0001, 0002, 0003\n\n"
        "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n\n"
        "-- name: migrate-0001-down\nDROP TABLE IF EXISTS users;\n",
        encoding="utf-8",
    )
    py_doc_file = tmp_path / "0002_py_squash.py"
    py_doc_file.write_text(
        '"""SQLSpec Migration.\n\nVersion: 0002\nDescription: py_squash\n'
        'Squashed from: 20251011120000, 20251012130000\n"""\n\n'
        "def up() -> list[str]:\n    return ['CREATE TABLE posts (id INTEGER PRIMARY KEY);']\n",
        encoding="utf-8",
    )
    py_attr_file = tmp_path / "0003_py_replaces.py"
    py_attr_file.write_text(
        '"""Migration with __replaces__."""\n\n__replaces__ = ["0003", "0004"]\n\n'
        "def up() -> list[str]:\n    return ['SELECT 1;']\n",
        encoding="utf-8",
    )

    sync_runner = SyncMigrationRunner(tmp_path)
    assert sync_runner.load_migration(sql_file, "0001")["replaces"] == ["0001", "0002", "0003"]
    assert sync_runner.load_migration(py_doc_file, "0002")["replaces"] == ["20251011120000", "20251012130000"]
    assert sync_runner.load_migration(py_attr_file, "0003")["replaces"] == ["0003", "0004"]

    async_runner = AsyncMigrationRunner(tmp_path)
    assert (await async_runner.load_migration(sql_file, "0001"))["replaces"] == ["0001", "0002", "0003"]


async def test_upgrade_reconciles_fresh_full_partial_and_body_comment_squashes(tmp_path: Path) -> None:
    """Sync and async upgrades record replaces, reconcile pre-squash DBs, reject partial ones, and ignore body comments."""
    fresh_dir = tmp_path / "fresh_migs"
    fresh_dir.mkdir()
    (fresh_dir / "0001_initial_schema.sql").write_text(
        "-- SQLSpec Migration\n-- Version: 0001\n-- Squashed from: 0001, 0002, 0003\n\n"
        "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);\n"
        "-- name: migrate-0001-down\nDROP TABLE IF EXISTS users;\n",
        encoding="utf-8",
    )
    fresh_cfg = SqliteConfig(
        connection_config={"database": str(tmp_path / "fresh_replaces.db")},
        migration_config={"script_location": str(fresh_dir)},
    )
    try:
        cmds = SyncMigrationCommands(fresh_cfg)
        cmds.upgrade(echo=False)
        cmds.upgrade(echo=False)
        with fresh_cfg.provide_session() as driver:
            applied = cmds.tracker.get_applied_migrations(driver)
        assert len(applied) == 1
        assert applied[0]["version_num"] == "0001"
        assert applied[0]["replaces"] == "0001,0002,0003"
    finally:
        fresh_cfg.close_pool()

    async_dir = tmp_path / "async_migs"
    async_dir.mkdir()
    (async_dir / "0001_users.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\n"
        "-- name: migrate-0001-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )
    (async_dir / "0002_posts.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT);\n"
        "-- name: migrate-0002-down\nDROP TABLE posts;\n",
        encoding="utf-8",
    )
    full_cfg = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "async_full.db")},
        migration_config={"script_location": str(async_dir)},
    )
    partial_cfg = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "async_partial.db")},
        migration_config={"script_location": str(async_dir)},
    )
    try:
        await AsyncMigrationCommands(full_cfg).upgrade(echo=False)
        await AsyncMigrationCommands(partial_cfg).upgrade(revision="0001", echo=False)
        await AsyncMigrationCommands(full_cfg).squash("0001", "0002", "initial_schema", update_database=False, yes=True)

        reconcile_full = AsyncMigrationCommands(full_cfg)
        await reconcile_full.upgrade(echo=False)
        async with full_cfg.provide_session() as driver:
            applied = await reconcile_full.tracker.get_applied_migrations(driver)
        assert [(r["version_num"], r["replaces"]) for r in applied] == [("0001", "0001,0002")]

        await reconcile_full.downgrade(revision="-1", echo=False)
        async with full_cfg.provide_session() as driver:
            assert await reconcile_full.tracker.get_applied_migrations(driver) == []

        with pytest.raises(SquashValidationError, match="0002"):
            await AsyncMigrationCommands(partial_cfg).upgrade(echo=False)
    finally:
        await full_cfg.close_pool()
        await partial_cfg.close_pool()

    body_dir = tmp_path / "body_migs"
    body_dir.mkdir()
    (body_dir / "0001_users.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n"
        "-- name: migrate-0001-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )
    (body_dir / "0002_posts.sql").write_text(
        "-- Replaces: the legacy users table\n"
        "-- name: migrate-0002-up\n-- Squashed from: 0001\nCREATE TABLE posts (id INTEGER PRIMARY KEY);\n"
        "-- name: migrate-0002-down\nDROP TABLE posts;\n",
        encoding="utf-8",
    )
    body_cfg = SqliteConfig(
        connection_config={"database": str(tmp_path / "body_comment.db")},
        migration_config={"script_location": str(body_dir)},
    )
    try:
        SyncMigrationCommands(body_cfg).upgrade(echo=False)
        SyncMigrationCommands(body_cfg).upgrade(echo=False)
        with body_cfg.provide_session() as driver:
            applied = SyncMigrationCommands(body_cfg).tracker.get_applied_migrations(driver)
            tables = {row["name"] for row in driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")}
        assert [(row["version_num"], row["replaces"]) for row in applied] == [("0001", None), ("0002", None)]
        assert {"users", "posts"} <= tables
    finally:
        body_cfg.close_pool()


def test_same_version_squash_reconciliation_uses_context_dialect(tmp_path: Path) -> None:
    """_plan_version_reconciliation passes the configured dialect when classifying same-version squashes."""
    migrations_dir = tmp_path / "pg_squash"
    migrations_dir.mkdir()
    baseline_sql = "-- Squashed from: 0001, 0002\n-- name: migrate-0001-up\nCREATE TABLE items (id INT);\nSELECT 1;\n"
    squashed_sql = (
        "-- Squashed from: 0001, 0002\n"
        "-- name: migrate-0001-up\n"
        "CREATE TABLE items (id INT);\n"
        "SELECT /* outer /* inner */ still comment */ 1;\n"
    )
    squash_path = migrations_dir / "0001_release.sql"
    squash_path.write_text(squashed_sql, encoding="utf-8")

    pg_checksums = MigrationChecksums.from_content(baseline_sql, dialect="postgres")
    assert MigrationChecksums.from_content(squashed_sql, dialect="postgres").up == pg_checksums.up
    assert MigrationChecksums.from_content(squashed_sql, dialect=None).up != pg_checksums.up

    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        statement_config=StatementConfig(dialect="postgres"),
        migration_config={"script_location": str(migrations_dir)},
    )
    commands = SyncMigrationCommands(config)
    all_migrations = [("0001", squash_path)]
    loaded_files = {"0001": commands.runner.load_migration(squash_path, "0001")}
    applied_migrations: list[Any] = [
        {"version_num": "0001", "checksum": pg_checksums.up, "down_checksum": None, "replaces": None}
    ]

    plan = commands._plan_version_reconciliation(all_migrations, applied_migrations, loaded_files)  # pyright: ignore[reportPrivateUsage]
    verification = commands._evaluate_verification(applied_migrations, loaded_files, dialect="postgres")  # pyright: ignore[reportPrivateUsage]
    generic_verification = commands._evaluate_verification(applied_migrations, loaded_files, dialect=None)  # pyright: ignore[reportPrivateUsage]

    assert plan.squashes == ()
    assert plan.renames == ()
    assert plan.checksum_mismatches == ()
    assert plan.applied_versions == ("0001",)
    assert verification["valid"] is True
    assert generic_verification["partial_squash_errors"]


def test_apply_squash_refuses_external_source_files_outside_backup(tmp_path: Path) -> None:
    """apply_squash refuses to delete source files outside migrations_path backup coverage."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    ext_dir = tmp_path / "ext"
    ext_dir.mkdir()
    ext_file = ext_dir / "ext_demo_0001_init.sql"
    ext_file.write_text("-- name: migrate-ext_demo_0001-up\nCREATE TABLE ext_t (id INT);\n", encoding="utf-8")

    runner = SyncMigrationRunner(migrations_dir)
    squasher = MigrationSquasher(migrations_dir, runner)
    plan = SquashPlan(
        source_migrations=[("ext_demo_0001", ext_file)],
        target_version="ext_demo_0001",
        target_path=migrations_dir / "ext_demo_0001_release.sql",
        description="release",
        source_versions=["ext_demo_0001"],
    )

    with pytest.raises(SquashValidationError, match="outside backup directory"):
        squasher.apply_squash([plan])

    assert ext_file.exists()
    assert not plan.target_path.exists()


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_replace_with_squash_rolls_back_delete_on_insert_failure(
    tmp_path: Path, is_async: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """replace_with_squash wraps DELETE and INSERT in one explicit transaction so failures leave rows intact."""
    db_path = tmp_path / f"squash_atomic_{is_async}.db"
    if is_async:
        cfg_async = AiosqliteConfig(connection_config={"database": str(db_path)})
        tracker_async = AsyncMigrationTracker()
        try:
            async with cfg_async.provide_session() as driver:
                await tracker_async.ensure_tracking_table(driver)
                await tracker_async.record_migration(driver, "0001", "first", 1, "a" * 64)
                await tracker_async.record_migration(driver, "0002", "second", 1, "b" * 64)
                orig_execute = type(driver).execute

                async def _fail_insert_async(self: Any, stmt: Any, *args: Any, **kwargs: Any) -> Any:
                    if "INSERT INTO" in str(stmt).upper():
                        raise RuntimeError("insert boom")
                    return await orig_execute(self, stmt, *args, **kwargs)

                monkeypatch.setattr(type(driver), "execute", _fail_insert_async)
                with pytest.raises(RuntimeError, match="insert boom"):
                    await tracker_async.replace_with_squash(driver, "0001", ["0001", "0002"], "release", "c" * 64)
                monkeypatch.setattr(type(driver), "execute", orig_execute)
                rows = await tracker_async.get_applied_migrations(driver)
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(connection_config={"database": str(db_path)})
        tracker_sync = SyncMigrationTracker()
        try:
            with cfg_sync.provide_session() as sync_driver:
                tracker_sync.ensure_tracking_table(sync_driver)
                tracker_sync.record_migration(sync_driver, "0001", "first", 1, "a" * 64)
                tracker_sync.record_migration(sync_driver, "0002", "second", 1, "b" * 64)
                orig_execute_sync = type(sync_driver).execute

                def _fail_insert_sync(self: Any, stmt: Any, *args: Any, **kwargs: Any) -> Any:
                    if "INSERT INTO" in str(stmt).upper():
                        raise RuntimeError("insert boom")
                    return orig_execute_sync(self, stmt, *args, **kwargs)

                monkeypatch.setattr(type(sync_driver), "execute", _fail_insert_sync)
                with pytest.raises(RuntimeError, match="insert boom"):
                    tracker_sync.replace_with_squash(sync_driver, "0001", ["0001", "0002"], "release", "c" * 64)
                monkeypatch.setattr(type(sync_driver), "execute", orig_execute_sync)
                rows = tracker_sync.get_applied_migrations(sync_driver)
        finally:
            cfg_sync.close_pool()

    assert [row["version_num"] for row in rows] == ["0001", "0002"]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_replace_with_squash_rolls_back_implicit_transaction_on_failure(
    tmp_path: Path, is_async: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """replace_with_squash rolls back implicit DB-API transactions opened before the call when INSERT fails."""
    db_path = tmp_path / f"squash_implicit_{is_async}.db"
    if is_async:
        cfg_async = AiosqliteConfig(connection_config={"database": str(db_path)})
        tracker_async = AsyncMigrationTracker()
        try:
            async with cfg_async.provide_session() as driver:
                await tracker_async.ensure_tracking_table(driver)
                await tracker_async.record_migration(driver, "0001", "first", 1, "a" * 64)
                await tracker_async.record_migration(driver, "0002", "second", 1, "b" * 64)
                monkeypatch.setattr(type(driver), "_connection_in_transaction_async", AsyncMock(return_value=True))
                orig_rollback_async = type(driver).rollback
                rollback_calls_async = 0

                async def _spy_rollback_async(self: Any) -> None:
                    nonlocal rollback_calls_async
                    rollback_calls_async += 1
                    await orig_rollback_async(self)

                monkeypatch.setattr(type(driver), "rollback", _spy_rollback_async)
                orig_execute = type(driver).execute

                async def _fail_insert_async(self: Any, stmt: Any, *args: Any, **kwargs: Any) -> Any:
                    if "INSERT INTO" in str(stmt).upper():
                        raise RuntimeError("implicit insert boom")
                    return await orig_execute(self, stmt, *args, **kwargs)

                monkeypatch.setattr(type(driver), "execute", _fail_insert_async)
                with pytest.raises(RuntimeError, match="implicit insert boom"):
                    await tracker_async.replace_with_squash(driver, "0001", ["0001", "0002"], "release", "c" * 64)
                assert rollback_calls_async == 1
                monkeypatch.setattr(type(driver), "execute", orig_execute)
                rows = await tracker_async.get_applied_migrations(driver)
        finally:
            await cfg_async.close_pool()
    else:
        cfg_sync = SqliteConfig(connection_config={"database": str(db_path)})
        tracker_sync = SyncMigrationTracker()
        try:
            with cfg_sync.provide_session() as sync_driver:
                tracker_sync.ensure_tracking_table(sync_driver)
                tracker_sync.record_migration(sync_driver, "0001", "first", 1, "a" * 64)
                tracker_sync.record_migration(sync_driver, "0002", "second", 1, "b" * 64)
                monkeypatch.setattr(type(sync_driver), "_connection_in_transaction", lambda _self: True)
                orig_rollback = type(sync_driver).rollback
                rollback_calls = 0

                def _spy_rollback(self: Any) -> None:
                    nonlocal rollback_calls
                    rollback_calls += 1
                    orig_rollback(self)

                monkeypatch.setattr(type(sync_driver), "rollback", _spy_rollback)
                orig_execute_sync = type(sync_driver).execute

                def _fail_insert_sync(self: Any, stmt: Any, *args: Any, **kwargs: Any) -> Any:
                    if "INSERT INTO" in str(stmt).upper():
                        raise RuntimeError("implicit insert boom")
                    return orig_execute_sync(self, stmt, *args, **kwargs)

                monkeypatch.setattr(type(sync_driver), "execute", _fail_insert_sync)
                with pytest.raises(RuntimeError, match="implicit insert boom"):
                    tracker_sync.replace_with_squash(sync_driver, "0001", ["0001", "0002"], "release", "c" * 64)
                assert rollback_calls == 1
                monkeypatch.setattr(type(sync_driver), "execute", orig_execute_sync)
                rows = tracker_sync.get_applied_migrations(sync_driver)
        finally:
            cfg_sync.close_pool()

    assert [row["version_num"] for row in rows] == ["0001", "0002"]
