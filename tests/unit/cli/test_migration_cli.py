"""Click CLI migration tests: option forwarding, byte-exact dump-schema output, and real exit codes."""

import gc
import hashlib
import sqlite3
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest
from click.testing import CliRunner, Result

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.cli import add_migration_commands
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.commands import SyncMigrationCommands
from sqlspec.utils.serializers import from_json, to_json

USERS_UP = (
    "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\n"
    "INSERT INTO users (id, name) VALUES (1, 'seed');\n\n"
    "-- name: migrate-0001-down\nDROP TABLE users;\n"
)
EMAIL_UP = (
    "-- name: migrate-0002-up\nALTER TABLE users ADD COLUMN email TEXT;\n\n"
    "-- name: migrate-0002-down\nALTER TABLE users DROP COLUMN email;\n"
)
POSTS_UP = (
    "-- name: migrate-0003-up\n"
    "CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users(id), body TEXT);\n\n"
    "-- name: migrate-0003-down\nDROP TABLE posts;\n"
)


def _sqlite_config(db_path: Path, migrations_dir: Path) -> SqliteConfig:
    return SqliteConfig(
        bind_key="primary",
        connection_config={"database": str(db_path)},
        migration_config={"enabled": True, "script_location": str(migrations_dir)},
    )


def _invoke(config: object, *args: str) -> Result:
    with patch("sqlspec.cli.resolve_config_sync", return_value=config):
        return CliRunner().invoke(add_migration_commands(), ["--config", "test.config", *args])


def _write_migrations(migrations_dir: Path) -> None:
    migrations_dir.mkdir(exist_ok=True)
    (migrations_dir / "0001_users.sql").write_text(USERS_UP, encoding="utf-8")
    (migrations_dir / "0002_email.sql").write_text(EMAIL_UP, encoding="utf-8")
    (migrations_dir / "0003_posts.sql").write_text(POSTS_UP, encoding="utf-8")


def _tracking_rows(db_path: Path) -> "list[tuple[str, str | None]]":
    with sqlite3.connect(db_path) as connection:
        return connection.execute("SELECT version_num, replaces FROM ddl_migrations ORDER BY version_num").fetchall()


def test_squash_optional_range_and_message_with_no_prompt() -> None:
    """squash --no-prompt forwards every option, with the concat strategy by default."""
    config = SqliteConfig(
        bind_key="primary",
        connection_config={"database": ":memory:"},
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=config),
        patch("sqlspec.migrations.commands.create_migration_commands") as create_commands,
    ):
        result = CliRunner().invoke(
            add_migration_commands(), ["--config", "test.config", "squash", "--no-prompt", "--no-database"]
        )

    assert result.exit_code == 0, result.output
    create_commands.return_value.squash.assert_called_once_with(
        start_version=None,
        end_version=None,
        description=None,
        dry_run=False,
        update_database=False,
        yes=True,
        allow_gaps=False,
        output_format="sql",
        strategy="concat",
    )


def test_squash_with_explicit_range_message_and_strategy() -> None:
    """squash accepts a timestamp range, -m, --strategy ddl, and --yes."""
    config = SqliteConfig(
        bind_key="primary",
        connection_config={"database": ":memory:"},
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=config),
        patch("sqlspec.migrations.commands.create_migration_commands") as create_commands,
    ):
        result = CliRunner().invoke(
            add_migration_commands(),
            [
                "--config",
                "test.config",
                "squash",
                "20251011120000:20251012153000",
                "-m",
                "baseline",
                "--strategy",
                "DDL",
                "--yes",
            ],
        )

    assert result.exit_code == 0, result.output
    create_commands.return_value.squash.assert_called_once_with(
        start_version="20251011120000",
        end_version="20251012153000",
        description="baseline",
        dry_run=False,
        update_database=True,
        yes=True,
        allow_gaps=False,
        output_format="sql",
        strategy="ddl",
    )


def test_squash_failure_exits_non_zero_and_leaves_files(tmp_path: Path) -> None:
    """A squash that raises SquashValidationError exits 1 with the message and restores every migration file."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    db_path = tmp_path / "partial.db"
    SyncMigrationCommands(_sqlite_config(db_path, migrations_dir)).upgrade(revision="0002", echo=False)
    before = {path.name: path.read_bytes() for path in migrations_dir.iterdir()}

    result = _invoke(_sqlite_config(db_path, migrations_dir), "squash", "--yes")

    assert result.exit_code == 1
    assert "Partial squash state detected for 0001" in result.output
    assert {path.name: path.read_bytes() for path in migrations_dir.iterdir()} == before
    assert _tracking_rows(db_path) == [("0001", None), ("0002", None)]


def test_squash_ddl_refusal_exits_non_zero_without_touching_files(tmp_path: Path) -> None:
    """squash --strategy ddl refuses DML followed by ALTER on the same table: exit 1, message, no file changes."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_users.sql").write_text(USERS_UP, encoding="utf-8")
    (migrations_dir / "0002_email.sql").write_text(EMAIL_UP, encoding="utf-8")
    before = {path.name: path.read_bytes() for path in migrations_dir.iterdir()}

    result = _invoke(
        _sqlite_config(tmp_path / "ddl.db", migrations_dir), "squash", "--yes", "--strategy", "ddl", "--no-database"
    )

    assert result.exit_code == 1
    assert "Cannot fold migration 0002" in result.output
    assert {path.name: path.read_bytes() for path in migrations_dir.iterdir()} == before


def test_squash_default_strategy_round_trip_through_cli(tmp_path: Path) -> None:
    """squash --yes with the default strategy rewrites files and collapses tracking rows on a fully applied DB."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    db_path = tmp_path / "full.db"
    SyncMigrationCommands(_sqlite_config(db_path, migrations_dir)).upgrade(echo=False)

    result = _invoke(_sqlite_config(db_path, migrations_dir), "squash", "--yes")

    assert result.exit_code == 0, result.output
    assert sorted(path.name for path in migrations_dir.glob("*.sql")) == ["0001_initial_schema.sql"]
    assert _tracking_rows(db_path) == [("0001", "0001,0002,0003")]


def test_dump_schema_command_forwards_options(tmp_path: Path) -> None:
    """dump-schema forwards every option to commands.dump_schema."""
    schema_file = tmp_path / "schema.sql"
    config = SqliteConfig(
        bind_key="primary",
        connection_config={"database": ":memory:"},
        migration_config={"enabled": True, "script_location": str(tmp_path / "migrations")},
    )
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=config),
        patch("sqlspec.migrations.commands.create_migration_commands") as create_commands,
    ):
        create_commands.return_value.dump_schema = Mock(return_value="CREATE TABLE t (id INT);\n")
        result = CliRunner().invoke(
            add_migration_commands(),
            [
                "--config",
                "test.config",
                "dump-schema",
                "-o",
                str(schema_file),
                "--schema",
                "main",
                "--include-migrations-table",
                "--synthesize",
                "--target-dialect",
                "postgres",
                "--no-echo",
            ],
        )

    assert result.exit_code == 0, result.output
    assert result.stdout == ""
    create_commands.return_value.dump_schema.assert_called_once_with(
        output_path=schema_file,
        schema="main",
        include_migrations_table=True,
        prefer_native=False,
        target_dialect="postgres",
        echo=False,
    )


@pytest.mark.parametrize("async_config", [False, True])
def test_dump_schema_stdout_is_byte_identical_to_dump_schema(tmp_path: Path, async_config: bool) -> None:
    """dump-schema stdout keeps Rich-like markup and long lines exactly as dump_schema() renders them."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    long_columns = ", ".join(f"column_number_{index:02d} TEXT" for index in range(8))
    (migrations_dir / "0001_markup.sql").write_text(
        "-- name: migrate-0001-up\n"
        f"CREATE TABLE notes (id INTEGER PRIMARY KEY, name TEXT CHECK (name <> '[bold]x[/bold]'), {long_columns});\n",
        encoding="utf-8",
    )
    db_path = tmp_path / "markup.db"
    commands = SyncMigrationCommands(_sqlite_config(db_path, migrations_dir))
    commands.upgrade(echo=False)
    expected = commands.dump_schema(echo=False)
    assert "[bold]x[/bold]" in expected
    assert max(len(line) for line in expected.splitlines()) > 120

    config: object = _sqlite_config(db_path, migrations_dir)
    if async_config:
        config = AiosqliteConfig(
            bind_key="primary",
            connection_config={"database": str(db_path)},
            migration_config={"enabled": True, "script_location": str(migrations_dir)},
        )
    result = _invoke(config, "dump-schema")

    assert result.exit_code == 0, result.output
    assert result.stdout == expected


def test_verify_command_strict_and_fail_on_pending_exit_codes(tmp_path: Path) -> None:
    """verify exits 0 when clean, and non-zero for --fail-on-pending with pending work or --strict with drift."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    db_path = tmp_path / "verify.db"
    sqlite3.connect(db_path).close()

    pending_strict = _invoke(_sqlite_config(db_path, migrations_dir), "verify", "--strict")
    assert pending_strict.exit_code == 0, pending_strict.output
    pending_gate = _invoke(_sqlite_config(db_path, migrations_dir), "verify", "--fail-on-pending")
    assert pending_gate.exit_code == 1
    assert "pending migrations [0001, 0002, 0003]" in pending_gate.output
    with sqlite3.connect(db_path) as connection:
        assert connection.execute("SELECT count(*) FROM sqlite_master").fetchone() == (0,)

    SyncMigrationCommands(_sqlite_config(db_path, migrations_dir)).upgrade(echo=False)
    clean = _invoke(_sqlite_config(db_path, migrations_dir), "verify", "--strict", "--fail-on-pending")
    assert clean.exit_code == 0, clean.output

    (migrations_dir / "0002_email.sql").write_text(EMAIL_UP + "\n-- edited comment only\n", encoding="utf-8")
    comment_only = _invoke(_sqlite_config(db_path, migrations_dir), "verify", "--strict")
    assert comment_only.exit_code == 0, comment_only.output

    (migrations_dir / "0002_email.sql").write_text(
        EMAIL_UP + "\nALTER TABLE users ADD COLUMN note TEXT;\n", encoding="utf-8"
    )
    drifted = _invoke(_sqlite_config(db_path, migrations_dir), "verify", "--strict")
    assert drifted.exit_code == 1
    assert "checksum mismatch in [0002]" in drifted.output
    lenient = _invoke(_sqlite_config(db_path, migrations_dir), "verify")
    assert lenient.exit_code == 0


def test_verify_command_forwards_options() -> None:
    """verify forwards strict, fail_on_pending, use_logger, and echo, and maps MigrationError to exit 1."""
    config = SqliteConfig(
        bind_key="primary",
        connection_config={"database": ":memory:"},
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=config),
        patch("sqlspec.migrations.commands.create_migration_commands") as create_commands,
    ):
        ok_result = CliRunner().invoke(add_migration_commands(), ["--config", "test.config", "verify", "--strict"])
        assert ok_result.exit_code == 0, ok_result.output
        create_commands.return_value.verify.assert_called_once_with(
            strict=True, fail_on_pending=False, use_logger=False, echo=None
        )

        create_commands.return_value.verify = Mock(side_effect=MigrationError("Verification failed: checksum mismatch"))
        fail_result = CliRunner().invoke(add_migration_commands(), ["--config", "test.config", "verify", "--strict"])
        assert fail_result.exit_code == 1
        assert "Verification failed: checksum mismatch" in fail_result.output


def test_create_migration_forwards_all_options() -> None:
    """create-migration forwards every option explicitly, including defaults."""
    config = SqliteConfig(
        bind_key="primary",
        connection_config={"database": ":memory:"},
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=config),
        patch("sqlspec.migrations.commands.create_migration_commands") as create_commands,
    ):
        res_schema = CliRunner().invoke(
            add_migration_commands(),
            ["--config", "test.config", "create-migration", "-m", "initial", "--from-schema", "--schema", "public"],
        )
        assert res_schema.exit_code == 0, res_schema.output
        create_commands.return_value.revision.assert_called_once_with(
            message="initial", file_type=None, from_schema=True, from_data=None, schema="public", target_table=None
        )

        create_commands.return_value.revision.reset_mock()
        res_data = CliRunner().invoke(
            add_migration_commands(),
            [
                "--config",
                "test.config",
                "create-migration",
                "-m",
                "seed_users",
                "--format",
                "py",
                "--from-data",
                "users.json",
                "--target-table",
                "users",
            ],
        )
        assert res_data.exit_code == 0, res_data.output
        create_commands.return_value.revision.assert_called_once_with(
            message="seed_users",
            file_type="py",
            from_schema=False,
            from_data="users.json",
            schema=None,
            target_table="users",
        )


@pytest.mark.parametrize(
    ("from_data", "message"),
    [
        ("staging/", "is a directory"),
        ("seeds/users.csv", "Unsupported data file 'seeds/users.csv'"),
        ("public.json", "Data file not found: public.json"),
    ],
)
def test_create_migration_from_data_errors_exit_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, from_data: str, message: str
) -> None:
    """Invalid --from-data paths exit 1 with a message and no traceback, and create no migration file."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "staging").mkdir()
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()

    result = _invoke(
        _sqlite_config(tmp_path / "data.db", migrations_dir),
        "create-migration",
        "-m",
        "seed",
        "--from-data",
        from_data,
        "--no-prompt",
    )

    assert result.exit_code == 1
    assert message in result.output
    assert "Traceback" not in result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert list(migrations_dir.iterdir()) == []


def test_create_migration_from_data_file_through_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """create-migration --from-data with an existing JSON file writes a migration whose UP/DOWN replay cleanly."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "users.json").write_text(to_json([{"id": 1, "email": "a@example.com"}]), encoding="utf-8")
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()

    result = _invoke(
        _sqlite_config(tmp_path / "data.db", migrations_dir),
        "create-migration",
        "-m",
        "seed",
        "--from-data",
        "users.json",
        "--target-table",
        'app"users',
        "--no-prompt",
    )

    assert result.exit_code == 0, result.output
    created = next(migrations_dir.glob("*_seed.sql"))
    content = created.read_text(encoding="utf-8")
    up_body, down_body = (part.split("\n", 1)[1] for part in content.split("-- name: migrate-")[1:])
    with sqlite3.connect(":memory:") as replay:
        replay.executescript(up_body)
        assert replay.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall() == [('app"users',)]
        replay.executescript(down_body)
        assert replay.execute("SELECT count(*) FROM sqlite_master").fetchone() == (0,)


def test_upgrade_forwards_all_options() -> None:
    """upgrade forwards allow_missing even when it is the default, and fix forwards its flags."""
    config = SqliteConfig(
        bind_key="primary",
        connection_config={"database": ":memory:"},
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=config),
        patch("sqlspec.migrations.commands.create_migration_commands") as create_commands,
    ):
        default_res = CliRunner().invoke(
            add_migration_commands(), ["--config", "test.config", "upgrade", "--no-prompt"]
        )
        assert default_res.exit_code == 0, default_res.output
        create_commands.return_value.upgrade.assert_called_once_with(
            revision="head",
            allow_missing=False,
            auto_sync=True,
            dry_run=False,
            use_logger=False,
            echo=None,
            summary_only=None,
        )

        create_commands.return_value.upgrade.reset_mock()
        up_res = CliRunner().invoke(
            add_migration_commands(), ["--config", "test.config", "upgrade", "--allow-missing", "--no-prompt"]
        )
        assert up_res.exit_code == 0, up_res.output
        create_commands.return_value.upgrade.assert_called_once_with(
            revision="head",
            allow_missing=True,
            auto_sync=True,
            dry_run=False,
            use_logger=False,
            echo=None,
            summary_only=None,
        )

        fix_res = CliRunner().invoke(
            add_migration_commands(), ["--config", "test.config", "fix", "--no-prompt", "--no-echo", "--use-logger"]
        )
        assert fix_res.exit_code == 0, fix_res.output
        create_commands.return_value.fix.assert_called_once_with(dry_run=False, update_database=True, yes=True)


def test_upgrade_dry_run_through_cli_leaves_tracking_rows(tmp_path: Path) -> None:
    """upgrade --dry-run on a fully applied pre-squash database exits 0 and changes no tracking rows."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    db_path = tmp_path / "full.db"
    SyncMigrationCommands(_sqlite_config(db_path, migrations_dir)).upgrade(echo=False)
    SyncMigrationCommands(_sqlite_config(tmp_path / "author.db", migrations_dir)).squash(
        yes=True, update_database=False
    )

    result = _invoke(_sqlite_config(db_path, migrations_dir), "upgrade", "--dry-run", "--no-prompt")

    assert result.exit_code == 0, result.output
    assert "Would reconcile squashed migration" in result.output
    assert _tracking_rows(db_path) == [("0001", None), ("0002", None), ("0003", None)]


def test_upgrade_no_auto_sync_on_partial_squash_exits_non_zero(tmp_path: Path) -> None:
    """upgrade --no-auto-sync on a partially applied pre-squash database exits 1 instead of reporting success."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    db_path = tmp_path / "partial.db"
    SyncMigrationCommands(_sqlite_config(db_path, migrations_dir)).upgrade(revision="0002", echo=False)
    SyncMigrationCommands(_sqlite_config(tmp_path / "author.db", migrations_dir)).squash(
        yes=True, update_database=False
    )

    result = _invoke(_sqlite_config(db_path, migrations_dir), "upgrade", "--no-auto-sync", "--no-prompt")

    assert result.exit_code == 1
    assert "Cannot reconcile squashed migration 0001" in result.output
    assert "Already at latest version" not in result.output
    assert _tracking_rows(db_path) == [("0001", None), ("0002", None)]


def test_async_cli_command_closes_temporary_aiosqlite_pool(tmp_path: Path) -> None:
    """Async CLI execution closes pools opened on its short-lived event loop before loop teardown."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    db_path = tmp_path / "async_cli.db"
    SyncMigrationCommands(_sqlite_config(db_path, migrations_dir)).upgrade(echo=False)
    async_config = AiosqliteConfig(
        bind_key="primary",
        connection_config={"database": str(db_path)},
        migration_config={"enabled": True, "script_location": str(migrations_dir)},
    )

    result = _invoke(async_config, "dump-schema")
    gc.collect()

    assert result.exit_code == 0, result.output
    assert async_config.connection_instance is None


def _assert_cli_error(result: Result, message: str) -> None:
    assert result.exit_code == 1, result.output
    assert isinstance(result.exception, SystemExit)
    assert message in result.output


def _rejected_config(config_type: type, tmp_path: Path, **migration_options: str) -> object:
    return config_type(
        bind_key="primary",
        connection_config={"database": str(tmp_path / "app.db")},
        migration_config={"enabled": True, "script_location": str(tmp_path / "rejected"), **migration_options},
    )


@pytest.mark.parametrize(
    "command",
    [("stamp", "0001", "--no-prompt"), ("upgrade", "--no-prompt"), ("show-current-revision",), ("init", "--no-prompt")],
    ids=["stamp", "upgrade", "current", "init"],
)
def test_cli_reports_rejected_schema_option(tmp_path: Path, command: tuple[str, ...]) -> None:
    """A rejected default schema exits with its message and no traceback, and creates nothing."""
    config = _rejected_config(SqliteConfig, tmp_path, default_schema="tenant")

    result = _invoke(config, *command)

    _assert_cli_error(result, "SqliteConfig does not support migration default schemas")
    assert not (tmp_path / "rejected").exists()


def test_cli_reports_rejected_version_table_schema(tmp_path: Path) -> None:
    """A rejected tracker schema exits with its message and no traceback."""
    config = _rejected_config(SqliteConfig, tmp_path, version_table_schema="audit")

    result = _invoke(config, "stamp", "0001", "--no-prompt")

    _assert_cli_error(result, "does not support migration version table schemas")


@pytest.mark.parametrize("command", [("stamp", "0001", "--no-prompt"), ("init", "--no-prompt")], ids=["stamp", "init"])
def test_cli_reports_rejected_schema_option_on_async_config(tmp_path: Path, command: tuple[str, ...]) -> None:
    """An async config reports the same rejection without a traceback."""
    config = _rejected_config(AiosqliteConfig, tmp_path, default_schema="tenant")

    result = _invoke(config, *command)

    _assert_cli_error(result, "AiosqliteConfig does not support migration default schemas")


def test_cli_multi_config_continues_past_rejected_config(tmp_path: Path) -> None:
    """A rejected config is recorded while the others finish, and the command still exits non-zero."""
    good_dir = tmp_path / "good"
    good_db = tmp_path / "good.db"
    _write_migrations(good_dir)
    good = SqliteConfig(
        bind_key="good",
        connection_config={"database": str(good_db)},
        migration_config={"enabled": True, "script_location": str(good_dir)},
    )
    bad = SqliteConfig(
        bind_key="bad",
        connection_config={"database": str(tmp_path / "bad.db")},
        migration_config={"enabled": True, "script_location": str(tmp_path / "bad"), "default_schema": "tenant"},
    )

    result = _invoke([good, bad], "upgrade", "--no-prompt")

    _assert_cli_error(result, "Operation failed for config(s): bad")
    with sqlite3.connect(good_db) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert "users" in tables


def _reconcile_cli_config(bind_key: str, db_path: Path, migrations_dir: Path, ext_dir: Path) -> SqliteConfig:
    from typing import Any, cast

    return SqliteConfig(
        bind_key=bind_key,
        connection_config={"database": str(db_path)},
        migration_config={"enabled": True, "script_location": str(migrations_dir), "include_extensions": ["demo"]},
        extension_config=cast("Any", {"demo": {"migrations_path": ext_dir, "migration_mode": "reconcile"}}),
    )


@pytest.mark.parametrize(
    "cli_args",
    [("upgrade", "0001", "--dry-run", "--no-prompt"), ("downgrade", "--dry-run", "--no-prompt")],
    ids=["upgrade-dry", "downgrade-dry"],
)
def test_cli_single_and_multi_config_dry_run_ops_succeed_without_importing_reconcilers(
    tmp_path: Path, cli_args: tuple[str, ...]
) -> None:
    """Single- and multi-config CLI dry-run upgrade and downgrade succeed without importing reconcile.py."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    ext_dir = tmp_path / "ext_demo"
    ext_dir.mkdir()
    (ext_dir / "reconcile.py").write_text('raise RuntimeError("imported_cli")\n', encoding="utf-8")

    cfg1 = _reconcile_cli_config("primary", tmp_path / "one.db", migrations_dir, ext_dir)
    single_res = _invoke(cfg1, *cli_args)
    assert single_res.exit_code == 0, single_res.output

    cfg2 = _sqlite_config(tmp_path / "two.db", migrations_dir)
    cfg2.bind_key = "secondary"
    multi_res = _invoke([cfg1, cfg2], *cli_args)
    assert multi_res.exit_code == 0, multi_res.output


@pytest.mark.parametrize(
    "cli_args",
    [("upgrade", "0001", "--no-prompt"), ("downgrade", "base", "--no-prompt")],
    ids=["upgrade-live", "downgrade-live"],
)
def test_cli_single_and_multi_config_live_ops_report_reconciler_errors(
    tmp_path: Path, cli_args: tuple[str, ...]
) -> None:
    """Single- and multi-config CLI live upgrade and base downgrade surface reconciler errors cleanly."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    ext_dir = tmp_path / "ext_demo"
    ext_dir.mkdir()
    (ext_dir / "reconcile.py").write_text(
        'from sqlspec.exceptions import MigrationError\nraise_err = MigrationError("demo_reconcile_failed")\ndef reconcile(context):\n    raise raise_err\ndef downgrade(context):\n    raise raise_err\n',
        encoding="utf-8",
    )

    cfg1 = _reconcile_cli_config("primary", tmp_path / "one.db", migrations_dir, ext_dir)
    single_res = _invoke(cfg1, *cli_args)
    _assert_cli_error(single_res, "demo_reconcile_failed")

    cfg2 = _sqlite_config(tmp_path / "two.db", migrations_dir)
    cfg2.bind_key = "secondary"
    multi_res = _invoke([cfg1, cfg2], *cli_args)
    assert multi_res.exit_code == 1, multi_res.output
    assert isinstance(multi_res.exception, SystemExit)


def test_cli_multi_config_head_dry_run_succeeds_and_missing_reconcile_module_exits_cleanly(tmp_path: Path) -> None:
    """Multi-config upgrade --dry-run to head succeeds with reconcilers, and missing reconcile.py exits 1 cleanly."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    ext_dir = tmp_path / "ext_demo"
    ext_dir.mkdir()
    (ext_dir / "reconcile.py").write_text('raise RuntimeError("imported_head_dry")\n', encoding="utf-8")

    cfg1 = _reconcile_cli_config("primary", tmp_path / "one.db", migrations_dir, ext_dir)
    cfg2 = _reconcile_cli_config("secondary", tmp_path / "two.db", migrations_dir, ext_dir)

    ok_res = _invoke([cfg1, cfg2], "upgrade", "--dry-run")
    assert ok_res.exit_code == 0, ok_res.output
    assert "Would upgrade to head 2 configuration(s)" in ok_res.output

    missing_ext = tmp_path / "ext_missing"
    missing_ext.mkdir()
    bad_cfg = _reconcile_cli_config("broken", tmp_path / "broken.db", migrations_dir, missing_ext)
    bad_res = _invoke([cfg1, bad_cfg], "upgrade", "--dry-run")
    _assert_cli_error(bad_res, "reconcile.py")
    assert "Would upgrade" not in bad_res.output


@pytest.mark.parametrize(
    ("case_id", "cli_args", "pre_upgrade"),
    [
        ("upgrade-sql-error", ("upgrade", "--no-prompt"), False),
        ("downgrade-sql-error", ("downgrade", "base", "--no-prompt"), True),
        ("stamp-unknown-revision", ("stamp", "9999_missing", "--no-prompt"), False),
    ],
    ids=["upgrade-sql-error", "downgrade-sql-error", "stamp-unknown-revision"],
)
def test_cli_migration_command_failures_exit_nonzero(
    tmp_path: Path, case_id: str, cli_args: tuple[str, ...], pre_upgrade: bool
) -> None:
    """CLI upgrade, downgrade, and stamp return non-zero exit codes when commands fail."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    if case_id == "upgrade-sql-error":
        (migrations_dir / "0001_broken.sql").write_text(
            "-- name: migrate-0001-up\nINVALID SQL STATEMENT HERE;\n", encoding="utf-8"
        )
    elif case_id == "downgrade-sql-error":
        (migrations_dir / "0001_broken_down.sql").write_text(
            "-- name: migrate-0001-up\nCREATE TABLE valid_t (id INTEGER PRIMARY KEY);\n\n"
            "-- name: migrate-0001-down\nINVALID DOWNGRADE SQL;\n",
            encoding="utf-8",
        )
    else:
        _write_migrations(migrations_dir)

    cfg = _sqlite_config(tmp_path / "errors.db", migrations_dir)
    if pre_upgrade:
        up_res = _invoke(cfg, "upgrade", "--no-prompt")
        assert up_res.exit_code == 0, up_res.output

    res = _invoke(cfg, *cli_args)
    assert res.exit_code != 0, res.output
    cfg.close_pool()


def test_cli_fix_target_collision_exits_nonzero_without_traceback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CLI fix rejects colliding target filenames cleanly with non-zero exit and no traceback."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_existing.sql").write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    (migrations_dir / "20250101000000_existing.sql").write_text(
        "-- name: migrate-20250101000000-up\nSELECT 2;\n", encoding="utf-8"
    )
    monkeypatch.setattr(
        "sqlspec.migrations.commands.generate_conversion_map", lambda _migrations: {"20250101000000": "0001"}
    )

    cfg = _sqlite_config(tmp_path / "fix_collision.db", migrations_dir)
    try:
        res = _invoke(cfg, "fix", "--dry-run", "--no-database", "--no-prompt")
    finally:
        cfg.close_pool()
    _assert_cli_error(res, "Target file already exists")
    assert "Traceback" not in res.output


@pytest.mark.parametrize(
    ("command", "expected_prompt"),
    [
        ("upgrade", "Are you sure you want to migrate the database to the `head` revision?"),
        ("init", "Are you sure you want to initialize migrations for the project?"),
    ],
)
def test_confirmation_prompts_are_grammatical(command: str, expected_prompt: str) -> None:
    """Single-config upgrade and init confirmation prompts use grammatical wording."""
    config = SqliteConfig(
        bind_key="primary",
        connection_config={"database": ":memory:"},
        migration_config={"enabled": True, "script_location": "migrations"},
    )
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=config),
        patch("sqlspec.migrations.commands.create_migration_commands") as create_commands,
    ):
        result = CliRunner().invoke(add_migration_commands(), ["--config", "test.config", command], input="n\n")

    assert result.exit_code == 0, result.output
    assert expected_prompt in result.output
    create_commands.return_value.upgrade.assert_not_called()
    create_commands.return_value.init.assert_not_called()


def test_cli_verify_json_no_verify_checksums_and_fix_accept_checksums(tmp_path: Path) -> None:
    """CLI supports verify --json, upgrade/downgrade --no-verify-checksums, and fix --accept-checksums."""
    migrations_dir = tmp_path / "migrations"
    _write_migrations(migrations_dir)
    db_path = tmp_path / "cli_checksums.db"
    sqlite3.connect(db_path).close()

    cfg = _sqlite_config(db_path, migrations_dir)
    SyncMigrationCommands(cfg).upgrade(echo=False)

    (migrations_dir / "0002_email.sql").write_text(
        EMAIL_UP + "\nALTER TABLE users ADD COLUMN extra TEXT;\n", encoding="utf-8"
    )
    (migrations_dir / "0004_extra.sql").write_text(
        "-- name: migrate-0004-up\nCREATE TABLE extra (id INT);\n-- name: migrate-0004-down\nDROP TABLE extra;\n",
        encoding="utf-8",
    )

    json_result = _invoke(cfg, "verify", "--json", "--strict")
    assert json_result.exit_code == 1
    payload = from_json(json_result.stdout)
    assert isinstance(payload, list)
    assert len(payload) == 1
    assert payload[0]["valid"] is False
    assert payload[0]["checksum_mismatches"][0]["version"] == "0002"

    bypass = _invoke(cfg, "upgrade", "--no-prompt", "--no-verify-checksums")
    assert bypass.exit_code == 0, bypass.output

    bypass_down = _invoke(cfg, "downgrade", "--no-prompt", "--no-verify-checksums", "0003")
    assert bypass_down.exit_code == 0, bypass_down.output

    accepted = _invoke(cfg, "fix", "--accept-checksums", "--versions", "0002")
    assert accepted.exit_code == 0, accepted.output

    clean_json = _invoke(cfg, "verify", "--json", "--strict")
    assert clean_json.exit_code == 0, clean_json.output
    clean_payload = from_json(clean_json.stdout)
    assert clean_payload[0]["valid"] is True


def test_cli_verify_json_stays_read_only_on_legacy_table_missing_down_checksum(tmp_path: Path) -> None:
    """verify --json emits pure JSON without altering a legacy ddl_migrations table."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_users.sql").write_text(USERS_UP, encoding="utf-8")
    legacy_digest = hashlib.md5(USERS_UP.encode("utf-8"), usedforsecurity=False).hexdigest()

    db_path = tmp_path / "legacy_json.db"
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
        connection.execute(
            "INSERT INTO ddl_migrations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("0001", "sequential", 1, "users", "2026-01-01 00:00:00", 1, legacy_digest, "test", None),
        )

    cfg = _sqlite_config(db_path, migrations_dir)
    result = _invoke(cfg, "verify", "--json", "--strict")
    assert result.exit_code == 0, result.output
    payload = from_json(result.stdout)
    assert isinstance(payload, list)
    assert payload[0]["valid"] is True
    with sqlite3.connect(db_path) as connection:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(ddl_migrations)").fetchall()}
        recorded = connection.execute("SELECT checksum FROM ddl_migrations WHERE version_num = '0001'").fetchone()
    assert "down_checksum" not in columns
    assert recorded == (legacy_digest,)


def test_cli_verify_against_ref_offline(tmp_path: Path) -> None:
    """CLI verify --against-ref runs offline and exits non-zero when an existing migration changes."""
    repo = tmp_path / "repo"
    migrations_dir = repo / "migrations"
    migrations_dir.mkdir(parents=True)
    subprocess.run(["git", "-C", str(repo), "init", "-b", "main"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "config", "user.email", "test@example.com"], check=True, capture_output=True
    )
    subprocess.run(["git", "-C", str(repo), "config", "commit.gpgsign", "false"], check=True, capture_output=True)
    (migrations_dir / "0001_init.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n", encoding="utf-8"
    )
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)

    cfg = _sqlite_config(tmp_path / "never_created" / "db.sqlite", migrations_dir)
    ok = _invoke(cfg, "verify", "--against-ref", "main", "--json")
    assert ok.exit_code == 0, ok.output
    assert from_json(ok.stdout)[0]["valid"] is True

    (migrations_dir / "0001_init.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items (id INT, name TEXT);\n", encoding="utf-8"
    )
    failed = _invoke(cfg, "verify", "--against-ref", "main", "--json")
    assert failed.exit_code == 1
    parsed = from_json(failed.stdout)
    assert parsed[0]["valid"] is False
    assert parsed[0]["checksum_mismatches"][0]["version"] == "0001"


def test_init_deduplicates_shared_directories_and_wraps_sqlspec_error(tmp_path: Path) -> None:
    """init initializes a shared migration directory once and wraps SQLSpecError as ClickException."""
    shared_dir = tmp_path / "shared_migrations"
    cfg_a = SqliteConfig(
        bind_key="a", connection_config={"database": ":memory:"}, migration_config={"script_location": str(shared_dir)}
    )
    cfg_b = SqliteConfig(
        bind_key="b", connection_config={"database": ":memory:"}, migration_config={"script_location": str(shared_dir)}
    )
    mock_cmds = MagicMock()
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=[cfg_a, cfg_b]),
        patch("sqlspec.migrations.commands.create_migration_commands", return_value=mock_cmds),
    ):
        result = CliRunner().invoke(add_migration_commands(), ["--config", "test.config", "init", "--no-prompt"])

    assert result.exit_code == 0, result.output
    mock_cmds.init.assert_called_once_with(directory=str(shared_dir), package=True)

    failing_cmds = MagicMock()
    failing_cmds.init.side_effect = MigrationError("cannot create dir")
    with (
        patch("sqlspec.cli.resolve_config_sync", return_value=[cfg_a]),
        patch("sqlspec.migrations.commands.create_migration_commands", return_value=failing_cmds),
    ):
        fail_result = CliRunner().invoke(add_migration_commands(), ["--config", "test.config", "init", "--no-prompt"])

    assert fail_result.exit_code == 1
    assert "cannot create dir" in fail_result.output
