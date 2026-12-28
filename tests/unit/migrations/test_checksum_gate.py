"""Checksum gate on upgrade and downgrade, legacy checksum upgrade, and the verify_checksums switch."""

import hashlib
import inspect
import re
import sqlite3
import subprocess
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands
from sqlspec.migrations.runner import SyncMigrationRunner

USERS_PY = '"""Users."""\nimport os\n\ndef up(context=None):\n    return ["CREATE TABLE users(id int)"]\n'
USERS_PY_TAMPERED = USERS_PY.replace("import os\n\n", 'import os\nversion: str = __import__("os").getcwd()\n\n', 1)
ORDERS_SQL = "-- name: migrate-0002-up\nCREATE TABLE orders(id int);\n"
ORDERS_SQL_TAMPERED = (
    ORDERS_SQL
    + "-- name: migrate-0002_down\nDROP TABLE orders;\nDROP TABLE users;\n"
    + "CREATE TABLE tampered AS SELECT 1 AS up;\nSELECT 1 FROM tampered WHERE 0\n-up\n"
)
DOWN_SQL = (
    "-- name: migrate-0003-up\nCREATE TABLE a (id INT);\nCREATE TABLE b (id INT);\n"
    "-- name: migrate-0003-down\nDROP TABLE a;\n"
)
DOWN_SQL_MOVED = (
    "-- name: migrate-0003-up\nCREATE TABLE a (id INT);\n"
    "-- name: migrate-0003-down\nCREATE TABLE b (id INT);\nDROP TABLE a;\n"
)
LEGACY_PATTERN = r"^(?:--\s*name:\s*migrate-[^-]+-(?:up|down)|--\s*Version:\s*.*|Version:\s*.*)\s*$"

CommandsFactory = Callable[..., Any]


async def _call(commands: Any, name: str, *args: Any, **kwargs: Any) -> Any:
    result = getattr(commands, name)(*args, **kwargs)
    if inspect.isawaitable(result):
        return await result
    return result


@pytest.fixture
async def make_commands(tmp_path: Path) -> "AsyncIterator[CommandsFactory]":
    configs: list[AiosqliteConfig] = []

    def factory(mode: str, **migration_config: Any) -> Any:
        config_kwargs: dict[str, Any] = {
            "connection_config": {"database": str(tmp_path / f"{mode}.db")},
            "migration_config": {"script_location": str(tmp_path / "migrations"), "enabled": True, **migration_config},
        }
        if mode == "sync":
            return SyncMigrationCommands(SqliteConfig(**config_kwargs))
        config = AiosqliteConfig(**config_kwargs)
        configs.append(config)
        return AsyncMigrationCommands(config)

    yield factory
    for config in configs:
        await config.close_pool()


def _migrations_dir(tmp_path: Path) -> Path:
    path = tmp_path / "migrations"
    path.mkdir(exist_ok=True)
    return path


def _db(tmp_path: Path, mode: str) -> Path:
    return tmp_path / f"{mode}.db"


def _tables(db_path: Path) -> list[str]:
    with sqlite3.connect(db_path) as connection:
        rows = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").fetchall()
    return [row[0] for row in rows]


def _ledger(db_path: Path) -> list[tuple[str, str]]:
    with sqlite3.connect(db_path) as connection:
        return connection.execute("SELECT version_num, checksum FROM ddl_migrations ORDER BY version_num").fetchall()


def _set_checksum(db_path: Path, version: str, checksum: str, down_checksum: str | None = None) -> None:
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "UPDATE ddl_migrations SET checksum = ?, down_checksum = ? WHERE version_num = ?",
            (checksum, down_checksum, version),
        )


def _legacy_text(content: str) -> str:
    return re.sub(LEGACY_PATTERN, "", content, flags=re.MULTILINE | re.IGNORECASE)


def _marker_digest(tmp_path: Path, content: str, *, suffix: str = ".sql") -> str:
    return SyncMigrationRunner(tmp_path).calculate_checksum(content, suffix=suffix)


async def _applied_pair(tmp_path: Path, make_commands: CommandsFactory, mode: str, **migration_config: Any) -> Any:
    directory = _migrations_dir(tmp_path)
    (directory / "0001_users.py").write_text(USERS_PY, encoding="utf-8")
    (directory / "0002_orders.sql").write_text(ORDERS_SQL, encoding="utf-8")
    commands = make_commands(mode, **migration_config)
    await _call(commands, "upgrade", echo=False)
    return commands


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_upgrade_refuses_tampered_applied_file(tmp_path: Path, make_commands: CommandsFactory, mode: str) -> None:
    commands = await _applied_pair(tmp_path, make_commands, mode)
    db_path = _db(tmp_path, mode)
    ledger_before = _ledger(db_path)
    directory = tmp_path / "migrations"
    (directory / "0001_users.py").write_text(USERS_PY_TAMPERED, encoding="utf-8")
    (directory / "0003_extra.sql").write_text(
        "-- name: migrate-0003-up\nCREATE TABLE extra(id int);\n", encoding="utf-8"
    )

    with pytest.raises(MigrationError, match="0001"):
        await _call(commands, "upgrade", echo=False)

    assert "extra" not in _tables(db_path)
    assert _ledger(db_path) == ledger_before


async def test_upgrade_dry_run_reports_tampered_file(tmp_path: Path, make_commands: CommandsFactory) -> None:
    commands = await _applied_pair(tmp_path, make_commands, "sync")
    (tmp_path / "migrations" / "0001_users.py").write_text(USERS_PY_TAMPERED, encoding="utf-8")

    with pytest.raises(MigrationError, match="0001"):
        await _call(commands, "upgrade", dry_run=True, echo=False)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_downgrade_refuses_tampered_down_block(tmp_path: Path, make_commands: CommandsFactory, mode: str) -> None:
    commands = await _applied_pair(tmp_path, make_commands, mode)
    db_path = _db(tmp_path, mode)
    ledger_before = _ledger(db_path)
    (tmp_path / "migrations" / "0002_orders.sql").write_text(ORDERS_SQL_TAMPERED, encoding="utf-8")

    with pytest.raises(MigrationError, match="0002"):
        await _call(commands, "downgrade", "base", echo=False)

    assert _tables(db_path) == ["ddl_migrations", "orders", "users"]
    assert _ledger(db_path) == ledger_before


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_downgrade_refuses_moved_down_header(tmp_path: Path, make_commands: CommandsFactory, mode: str) -> None:
    directory = _migrations_dir(tmp_path)
    (directory / "0003_split.sql").write_text(DOWN_SQL, encoding="utf-8")
    commands = make_commands(mode)
    await _call(commands, "upgrade", echo=False)
    (directory / "0003_split.sql").write_text(DOWN_SQL_MOVED, encoding="utf-8")

    with pytest.raises(MigrationError, match="0003"):
        await _call(commands, "downgrade", echo=False)

    assert _tables(_db(tmp_path, mode)) == ["a", "b", "ddl_migrations"]


@pytest.mark.parametrize("tamper", ["python", "sql"])
async def test_verify_strict_fails_on_tampered_files(
    tmp_path: Path, make_commands: CommandsFactory, tamper: str
) -> None:
    commands = await _applied_pair(tmp_path, make_commands, "sync")
    directory = tmp_path / "migrations"
    if tamper == "python":
        (directory / "0001_users.py").write_text(USERS_PY_TAMPERED, encoding="utf-8")
    else:
        (directory / "0002_orders.sql").write_text(ORDERS_SQL_TAMPERED, encoding="utf-8")

    with pytest.raises(MigrationError) as exc_info:
        await _call(commands, "verify", strict=True, echo=False)
    message = str(exc_info.value)
    assert "checksum mismatch" in message
    assert "recorded " in message
    assert "current " in message


@pytest.mark.parametrize("command", ["upgrade", "verify"])
@pytest.mark.parametrize("digest", ["sha256", "md5"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_verified_legacy_checksum_upgraded_to_marker_digest(
    tmp_path: Path, make_commands: CommandsFactory, mode: str, digest: str, command: str
) -> None:
    directory = _migrations_dir(tmp_path)
    original = (
        "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\nCREATE TABLE b (id INT);\n"
        "-- name: migrate-0001-down\nDROP TABLE a;\n"
    )
    path = directory / "0001_split.sql"
    path.write_text(original, encoding="utf-8")
    commands = make_commands(mode)
    await _call(commands, "upgrade", echo=False)
    db_path = _db(tmp_path, mode)
    legacy = _legacy_text(original).encode("utf-8")
    legacy_digest = (
        hashlib.sha256(legacy).hexdigest()
        if digest == "sha256"
        else hashlib.md5(legacy, usedforsecurity=False).hexdigest()
    )
    _set_checksum(db_path, "0001", legacy_digest)

    if command == "verify":
        with (
            patch.object(commands, "_hold_migration_lock", side_effect=AssertionError("verify must not lock")),
            patch.object(
                commands.tracker,
                "ensure_tracking_table",
                side_effect=AssertionError("verify must not ensure tracking table"),
            ),
            patch.object(
                commands,
                "_rerecord_legacy_checksums",
                side_effect=AssertionError("verify must not re-record checksums"),
            ),
        ):
            report = await _call(commands, command, echo=False)
        assert report["valid"] is True
        assert _ledger(db_path) == [("0001", legacy_digest)]
        return

    await _call(commands, command, echo=False)

    assert _ledger(db_path) == [("0001", _marker_digest(tmp_path, original))]
    path.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n"
        "-- name: migrate-0001-down\nCREATE TABLE b (id INT);\nDROP TABLE a;\n",
        encoding="utf-8",
    )
    with pytest.raises(MigrationError, match="0001"):
        await _call(commands, "downgrade", echo=False)


async def test_legacy_checksum_rerecord_dry_run_reports_without_writing(
    tmp_path: Path, make_commands: CommandsFactory, capsys: pytest.CaptureFixture[str]
) -> None:
    directory = _migrations_dir(tmp_path)
    content = "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n-- name: migrate-0001-down\nDROP TABLE a;\n"
    (directory / "0001_a.sql").write_text(content, encoding="utf-8")
    commands = make_commands("sync")
    await _call(commands, "upgrade", echo=False)
    db_path = _db(tmp_path, "sync")
    legacy_digest = hashlib.sha256(_legacy_text(content).encode("utf-8")).hexdigest()
    _set_checksum(db_path, "0001", legacy_digest)

    await _call(commands, "upgrade", dry_run=True)

    assert "Would re-record legacy checksums for" in capsys.readouterr().out
    assert _ledger(db_path) == [("0001", legacy_digest)]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_verify_checksums_false_allows_upgrade(tmp_path: Path, make_commands: CommandsFactory, mode: str) -> None:
    commands = await _applied_pair(tmp_path, make_commands, mode, verify_checksums=False)
    directory = tmp_path / "migrations"
    (directory / "0001_users.py").write_text(USERS_PY_TAMPERED, encoding="utf-8")
    (directory / "0003_extra.sql").write_text(
        "-- name: migrate-0003-up\nCREATE TABLE extra(id int);\n", encoding="utf-8"
    )

    await _call(commands, "upgrade", echo=False)

    assert "extra" in _tables(_db(tmp_path, mode))


async def test_upgrade_accepts_fix_renamed_files(tmp_path: Path, make_commands: CommandsFactory) -> None:
    directory = _migrations_dir(tmp_path)
    (directory / "20251011120000_users.sql").write_text(
        "-- name: migrate-20251011120000-up\nCREATE TABLE users (id INT);\n"
        "-- name: migrate-20251011120000-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )
    commands = make_commands("sync")
    await _call(commands, "upgrade", echo=False)

    await _call(commands, "fix", yes=True)
    await _call(commands, "upgrade", echo=False)

    assert [version for version, _ in _ledger(_db(tmp_path, "sync"))] == ["0001"]


@pytest.mark.parametrize("command", ["upgrade", "verify"])
@pytest.mark.parametrize("md5_form", ["pre_067", "raw"])
@pytest.mark.parametrize("file_kind", ["sql", "py"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_md5_checksum_with_version_header_passes_and_upgrades_to_sha256(
    tmp_path: Path, make_commands: CommandsFactory, mode: str, file_kind: str, md5_form: str, command: str
) -> None:
    """Pre-v0.67.0 and raw MD5 rows with Version headers pass verify read-only and upgrade to SHA-256 on upgrade."""
    directory = _migrations_dir(tmp_path)
    if file_kind == "sql":
        content = (
            "-- Version: 0001\n-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n"
            "-- name: migrate-0001-down\nDROP TABLE items;\n"
        )
        file_path = directory / "0001_items.sql"
    else:
        content = (
            '"""Items.\n\nVersion: 0001\n"""\n\n\ndef up(context=None):\n    return ["CREATE TABLE items (id INT)"]\n'
        )
        file_path = directory / "0001_items.py"
    file_path.write_text(content, encoding="utf-8")
    commands = make_commands(mode)
    await _call(commands, "upgrade", echo=False)

    db_path = _db(tmp_path, mode)
    digest_input = (
        re.sub(r"^--\s*name:\s*migrate-[^-]+-(?:up|down)\s*$", "", content, flags=re.MULTILINE)
        if md5_form == "pre_067"
        else content
    )
    md5_checksum = hashlib.md5(digest_input.encode("utf-8"), usedforsecurity=False).hexdigest()
    _set_checksum(db_path, "0001", md5_checksum)

    if command == "verify":
        with (
            patch.object(commands, "_hold_migration_lock", side_effect=AssertionError("verify must not lock")),
            patch.object(
                commands.tracker,
                "ensure_tracking_table",
                side_effect=AssertionError("verify must not ensure tracking table"),
            ),
        ):
            report = await _call(commands, command, echo=False)
        assert report["valid"] is True
        assert _ledger(db_path) == [("0001", md5_checksum)]
        return

    await _call(commands, command, echo=False)

    assert _ledger(db_path) == [("0001", _marker_digest(tmp_path, content, suffix=f".{file_kind}"))]


@pytest.mark.parametrize("md5_form", ["pre_067", "raw"])
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_auto_sync_reconciles_renamed_timestamp_with_md5_checksum_and_upgrades_to_sha256(
    tmp_path: Path, make_commands: CommandsFactory, mode: str, md5_form: str
) -> None:
    """Reconciling a renamed timestamp migration against an MD5 checksum restores Version: and upgrades to SHA-256."""
    directory = _migrations_dir(tmp_path)
    old_content = (
        "-- Version: 20251011120000\n-- name: migrate-20251011120000-up\nCREATE TABLE items (id INT);\n"
        "-- name: migrate-20251011120000-down\nDROP TABLE items;\n"
    )
    old_path = directory / "20251011120000_items.sql"
    old_path.write_text(old_content, encoding="utf-8")
    commands = make_commands(mode)
    await _call(commands, "upgrade", echo=False)

    db_path = _db(tmp_path, mode)
    digest_input = (
        re.sub(r"^--\s*name:\s*migrate-[^-]+-(?:up|down)\s*$", "", old_content, flags=re.MULTILINE)
        if md5_form == "pre_067"
        else old_content
    )
    md5_checksum = hashlib.md5(digest_input.encode("utf-8"), usedforsecurity=False).hexdigest()
    _set_checksum(db_path, "20251011120000", md5_checksum)

    new_content = (
        "-- Version: 0001\n-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n"
        "-- name: migrate-0001-down\nDROP TABLE items;\n"
    )
    old_path.unlink()
    (directory / "0001_items.sql").write_text(new_content, encoding="utf-8")

    await _call(commands, "upgrade", echo=False)

    assert _ledger(db_path) == [("0001", _marker_digest(tmp_path, new_content))]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_fix_updates_md5_checksum_to_sha256_on_timestamp_rename(
    tmp_path: Path, make_commands: CommandsFactory, mode: str
) -> None:
    """Running fix(update_database=True) on a pre-v0.67.0 MD5 row upgrades its checksum to SHA-256."""
    directory = _migrations_dir(tmp_path)
    old_content = (
        "-- Version: 20251011120000\n-- name: migrate-20251011120000-up\nCREATE TABLE items (id INT);\n"
        "-- name: migrate-20251011120000-down\nDROP TABLE items;\n"
    )
    (directory / "20251011120000_items.sql").write_text(old_content, encoding="utf-8")
    commands = make_commands(mode)
    await _call(commands, "upgrade", echo=False)

    db_path = _db(tmp_path, mode)
    digest_input = re.sub(r"^--\s*name:\s*migrate-[^-]+-(?:up|down)\s*$", "", old_content, flags=re.MULTILINE)
    md5_checksum = hashlib.md5(digest_input.encode("utf-8"), usedforsecurity=False).hexdigest()
    _set_checksum(db_path, "20251011120000", md5_checksum)

    await _call(commands, "fix", yes=True)
    await _call(commands, "upgrade", echo=False)

    renamed_content = (directory / "0001_items.sql").read_text(encoding="utf-8")
    assert _ledger(db_path) == [("0001", _marker_digest(tmp_path, renamed_content))]


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_direction_aware_drift_and_per_run_verify_checksums_override(
    tmp_path: Path, make_commands: CommandsFactory, mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Down-only edits allow upgrade and block downgrade; kwarg and env var override verification per run."""
    directory = _migrations_dir(tmp_path)
    migration_file = directory / "0001_items.sql"
    migration_file.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n-- name: migrate-0001-down\nDROP TABLE items;\n",
        encoding="utf-8",
    )
    commands = make_commands(mode)
    await _call(commands, "upgrade", echo=False)

    migration_file.write_text(
        "-- comment only\n-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n"
        "-- name: migrate-0001-down\nDROP TABLE items;\n",
        encoding="utf-8",
    )
    await _call(commands, "upgrade", echo=False)

    migration_file.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n"
        "-- name: migrate-0001-down\nDROP TABLE IF EXISTS items;\n",
        encoding="utf-8",
    )
    await _call(commands, "upgrade", echo=False)

    report = await _call(commands, "verify", echo=False)
    assert report["valid"] is False
    assert report["checksum_mismatches"][0]["version"] == "0001"
    assert report["checksum_mismatches"][0]["section"] == "downgrade"
    assert report["checksum_mismatches"][0]["file_path"] == str(migration_file)
    assert report["checksum_mismatches"][0]["expected_down"] != report["checksum_mismatches"][0]["actual_down"]

    with pytest.raises(MigrationError, match="0001 \\(downgrade section:"):
        await _call(commands, "downgrade", "-1", echo=False)

    monkeypatch.setenv("SQLSPEC_MIGRATIONS_VERIFY_CHECKSUMS", "bogus")
    with pytest.raises(MigrationError, match="SQLSPEC_MIGRATIONS_VERIFY_CHECKSUMS"):
        await _call(commands, "downgrade", "-1", echo=False)

    monkeypatch.setenv("SQLSPEC_MIGRATIONS_VERIFY_CHECKSUMS", "false")
    with pytest.raises(MigrationError, match="0001"):
        await _call(commands, "downgrade", "-1", verify_checksums=True, echo=False)

    await _call(commands, "downgrade", "-1", echo=False)
    assert "items" not in _tables(_db(tmp_path, mode))

    monkeypatch.delenv("SQLSPEC_MIGRATIONS_VERIFY_CHECKSUMS", raising=False)
    await _call(commands, "upgrade", echo=False)
    migration_file.write_text(
        "-- name: migrate-0001-up\nCREATE TABLE items (id INT, note TEXT);\n"
        "-- name: migrate-0001-down\nDROP TABLE IF EXISTS items;\n",
        encoding="utf-8",
    )
    with pytest.raises(MigrationError, match="0001 \\(upgrade section:"):
        await _call(commands, "upgrade", echo=False)
    await _call(commands, "upgrade", verify_checksums=False, echo=False)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_fix_accept_checksums_versions_and_prompt_safety(
    tmp_path: Path, make_commands: CommandsFactory, mode: str
) -> None:
    """fix -y never accepts drifted files; fix --accept-checksums accepts chosen versions and refreshes description."""
    directory = _migrations_dir(tmp_path)
    file1 = directory / "0001_alpha.sql"
    file2 = directory / "0002_beta.sql"
    file1.write_text(
        "-- Description: Alpha v1\n-- name: migrate-0001-up\nCREATE TABLE alpha (id INT);\n"
        "-- name: migrate-0001-down\nDROP TABLE alpha;\n",
        encoding="utf-8",
    )
    file2.write_text(
        "-- Description: Beta v1\n-- name: migrate-0002-up\nCREATE TABLE beta (id INT);\n"
        "-- name: migrate-0002-down\nDROP TABLE beta;\n",
        encoding="utf-8",
    )
    commands = make_commands(mode)
    await _call(commands, "upgrade", echo=False)

    file1.write_text(
        "-- Description: Alpha v2\n-- name: migrate-0001-up\nCREATE TABLE alpha (id INT, tag TEXT);\n"
        "-- name: migrate-0001-down\nDROP TABLE alpha;\n",
        encoding="utf-8",
    )
    file2.write_text(
        "-- Description: Beta v2\n-- name: migrate-0002-up\nCREATE TABLE beta (id INT, tag TEXT);\n"
        "-- name: migrate-0002-down\nDROP TABLE beta;\n",
        encoding="utf-8",
    )

    await _call(commands, "fix", yes=True)
    report_after_yes = await _call(commands, "verify", echo=False)
    assert [item["version"] for item in report_after_yes["checksum_mismatches"]] == ["0001", "0002"]

    with pytest.raises(MigrationError, match="not applied"):
        await _call(commands, "fix", accept_checksums=True, versions=["9999"])

    with pytest.raises(MigrationError, match="At least one version must be specified"):
        await _call(commands, "fix", accept_checksums=True, versions=[])

    with pytest.raises(MigrationError, match="Cannot combine --no-database"):
        await _call(commands, "fix", accept_checksums=True, update_database=False)

    with pytest.raises(MigrationError, match="Cannot combine --no-database"):
        await _call(commands, "fix", versions=["0001"], update_database=False)

    timestamp_file = directory / "20260101120000_pending.sql"
    timestamp_file.write_text(
        "-- name: migrate-20260101120000-up\nCREATE TABLE pending_t (id INT);\n", encoding="utf-8"
    )

    await _call(commands, "fix", accept_checksums=True, versions=["0001"])
    assert timestamp_file.exists()
    timestamp_file.unlink()

    report_after_0001 = await _call(commands, "verify", echo=False)
    assert [item["version"] for item in report_after_0001["checksum_mismatches"]] == ["0002"]

    with sqlite3.connect(_db(tmp_path, mode)) as connection:
        desc_0001 = connection.execute("SELECT description FROM ddl_migrations WHERE version_num = '0001'").fetchone()[
            0
        ]
    assert desc_0001 == "Alpha v2"

    with patch("sqlspec.migrations.commands.Confirm.ask", return_value=True):
        await _call(commands, "fix", yes=False)
    report_after_prompt = await _call(commands, "verify", echo=False)
    assert report_after_prompt["valid"] is True


def test_verify_against_ref_detects_edits_deletions_formatting_renames_and_squashes(tmp_path: Path) -> None:
    """Offline verify --against-ref classifies every migration change without opening a database."""
    repo = tmp_path / "repo"
    migrations_dir = repo / "migrations"
    migrations_dir.mkdir(parents=True)

    def _git(*args: str) -> None:
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True)

    _git("init", "-b", "main")
    _git("config", "user.name", "Test User")
    _git("config", "user.email", "test@example.com")
    _git("config", "commit.gpgsign", "false")

    (migrations_dir / "0001_users.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE users (id INT);\n-- name: migrate-0001-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )
    (migrations_dir / "0002_posts.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE posts (id INT);\n-- name: migrate-0002-down\nDROP TABLE posts;\n",
        encoding="utf-8",
    )
    (migrations_dir / "20251011120000_tags.sql").write_text(
        "-- name: migrate-20251011120000-up\nCREATE TABLE tags (id INT);\n", encoding="utf-8"
    )
    _git("add", ".")
    _git("commit", "-m", "initial migrations")

    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "nonexistent_dir" / "never_opened.db")},
        migration_config={"script_location": str(migrations_dir), "enabled": True},
    )
    commands = SyncMigrationCommands(config)

    (migrations_dir / "0001_users.sql").write_text(
        "-- comment added\n-- name: migrate-0001-up\nCREATE TABLE   users (id INT);;\n"
        "-- name: migrate-0001-down\nDROP TABLE users;\n",
        encoding="utf-8",
    )
    (migrations_dir / "20251011120000_tags.sql").unlink()
    (migrations_dir / "0003_tags.sql").write_text(
        "-- name: migrate-0003-up\nCREATE TABLE tags (id INT);\n", encoding="utf-8"
    )
    (migrations_dir / "0004_new.sql").write_text(
        "-- name: migrate-0004-up\nCREATE TABLE notes (id INT);\n", encoding="utf-8"
    )

    clean_report = commands.verify(against_ref="main", echo=False)
    assert clean_report["valid"] is True
    assert [item["version"] for item in clean_report["formatting_changes"]] == ["0001"]

    (migrations_dir / "0002_posts.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE posts (id INT);\n"
        "-- name: migrate-0002-down\nDROP TABLE IF EXISTS posts;\n",
        encoding="utf-8",
    )
    drift_report = commands.verify(against_ref="main", echo=False)
    assert drift_report["valid"] is False
    assert drift_report["checksum_mismatches"][0]["version"] == "0002"
    assert drift_report["checksum_mismatches"][0]["section"] == "downgrade"

    (migrations_dir / "0002_posts.sql").unlink()
    deleted_report = commands.verify(against_ref="main", echo=False)
    assert deleted_report["valid"] is False
    assert [item["version"] for item in deleted_report["deleted_versions"]] == ["0002"]

    (migrations_dir / "0001_users.sql").unlink()
    (migrations_dir / "0001_squashed.sql").write_text(
        "-- Squashed from: 0001, 0002\n-- name: migrate-0001-up\nCREATE TABLE users (id INT);\nCREATE TABLE posts (id INT);\n",
        encoding="utf-8",
    )
    reused_version_squash = commands.verify(against_ref="main", echo=False)
    assert reused_version_squash["valid"] is True

    _git("add", "-A")
    _git("commit", "-m", "squash 0001 and 0002")
    (migrations_dir / "0001_squashed.sql").write_text(
        "-- Squashed from: 0001, 0002\n-- name: migrate-0001-up\nCREATE TABLE users (id INT, hacked INT);\nCREATE TABLE posts (id INT);\n",
        encoding="utf-8",
    )
    edited_squash = commands.verify(against_ref="HEAD", echo=False)
    assert edited_squash["valid"] is False
    assert [item["version"] for item in edited_squash["checksum_mismatches"]] == ["0001"]

    (migrations_dir / "0003_tags.sql").unlink()
    (migrations_dir / "0001_squashed.sql").write_text(
        "-- Squashed from: 0001, 0002, 0003\n-- name: migrate-0001-up\nCREATE TABLE users (id INT);\n"
        "CREATE TABLE posts (id INT);\nCREATE TABLE tags (id INT);\n",
        encoding="utf-8",
    )
    resquash_report = commands.verify(against_ref="HEAD", echo=False)
    assert resquash_report["valid"] is True
    (migrations_dir / "0003_tags.sql").write_text(
        "-- name: migrate-0003-up\nCREATE TABLE tags (id INT);\n", encoding="utf-8"
    )

    (migrations_dir / "0001_squashed.sql").unlink()
    (migrations_dir / "0005_squashed.sql").write_text(
        "-- Squashed from: 0001, 0002\n-- name: migrate-0005-up\nCREATE TABLE users (id INT);\n", encoding="utf-8"
    )
    squash_report = commands.verify(against_ref="main", echo=False)
    assert squash_report["valid"] is True

    with pytest.raises(MigrationError, match="fetch"):
        commands.verify(against_ref="refs/heads/does-not-exist", echo=False)

    outside_dir = tmp_path / "outside_migrations"
    outside_dir.mkdir()
    outside_commands = SyncMigrationCommands(
        SqliteConfig(
            connection_config={"database": ":memory:"},
            migration_config={"script_location": str(outside_dir), "enabled": True},
        )
    )
    with pytest.raises(MigrationError, match="git repository"):
        outside_commands.verify(against_ref="main", echo=False)


async def test_upgrade_dry_run_skips_planned_resquash_target_checksum_check(
    tmp_path: Path, make_commands: CommandsFactory
) -> None:
    """upgrade(dry_run=True) does not fail checksum checks on a re-squashed target awaiting reconciliation."""
    migrations_dir = tmp_path / "resquash"
    migrations_dir.mkdir()
    (migrations_dir / "0001_release.sql").write_text(
        "-- Squashed from: 0000\n-- name: migrate-0001-up\nCREATE TABLE users (id INT);\n", encoding="utf-8"
    )
    (migrations_dir / "0002_posts.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE posts (id INT);\n", encoding="utf-8"
    )
    commands = make_commands(migrations_dir)
    await _call(commands, "upgrade", echo=False)

    (migrations_dir / "0002_posts.sql").unlink()
    (migrations_dir / "0001_release.sql").write_text(
        "-- Squashed from: 0001, 0002\n-- name: migrate-0001-up\n"
        "CREATE TABLE users (id INT);\nCREATE TABLE posts (id INT);\n",
        encoding="utf-8",
    )

    await _call(commands, "upgrade", dry_run=True, echo=False)
