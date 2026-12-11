"""SQLite and aiosqlite coverage for multi-key table fixture chained ON CONFLICT upserts."""

from pathlib import Path

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import UniqueViolationError
from sqlspec.utils.fixtures import load_table_fixtures_async, load_table_fixtures_sync
from sqlspec.utils.serializers import to_json

pytestmark = pytest.mark.xdist_group("sqlite")


def test_sqlite_chained_on_conflict_multi_key_sync(tmp_path: Path) -> None:
    """SQLite 3.35+ chained ON CONFLICT handles renames, natural-key matches with FKs, and dual-row collisions."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    conflict_spec = {"app_rules": (("id",), ("scope_id", "rule_key"))}
    try:
        with config.provide_session() as driver:
            driver.execute("PRAGMA foreign_keys = ON")
            driver.execute(
                "CREATE TABLE app_rules ("
                "id INTEGER PRIMARY KEY, "
                "scope_id INTEGER, "
                "rule_key TEXT, "
                "enabled INTEGER NOT NULL, "
                "created_at TEXT NOT NULL, "
                "UNIQUE (scope_id, rule_key))"
            )
            driver.execute(
                "CREATE TABLE rule_refs (id INTEGER PRIMARY KEY, rule_id INTEGER NOT NULL REFERENCES app_rules(id))"
            )
            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "alpha", "enabled": 1, "created_at": "2026-01-01"},
                    {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": 1, "created_at": "2026-01-02"},
                ]),
                encoding="utf-8",
            )
            load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)
            driver.execute("INSERT INTO rule_refs (id, rule_id) VALUES (100, 1)")

            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 0, "created_at": "2099-01-01"},
                    {"id": 99, "scope_id": 10, "rule_key": "beta", "enabled": 0, "created_at": "2099-01-02"},
                    {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": 1, "created_at": "2026-01-03"},
                ]),
                encoding="utf-8",
            )
            load_table_fixtures_sync(
                driver, tmp_path, conflict_keys=conflict_spec, exclude_update_columns=["created_at"]
            )

            rows = driver.select("SELECT id, scope_id, rule_key, enabled, created_at FROM app_rules ORDER BY id")
            assert rows == [
                {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 0, "created_at": "2026-01-01"},
                {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": 0, "created_at": "2026-01-02"},
                {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": 1, "created_at": "2026-01-03"},
            ]

            (tmp_path / "app_rules.json").write_text(
                to_json([{"id": 1, "scope_id": 10, "rule_key": "beta", "enabled": 1, "created_at": "2026-01-05"}]),
                encoding="utf-8",
            )
            with pytest.raises(UniqueViolationError):
                load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_aiosqlite_chained_on_conflict_multi_key_async(tmp_path: Path) -> None:
    """Async aiosqlite chained ON CONFLICT renames in place and keeps primary keys on natural matches."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    conflict_spec = {"app_rules": (("id",), ("scope_id", "rule_key"))}
    try:
        async with config.provide_session() as driver:
            await driver.execute(
                "CREATE TABLE app_rules ("
                "id INTEGER PRIMARY KEY, "
                "scope_id INTEGER NOT NULL, "
                "rule_key TEXT NOT NULL, "
                "enabled INTEGER NOT NULL, "
                "UNIQUE (scope_id, rule_key))"
            )
            (tmp_path / "app_rules.json").write_text(
                to_json([{"id": 1, "scope_id": 10, "rule_key": "alpha", "enabled": 1}]), encoding="utf-8"
            )
            await load_table_fixtures_async(driver, tmp_path, conflict_keys=conflict_spec)

            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 0},
                    {"id": 99, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 1},
                ]),
                encoding="utf-8",
            )
            await load_table_fixtures_async(driver, tmp_path, conflict_keys=conflict_spec)

            rows = await driver.select("SELECT id, scope_id, rule_key, enabled FROM app_rules ORDER BY id")
            assert rows == [{"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 1}]
    finally:
        await config.close_pool()
