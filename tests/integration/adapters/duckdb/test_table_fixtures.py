"""DuckDB coverage for multi-key table fixture MERGE upserts."""

from pathlib import Path

import pytest

from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.exceptions import UniqueViolationError
from sqlspec.utils.fixtures import load_table_fixtures_sync
from sqlspec.utils.serializers import to_json

pytestmark = pytest.mark.xdist_group("duckdb")


def test_duckdb_merge_multi_key_conflict_keys(tmp_path: Path) -> None:
    """DuckDB 1.4+ MERGE renames natural keys, preserves PKs on natural matches, and surfaces dual-row collisions."""
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    conflict_spec = {"app_rules": (("id",), ("scope_id", "rule_key"))}
    try:
        with config.provide_session() as driver:
            driver.execute(
                "CREATE TABLE app_rules ("
                "id INTEGER PRIMARY KEY, "
                "scope_id INTEGER, "
                "rule_key VARCHAR, "
                "enabled BOOLEAN NOT NULL, "
                "created_at VARCHAR NOT NULL, "
                "UNIQUE (scope_id, rule_key))"
            )
            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "alpha", "enabled": True, "created_at": "2026-01-01"},
                    {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": True, "created_at": "2026-01-02"},
                ]),
                encoding="utf-8",
            )
            load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)

            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {
                        "id": 1,
                        "scope_id": 10,
                        "rule_key": "alpha_renamed",
                        "enabled": False,
                        "created_at": "2099-01-01",
                    },
                    {"id": 99, "scope_id": 10, "rule_key": "beta", "enabled": False, "created_at": "2099-01-02"},
                    {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": True, "created_at": "2026-01-03"},
                ]),
                encoding="utf-8",
            )
            load_table_fixtures_sync(
                driver, tmp_path, conflict_keys=conflict_spec, exclude_update_columns=["created_at"]
            )

            rows = driver.select("SELECT id, scope_id, rule_key, enabled, created_at FROM app_rules ORDER BY id")
            assert rows == [
                {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": False, "created_at": "2026-01-01"},
                {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": False, "created_at": "2026-01-02"},
                {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": True, "created_at": "2026-01-03"},
            ]

            (tmp_path / "app_rules.json").write_text(
                to_json([{"id": 1, "scope_id": 10, "rule_key": "beta", "enabled": True, "created_at": "2026-01-05"}]),
                encoding="utf-8",
            )
            with pytest.raises(UniqueViolationError):
                load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)
    finally:
        config.close_pool()
