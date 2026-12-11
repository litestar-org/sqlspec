"""SQL Server coverage for single-key and multi-key table fixture MERGE upserts."""

from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from sqlspec.utils.fixtures import load_table_fixtures_sync
from sqlspec.utils.serializers import to_json

if TYPE_CHECKING:
    from sqlspec.adapters.mssql_python import MssqlPythonConfig

pytestmark = [pytest.mark.mssql, pytest.mark.xdist_group("mssql")]


def test_mssql_merge_single_and_multi_key_conflict_keys(
    mssql_python_config: "MssqlPythonConfig", tmp_path: Path
) -> None:
    """SQL Server MERGE handles identity columns, natural-key renames, and primary-key preservation."""
    table = "fixture_multi_rules"
    conflict_spec = {table: (("id",), ("scope_id", "rule_key"))}
    with mssql_python_config.provide_session() as driver:
        driver.execute_script(
            f"DROP TABLE IF EXISTS [{table}]; "
            f"CREATE TABLE [{table}] ("
            "id INT IDENTITY(1,1) PRIMARY KEY, "
            "scope_id INT NOT NULL, "
            "rule_key NVARCHAR(64) NOT NULL, "
            "enabled BIT NOT NULL, "
            "created_at NVARCHAR(32) NOT NULL, "
            "CONSTRAINT uq_fix_multi_scope_rule UNIQUE (scope_id, rule_key));"
        )
        try:
            (tmp_path / f"{table}.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "alpha", "enabled": True, "created_at": "2026-01-01"},
                    {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": True, "created_at": "2026-01-02"},
                ]),
                encoding="utf-8",
            )
            load_table_fixtures_sync(driver, tmp_path, conflict_keys={table: "id"})

            (tmp_path / f"{table}.json").write_text(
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

            rows = driver.select(f"SELECT id, scope_id, rule_key, enabled, created_at FROM [{table}] ORDER BY id")
            assert rows == [
                {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": False, "created_at": "2026-01-01"},
                {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": False, "created_at": "2026-01-02"},
                {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": True, "created_at": "2026-01-03"},
            ]
        finally:
            driver.execute_script(f"DROP TABLE IF EXISTS [{table}];")
