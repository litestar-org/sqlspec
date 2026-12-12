"""Oracle coverage for single-key and multi-key table fixture MERGE upserts."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from sqlspec.exceptions import UniqueViolationError
from sqlspec.utils.fixtures import load_table_fixtures_sync
from sqlspec.utils.serializers import to_json

if TYPE_CHECKING:
    from sqlspec.adapters.oracledb import OracleSyncDriver

pytestmark = [pytest.mark.oracle, pytest.mark.xdist_group("oracle")]


def test_oracle_merge_single_and_multi_key_conflict_keys(
    oracle_sync_session: "OracleSyncDriver", tmp_path: Path
) -> None:
    """Oracle MERGE via ROWID join renames natural keys without ORA-38104 and preserves PKs on natural matches."""
    driver = oracle_sync_session
    table = "FIXTURE_MULTI_RULES"
    with contextlib.suppress(Exception):
        driver.execute(f'DROP TABLE "{table}"')
    driver.execute(
        f'CREATE TABLE "{table}" ('
        '"id" NUMBER(10) PRIMARY KEY, '
        '"scope_id" NUMBER(10) NOT NULL, '
        '"rule_key" VARCHAR2(64) NOT NULL, '
        '"enabled" NUMBER(1) NOT NULL, '
        '"created_at" VARCHAR2(32) NOT NULL, '
        'CONSTRAINT uq_fix_multi_scope_rule UNIQUE ("scope_id", "rule_key"))'
    )
    conflict_spec = {table: (("id",), ("scope_id", "rule_key"))}
    try:
        (tmp_path / f"{table}.json").write_text(
            to_json([
                {"id": 1, "scope_id": 10, "rule_key": "alpha", "enabled": 1, "created_at": "2026-01-01"},
                {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": 1, "created_at": "2026-01-02"},
            ]),
            encoding="utf-8",
        )
        load_table_fixtures_sync(driver, tmp_path, conflict_keys={table: "id"})

        (tmp_path / f"{table}.json").write_text(
            to_json([
                {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 0, "created_at": "2099-01-01"},
                {"id": 99, "scope_id": 10, "rule_key": "beta", "enabled": 0, "created_at": "2099-01-02"},
                {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": 1, "created_at": "2026-01-03"},
            ]),
            encoding="utf-8",
        )
        load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec, exclude_update_columns=["created_at"])

        rows = driver.select(
            f'SELECT "id", "scope_id", "rule_key", "enabled", "created_at" FROM "{table}" ORDER BY "id"'
        )
        assert rows == [
            {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 0, "created_at": "2026-01-01"},
            {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": 0, "created_at": "2026-01-02"},
            {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": 1, "created_at": "2026-01-03"},
        ]

        (tmp_path / f"{table}.json").write_text(
            to_json([{"id": 1, "scope_id": 10, "rule_key": "beta", "enabled": 1, "created_at": "2026-01-05"}]),
            encoding="utf-8",
        )
        with pytest.raises(UniqueViolationError):
            load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)
    finally:
        with contextlib.suppress(Exception):
            driver.execute(f'DROP TABLE "{table}"')
