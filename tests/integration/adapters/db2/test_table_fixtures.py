"""IBM Db2 coverage for single-key and multi-key table fixture MERGE upserts."""

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

pytest.importorskip("ibm_db")
pytest.importorskip("ibm_db_dbi")

from sqlspec.utils.fixtures import load_table_fixtures_sync
from sqlspec.utils.serializers import to_json

if TYPE_CHECKING:
    from sqlspec.adapters.db2.driver import Db2SyncDriver

pytestmark = [pytest.mark.db2, pytest.mark.xdist_group("db2")]


def test_db2_merge_single_and_multi_key_conflict_keys(db2_session: "Db2SyncDriver", tmp_path: Path) -> None:
    """IBM Db2 MERGE via SYSIBM.SYSDUMMY1 renames natural keys and keeps primary keys on natural matches."""
    driver = db2_session
    table = "FIXTURE_MULTI_RULES"
    with contextlib.suppress(Exception):
        driver.execute(f'DROP TABLE "{table}"')
        driver.commit()
    driver.execute(
        f'CREATE TABLE "{table}" ('
        '"id" INTEGER NOT NULL PRIMARY KEY, '
        '"scope_id" INTEGER NOT NULL, '
        '"rule_key" VARCHAR(64) NOT NULL, '
        '"enabled" SMALLINT NOT NULL, '
        '"created_at" VARCHAR(32) NOT NULL, '
        'CONSTRAINT uq_fix_multi_scope_rule UNIQUE ("scope_id", "rule_key"))'
    )
    driver.commit()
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
    finally:
        with contextlib.suppress(Exception):
            driver.execute(f'DROP TABLE "{table}"')
            driver.commit()
