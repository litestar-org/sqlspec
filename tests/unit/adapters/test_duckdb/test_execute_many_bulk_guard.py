"""Bulk INSERT preserves the semantics of its VALUES and column list."""

from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from sqlglot import exp

from sqlspec.adapters.duckdb import DuckDBConfig, DuckDBDriver
from sqlspec.adapters.duckdb.core import ARROW_MIN_ROWS
from sqlspec.core.result import DMLResult


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        ("INSERT INTO t (a, b) VALUES (?, ? + 100)", [{"a": 1, "b": 102, "c": 9}]),
        ("INSERT INTO t (a, b) VALUES ($2, $1)", [{"a": 2, "b": 1, "c": 9}]),
        ("INSERT INTO t (a, b) SELECT ?, ? WHERE 1 = 0", []),
        ("INSERT INTO t (b, a) VALUES (?, ?)", [{"a": 2, "b": 1, "c": 9}]),
        ("INSERT INTO t (a, b) VALUES (?, ?)", [{"a": 1, "b": 2, "c": 9}]),
        ("INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT DO NOTHING", [{"a": 1, "b": 2, "c": 9}]),
    ],
)
def test_execute_many_preserves_insert_semantics(
    statement: str, expected: list[dict[str, int]], tmp_path: Path
) -> None:
    config = DuckDBConfig(connection_config={"database": str(tmp_path / "bulk_guard.duckdb")})
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER, c INTEGER DEFAULT 9)")
            for _ in range(3):
                session.execute("DELETE FROM t")
                session.execute_many(statement, [(1, 2)])
                if "CONFLICT" in statement:
                    session.execute_many(statement, [(1, 2)])
                assert session.select("SELECT * FROM t") == expected
    finally:
        config.close_pool()


def test_plain_values_retains_bulk_loading(tmp_path: Path) -> None:
    config = DuckDBConfig(connection_config={"database": str(tmp_path / "bulk_guard.duckdb")})
    original = DuckDBDriver._execute_bulk_insert_many
    results: list[DMLResult | None] = []
    rows = [(i, i + 1) for i in range(ARROW_MIN_ROWS)]

    def record(
        driver: DuckDBDriver, expression: exp.Insert, parameters: Any, compiled_sql: str = ""
    ) -> DMLResult | None:
        result = original(driver, expression, parameters, compiled_sql=compiled_sql)
        results.append(result)
        return result

    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE t (a INTEGER, b INTEGER)")
            with patch.object(DuckDBDriver, "_execute_bulk_insert_many", record):
                exec_result = session.execute_many("INSERT INTO t (a, b) VALUES (?, ?)", rows)
            assert len(results) == 1 and results[0] is not None
            assert exec_result.rows_affected == ARROW_MIN_ROWS
            persisted = session.select("SELECT a, b FROM t ORDER BY a")
            assert len(persisted) == ARROW_MIN_ROWS
            assert persisted[0] == {"a": 0, "b": 1}
            assert persisted[-1] == {"a": ARROW_MIN_ROWS - 1, "b": ARROW_MIN_ROWS}
    finally:
        config.close_pool()


@pytest.mark.parametrize(
    ("row_count", "driver_features"),
    [
        (1, None),
        (ARROW_MIN_ROWS - 1, None),
        (ARROW_MIN_ROWS, {"enable_arrow_ingest": False}),
        (ARROW_MIN_ROWS + 8, {"enable_arrow_ingest": False}),
    ],
)
def test_bulk_insert_skips_arrow_for_small_batches_or_disabled_feature(
    row_count: int, driver_features: dict[str, Any] | None, tmp_path: Path
) -> None:
    config = DuckDBConfig(
        connection_config={"database": str(tmp_path / "bulk_skip.duckdb")}, driver_features=driver_features
    )
    original = DuckDBDriver._execute_bulk_insert_many
    results: list[DMLResult | None] = []
    rows = [(i, i + 10) for i in range(row_count)]

    def record(
        driver: DuckDBDriver, expression: exp.Insert, parameters: Any, compiled_sql: str = ""
    ) -> DMLResult | None:
        result = original(driver, expression, parameters, compiled_sql=compiled_sql)
        results.append(result)
        return result

    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE t (a INTEGER, b INTEGER)")
            with patch.object(DuckDBDriver, "_execute_bulk_insert_many", record):
                exec_result = session.execute_many("INSERT INTO t (a, b) VALUES (?, ?)", rows)
            assert results == [None]
            assert exec_result.rows_affected == row_count
            persisted = session.select("SELECT a, b FROM t ORDER BY a")
            assert len(persisted) == row_count
            assert persisted[0] == {"a": 0, "b": 10}
            assert persisted[-1] == {"a": row_count - 1, "b": row_count + 9}
    finally:
        config.close_pool()
