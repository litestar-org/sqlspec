"""Unit tests for the DuckDB compiled cache-hit executor."""

from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

import duckdb
import pytest

from sqlspec.adapters.duckdb import DuckDBConfig, DuckDBDriver
from sqlspec.adapters.duckdb.core import (
    ARROW_MIN_ROWS,
    execute_cache_hit,
    execute_many_cache_hit,
    execute_raw_select_hit,
)
from sqlspec.core.result import DMLResult
from sqlspec.exceptions import NotFoundError, UniqueViolationError


@contextmanager
def _session() -> "Generator[DuckDBDriver, None, None]":
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE cache_hit_items (id INTEGER PRIMARY KEY, name VARCHAR)")
            yield driver
    finally:
        config.close_pool()


def _executor_calls(session: DuckDBDriver, monkeypatch: pytest.MonkeyPatch) -> "list[Any]":
    outcomes: list[Any] = []

    def recording_executor(*args: Any) -> Any:
        result = execute_cache_hit(*args)
        outcomes.append(result)
        return result

    monkeypatch.setattr(session, "_cache_hit_executor", recording_executor)
    return outcomes


def test_cache_hit_select_returns_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    with _session() as session:
        outcomes = _executor_calls(session, monkeypatch)
        statement = "SELECT ? AS value, ? AS label"

        first = session.execute(statement, (1, "a"))
        second = session.execute(statement, (2, "b"))

        assert first.get_data() == [{"value": 1, "label": "a"}]
        assert second.get_data() == [{"value": 2, "label": "b"}]
        assert second.column_names == ["value", "label"]
        assert second.rows_affected == 1
        assert second.statement.sql == statement
        assert len(outcomes) == 1
        assert outcomes[0] is second


def test_cache_hit_select_without_rows_keeps_column_names() -> None:
    with _session() as session:
        statement = "SELECT id, name FROM cache_hit_items WHERE id = ?"

        session.execute(statement, (1,))
        result = session.execute(statement, (2,))

        assert result.get_data() == []
        assert result.column_names == ["id", "name"]
        assert result.rows_affected == 0


def test_cache_hit_large_select_materializes_through_arrow() -> None:
    with _session() as session:
        pytest.importorskip("pyarrow")
        statement = "SELECT i AS n FROM range(?) t(i) ORDER BY i"
        row_total = ARROW_MIN_ROWS * 2

        session.execute(statement, (row_total,))
        result = session.execute(statement, (row_total,))

        assert result.rows_affected == row_total
        assert result.get_data()[:2] == [{"n": 0}, {"n": 1}]
        assert session._cache_holder.get_row_count_hint(statement) == row_total


def test_cache_hit_select_tracks_row_count_hint() -> None:
    with _session() as session:
        statement = "SELECT i AS n FROM range(?) t(i)"

        session.execute(statement, (ARROW_MIN_ROWS * 2,))
        result = session.execute(statement, (3,))

        assert result.rows_affected == 3
        assert session._cache_holder.get_row_count_hint(statement) == 3
        assert session.execute(statement, (2,)).get_data() == [{"n": 0}, {"n": 1}]


def test_cache_hit_dml_returns_affected_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    with _session() as session:
        outcomes = _executor_calls(session, monkeypatch)
        statement = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)"

        session.execute(statement, (1, "a"))
        result = session.execute(statement, (2, "b"))
        updated = session.execute("UPDATE cache_hit_items SET name = 'z'")
        updated_again = session.execute("UPDATE cache_hit_items SET name = 'z'")

        assert result.rows_affected == 1
        assert result.operation_type == "INSERT"
        assert updated.rows_affected == 2
        assert updated_again.rows_affected == 2
        assert updated_again.operation_type == "UPDATE"
        assert outcomes == [result, updated_again]
        assert session.select_value("SELECT count(*) FROM cache_hit_items") == 2


def test_cache_hit_maps_duckdb_errors() -> None:
    with _session() as session:
        statement = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)"
        session.execute(statement, (1, "a"))

        with pytest.raises(UniqueViolationError):
            session.execute(statement, (1, "b"))

        lookup = "SELECT name FROM cache_hit_items WHERE id = ?"
        session.execute(lookup, (1,))
        session.execute("DROP TABLE cache_hit_items")
        with pytest.raises(NotFoundError):
            session.execute(lookup, (1,))


def test_cache_hit_declines_when_statement_profiling_is_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    config = DuckDBConfig(
        connection_config={"database": ":memory:"}, driver_features={"enable_statement_profiling": True}
    )
    try:
        with config.provide_session() as driver:
            outcomes = _executor_calls(driver, monkeypatch)
            statement = "SELECT ? AS value"
            driver.execute(statement, (1,))
            result = driver.execute(statement, (2,))
            assert result.get_data() == [{"value": 2}]
            assert outcomes == [None]
    finally:
        config.close_pool()


class _NoSqlDuckDBConnection:
    """Minimal DB-API DuckDB wrapper exposing execute/fetchall without a .sql method."""

    __slots__ = ("_conn",)

    def __init__(self) -> None:
        self._conn = duckdb.connect(":memory:")

    @property
    def description(self) -> Any:
        return self._conn.description

    @property
    def rowcount(self) -> int:
        return self._conn.rowcount

    def execute(self, sql: str, params: Any = None) -> "_NoSqlDuckDBConnection":
        self._conn.execute(sql, params or ())
        return self

    def executemany(self, sql: str, params: Any) -> "_NoSqlDuckDBConnection":
        self._conn.executemany(sql, params)
        return self

    def fetchall(self) -> list[Any]:
        return self._conn.fetchall()

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()

    def close(self) -> None:
        self._conn.close()


def test_cache_hit_and_raw_select_use_fetchall_when_connection_lacks_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    stub_conn = _NoSqlDuckDBConnection()
    try:
        driver = DuckDBDriver(stub_conn)  # type: ignore[arg-type]
        assert not hasattr(stub_conn, "sql")

        exec_outcomes: list[Any] = []
        raw_outcomes: list[Any] = []

        def record_exec(*args: Any) -> Any:
            result = execute_cache_hit(*args)
            exec_outcomes.append(result)
            return result

        def record_raw(*args: Any) -> Any:
            result = execute_raw_select_hit(*args)
            raw_outcomes.append(result)
            return result

        monkeypatch.setattr(driver, "_cache_hit_executor", record_exec)
        monkeypatch.setattr(driver, "_raw_select_executor", record_raw)

        statement = "SELECT ? AS id, ? AS label"
        first = driver.execute(statement, (1, "first"))
        second = driver.execute(statement, (2, "second"))
        raw_rows = driver.select(statement, (3, "third"))

        assert first.get_data() == [{"id": 1, "label": "first"}]
        assert second.get_data() == [{"id": 2, "label": "second"}]
        assert raw_rows == [{"id": 3, "label": "third"}]
        assert len(exec_outcomes) == 1
        assert exec_outcomes[0] is second
        assert len(raw_outcomes) == 1
        assert raw_outcomes[0] == ([(3, "third")], ["id", "label"], "tuple")
    finally:
        stub_conn.close()


def test_raw_select_cache_hit_maps_errors_and_declines_when_profiling(monkeypatch: pytest.MonkeyPatch) -> None:
    with _session() as session:
        session.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (1, "a"))
        lookup = "SELECT name FROM cache_hit_items WHERE id = ?"
        assert session.select(lookup, (1,)) == [{"name": "a"}]
        session.execute("DROP TABLE cache_hit_items")
        with pytest.raises(NotFoundError):
            session.select(lookup, (1,))

    config = DuckDBConfig(
        connection_config={"database": ":memory:"}, driver_features={"enable_statement_profiling": True}
    )
    try:
        with config.provide_session() as driver:
            raw_outcomes: list[Any] = []

            def record_raw(*args: Any) -> Any:
                result = execute_raw_select_hit(*args)
                raw_outcomes.append(result)
                return result

            monkeypatch.setattr(driver, "_raw_select_executor", record_raw)
            statement = "SELECT ? AS value"
            assert driver.select(statement, (1,)) == [{"value": 1}]
            assert driver.select(statement, (2,)) == [{"value": 2}]
            assert raw_outcomes == [None]
    finally:
        config.close_pool()


@pytest.mark.parametrize(
    ("driver_features", "batch_size", "expect_fast_hit"),
    [
        (None, 2, True),
        ({"enable_arrow_ingest": False}, ARROW_MIN_ROWS, True),
        ({"enable_arrow_ingest": True}, ARROW_MIN_ROWS, False),
    ],
)
def test_execute_many_cache_hit_routing_by_batch_size_and_arrow_ingest(
    driver_features: dict[str, Any] | None, batch_size: int, expect_fast_hit: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = DuckDBConfig(connection_config={"database": ":memory:"}, driver_features=driver_features)
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE batch_items (id INTEGER PRIMARY KEY, name VARCHAR)")
            outcomes: list[Any] = []

            def record_many(*args: Any) -> Any:
                result = execute_many_cache_hit(*args)
                outcomes.append(result)
                return result

            monkeypatch.setattr(driver, "_execute_many_hit_executor", record_many)
            insert_sql = "INSERT INTO batch_items (id, name) VALUES (?, ?)"
            batch_1 = [(i, f"a{i}") for i in range(batch_size)]
            batch_2 = [(i + batch_size, f"b{i}") for i in range(batch_size)]

            res1 = driver.execute_many(insert_sql, batch_1)
            res2 = driver.execute_many(insert_sql, batch_2)

            assert res1.rows_affected == batch_size
            assert res2.rows_affected == batch_size
            assert driver.select_value("SELECT COUNT(*) FROM batch_items") == 2 * batch_size
            assert len(outcomes) == 1
            if expect_fast_hit:
                assert isinstance(outcomes[0], DMLResult)
                assert outcomes[0] is res2
            else:
                assert outcomes[0] is None
    finally:
        config.close_pool()


def test_execute_many_cache_hit_declines_returning_and_maps_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    with _session() as session:
        returning_sql = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?) RETURNING id, name"
        session.execute(returning_sql, (1, "seed"))
        cached_returning = session._stmt_cache.get(returning_sql)
        assert cached_returning is not None
        assert cached_returning.operation_profile.returns_rows is True
        assert (
            execute_many_cache_hit(
                session.connection,
                returning_sql,
                [(2, "b"), (3, "c")],
                cached_returning,
                session.statement_config,
                session._cache_hit_state,
            )
            is None
        )

        outcomes: list[Any] = []

        def record_many(*args: Any) -> Any:
            result = execute_many_cache_hit(*args)
            outcomes.append(result)
            return result

        monkeypatch.setattr(session, "_execute_many_hit_executor", record_many)
        insert_sql = "INSERT INTO cache_hit_items (id, name) VALUES (?, ?)"
        session.execute_many(insert_sql, [(10, "x"), (11, "y")])
        with pytest.raises(UniqueViolationError):
            session.execute_many(insert_sql, [(10, "dup")])
        assert outcomes == []


def test_driver_features_cow_and_cache_hit_state_refresh() -> None:
    caller_features: dict[str, Any] = {"enable_statement_profiling": True}
    conn = duckdb.connect(":memory:")
    try:
        driver = DuckDBDriver(conn, driver_features=caller_features)
        assert driver.driver_features is caller_features
        assert driver._cache_hit_state is not None
        assert driver._cache_hit_state[0] is caller_features

        driver.execute("SELECT 1")
        assert "_duckdb_profile_path" not in caller_features
        assert driver.driver_features is not caller_features
        assert "_duckdb_profile_path" in driver.driver_features
        assert driver._cache_hit_state[0] is driver.driver_features
        driver.close()

        driver.set_cached_statement_executor(None)
        assert driver._cache_hit_executor is None
        assert driver._raw_select_executor is None
        assert driver._execute_many_hit_executor is None
        assert driver._cache_hit_state is None
    finally:
        conn.close()

    profiling_config = DuckDBConfig(
        connection_config={"database": ":memory:"}, driver_features={"enable_statement_profiling": True}
    )
    try:
        original_config_features = profiling_config.driver_features
        with profiling_config.provide_session() as session:
            assert "_duckdb_profile_path" not in original_config_features
            assert session.driver_features is not original_config_features
            assert "_duckdb_profile_path" in session.driver_features
            assert session._cache_hit_state is not None
            assert session._cache_hit_state[0] is session.driver_features
    finally:
        profiling_config.close_pool()

    plain_config = DuckDBConfig(connection_config={"database": ":memory:"})
    unpooled_conn = duckdb.connect(":memory:")
    try:
        with plain_config.provide_session() as session:
            assert "_duckdb_storage_extensions" not in plain_config.driver_features
            assert session.driver_features is not plain_config.driver_features
            assert "_duckdb_storage_extensions" in session.driver_features
            assert session._cache_hit_state is not None
            assert session._cache_hit_state[0] is session.driver_features

        unpooled_driver = DuckDBDriver(
            unpooled_conn, statement_config=plain_config.statement_config, driver_features=plain_config.driver_features
        )
        prepared = plain_config._prepare_driver(unpooled_driver)
        assert prepared.driver_features is plain_config.driver_features
        assert prepared._cache_hit_state is not None
        assert prepared._cache_hit_state[0] is plain_config.driver_features
    finally:
        unpooled_conn.close()
        plain_config.close_pool()
