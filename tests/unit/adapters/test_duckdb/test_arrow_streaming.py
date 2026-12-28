"""Unit tests for DuckDB Arrow streaming paths."""

from collections.abc import Generator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

import pyarrow as pa
import pytest

from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.duckdb.core import ARROW_MIN_ROWS, _DuckDBStreamSource
from sqlspec.adapters.duckdb.driver import DuckDBDriver
from sqlspec.core.result import DMLResult, SQLResult
from sqlspec.exceptions import MissingDependencyError, NotFoundError


@contextmanager
def _seed_driver(*, enable_uuid_conversion: bool = True) -> Generator[DuckDBDriver, None, None]:
    config = DuckDBConfig(
        connection_config={"database": ":memory:"}, driver_features={"enable_uuid_conversion": enable_uuid_conversion}
    )
    with config.provide_session() as driver:
        driver.execute_script("""
            CREATE OR REPLACE TABLE arrow_streaming (id INTEGER, name VARCHAR);
            INSERT INTO arrow_streaming VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta'), (5, 'epsilon');
        """)
        yield driver


def test_select_to_arrow_reader_honors_batch_size() -> None:
    with _seed_driver() as driver:
        result = driver.select_to_arrow(
            "SELECT id, name FROM arrow_streaming ORDER BY id", return_format="reader", batch_size=2
        )

    assert result.rows_affected == -1
    assert isinstance(result.data, pa.RecordBatchReader)
    batches = list(result.data)
    assert [batch.num_rows for batch in batches] == [2, 2, 1]


def test_select_to_arrow_batches_uses_reader_batch_boundaries() -> None:
    with _seed_driver() as driver:
        result = driver.select_to_arrow(
            "SELECT id, name FROM arrow_streaming ORDER BY id", return_format="batches", batch_size=2
        )

    batches = result.get_data()
    assert [batch.num_rows for batch in batches] == [2, 2, 1]
    assert result.rows_affected == 5


def test_load_from_arrow_registers_record_batch_reader() -> None:
    with _seed_driver() as driver:
        driver.execute("CREATE OR REPLACE TABLE reader_target (id INTEGER, name VARCHAR)")
        table = pa.table({"id": [10, 11], "name": ["ten", "eleven"]})
        reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=1))

        job = driver.load_from_arrow("reader_target", reader)

        assert job.telemetry["rows_processed"] == 2
        result = driver.execute("SELECT id, name FROM reader_target ORDER BY id")
        assert result.get_data() == [{"id": 10, "name": "ten"}, {"id": 11, "name": "eleven"}]


@pytest.mark.parametrize(
    "inspect",
    [
        pytest.param(lambda result: None, id="untouched"),
        pytest.param(len, id="len"),
        pytest.param(lambda result: result.column_names, id="column-names"),
        pytest.param(lambda result: result.to_dict(), id="to-dict"),
    ],
)
def test_load_from_arrow_loads_every_row_of_an_inspected_reader_result(inspect: Any) -> None:
    """Inspecting a reader-format result before loading it must not drop rows from the load."""
    with _seed_driver() as driver:
        driver.execute("CREATE OR REPLACE TABLE inspected_target (id INTEGER, name VARCHAR)")
        source = driver.select_to_arrow("SELECT id, name FROM arrow_streaming ORDER BY id", return_format="reader")

        inspect(source)
        driver.load_from_arrow("inspected_target", source)

        assert driver.select_value("SELECT count(*) FROM inspected_target") == 5


def test_execute_many_uses_bulk_insert_fast_path() -> None:
    with _seed_driver() as driver:
        driver.execute("CREATE OR REPLACE TABLE bulk_target (id INTEGER, name VARCHAR)")

        small_result = driver.execute_many("INSERT INTO bulk_target (id, name) VALUES (?, ?)", [(0, "zero")])
        assert isinstance(small_result, SQLResult)
        assert small_result.rows_affected == 1

        rows = [(index, f"row-{index}") for index in range(1, ARROW_MIN_ROWS + 1)]
        result = driver.execute_many("INSERT INTO bulk_target (id, name) VALUES (?, ?)", rows)

        assert isinstance(result, DMLResult)
        assert result.operation_type == "INSERT"
        assert result.rows_affected == ARROW_MIN_ROWS
        fetched = driver.execute("SELECT id, name FROM bulk_target ORDER BY id").get_data()
        assert len(fetched) == ARROW_MIN_ROWS + 1
        assert fetched[0] == {"id": 0, "name": "zero"}
        assert fetched[-1] == {"id": ARROW_MIN_ROWS, "name": f"row-{ARROW_MIN_ROWS}"}


def test_execute_many_bulk_path_survives_a_previous_driver() -> None:
    first_config = DuckDBConfig(connection_config={"database": ":memory:"})
    with first_config.provide_session() as driver:
        driver.execute("CREATE OR REPLACE TABLE repeated_driver (id INTEGER)")
        driver.execute_many("INSERT INTO repeated_driver (id) VALUES (?)", [(1,), (2,)])
    first_config.close_pool()

    second_config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with second_config.provide_session() as driver:
            driver.execute("CREATE OR REPLACE TABLE repeated_driver (id INTEGER)")
            result = driver.execute_many("INSERT INTO repeated_driver (id) VALUES (?)", [(1,), (2,)])

        assert result.rows_affected == 2
    finally:
        second_config.close_pool()


@pytest.mark.parametrize("enabled", [True, False])
def test_select_arrow_path_restores_uuid_columns_only(enabled: bool) -> None:
    uuid_value = "550e8400-e29b-41d4-a716-446655440000"
    with _seed_driver(enable_uuid_conversion=enabled) as driver:
        driver.execute("CREATE OR REPLACE TABLE uuid_target (id UUID, text_id VARCHAR)")
        driver.execute("INSERT INTO uuid_target VALUES (?, ?)", uuid_value, uuid_value)

        for _ in range(2):
            row = driver.select_one("SELECT id, text_id FROM uuid_target WHERE text_id = ?", uuid_value)
            assert isinstance(row["id"], UUID)
            assert str(row["id"]) == uuid_value
            assert row["text_id"] == uuid_value
            assert isinstance(row["text_id"], str)


def test_select_stream_native_only_reads_bounded_rows() -> None:
    with _seed_driver() as driver:
        with driver.select_stream(
            "SELECT id, name FROM arrow_streaming ORDER BY id", chunk_size=2, native_only=True
        ) as stream:
            rows = list(stream)

    assert rows == [
        {"id": 1, "name": "alpha"},
        {"id": 2, "name": "beta"},
        {"id": 3, "name": "gamma"},
        {"id": 4, "name": "delta"},
        {"id": 5, "name": "epsilon"},
    ]


@pytest.mark.parametrize("enabled", [True, False])
def test_select_stream_restores_uuid_columns_per_batch(enabled: bool) -> None:
    uuid_value = "550e8400-e29b-41d4-a716-446655440000"
    with _seed_driver(enable_uuid_conversion=enabled) as driver:
        driver.execute("CREATE OR REPLACE TABLE uuid_stream (id UUID, text_id VARCHAR)")
        driver.execute("INSERT INTO uuid_stream VALUES (?, ?), (?, ?)", uuid_value, uuid_value, uuid_value, uuid_value)

        with driver.select_stream("SELECT id, text_id FROM uuid_stream", chunk_size=1, native_only=True) as stream:
            rows = list(stream)

    assert len(rows) == 2
    assert all(isinstance(row["id"], UUID) for row in rows)
    assert all(str(row["id"]) == uuid_value for row in rows)
    assert all(row["text_id"] == uuid_value for row in rows)
    assert all(isinstance(row["text_id"], str) for row in rows)


def test_select_stream_maps_duckdb_exceptions() -> None:
    with _seed_driver() as driver:
        with pytest.raises(NotFoundError):
            with driver.select_stream("SELECT * FROM missing_stream_table", native_only=True) as stream:
                list(stream)


def test_select_stream_missing_pyarrow_raises_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    with _seed_driver() as driver:

        def raise_missing_pyarrow() -> None:
            raise MissingDependencyError("pyarrow")

        monkeypatch.setattr("sqlspec.adapters.duckdb.driver.ensure_pyarrow", raise_missing_pyarrow)

        with pytest.raises(MissingDependencyError):
            with driver.select_stream("SELECT id FROM arrow_streaming", native_only=True) as stream:
                list(stream)


def test_duckdb_stream_source_closes_record_batch_reader() -> None:
    class _ReaderSpy:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    reader = _ReaderSpy()

    def open_reader(sql: str, parameters: Any, chunk_size: int) -> "tuple[Any, list[Any] | None]":
        return reader, []

    source = _DuckDBStreamSource(open_reader, "SELECT 1", (), 1)

    source.start()
    source.close()

    assert reader.closed is True


def test_missing_pyarrow_raises_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    with _seed_driver() as driver:

        def raise_missing_pyarrow() -> None:
            raise MissingDependencyError("pyarrow")

        monkeypatch.setattr("sqlspec.adapters.duckdb.driver.ensure_pyarrow", raise_missing_pyarrow)

        with pytest.raises(MissingDependencyError):
            driver.select_to_arrow("SELECT id FROM arrow_streaming", return_format="reader")


def test_select_to_arrow_reader_maps_duckdb_exceptions() -> None:
    with _seed_driver() as driver:
        with pytest.raises(NotFoundError):
            driver.select_to_arrow("SELECT * FROM missing_arrow_table", return_format="reader")


def test_load_from_arrow_quotes_qualified_and_special_identifiers() -> None:
    with _seed_driver() as driver:
        driver.execute('CREATE SCHEMA IF NOT EXISTS "custom schema"')
        driver.execute('CREATE OR REPLACE TABLE "custom schema"."target table" (id INTEGER, name VARCHAR)')
        table = pa.table({"id": [1, 2], "name": ["one", "two"]})

        driver.load_from_arrow('"custom schema"."target table"', table, overwrite=True)

        rows = driver.execute('SELECT id, name FROM "custom schema"."target table" ORDER BY id').get_data()
        assert rows == [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}]


def test_select_to_arrow_reader_survives_interleaved_driver_queries() -> None:
    """A RecordBatchReader returned outside a transaction must use an isolated cursor."""
    with _seed_driver() as driver:
        result = driver.select_to_arrow(
            "SELECT id, name FROM arrow_streaming ORDER BY id", return_format="reader", batch_size=2
        )
        driver.execute("SELECT 42")
        batches = list(result.data)
        assert sum(batch.num_rows for batch in batches) == 5


def test_load_from_arrow_overwrite_rolls_back_truncate_on_insert_failure() -> None:
    """When overwrite=True fails during INSERT, the preceding TRUNCATE must be rolled back."""
    with _seed_driver() as driver:
        driver.execute("CREATE OR REPLACE TABLE atomic_target (id INTEGER NOT NULL)")
        driver.execute("INSERT INTO atomic_target VALUES (1), (2)")
        bad_table = pa.table({"id": [10, None]})

        with pytest.raises(Exception):
            driver.load_from_arrow("atomic_target", bad_table, overwrite=True)

        rows = driver.execute("SELECT id FROM atomic_target ORDER BY id").get_data()
        assert rows == [{"id": 1}, {"id": 2}]


def test_load_from_arrow_maps_columns_by_name_not_position() -> None:
    """DuckDB load_from_arrow inserts by explicit column names when Arrow column order differs from target table."""
    with _seed_driver() as driver:
        driver.execute("CREATE OR REPLACE TABLE reordered_target (id INTEGER, email VARCHAR, name VARCHAR)")
        table = pa.table({"id": [1], "name": ["Ada"], "email": ["ada@example.com"]})

        driver.load_from_arrow("reordered_target", table)

        rows = driver.execute("SELECT id, email, name FROM reordered_target").get_data()
        assert rows == [{"id": 1, "email": "ada@example.com", "name": "Ada"}]


@pytest.mark.parametrize("overwrite", [False, True])
@pytest.mark.parametrize(
    ("arrow_columns", "expected_row"),
    [
        pytest.param(
            {"ident": [1], "label": ["Ada"], "contact": ["ada@example.com"]},
            {"id": 1, "email": "Ada", "name": "ada@example.com"},
            id="mismatched-names-load-by-position",
        ),
        pytest.param(
            {"name": ["Ada"], "id": [1], "email": ["ada@example.com"]},
            {"id": 1, "email": "ada@example.com", "name": "Ada"},
            id="reordered-names-load-by-name",
        ),
    ],
)
def test_load_from_arrow_column_mapping_is_the_same_with_and_without_overwrite(
    overwrite: bool, arrow_columns: "dict[str, list[Any]]", expected_row: "dict[str, Any]"
) -> None:
    seeded_row = {"id": 0, "email": "seed@example.com", "name": "Seed"}
    with _seed_driver() as driver:
        driver.execute("CREATE OR REPLACE TABLE mapped_target (id INTEGER, email VARCHAR, name VARCHAR)")
        driver.execute("INSERT INTO mapped_target VALUES (0, 'seed@example.com', 'Seed')")

        driver.load_from_arrow("mapped_target", pa.table(arrow_columns), overwrite=overwrite)

        rows = driver.execute("SELECT id, email, name FROM mapped_target ORDER BY id").get_data()
        assert rows == ([expected_row] if overwrite else [seeded_row, expected_row])


def test_load_from_arrow_quotes_dotted_column_names() -> None:
    """Dotted column names are quoted as single identifiers rather than split on dots."""
    with _seed_driver() as driver:
        driver.execute('CREATE OR REPLACE TABLE dotted_cols ("user.id" INTEGER, "user.name" VARCHAR)')
        table = pa.table({"user.id": [1, 2], "user.name": ["Ada", "Grace"]})

        driver.load_from_arrow("dotted_cols", table)

        rows = driver.execute('SELECT "user.id", "user.name" FROM dotted_cols ORDER BY "user.id"').get_data()
        assert rows == [{"user.id": 1, "user.name": "Ada"}, {"user.id": 2, "user.name": "Grace"}]


@pytest.mark.parametrize("select_expr", ["nextval('seq_once')", "CAST(nextval('seq_once') AS HUGEINT)"])
def test_open_stream_reader_executes_query_once(select_expr: str) -> None:
    """_open_stream_reader executes statements once for both Arrow and divergent-type readers."""
    with _seed_driver() as driver:
        driver.execute("CREATE SEQUENCE seq_once START 1")
        reader, _description = driver._open_stream_reader(f"SELECT {select_expr} AS val", (), 10)
        try:
            batch = reader.read_next_batch()
            values = [row["val"] for row in batch.to_pylist()]
        finally:
            reader.close()
        assert values == [1]
        assert driver.select_value("SELECT currval('seq_once')") == 1
