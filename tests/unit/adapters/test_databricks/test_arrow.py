"""Unit tests for Databricks Cloud Fetch Arrow export, streaming RecordBatchReader, SyncRowStream, and storage export."""

from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqlspec.adapters.databricks.driver import (
    DEFAULT_ARROW_FETCH_SIZE,
    DatabricksDriver,
    build_arrow_reader_from_cursor,
    materialize_arrow_table_from_batches,
)
from sqlspec.exceptions import (
    ImproperConfigurationError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLSpecError,
    StorageCapabilityError,
)
from sqlspec.utils.correlation import CorrelationContext
from tests.unit.adapters.test_databricks.conftest import (
    DatabricksConnectionFake,
    NotSupportedError,
    OperationalError,
    ServerOperationError,
)

__all__ = ()


@pytest.mark.parametrize("enable_lowercase_column_names", [True, False])
def test_select_to_arrow_full_cloud_fetch_table_normalizes_columns_zero_copy(
    databricks_connection: DatabricksConnectionFake, enable_lowercase_column_names: bool
) -> None:
    """Full table export calls fetchall_arrow, preserves Arrow buffers, normalizes names, and closes cursor."""
    source_table = pa.table({"ID": [1, 2], "NAME": ["alice", "bob"], "camelCase": ["x", "y"]})
    databricks_connection.default_result = {
        "description": [
            ("ID", "INT", None, None, None, None, False),
            ("NAME", "STRING", None, None, None, None, True),
            ("camelCase", "STRING", None, None, None, None, True),
        ],
        "arrow_tables": [source_table],
    }
    driver = DatabricksDriver(
        databricks_connection, driver_features={"enable_lowercase_column_names": enable_lowercase_column_names}
    )

    result = driver.select_to_arrow("SELECT ID, NAME, camelCase FROM t", return_format="table")
    table = result.get_data()

    id_col = "id" if enable_lowercase_column_names else "ID"
    name_col = "name" if enable_lowercase_column_names else "NAME"
    assert table.to_pylist() == [
        {id_col: 1, name_col: "alice", "camelCase": "x"},
        {id_col: 2, name_col: "bob", "camelCase": "y"},
    ]
    assert result.rows_affected == 2
    original_buffer = cast("pa.Buffer", source_table.column("ID").chunks[0].buffers()[1])
    assert table.column(id_col).chunks[0].buffers()[1].address == original_buffer.address

    cursor = databricks_connection.cursors[-1]
    assert cursor.fetchall_arrow_calls == 1
    assert cursor.fetchmany_arrow_sizes == []
    assert cursor.closed is True
    assert cursor.close_count == 1


@pytest.mark.parametrize("return_format", ["table", "batch", "batches"])
def test_select_to_arrow_materialized_formats_and_arrow_schema_cast(
    databricks_connection: DatabricksConnectionFake, return_format: Any
) -> None:
    """Materialized Arrow formats support table, batch, batches, and explicit arrow_schema casting."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "arrow_tables": [pa.table({"ID": pa.array([10, 20, 30], type=pa.int32())})],
    }
    target_schema = pa.schema([pa.field("id", pa.int64(), nullable=True)])
    driver = DatabricksDriver(databricks_connection)

    result = driver.select_to_arrow(
        "SELECT ID FROM t", return_format=return_format, batch_size=2, arrow_schema=target_schema
    )
    data = result.get_data()

    if return_format == "table":
        table = data
    elif return_format == "batch":
        table = pa.Table.from_batches([data])
    else:
        table = pa.Table.from_batches(data)

    assert table.schema.field("id").type == pa.int64()
    expected_rows = [{"id": 10}, {"id": 20}] if return_format == "batch" else [{"id": 10}, {"id": 20}, {"id": 30}]
    assert table.to_pylist() == expected_rows
    cursor = databricks_connection.cursors[-1]
    assert cursor.closed is True
    assert cursor.close_count == 1


@pytest.mark.parametrize("sentinel", [None, pa.table({"ID": pa.array([], type=pa.int64())})])
def test_select_to_arrow_streaming_reader_exhaustion_and_early_close(
    databricks_connection: DatabricksConnectionFake, sentinel: Any
) -> None:
    """Streaming RecordBatchReader chunks via fetchmany_arrow and closes cursor on exhaustion and early close."""
    chunks: list[Any] = [pa.table({"ID": [1, 2]}), pa.table({"ID": [3]}), sentinel]
    databricks_connection.default_result = {
        "description": [("ID", "BIGINT", None, None, None, None, False)],
        "arrow_tables": chunks,
    }
    driver = DatabricksDriver(databricks_connection)

    exhausted_result = driver.select_to_arrow("SELECT ID FROM t", return_format="reader", batch_size=2)
    reader = exhausted_result.get_data()
    cursor_exhausted = databricks_connection.cursors[-1]
    assert cursor_exhausted.closed is False
    assert cursor_exhausted.fetchmany_arrow_sizes == [2]

    materialized = reader.read_all()
    assert materialized.to_pylist() == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert cursor_exhausted.fetchmany_arrow_sizes == [2, 2, 2]
    assert cursor_exhausted.closed is True
    assert cursor_exhausted.close_count == 1
    reader.close()
    assert cursor_exhausted.close_count == 1

    early_result = driver.select_to_arrow("SELECT ID FROM t", return_format="reader", batch_size=2)
    early_reader = early_result.get_data()
    cursor_early = databricks_connection.cursors[-1]
    first_batch = early_reader.read_next_batch()
    assert first_batch.to_pylist() == [{"id": 1}, {"id": 2}]
    assert cursor_early.closed is False
    assert cursor_early.fetchmany_arrow_sizes == [2]
    early_reader.close()
    assert cursor_early.closed is True
    assert cursor_early.close_count == 1


def test_select_to_arrow_reader_uses_default_fetch_size_when_batch_size_omitted(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """Streaming reader defaults to DEFAULT_ARROW_FETCH_SIZE when batch_size is None."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "arrow_tables": [pa.table({"ID": [1]})],
    }
    driver = DatabricksDriver(databricks_connection)

    reader = driver.select_to_arrow("SELECT ID FROM t", return_format="reader").get_data()
    assert reader.read_all().to_pylist() == [{"id": 1}]
    cursor = databricks_connection.cursors[-1]
    assert cursor.fetchmany_arrow_sizes == [DEFAULT_ARROW_FETCH_SIZE, DEFAULT_ARROW_FETCH_SIZE]
    assert cursor.closed is True


def test_driver_close_closes_open_arrow_readers_without_double_close(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """driver.close() releases outstanding Arrow reader cursors once."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "arrow_tables": [pa.table({"ID": [1, 2]})],
    }
    driver = DatabricksDriver(databricks_connection)
    reader = driver.select_to_arrow("SELECT ID FROM t", return_format="reader", batch_size=2).get_data()
    cursor = databricks_connection.cursors[-1]
    assert cursor.closed is False

    driver.close()
    assert cursor.closed is True
    assert cursor.close_count == 1
    reader.close()
    assert cursor.close_count == 1


def test_arrow_reader_casts_compatible_chunks_and_closes_on_incompatible_chunk(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """Subsequent chunks cast to first.schema when compatible and close cursor on cast failure."""
    databricks_connection.default_result = {
        "description": [("ID", "BIGINT", None, None, None, None, True)],
        "arrow_tables": [
            pa.table({"ID": pa.array([1], type=pa.int64())}),
            pa.table({"ID": pa.array([2], type=pa.int32())}),
        ],
    }
    driver = DatabricksDriver(databricks_connection)
    reader = driver.select_to_arrow("SELECT ID FROM t", return_format="reader", batch_size=1).get_data()
    table = reader.read_all()
    assert table.column("id").type == pa.int64()
    assert table.to_pylist() == [{"id": 1}, {"id": 2}]
    assert databricks_connection.cursors[-1].closed is True

    databricks_connection.default_result = {
        "description": [("ID", "BIGINT", None, None, None, None, True)],
        "arrow_tables": [pa.table({"ID": [1]}), pa.table({"ID": ["bad"]})],
    }
    failing_reader = driver.select_to_arrow("SELECT ID FROM t", return_format="reader", batch_size=1).get_data()
    with pytest.raises(pa.ArrowInvalid, match="bad"):
        failing_reader.read_all()
    assert databricks_connection.cursors[-1].closed is True
    assert databricks_connection.cursors[-1].close_count == 1


@pytest.mark.parametrize("empty_payload", [None, pa.table({"ID": pa.array([], type=pa.int32())})])
@pytest.mark.parametrize("return_format", ["table", "reader", "batch", "batches"])
def test_empty_arrow_result_preserves_description_schema(
    databricks_connection: DatabricksConnectionFake, empty_payload: Any, return_format: Any
) -> None:
    """Empty Arrow results (None or 0-row table) preserve typed schema from cursor.description."""
    databricks_connection.default_result = {
        "description": [
            ("ID", "INT", None, None, None, None, False),
            ("AMOUNT", "DECIMAL(38,4)", None, None, 38, 4, True),
            ("camelCase", "STRING", None, None, None, None, True),
            ("STAMP", "TIMESTAMP", None, None, None, None, True),
        ],
        "arrow_tables": [empty_payload] if empty_payload is not None else [],
    }
    driver = DatabricksDriver(databricks_connection)

    result = driver.select_to_arrow("SELECT ID, AMOUNT, camelCase, STAMP FROM t WHERE 1=0", return_format=return_format)
    data = result.get_data()
    if return_format == "reader":
        table = data.read_all()
        data.close()
    elif return_format == "batch":
        table = pa.Table.from_batches([data])
    elif return_format == "batches":
        table = pa.Table.from_batches(
            data,
            schema=pa.schema((
                pa.field("id", pa.int32(), nullable=False),
                pa.field("amount", pa.decimal128(38, 4), nullable=True),
                pa.field("camelCase", pa.string(), nullable=True),
                pa.field("stamp", pa.timestamp("us", tz="UTC"), nullable=True),
            )),
        )
    else:
        table = data

    assert table.num_rows == 0
    assert table.column_names == ["id", "amount", "camelCase", "stamp"]
    assert table.schema.field("id").type == pa.int32()
    assert table.schema.field("id").nullable is False
    assert table.schema.field("amount").type == pa.decimal128(38, 4)
    assert table.schema.field("stamp").type == pa.timestamp("us", tz="UTC")
    assert databricks_connection.cursors[-1].closed is True
    assert databricks_connection.cursors[-1].close_count == 1


@pytest.mark.parametrize(
    "arrow_error",
    [
        NotSupportedError("Arrow format disabled"),
        AttributeError("fetchmany_arrow unsupported"),
        ImportError("pyarrow bridge unavailable"),
    ],
)
@pytest.mark.parametrize("return_format", ["table", "reader"])
def test_row_fallback_on_arrow_error(
    databricks_connection: DatabricksConnectionFake,
    arrow_error: BaseException,
    return_format: Any,
    fake_databricks_sql: Any,
) -> None:
    """NotSupportedError, AttributeError, and ImportError fall back to cursor.fetchall()."""
    _ = fake_databricks_sql
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False), ("NAME", "STRING", None, None, None, None, True)],
        "rows": [(1, "one"), (2, "two")],
        "arrow_error": arrow_error,
    }
    driver = DatabricksDriver(databricks_connection)

    data = driver.select_to_arrow("SHOW TABLES", return_format=return_format).get_data()
    table = data.read_all() if return_format == "reader" else data
    if return_format == "reader":
        data.close()
    assert table.to_pylist() == [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}]
    assert databricks_connection.cursors[-1].closed is True
    assert databricks_connection.cursors[-1].close_count == 1


@pytest.mark.parametrize("rows", [[(1, "alpha")], [{"ID": 1, "NAME": "alpha"}], []])
@pytest.mark.parametrize("return_format", ["table", "reader"])
def test_row_fallback_when_cursor_has_no_arrow_methods(rows: list[Any], return_format: Any) -> None:
    """Plain DB-API cursors without Arrow methods fall back cleanly for rows and empty results."""
    description = [("ID", "INT", None, None, None, None, False), ("NAME", "STRING", None, None, None, None, True)]
    connection = _PlainRowsOnlyConnection(description, rows)
    driver = DatabricksDriver(connection)

    data = driver.select_to_arrow("SELECT ID, NAME FROM t", return_format=return_format).get_data()
    table = data.read_all() if return_format == "reader" else data
    if return_format == "reader":
        data.close()
    expected = [{"id": 1, "name": "alpha"}] if rows else []
    assert table.to_pylist() == expected
    assert table.column_names == ["id", "name"]
    assert connection.cursors[-1].closed is True
    assert connection.cursors[-1].close_count == 1


def test_helper_fallbacks_when_only_one_arrow_method_exists() -> None:
    """Reader falls back to fetchall_arrow when fetchmany_arrow is missing, and table materializer uses fetchmany_arrow."""
    description = [("ID", "INT", None, None, None, None, False)]
    closed_flags: list[bool] = []
    fetchall_cursor = _FetchallOnlyCursor(description, pa.table({"ID": [7, 8]}))
    reader = build_arrow_reader_from_cursor(
        fetchall_cursor, lambda: closed_flags.append(True), {"enable_lowercase_column_names": True}, batch_size=1
    )
    assert reader.read_all().to_pylist() == [{"id": 7}, {"id": 8}]
    assert fetchall_cursor.fetchall_arrow_calls == 1
    assert closed_flags == [True]

    fetchmany_cursor = _FetchmanyOnlyCursor(description, [pa.table({"ID": [1]}), pa.table({"ID": [2]})])
    materialized = materialize_arrow_table_from_batches(fetchmany_cursor, {"enable_lowercase_column_names": True})
    assert materialized.to_pylist() == [{"id": 1}, {"id": 2}]
    assert fetchmany_cursor.fetchmany_arrow_sizes == [
        DEFAULT_ARROW_FETCH_SIZE,
        DEFAULT_ARROW_FETCH_SIZE,
        DEFAULT_ARROW_FETCH_SIZE,
    ]


@pytest.mark.parametrize(
    ("error", "expected_type"),
    [
        (ServerOperationError("warehouse canceled", sqlstate="57014"), QueryTimeoutError),
        (OperationalError("forbidden", http_status=403), PermissionDeniedError),
    ],
)
@pytest.mark.parametrize("return_format", ["table", "reader"])
def test_non_fallback_arrow_errors_map_and_close_cursor(
    databricks_connection: DatabricksConnectionFake,
    error: BaseException,
    expected_type: type[SQLSpecError],
    return_format: Any,
    fake_databricks_sql: Any,
) -> None:
    """Databricks connector errors during Arrow fetch are mapped and never leak open cursors."""
    _ = fake_databricks_sql
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "arrow_error": error,
    }
    driver = DatabricksDriver(databricks_connection)

    with pytest.raises(expected_type):
        driver.select_to_arrow("SELECT ID FROM t", return_format=return_format)

    cursor = databricks_connection.cursors[-1]
    assert cursor.closed is True
    assert cursor.close_count == 1


@pytest.mark.parametrize("invalid_batch_size", [0, -5])
def test_build_arrow_reader_rejects_non_positive_batch_size_and_closes_cursor(
    databricks_connection: DatabricksConnectionFake, invalid_batch_size: int
) -> None:
    """Non-positive batch_size raises ValueError and invokes cursor close callback."""
    cursor = databricks_connection.cursor()
    with pytest.raises(ValueError, match="batch_size must be a positive integer"):
        build_arrow_reader_from_cursor(cursor, cursor.close, {}, batch_size=invalid_batch_size)
    assert cursor.closed is True
    assert cursor.close_count == 1


def test_select_to_arrow_applies_correlation_query_tags() -> None:
    """select_to_arrow forwards statement correlation query_tags to cursor.execute."""
    connection = DatabricksConnectionFake(query_tags={"team": "ml"})
    connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "arrow_tables": [pa.table({"ID": [1]})],
    }
    driver = DatabricksDriver(connection, driver_features={"enable_query_tag_correlation": True})

    with CorrelationContext.context("arrow-req-1"):
        result = driver.select_to_arrow("SELECT ID FROM t")

    assert result.get_data().to_pylist() == [{"id": 1}]
    assert connection.calls[-1][2] == {
        "query_tags": {"team": "ml", "sqlspec_correlation": "arrow-req-1", "sqlspec_read_only": "true"}
    }


@pytest.mark.parametrize("enable_json_deserialization", [True, False])
def test_sync_row_stream_decodes_variant_json_and_closes_on_exhaustion(
    databricks_connection: DatabricksConnectionFake, enable_json_deserialization: bool
) -> None:
    """select_stream streams Arrow chunks, decodes VARIANT/STRUCT JSON when enabled, and closes cursor."""
    databricks_connection.default_result = {
        "description": [
            ("ID", "INT", None, None, None, None, False),
            ("PAYLOAD", "VARIANT", None, None, None, None, True),
            ("META", "STRUCT<a:INT>", None, None, None, None, True),
        ],
        "arrow_tables": [
            pa.table({"ID": [1, 2], "PAYLOAD": ['{"k": 1}', '{"k": 2}'], "META": ['{"a": 10}', "not-json"]}),
            pa.table({"ID": [3], "PAYLOAD": ['{"k": 3}'], "META": [None]}),
        ],
    }
    driver = DatabricksDriver(
        databricks_connection, driver_features={"enable_json_deserialization": enable_json_deserialization}
    )

    with driver.select_stream("SELECT ID, PAYLOAD, META FROM t", chunk_size=2, native_only=True) as stream:
        rows = list(stream)

    if enable_json_deserialization:
        assert rows == [
            {"id": 1, "payload": {"k": 1}, "meta": {"a": 10}},
            {"id": 2, "payload": {"k": 2}, "meta": "not-json"},
            {"id": 3, "payload": {"k": 3}, "meta": None},
        ]
    else:
        assert rows == [
            {"id": 1, "payload": '{"k": 1}', "meta": '{"a": 10}'},
            {"id": 2, "payload": '{"k": 2}', "meta": "not-json"},
            {"id": 3, "payload": '{"k": 3}', "meta": None},
        ]
    cursor = databricks_connection.cursors[-1]
    assert cursor.fetchmany_arrow_sizes == [2, 2, 2]
    assert cursor.closed is True
    assert cursor.close_count == 1


def test_sync_row_stream_closes_cursor_on_early_break_and_driver_close(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """select_stream closes cursor on early context exit and on driver.close() without double-closing."""
    databricks_connection.default_result = {
        "description": [
            ("ID", "INT", None, None, None, None, False),
            ("PAYLOAD", "VARIANT", None, None, None, None, True),
        ],
        "arrow_tables": [
            pa.table({"ID": [1, 2], "PAYLOAD": ['{"x": 1}', '{"x": 2}']}),
            pa.table({"ID": [3], "PAYLOAD": ['{"x": 3}']}),
        ],
    }
    driver = DatabricksDriver(databricks_connection)

    with driver.select_stream("SELECT ID, PAYLOAD FROM t", chunk_size=2) as stream:
        first_row = next(stream)
        assert first_row == {"id": 1, "payload": {"x": 1}}
        assert databricks_connection.cursors[-1].closed is False
    early_cursor = databricks_connection.cursors[-1]
    assert early_cursor.closed is True
    assert early_cursor.close_count == 1

    stream_two = driver.select_stream("SELECT ID, PAYLOAD FROM t", chunk_size=2)
    assert next(stream_two) == {"id": 1, "payload": {"x": 1}}
    active_cursor = databricks_connection.cursors[-1]
    driver.close()
    assert active_cursor.closed is True
    assert active_cursor.close_count == 1
    stream_two.close()
    assert active_cursor.close_count == 1


def test_sync_row_stream_maps_errors_and_closes_cursor(
    databricks_connection: DatabricksConnectionFake, fake_databricks_sql: Any
) -> None:
    """Connector failure during select_stream start maps exception and closes cursor."""
    _ = fake_databricks_sql
    databricks_connection.fail_on = "SELECT"
    databricks_connection.failure = ServerOperationError("stream denied", http_status=403)
    driver = DatabricksDriver(databricks_connection)

    with (
        pytest.raises(PermissionDeniedError, match="stream denied"),
        driver.select_stream("SELECT ID FROM t") as stream,
    ):
        next(stream)

    cursor = databricks_connection.cursors[-1]
    assert cursor.closed is True
    assert cursor.close_count == 1


def test_select_to_storage_local_parquet_export_and_telemetry(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake
) -> None:
    """select_to_storage streams Arrow batches to Parquet and returns StorageBridgeJob with row telemetry."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False), ("NAME", "STRING", None, None, None, None, True)],
        "arrow_tables": [pa.table({"ID": [1, 2], "NAME": ["one", "two"]}), pa.table({"ID": [3], "NAME": ["three"]})],
    }
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features())
    destination = tmp_path / "out.parquet"

    inbound_telemetry: dict[str, Any] = {"format": "arrow"}
    job = driver.select_to_storage(
        "SELECT ID, NAME FROM t WHERE ID >= ?",
        destination,
        1,
        partitioner={"strategy": "fixed"},
        telemetry=cast("Any", inbound_telemetry),
    )

    assert destination.exists()
    assert job.status == "completed"
    assert job.telemetry["rows_processed"] == 3
    assert job.telemetry["bytes_processed"] > 0
    assert job.telemetry["extra"]["partitioner"] == {"strategy": "fixed"}
    assert job.telemetry["extra"]["source"] == inbound_telemetry
    assert pq.read_table(destination).to_pylist() == [
        {"id": 1, "name": "one"},
        {"id": 2, "name": "two"},
        {"id": 3, "name": "three"},
    ]
    cursor = databricks_connection.cursors[-1]
    assert cursor.closed is True
    assert cursor.close_count == 1


@pytest.mark.parametrize("driver_features", [{}, {"storage_capabilities": {"arrow_export_enabled": False}}])
def test_select_to_storage_requires_arrow_export_capability(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake, driver_features: dict[str, Any]
) -> None:
    """select_to_storage raises StorageCapabilityError when arrow_export_enabled is missing or disabled."""
    driver = DatabricksDriver(databricks_connection, driver_features=driver_features)
    with pytest.raises(StorageCapabilityError):
        driver.select_to_storage("SELECT ID FROM t", tmp_path / "blocked.parquet")
    assert databricks_connection.calls == []


@pytest.mark.parametrize("operation", ["select_to_arrow", "select_stream", "select_to_storage"])
def test_post_close_arrow_and_storage_operations_raise_improper_configuration(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake, operation: str
) -> None:
    """Arrow, streaming, and storage export reject closed drivers with ImproperConfigurationError."""
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features())
    driver._mark_closed()
    with pytest.raises(ImproperConfigurationError):
        if operation == "select_to_arrow":
            driver.select_to_arrow("SELECT 1")
        elif operation == "select_stream":
            with driver.select_stream("SELECT 1") as stream:
                next(stream)
        else:
            driver.select_to_storage("SELECT 1", tmp_path / "closed.parquet")


@pytest.mark.parametrize(
    "inspect",
    [
        pytest.param(lambda result: None, id="untouched"),
        pytest.param(len, id="len"),
        pytest.param(lambda result: result.column_names, id="column-names"),
        pytest.param(lambda result: result.to_dict(), id="to-dict"),
    ],
)
def test_load_from_arrow_loads_every_row_of_an_inspected_reader_result(
    databricks_connection: DatabricksConnectionFake, inspect: Any
) -> None:
    """Inspecting a reader-format Databricks result before loading preserves every row."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False), ("NAME", "STRING", None, None, None, None, True)],
        "arrow_tables": [pa.table({"ID": [1, 2], "NAME": ["alpha", "beta"]}), pa.table({"ID": [3], "NAME": ["gamma"]})],
    }
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features(arrow_import_enabled=True))
    source = driver.select_to_arrow("SELECT ID, NAME FROM source_tbl", return_format="reader", batch_size=2)

    inspect(source)
    job = driver.load_from_arrow("main.analytics.inspected_target", source)

    assert job.telemetry["rows_processed"] == 3
    loaded_rows = [
        row
        for sql, params, _kwargs in databricks_connection.calls
        if "INSERT INTO `main`.`analytics`.`inspected_target`" in sql
        for row in params
    ]
    assert loaded_rows == [(1, "alpha"), (2, "beta"), (3, "gamma")]


def test_select_to_arrow_reader_single_pass_get_data_marks_source_consumed(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """Calling get_data() on a reader result hands out the live stream and blocks later row helpers."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "arrow_tables": [pa.table({"ID": [10, 20]})],
    }
    driver = DatabricksDriver(databricks_connection)
    result = driver.select_to_arrow("SELECT ID FROM t", return_format="reader", batch_size=2)

    reader = result.get_data()
    assert isinstance(reader, pa.RecordBatchReader)
    assert reader.read_all().to_pylist() == [{"id": 10}, {"id": 20}]
    with pytest.raises(ValueError, match="already handed out"):
        result.to_dict()


def _storage_features(*, arrow_import_enabled: bool = False, **overrides: Any) -> dict[str, Any]:
    """Build driver_features enabling Arrow and Parquet storage export capabilities."""
    capabilities: dict[str, Any] = {
        "arrow_export_enabled": True,
        "arrow_import_enabled": arrow_import_enabled,
        "parquet_export_enabled": True,
        "parquet_import_enabled": False,
        "requires_staging_location": False,
        "staging_protocols": [],
        "partition_strategies": ["fixed"],
        "default_storage_profile": "local",
        "default_compression": "snappy",
    }
    return {"storage_capabilities": capabilities, **overrides}


class _PlainRowsOnlyCursor:
    """Minimal DB-API cursor without Arrow fetch methods for row-fallback verification."""

    def __init__(self, description: list[tuple[Any, ...]], rows: list[Any]) -> None:
        self.description: list[tuple[Any, ...]] | None = description
        self._rows = list(rows)
        self.closed = False
        self.close_count = 0
        self.rowcount = len(rows)

    def execute(self, _sql: str, _parameters: Any = None, **_kwargs: Any) -> "_PlainRowsOnlyCursor":
        return self

    def fetchall(self) -> list[Any]:
        rows, self._rows = self._rows, []
        return rows

    def close(self) -> None:
        self.close_count += 1
        self.closed = True


class _PlainRowsOnlyConnection:
    """Minimal connection yielding cursors without ``fetchall_arrow`` or ``fetchmany_arrow``."""

    def __init__(self, description: list[tuple[Any, ...]], rows: list[Any]) -> None:
        self._description = description
        self._rows = rows
        self.cursors: list[_PlainRowsOnlyCursor] = []

    def cursor(self) -> _PlainRowsOnlyCursor:
        cursor = _PlainRowsOnlyCursor(self._description, self._rows)
        self.cursors.append(cursor)
        return cursor


class _FetchallOnlyCursor(_PlainRowsOnlyCursor):
    """Cursor exposing ``fetchall_arrow`` without ``fetchmany_arrow``."""

    def __init__(self, description: list[tuple[Any, ...]], table: Any) -> None:
        super().__init__(description, [])
        self._table = table
        self.fetchall_arrow_calls = 0

    def fetchall_arrow(self) -> Any:
        self.fetchall_arrow_calls += 1
        return self._table


class _FetchmanyOnlyCursor(_PlainRowsOnlyCursor):
    """Cursor exposing ``fetchmany_arrow`` without ``fetchall_arrow``."""

    def __init__(self, description: list[tuple[Any, ...]], tables: list[Any]) -> None:
        super().__init__(description, [])
        self._tables = list(tables)
        self.fetchmany_arrow_sizes: list[int] = []

    def fetchmany_arrow(self, size: int) -> Any:
        self.fetchmany_arrow_sizes.append(size)
        if not self._tables:
            return None
        return self._tables.pop(0)
