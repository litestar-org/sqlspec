"""Unit tests for Databricks UC Volumes staging, Arrow/storage ingest, and migration schema hooks."""

import datetime as dt
import io
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqlspec.adapters.databricks.core import (
    build_copy_into_volume_sql,
    build_put_volume_sql,
    build_remove_volume_sql,
    build_statement_config,
    build_volume_stage_path,
    is_local_path_allowed,
)
from sqlspec.adapters.databricks.data_dictionary import DatabricksSyncDataDictionary
from sqlspec.adapters.databricks.driver import DatabricksDriver
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    PermissionDeniedError,
    SQLParsingError,
    SQLSpecError,
    StorageCapabilityError,
)
from tests.unit.adapters.test_databricks.conftest import (
    DatabricksConnectionFake,
    OperationalError,
    ProgrammingError,
    ServerOperationError,
    SessionAlreadyClosedError,
)

__all__ = ()


@pytest.mark.parametrize(
    ("volume_path", "file_name", "expected_prefix", "expected_suffix"),
    [
        ("/Volumes/main/raw/stage", None, "/Volumes/main/raw/stage/sqlspec_", ".parquet"),
        ("/Volumes/main/raw/stage/", None, "/Volumes/main/raw/stage/sqlspec_", ".parquet"),
        ("/Volumes/main/raw/stage/sub/", "part_0.parquet", "/Volumes/main/raw/stage/sub/part_0.parquet", ".parquet"),
    ],
)
def test_build_volume_stage_path_normalizes_and_generates_file_names(
    volume_path: str, file_name: str | None, expected_prefix: str, expected_suffix: str
) -> None:
    """build_volume_stage_path validates the volume prefix and appends a Parquet file name."""
    result = build_volume_stage_path(volume_path, file_name=file_name)
    assert result.startswith(expected_prefix)
    assert result.endswith(expected_suffix)
    if file_name is None:
        stem = result.removeprefix(expected_prefix).removesuffix(expected_suffix)
        assert len(stem) == 32


@pytest.mark.parametrize(
    ("volume_path", "file_name"),
    [
        ("/dbfs/tmp/stage", None),
        ("/Volumes/main/raw", None),
        ("/Volumes/main/raw/stage/../escape", None),
        ("/Volumes/main/raw/st'age", None),
        ("/Volumes/main/raw/stage", "../escape.parquet"),
        ("/Volumes/main/raw/stage", "bad'file.parquet"),
    ],
)
def test_build_volume_stage_path_rejects_invalid_paths(volume_path: str, file_name: str | None) -> None:
    """build_volume_stage_path raises ImproperConfigurationError for malformed or unsafe paths."""
    with pytest.raises(ImproperConfigurationError):
        build_volume_stage_path(volume_path, file_name=file_name)


def test_is_local_path_allowed_matches_single_and_sequence_roots(tmp_path: Path) -> None:
    """is_local_path_allowed checks resolved path containment across str, Path, and sequence roots."""
    allowed_a = tmp_path / "allowed_a"
    allowed_b = tmp_path / "allowed_b"
    outside = tmp_path / "outside"
    allowed_a.mkdir()
    allowed_b.mkdir()
    outside.mkdir()
    target_a = allowed_a / "nested" / "part.parquet"
    target_b = allowed_b / "part.parquet"
    target_out = outside / "part.parquet"

    assert is_local_path_allowed(target_a, str(allowed_a)) is True
    assert is_local_path_allowed(target_a, allowed_a) is True
    assert is_local_path_allowed(target_b, [str(allowed_a), allowed_b]) is True
    assert is_local_path_allowed(target_out, [allowed_a, allowed_b]) is False
    assert is_local_path_allowed(target_a, None) is False
    assert is_local_path_allowed(target_a, "") is False


def test_volume_sql_builders_escape_single_quotes() -> None:
    """PUT, COPY INTO, and REMOVE SQL builders double embedded single quotes cleanly."""
    put_sql = build_put_volume_sql("/tmp/o'brien/data.parquet", "/Volumes/main/raw/stage/o'part.parquet")
    copy_sql = build_copy_into_volume_sql("`main`.`raw`.`orders`", "/Volumes/main/raw/stage/o'part.parquet")
    remove_sql = build_remove_volume_sql("/Volumes/main/raw/stage/o'part.parquet")

    assert put_sql == "PUT '/tmp/o''brien/data.parquet' INTO '/Volumes/main/raw/stage/o''part.parquet' OVERWRITE"
    assert (
        copy_sql
        == "COPY INTO `main`.`raw`.`orders` FROM '/Volumes/main/raw/stage/o''part.parquet' FILEFORMAT = PARQUET"
    )
    assert remove_sql == "REMOVE '/Volumes/main/raw/stage/o''part.parquet'"


@pytest.mark.parametrize("attr_name", ["staging_allowed_local_path", "_staging_allowed_local_path"])
@pytest.mark.parametrize("overwrite", [False, True])
def test_load_from_arrow_volume_local_file_mode_and_cleanup(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake, attr_name: str, overwrite: bool
) -> None:
    """UC Volumes local-file staging runs PUT, optional DELETE, COPY INTO, REMOVE, and cleans temp files."""
    setattr(databricks_connection, attr_name, str(tmp_path))
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(
            enable_volume_staging=True, staging_volume_path="/Volumes/main/raw/stage/", stage_parquet_threshold_rows=2
        ),
    )

    job = driver.load_from_arrow("main.sales.orders", pa.table({"id": [1, 2], "name": ["a", "b"]}), overwrite=overwrite)

    assert job.telemetry["rows_processed"] == 2
    statements = [call[0] for call in databricks_connection.calls]
    assert statements[0].startswith(f"PUT '{tmp_path.resolve()}/sqlspec_dbx_")
    assert "' INTO '/Volumes/main/raw/stage/sqlspec_" in statements[0]
    assert statements[0].endswith(".parquet' OVERWRITE")
    assert databricks_connection.calls[0][2] == {}
    if overwrite:
        assert statements[1] == "DELETE FROM `main`.`sales`.`orders`"
        assert statements[2].startswith("COPY INTO `main`.`sales`.`orders` FROM '/Volumes/main/raw/stage/sqlspec_")
        assert statements[2].endswith(".parquet' FILEFORMAT = PARQUET")
        assert statements[3].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    else:
        assert statements[1].startswith("COPY INTO `main`.`sales`.`orders` FROM '/Volumes/main/raw/stage/sqlspec_")
        assert statements[1].endswith(".parquet' FILEFORMAT = PARQUET")
        assert statements[2].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    assert list(tmp_path.glob("sqlspec_dbx_*")) == []
    assert all(cursor.closed for cursor in databricks_connection.cursors)


@pytest.mark.parametrize("allowed_value", [None, "/nonexistent/sqlspec/staging/root"])
def test_load_from_arrow_volume_input_stream_mode(
    databricks_connection: DatabricksConnectionFake, allowed_value: str | None
) -> None:
    """UC Volumes staging uses __input_stream__ with a valid Parquet BytesIO when local staging is unavailable."""
    if allowed_value is not None:
        databricks_connection.staging_allowed_local_path = allowed_value  # type: ignore[attr-defined]
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(
            enable_volume_staging=True, staging_volume_path="/Volumes/main/raw/stage", stage_parquet_threshold_rows=2
        ),
    )
    source = pa.table({"id": [10, 20], "label": ["x", "y"]})

    job = driver.load_from_arrow("orders", source)

    assert job.telemetry["rows_processed"] == 2
    put_sql, _, put_kwargs = databricks_connection.calls[0]
    assert put_sql.startswith("PUT '__input_stream__' INTO '/Volumes/main/raw/stage/sqlspec_")
    assert put_sql.endswith(".parquet' OVERWRITE")
    stream = put_kwargs.get("input_stream")
    assert isinstance(stream, io.BytesIO)
    assert stream.tell() == 0
    assert pq.read_table(stream).to_pylist() == [{"id": 10, "label": "x"}, {"id": 20, "label": "y"}]
    assert databricks_connection.calls[1][0].startswith("COPY INTO `orders` FROM '/Volumes/main/raw/stage/sqlspec_")
    assert databricks_connection.calls[2][0].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    assert all(cursor.closed for cursor in databricks_connection.cursors)


@pytest.mark.parametrize(
    ("fail_on", "error", "expected_exc"),
    [
        ("COPY INTO", ProgrammingError("COPY rejected", sqlstate="42601"), SQLParsingError),
        ("COPY INTO", ServerOperationError("denied", http_status=403), PermissionDeniedError),
        ("PUT ", ServerOperationError("denied on put", http_status=403), PermissionDeniedError),
    ],
)
def test_volume_stage_error_always_runs_remove_and_maps_exception(
    tmp_path: Path,
    databricks_connection: DatabricksConnectionFake,
    fake_databricks_sql: Any,
    fail_on: str,
    error: BaseException,
    expected_exc: type[SQLSpecError],
) -> None:
    """PUT and COPY INTO errors always run REMOVE in finally, clean local temp dirs, and map exceptions."""
    _ = fake_databricks_sql
    databricks_connection.staging_allowed_local_path = str(tmp_path)  # type: ignore[attr-defined]
    databricks_connection.fail_on = fail_on
    databricks_connection.failure = error
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(
            enable_volume_staging=True, staging_volume_path="/Volumes/main/raw/stage", stage_parquet_threshold_rows=1
        ),
    )

    with pytest.raises(expected_exc):
        driver.load_from_arrow("orders", pa.table({"id": [1]}))

    assert databricks_connection.calls[-1][0].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    assert list(tmp_path.glob("sqlspec_dbx_*")) == []
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_volume_stage_suppresses_remove_error_so_copy_error_surfaces(
    databricks_connection: DatabricksConnectionFake, fake_databricks_sql: Any
) -> None:
    """Cleanup failure on REMOVE never masks the original mapped COPY INTO exception."""
    _ = fake_databricks_sql
    original_cursor_factory = databricks_connection.cursor

    def _failing_cursor() -> Any:
        cursor = original_cursor_factory()
        original_execute = cursor.execute

        def _execute(sql: str, parameters: Any = None, **kwargs: Any) -> Any:
            if sql.startswith("COPY INTO"):
                cursor.calls.append((sql, parameters, dict(kwargs)))
                databricks_connection.calls.append((sql, parameters, dict(kwargs)))
                raise ProgrammingError("COPY syntax rejected", sqlstate="42601")
            if sql.startswith("REMOVE "):
                cursor.calls.append((sql, parameters, dict(kwargs)))
                databricks_connection.calls.append((sql, parameters, dict(kwargs)))
                raise OperationalError("REMOVE failed")
            return original_execute(sql, parameters, **kwargs)

        cursor.execute = _execute  # type: ignore[method-assign]
        return cursor

    databricks_connection.cursor = _failing_cursor  # type: ignore[method-assign]
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(
            enable_volume_staging=True, staging_volume_path="/Volumes/main/raw/stage", stage_parquet_threshold_rows=1
        ),
    )

    with pytest.raises(SQLParsingError, match="COPY syntax rejected"):
        driver.load_from_arrow("orders", pa.table({"id": [1]}))

    assert databricks_connection.calls[-1][0].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    assert all(cursor.closed for cursor in databricks_connection.cursors)


@pytest.mark.parametrize("bad_volume_path", ["/dbfs/tmp/stage", "/Volumes/main/raw", "/Volumes/main/raw/st'age"])
def test_load_from_arrow_rejects_invalid_staging_volume_path_before_sql(
    databricks_connection: DatabricksConnectionFake, bad_volume_path: str
) -> None:
    """Invalid staging_volume_path raises ImproperConfigurationError before executing any SQL."""
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(
            enable_volume_staging=True, staging_volume_path=bad_volume_path, stage_parquet_threshold_rows=1
        ),
    )

    with pytest.raises(ImproperConfigurationError):
        driver.load_from_arrow("orders", pa.table({"id": [1]}))

    assert databricks_connection.calls == []


def test_load_from_arrow_if_not_exists_emits_delta_types(databricks_connection: DatabricksConnectionFake) -> None:
    """if_not_exists=True emits CREATE TABLE IF NOT EXISTS with Delta STRING, DOUBLE, TIMESTAMP_NTZ, and BINARY types."""
    source = pa.table({
        "name": pa.array(["alice"], type=pa.string()),
        "score": pa.array([9.5], type=pa.float64()),
        "created_at": pa.array([dt.datetime(2026, 1, 2, 3, 4, 5)], type=pa.timestamp("us")),
        "raw": pa.array([b"\x01\x02"], type=pa.binary()),
    })
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features(enable_volume_staging=False))

    driver.load_from_arrow("main.analytics.events", source, if_not_exists=True)

    ddl = databricks_connection.calls[0][0]
    assert ddl.startswith("CREATE TABLE IF NOT EXISTS `main`.`analytics`.`events` (")
    assert "name STRING" in ddl
    assert "score DOUBLE" in ddl
    assert "created_at TIMESTAMP_NTZ" in ddl
    assert "raw BINARY" in ddl


@pytest.mark.parametrize(
    "staging_overrides",
    [
        {
            "enable_volume_staging": False,
            "staging_volume_path": "/Volumes/main/raw/stage",
            "stage_parquet_threshold_rows": 1,
        },
        {"enable_volume_staging": True, "staging_volume_path": None, "stage_parquet_threshold_rows": 1},
        {
            "enable_volume_staging": True,
            "staging_volume_path": "/Volumes/main/raw/stage",
            "stage_parquet_threshold_rows": 10,
        },
    ],
)
@pytest.mark.parametrize("paramstyle", ["qmark", "named"])
def test_load_from_arrow_batched_insert_fallback_and_nested_json(
    databricks_connection: DatabricksConnectionFake, staging_overrides: dict[str, Any], paramstyle: str
) -> None:
    """Batched INSERT fallback handles disabled/unconfigured/below-threshold loads in qmark and named modes."""
    driver = DatabricksDriver(
        databricks_connection,
        statement_config=build_statement_config(paramstyle=paramstyle),
        driver_features=_storage_features(**staging_overrides),
    )
    source = pa.table({"id": [1, 2, 3], "meta": [{"k": "v1"}, None, {"k": "v3"}], "tags": [["a", "b"], ["c"], None]})

    job = driver.load_from_arrow("sales.orders", source, batch_size=2, overwrite=True)

    assert job.telemetry["rows_processed"] == 3
    assert databricks_connection.calls[0][0] == "DELETE FROM `sales`.`orders`"
    inserts = [call for call in databricks_connection.calls if call[0].startswith("INSERT INTO")]
    assert len(inserts) == 2
    if paramstyle == "qmark":
        assert inserts[0][0] == "INSERT INTO `sales`.`orders` (`id`, `meta`, `tags`) VALUES (?, ?, ?)"
        assert inserts[0][1] == [(1, '{"k":"v1"}', '["a","b"]'), (2, None, '["c"]')]
        assert inserts[1][1] == [(3, '{"k":"v3"}', None)]
    else:
        assert inserts[0][0] == "INSERT INTO `sales`.`orders` (`id`, `meta`, `tags`) VALUES (:p0, :p1, :p2)"
        assert inserts[0][1] == [{"p0": 1, "p1": '{"k":"v1"}', "p2": '["a","b"]'}, {"p0": 2, "p1": None, "p2": '["c"]'}]
        assert inserts[1][1] == [{"p0": 3, "p1": '{"k":"v3"}', "p2": None}]
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_load_from_arrow_empty_overwrite_deletes_without_insert(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """overwrite=True with a zero-row Arrow table executes DELETE FROM and skips INSERT."""
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features())
    empty = pa.table({"id": pa.array([], type=pa.int64())})

    job = driver.load_from_arrow("orders", empty, overwrite=True)

    assert job.telemetry["rows_processed"] == 0
    assert [call[0] for call in databricks_connection.calls] == ["DELETE FROM `orders`"]


@pytest.mark.parametrize("batch_size", [0, -5])
def test_load_from_arrow_rejects_non_positive_batch_size(
    databricks_connection: DatabricksConnectionFake, batch_size: int
) -> None:
    """Non-positive batch_size raises ValueError before executing any SQL."""
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features())
    with pytest.raises(ValueError, match="batch_size must be positive"):
        driver.load_from_arrow("orders", pa.table({"id": [1]}), batch_size=batch_size)
    assert databricks_connection.calls == []


@pytest.mark.parametrize("driver_features", [{}, {"storage_capabilities": {"arrow_import_enabled": False}}])
def test_load_from_arrow_requires_arrow_import_capability(
    databricks_connection: DatabricksConnectionFake, driver_features: dict[str, Any]
) -> None:
    """load_from_arrow raises StorageCapabilityError when arrow_import_enabled is missing or false."""
    driver = DatabricksDriver(databricks_connection, driver_features=driver_features)
    with pytest.raises(StorageCapabilityError):
        driver.load_from_arrow("orders", pa.table({"id": [1]}))
    assert databricks_connection.calls == []


@pytest.mark.parametrize("on_conflict", ["update", "nothing"])
def test_load_from_arrow_staged_merge_and_indexless_drop_indexes(
    databricks_connection: DatabricksConnectionFake, on_conflict: Any
) -> None:
    """stage_table + conflict_keys creates stage, loads rows, runs MERGE INTO, drops stage, and emits no index DDL."""
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features(enable_volume_staging=False))

    job = driver.load_from_arrow(
        "main.sales.orders",
        pa.table({"id": [1], "name": ["updated"]}),
        if_not_exists=True,
        stage_table="main.sales.orders_stage",
        conflict_keys=["id"],
        on_conflict=on_conflict,
        drop_indexes=True,
    )

    assert job.telemetry["rows_processed"] == 1
    statements = [call[0] for call in databricks_connection.calls]
    assert statements[0].startswith("CREATE TABLE IF NOT EXISTS `main`.`sales`.`orders`")
    assert any("CREATE TABLE IF NOT EXISTS `main`.`sales`.`orders_stage`" in sql for sql in statements)
    assert any(sql.startswith("INSERT INTO `main`.`sales`.`orders_stage`") for sql in statements)
    merge_sql = next(sql for sql in statements if sql.startswith("MERGE INTO"))
    assert "`main`.`sales`.`orders`" in merge_sql
    assert "`main`.`sales`.`orders_stage`" in merge_sql
    if on_conflict == "update":
        assert "WHEN MATCHED THEN UPDATE SET" in merge_sql
    else:
        assert "WHEN MATCHED" not in merge_sql
    assert any(sql == "DROP TABLE IF EXISTS `main`.`sales`.`orders_stage`" for sql in statements)
    assert not any("INDEX" in sql.upper() for sql in statements)


@pytest.mark.parametrize("overwrite", [False, True])
def test_load_from_storage_direct_local_parquet_fast_path(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake, overwrite: bool
) -> None:
    """load_from_storage stages an allowed local Parquet file directly via PUT, COPY INTO, and REMOVE."""
    parquet_file = tmp_path / "events.parquet"
    pq.write_table(pa.table({"id": [1, 2], "name": ["one", "two"]}), parquet_file)
    databricks_connection.staging_allowed_local_path = str(tmp_path)  # type: ignore[attr-defined]
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(enable_volume_staging=True, staging_volume_path="/Volumes/main/raw/stage"),
    )

    job = driver.load_from_storage(
        "main.raw.events", parquet_file, file_format="parquet", overwrite=overwrite, partitioner={"strategy": "fixed"}
    )

    assert job.telemetry["bytes_processed"] == parquet_file.stat().st_size
    assert job.telemetry["format"] == "parquet"
    assert job.telemetry["destination"] == "`main`.`raw`.`events`"
    assert job.telemetry["extra"]["partitioner"] == {"strategy": "fixed"}
    statements = [call[0] for call in databricks_connection.calls]
    assert statements[0].startswith(f"PUT '{parquet_file.resolve()}' INTO '/Volumes/main/raw/stage/sqlspec_")
    if overwrite:
        assert statements[1] == "DELETE FROM `main`.`raw`.`events`"
        assert statements[2].startswith("COPY INTO `main`.`raw`.`events` FROM '/Volumes/main/raw/stage/sqlspec_")
        assert statements[3].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    else:
        assert statements[1].startswith("COPY INTO `main`.`raw`.`events` FROM '/Volumes/main/raw/stage/sqlspec_")
        assert statements[2].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_load_from_storage_fast_path_error_removes_staged_file(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake, fake_databricks_sql: Any
) -> None:
    """Direct local Parquet fast-path executes REMOVE in finally when COPY INTO fails."""
    _ = fake_databricks_sql
    parquet_file = tmp_path / "events.parquet"
    pq.write_table(pa.table({"id": [1]}), parquet_file)
    databricks_connection.staging_allowed_local_path = str(tmp_path)  # type: ignore[attr-defined]
    databricks_connection.fail_on = "COPY INTO"
    databricks_connection.failure = ProgrammingError("COPY failed", sqlstate="42601")
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(enable_volume_staging=True, staging_volume_path="/Volumes/main/raw/stage"),
    )

    with pytest.raises(SQLParsingError, match="COPY failed"):
        driver.load_from_storage("events", parquet_file, file_format="parquet")

    assert databricks_connection.calls[-1][0].startswith("REMOVE '/Volumes/main/raw/stage/sqlspec_")
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_select_to_storage_and_load_from_storage_generic_roundtrip(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake
) -> None:
    """select_to_storage and load_from_storage roundtrip via Arrow pipeline when direct volume fast-path is disabled."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False), ("NAME", "STRING", None, None, None, None, True)],
        "arrow_tables": [pa.table({"ID": [1, 2], "NAME": ["one", "two"]})],
    }
    driver = DatabricksDriver(databricks_connection, driver_features=_storage_features(enable_volume_staging=False))
    destination = tmp_path / "roundtrip.parquet"

    exported = driver.select_to_storage("SELECT ID, NAME FROM source", destination, format_hint="parquet")
    assert exported.telemetry["rows_processed"] == 2
    assert pq.read_table(destination).to_pylist() == [{"id": 1, "name": "one"}, {"id": 2, "name": "two"}]

    loaded = driver.load_from_storage("copied", destination, file_format="parquet")
    assert loaded.telemetry["rows_processed"] == 2
    assert databricks_connection.calls[-1][0] == "INSERT INTO `copied` (`id`, `name`) VALUES (?, ?)"
    assert databricks_connection.calls[-1][1] == [(1, "one"), (2, "two")]


def test_data_dictionary_lazy_instantiation_and_caching(databricks_connection: DatabricksConnectionFake) -> None:
    """DatabricksDriver.data_dictionary lazily instantiates and caches DatabricksSyncDataDictionary."""
    driver = DatabricksDriver(databricks_connection)
    assert driver._data_dictionary is None

    first = driver.data_dictionary
    second = driver.data_dictionary

    assert isinstance(first, DatabricksSyncDataDictionary)
    assert first is second


@pytest.mark.parametrize("paramstyle", ["qmark", "named"])
@pytest.mark.parametrize(("schema", "count", "expected"), [("analytics", 1, True), ("main.analytics", 0, False)])
def test_has_schema_queries_information_schema_with_bound_params(
    databricks_connection: DatabricksConnectionFake, paramstyle: str, schema: str, count: int, expected: bool
) -> None:
    """has_schema queries system.information_schema.schemata with bound parameters for 1- and 2-part schemas."""
    databricks_connection.default_result = {
        "description": [("cnt", "BIGINT", None, None, None, None, False)],
        "rows": [(count,)],
    }
    driver = DatabricksDriver(databricks_connection, statement_config=build_statement_config(paramstyle=paramstyle))

    assert driver.has_schema(schema) is expected
    sql, params, _ = databricks_connection.calls[-1]
    assert "system.information_schema.schemata" in sql
    if "." in schema:
        if paramstyle == "qmark":
            assert list(params) == ["main", "analytics"]
        else:
            assert params == {"catalog_name": "main", "schema_name": "analytics"}
    elif paramstyle == "qmark":
        assert list(params) == ["analytics"]
    else:
        assert params == {"schema_name": "analytics"}


@pytest.mark.parametrize(
    ("schema", "failure", "expected_show_sql"),
    [
        ("analytics", ServerOperationError("denied", http_status=403), "SHOW SCHEMAS"),
        ("main.analytics", ProgrammingError("TABLE_OR_VIEW_NOT_FOUND", sqlstate="42P01"), "SHOW SCHEMAS IN `main`"),
        ("legacy.analytics", OperationalError("system.information_schema unavailable"), "SHOW SCHEMAS IN `legacy`"),
    ],
)
def test_has_schema_falls_back_to_show_schemas(
    databricks_connection: DatabricksConnectionFake,
    fake_databricks_sql: Any,
    schema: str,
    failure: BaseException,
    expected_show_sql: str,
) -> None:
    """has_schema falls back to SHOW SCHEMAS when system.information_schema is unavailable."""
    _ = fake_databricks_sql
    databricks_connection.fail_on = "system.information_schema"
    databricks_connection.failure = failure
    databricks_connection.results[expected_show_sql] = {
        "description": [("databaseName", "STRING", None, None, None, None, False)],
        "rows": [("default",), ("analytics",)],
    }
    driver = DatabricksDriver(databricks_connection)

    assert driver.has_schema(schema) is True
    assert databricks_connection.calls[-1][0] == expected_show_sql


def test_has_schema_hive_metastore_uses_show_schemas_directly(databricks_connection: DatabricksConnectionFake) -> None:
    """has_schema routes hive_metastore directly to SHOW SCHEMAS IN `hive_metastore`."""
    databricks_connection.results["SHOW SCHEMAS IN `hive_metastore`"] = {
        "description": [("databaseName", "STRING", None, None, None, None, False)],
        "rows": [("default",)],
    }
    driver = DatabricksDriver(databricks_connection)

    assert driver.has_schema("hive_metastore.default") is True
    assert driver.has_schema("hive_metastore.missing") is False
    assert all(call[0] == "SHOW SCHEMAS IN `hive_metastore`" for call in databricks_connection.calls)


def test_has_schema_propagates_connection_errors(
    databricks_connection: DatabricksConnectionFake, fake_databricks_sql: Any
) -> None:
    """has_schema does not swallow unrelated connection failures into SHOW SCHEMAS."""
    _ = fake_databricks_sql
    databricks_connection.fail_on = "system.information_schema"
    databricks_connection.failure = SessionAlreadyClosedError("session expired")
    driver = DatabricksDriver(databricks_connection)

    with pytest.raises(DatabaseConnectionError):
        driver.has_schema("analytics")


@pytest.mark.parametrize("bad_schema", ["", "a.b.c", "bad;schema"])
def test_schema_hooks_reject_invalid_identifiers(
    databricks_connection: DatabricksConnectionFake, bad_schema: str
) -> None:
    """has_schema and set_migration_session_schema reject invalid or 3-part identifiers before executing SQL."""
    driver = DatabricksDriver(databricks_connection)
    with pytest.raises(ImproperConfigurationError):
        driver.has_schema(bad_schema)
    with pytest.raises(ImproperConfigurationError):
        driver.set_migration_session_schema(bad_schema)
    assert databricks_connection.calls == []


def test_migration_session_schema_captures_once_switches_and_restores(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """set_migration_session_schema captures baseline once, switches catalog/schema, and restores cleanly on reset."""
    current_sql = "SELECT current_catalog() AS catalog_name, current_schema() AS schema_name"
    databricks_connection.results[current_sql] = {
        "description": [
            ("catalog_name", "STRING", None, None, None, None, False),
            ("schema_name", "STRING", None, None, None, None, False),
        ],
        "rows": [("main", "default")],
    }
    driver = DatabricksDriver(databricks_connection)

    driver.set_migration_session_schema("mig_v1")
    driver.set_migration_session_schema("staging.mig_v2")
    assert driver._migration_schema_restore == ("main", "default")

    driver.reset_migration_session_schema()
    assert driver._migration_schema_restore is None

    driver.reset_migration_session_schema()

    statements = [call[0] for call in databricks_connection.calls]
    assert statements == [
        current_sql,
        "USE SCHEMA `mig_v1`",
        "USE CATALOG `staging`",
        "USE SCHEMA `mig_v2`",
        "USE CATALOG `main`",
        "USE SCHEMA `default`",
    ]


def test_reset_migration_session_schema_preserves_capture_on_failure(
    databricks_connection: DatabricksConnectionFake, fake_databricks_sql: Any
) -> None:
    """Failed reset preserves _migration_schema_restore so a subsequent reset can retry."""
    _ = fake_databricks_sql
    current_sql = "SELECT current_catalog() AS catalog_name, current_schema() AS schema_name"
    databricks_connection.results[current_sql] = {
        "description": [
            ("catalog_name", "STRING", None, None, None, None, False),
            ("schema_name", "STRING", None, None, None, None, False),
        ],
        "rows": [("main", "default")],
    }
    driver = DatabricksDriver(databricks_connection)
    driver.set_migration_session_schema("mig_v1")

    databricks_connection.fail_on = "USE SCHEMA `default`"
    databricks_connection.failure = ServerOperationError("restore denied", http_status=403)
    with pytest.raises(PermissionDeniedError):
        driver.reset_migration_session_schema()
    assert driver._migration_schema_restore == ("main", "default")

    databricks_connection.fail_on = None
    driver.reset_migration_session_schema()
    assert driver._migration_schema_restore is None


def test_set_migration_session_schema_requires_restorable_current_schema(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """set_migration_session_schema raises SQLSpecError when current_schema() is empty or None."""
    current_sql = "SELECT current_catalog() AS catalog_name, current_schema() AS schema_name"
    databricks_connection.results[current_sql] = {
        "description": [
            ("catalog_name", "STRING", None, None, None, None, False),
            ("schema_name", "STRING", None, None, None, None, True),
        ],
        "rows": [("main", None)],
    }
    driver = DatabricksDriver(databricks_connection)

    with pytest.raises(SQLSpecError, match="restorable current schema"):
        driver.set_migration_session_schema("mig_v1")
    assert driver._migration_schema_restore is None


def test_load_from_arrow_and_storage_reject_closed_driver(
    tmp_path: Path, databricks_connection: DatabricksConnectionFake
) -> None:
    """Closed drivers raise ImproperConfigurationError for load_from_arrow and direct load_from_storage."""
    parquet_file = tmp_path / "closed.parquet"
    pq.write_table(pa.table({"id": [1]}), parquet_file)
    databricks_connection.staging_allowed_local_path = str(tmp_path)  # type: ignore[attr-defined]
    driver = DatabricksDriver(
        databricks_connection,
        driver_features=_storage_features(enable_volume_staging=True, staging_volume_path="/Volumes/main/raw/stage"),
    )
    driver._mark_closed()

    with pytest.raises(ImproperConfigurationError):
        driver.load_from_arrow("orders", pa.table({"id": [1]}))
    with pytest.raises(ImproperConfigurationError):
        driver.load_from_storage("orders", parquet_file, file_format="parquet")


def _storage_features(**overrides: Any) -> dict[str, Any]:
    """Build driver_features enabling Arrow and Parquet storage export and import capabilities."""
    capabilities: dict[str, Any] = {
        "arrow_export_enabled": True,
        "arrow_import_enabled": True,
        "parquet_export_enabled": True,
        "parquet_import_enabled": True,
        "partition_strategies": ["fixed", "rows_per_chunk"],
        "default_storage_profile": "local",
    }
    return {"storage_capabilities": capabilities, **overrides}
