"""Unit tests for BigQuery job-control behavior."""

from collections import UserDict
from types import SimpleNamespace
from typing import Any, cast

import pyarrow as pa
import pytest
from google.cloud.bigquery import LoadJobConfig
from google.cloud.bigquery.enums import QueryApiMethod, TimestampPrecision

from sqlspec.adapters.bigquery.core import build_load_job_config, run_query_job, try_bulk_insert
from sqlspec.adapters.bigquery.driver import BigQueryDriver, _records_to_json_rows
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.serializers import to_json

CAPABILITIES = {
    "arrow_export_enabled": True,
    "arrow_import_enabled": True,
    "parquet_export_enabled": True,
    "parquet_import_enabled": True,
    "partition_strategies": ["fixed"],
}


class _RecordingJob:
    def __init__(
        self,
        rows: list[dict[str, object]] | None = None,
        *,
        statement_type: str = "SELECT",
        schema: list[SimpleNamespace] | None = None,
        num_dml_affected_rows: int | None = None,
        job_id: str = "job_123",
    ) -> None:
        self.rows = rows or []
        self.statement_type = statement_type
        self.schema = schema
        self.num_dml_affected_rows = num_dml_affected_rows
        self.job_id = job_id
        self.labels: dict[str, str] = {}
        self.started = None
        self.ended = None
        self._properties: dict[str, Any] = {}
        self.result_calls: list[dict[str, Any]] = []

    def result(self, **kwargs: Any) -> list[dict[str, object]]:
        self.result_calls.append(kwargs)
        return self.rows


class _RecordingRowIterator:
    def __init__(
        self,
        rows: list[dict[str, object]] | None = None,
        *,
        schema: list[SimpleNamespace] | None = None,
        num_dml_affected_rows: int | None = None,
    ) -> None:
        self.rows = rows or []
        self.schema = schema
        self.num_dml_affected_rows = num_dml_affected_rows

    def __iter__(self) -> Any:
        return iter(self.rows)


class _RecordingConnection:
    def __init__(self) -> None:
        self.query_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_and_wait_calls: list[tuple[str, dict[str, Any]]] = []
        self.load_file_calls: list[tuple[Any, Any, dict[str, Any]]] = []
        self.load_json_calls: list[tuple[Any, Any, dict[str, Any]]] = []
        self.load_uri_calls: list[tuple[Any, Any, dict[str, Any]]] = []
        self.query_job = _RecordingJob()
        self.row_iterator = _RecordingRowIterator()
        self.load_job = _RecordingJob(statement_type="LOAD", schema=None)

    def query(self, sql: str, **kwargs: Any) -> _RecordingJob:
        self.query_calls.append((sql, kwargs))
        return self.query_job

    def query_and_wait(self, sql: str, **kwargs: Any) -> _RecordingRowIterator:
        self.query_and_wait_calls.append((sql, kwargs))
        return self.row_iterator

    def load_table_from_file(self, file_obj: Any, destination: Any, **kwargs: Any) -> _RecordingJob:
        self.load_file_calls.append((file_obj, destination, kwargs))
        return self.load_job

    def load_table_from_json(self, json_rows: Any, destination: Any, **kwargs: Any) -> _RecordingJob:
        self.load_json_calls.append((list(json_rows), destination, kwargs))
        return self.load_job

    def load_table_from_uri(self, source_uris: Any, destination: Any, **kwargs: Any) -> _RecordingJob:
        self.load_uri_calls.append((source_uris, destination, kwargs))
        return self.load_job


def _schema(*names: str) -> list[SimpleNamespace]:
    return [SimpleNamespace(name=name) for name in names]


def test_run_query_job_passes_job_id_prefix_only_without_job_id() -> None:
    connection = _RecordingConnection()

    run_query_job(
        cast(Any, connection),
        "SELECT @name",
        {"name": "alpha"},
        default_job_config=None,
        job_config=None,
        json_serializer=to_json,
        retry=None,
        timeout=3.0,
        job_retry=None,
        api_method=QueryApiMethod.INSERT,
        timestamp_precision=TimestampPrecision.MICROSECOND,
        job_id_prefix="prefix-",
    )

    sql, kwargs = connection.query_calls[0]
    assert sql == "SELECT @name"
    assert kwargs["api_method"] == QueryApiMethod.INSERT
    assert kwargs["timestamp_precision"] == TimestampPrecision.MICROSECOND
    assert kwargs["job_id_prefix"] == "prefix-"
    assert "job_id" not in kwargs


def test_query_and_wait_used_when_enabled() -> None:
    connection = _RecordingConnection()
    connection.row_iterator = _RecordingRowIterator(rows=[{"v": 1}], schema=_schema("v"))
    driver = BigQueryDriver(cast(Any, connection), driver_features={"enable_query_and_wait": True})

    result = driver.execute("SELECT 1 AS v")

    assert connection.query_calls == []
    assert connection.query_and_wait_calls[0][0] == "SELECT 1 AS v"
    assert connection.query_and_wait_calls[0][1]["api_timeout"] == driver._job_request_timeout()
    assert connection.query_and_wait_calls[0][1].get("wait_timeout") is None
    assert result.get_data()[0]["v"] == 1


def test_query_and_wait_dml_rowcount() -> None:
    connection = _RecordingConnection()
    connection.row_iterator = _RecordingRowIterator(num_dml_affected_rows=3)
    driver = BigQueryDriver(cast(Any, connection), driver_features={"enable_query_and_wait": True})

    result = driver.execute("UPDATE t SET v = 1")

    assert connection.query_calls == []
    assert result.rows_affected == 3


def test_query_and_wait_explicit_off() -> None:
    connection = _RecordingConnection()
    connection.query_job = _RecordingJob(rows=[{"v": 1}], schema=_schema("v"))
    connection.row_iterator = _RecordingRowIterator(rows=[{"v": 1}], schema=_schema("v"))
    driver = BigQueryDriver(cast(Any, connection), driver_features={"enable_query_and_wait": False})

    result = driver.execute("SELECT 1 AS v")

    assert connection.query_calls
    assert connection.query_and_wait_calls == []
    assert result.get_data()[0]["v"] == 1


def test_query_and_wait_default_on() -> None:
    connection = _RecordingConnection()
    connection.query_job = _RecordingJob(rows=[{"v": 1}], schema=_schema("v"))
    connection.row_iterator = _RecordingRowIterator(rows=[{"v": 1}], schema=_schema("v"))
    driver = BigQueryDriver(cast(Any, connection))

    result = driver.execute("SELECT 1 AS v")

    assert connection.query_calls == []
    assert connection.query_and_wait_calls
    assert result.get_data()[0]["v"] == 1


def test_try_bulk_insert_bounds_result_timeout() -> None:
    connection = _RecordingConnection()
    connection.load_job = _RecordingJob(statement_type="LOAD")

    rowcount = try_bulk_insert(
        cast(Any, connection), "INSERT INTO dataset.table (id) VALUES (@id)", [{"id": 1}], result_timeout=5.0
    )

    assert rowcount == 1
    assert connection.load_file_calls[0][2]["timeout"] == 5.0
    assert connection.load_job.result_calls[0]["timeout"] == 5.0


def test_load_from_arrow_bounds_result_timeout() -> None:
    connection = _RecordingConnection()
    connection.load_job = _RecordingJob(statement_type="LOAD")
    driver = BigQueryDriver(
        cast(Any, connection), driver_features={"job_result_timeout": 5.0, "storage_capabilities": CAPABILITIES}
    )

    result = driver.load_from_arrow("dataset.table", pa.table({"id": [1]}))

    assert result.telemetry["rows_processed"] == 0
    assert connection.load_file_calls[0][2]["timeout"] == driver._job_request_timeout()
    assert connection.load_job.result_calls[0]["timeout"] == driver._job_request_timeout()


def test_load_from_storage_forwards_retry_and_bounds_result_timeout() -> None:
    connection = _RecordingConnection()
    connection.load_job = _RecordingJob(statement_type="LOAD")
    driver = BigQueryDriver(cast(Any, connection), driver_features={"job_result_timeout": 5.0})

    result = driver.load_from_storage("dataset.table", "gs://bucket/object.parquet", file_format="parquet")

    assert result.telemetry["rows_processed"] == 0
    assert connection.load_uri_calls[0][2]["retry"] is driver._job_retry
    assert connection.load_uri_calls[0][2]["timeout"] == driver._job_request_timeout()
    assert connection.load_job.result_calls[0]["timeout"] == driver._job_request_timeout()


def test_load_from_storage_normalizes_gcs_scheme_for_uri_load() -> None:
    connection = _RecordingConnection()
    connection.load_job = _RecordingJob(statement_type="LOAD")
    driver = BigQueryDriver(cast(Any, connection), driver_features={"job_result_timeout": 5.0})

    driver.load_from_storage("dataset.table", "gcs://bucket/object.jsonl", file_format="jsonl")

    assert connection.load_uri_calls[0][0] == "gs://bucket/object.jsonl"
    assert connection.load_file_calls == []


def test_load_from_storage_uploads_non_gcs_storage_bytes(monkeypatch: Any) -> None:
    connection = _RecordingConnection()
    connection.load_job = _RecordingJob(statement_type="LOAD")
    driver = BigQueryDriver(cast(Any, connection), driver_features={"job_result_timeout": 5.0})
    pipeline = SimpleNamespace(stream_read=lambda source: iter([b'{"id": 1}\n']))
    monkeypatch.setattr(BigQueryDriver, "_storage_pipeline", lambda self: pipeline)

    result = driver.load_from_storage("dataset.table", "s3://bucket/object.jsonl", file_format="jsonl")

    assert result.telemetry["rows_processed"] == 0
    assert connection.load_uri_calls == []
    file_obj, destination, kwargs = connection.load_file_calls[0]
    assert file_obj.getvalue() == b'{"id": 1}\n'
    assert destination == "dataset.table"
    assert kwargs["job_config"].source_format == "NEWLINE_DELIMITED_JSON"
    assert kwargs["timeout"] == driver._job_request_timeout()
    assert connection.load_job.result_calls[0]["timeout"] == driver._job_request_timeout()


def test_load_from_records_uses_bigquery_json_load_api() -> None:
    connection = _RecordingConnection()
    connection.load_job = _RecordingJob(statement_type="LOAD")
    driver = BigQueryDriver(cast(Any, connection), driver_features={"job_result_timeout": 5.0})

    result = driver.load_from_records("dataset.table", [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])

    assert result.telemetry["rows_processed"] == 0
    assert connection.load_file_calls == []
    assert connection.load_json_calls[0][0] == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    assert connection.load_json_calls[0][1] == "dataset.table"
    assert connection.load_json_calls[0][2]["job_config"].source_format == "NEWLINE_DELIMITED_JSON"
    assert connection.load_json_calls[0][2]["timeout"] == driver._job_request_timeout()
    assert connection.load_job.result_calls[0]["timeout"] == driver._job_request_timeout()


def test_records_to_json_rows_preserves_validated_plain_dict_batch() -> None:
    records = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]

    rows = _records_to_json_rows(records, None)

    assert rows is records
    assert rows[0] is records[0]
    assert rows[1] is records[1]


def test_records_to_json_rows_rebuilds_rows_with_different_key_order() -> None:
    records = [{"id": 1, "name": "a"}, {"name": "b", "id": 2}]

    rows = _records_to_json_rows(records, None)

    assert rows is not records
    assert rows == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
    assert list(rows[1]) == ["id", "name"]


def test_records_to_json_rows_rebuilds_rows_for_explicit_columns() -> None:
    records = [{"id": 1, "name": "a"}]

    rows = _records_to_json_rows(records, ["name", "id"])

    assert rows is not records
    assert rows == [{"name": "a", "id": 1}]
    assert list(rows[0]) == ["name", "id"]


def test_records_to_json_rows_rebuilds_mapping_subclasses() -> None:
    record = UserDict({"id": 1, "name": "a"})

    rows = _records_to_json_rows([record], None)

    assert rows == [{"id": 1, "name": "a"}]
    assert rows[0] is not record
    assert type(rows[0]) is dict


def test_records_to_json_rows_materializes_non_list_input_once() -> None:
    records = ({"id": value} for value in range(2))

    rows = _records_to_json_rows(cast(Any, records), None)

    assert rows == [{"id": 0}, {"id": 1}]


@pytest.mark.parametrize(
    ("records", "columns", "message"),
    [
        ([], None, "at least one record"),
        ([{"id": 1}, (2,)], None, "must all be mappings"),
        ([{"id": 1}, {"name": "a"}], None, "must all share the same keys"),
        ([(1, "a")], None, "requires columns"),
        ([(1, "a")], ["id"], "must match the number of columns"),
    ],
)
def test_records_to_json_rows_preserves_validation_errors(records: Any, columns: Any, message: str) -> None:
    with pytest.raises(ImproperConfigurationError, match=message):
        _records_to_json_rows(records, columns)


def test_load_job_config_fill_from_default_preserves_defaults() -> None:
    default_job_config = LoadJobConfig(labels={"source": "default"})

    filled_job_config = build_load_job_config("parquet", overwrite=False)._fill_from_default(  # type: ignore[no-untyped-call]
        default_job_config
    )

    assert filled_job_config.source_format == "PARQUET"
    assert filled_job_config.write_disposition == "WRITE_APPEND"
    assert filled_job_config.labels == {"source": "default"}


def test_select_to_storage_uses_existing_export_surface_and_job_controls(tmp_path: Any) -> None:
    connection = _RecordingConnection()
    cast(Any, connection)._connection = SimpleNamespace(API_BASE_URL="http://localhost")
    connection.query_job = _RecordingJob(rows=[{"id": 1}], schema=_schema("id"))
    driver = BigQueryDriver(
        cast(Any, connection),
        driver_features={
            "job_result_timeout": 5.0,
            "storage_capabilities": CAPABILITIES,
            "enable_query_and_wait": False,
        },
    )

    job = driver.select_to_storage("SELECT 1 AS id", tmp_path / "result.parquet", format_hint="parquet")

    assert job.telemetry["rows_processed"] == 1
    assert connection.query_calls[0][0] == "SELECT 1 AS id"
    assert connection.query_calls[0][1]["timeout"] == driver._job_request_timeout()
    assert connection.query_job.result_calls[0]["timeout"] == driver._job_result_timeout


@pytest.mark.parametrize(
    ("records", "columns", "stage_table", "conflict_keys"),
    [
        pytest.param([{"id": 1, "name": "a"}], None, True, None, id="mapping-stage"),
        pytest.param([(1, "a")], ["id", "name"], False, ["id"], id="positional-upsert"),
    ],
)
def test_load_from_records_staged_routes_through_load_from_arrow(
    records: Any, columns: list[str] | None, stage_table: bool, conflict_keys: Any
) -> None:
    """Staged load_from_records validates rows and loads the coerced Arrow table through load_from_arrow."""
    pa = pytest.importorskip("pyarrow")
    captured: list[tuple[str, Any, dict[str, Any]]] = []
    connection = _RecordingConnection()

    class _RecordingStagedDriver(BigQueryDriver):
        def load_from_arrow(self, table: str, source: Any, **kwargs: Any) -> Any:
            arrow_table = self._coerce_arrow_table(source)
            captured.append((table, arrow_table, kwargs))
            return self._storage_job({
                "destination": table,
                "rows_processed": arrow_table.num_rows,
                "format": "parquet",
            })

        def execute(self, *_args: Any, **_kwargs: Any) -> Any:
            return None

    driver = _RecordingStagedDriver(cast(Any, connection), driver_features={"storage_capabilities": CAPABILITIES})

    job = driver.load_from_records(
        "dataset.target", records, columns=columns, stage_table=stage_table, conflict_keys=conflict_keys
    )

    assert len(captured) == 1
    _stage_name, arrow_source, kwargs = captured[0]
    assert isinstance(arrow_source, pa.Table)
    assert arrow_source.to_pylist() == [{"id": 1, "name": "a"}]
    assert "partitioner" in kwargs
    assert "telemetry" in kwargs
    assert job.telemetry["destination"] == "dataset.target"
