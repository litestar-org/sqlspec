"""BigQuery load_from_storage honors all natively loadable formats."""

from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqlspec.adapters.bigquery.core import _map_bigquery_source_format, build_load_job_config
from sqlspec.adapters.bigquery.driver import BigQueryDriver, _is_non_gcs_multi_object_source
from sqlspec.exceptions import StorageCapabilityError

_CAPABILITIES: dict[str, Any] = {
    "arrow_import_enabled": True,
    "arrow_export_enabled": True,
    "parquet_import_enabled": True,
    "parquet_export_enabled": True,
    "partition_strategies": [],
}


class _RecordingJob:
    def __init__(self) -> None:
        self.statement_type = "LOAD"
        self.output_rows = 0
        self.job_id = "job_123"
        self.started = None
        self.ended = None
        self._properties: dict[str, Any] = {}
        self.result_calls: list[dict[str, Any]] = []

    def result(self, **kwargs: Any) -> "_RecordingJob":
        self.result_calls.append(kwargs)
        return self


class _RecordingConnection:
    def __init__(self) -> None:
        self.load_uri_calls: list[tuple[Any, Any, dict[str, Any]]] = []
        self.load_file_calls: list[tuple[Any, Any, dict[str, Any]]] = []
        self.load_job = _RecordingJob()

    def load_table_from_uri(self, source_uris: Any, destination: Any, **kwargs: Any) -> _RecordingJob:
        self.load_uri_calls.append((source_uris, destination, kwargs))
        return self.load_job

    def load_table_from_file(self, file_obj: Any, destination: Any, **kwargs: Any) -> _RecordingJob:
        self.load_file_calls.append((file_obj, destination, kwargs))
        return self.load_job


def test_map_source_format_supports_all_loadable_formats() -> None:
    assert _map_bigquery_source_format("parquet") == "PARQUET"
    assert _map_bigquery_source_format("json") == "NEWLINE_DELIMITED_JSON"
    assert _map_bigquery_source_format("jsonl") == "NEWLINE_DELIMITED_JSON"
    assert _map_bigquery_source_format("csv") == "CSV"
    assert _map_bigquery_source_format("avro") == "AVRO"
    assert _map_bigquery_source_format("orc") == "ORC"


def test_map_source_format_rejects_arrow_ipc() -> None:
    with pytest.raises(StorageCapabilityError):
        _map_bigquery_source_format("arrow-ipc")


@pytest.mark.parametrize(
    ("file_format", "expected"),
    [
        ("parquet", "PARQUET"),
        ("jsonl", "NEWLINE_DELIMITED_JSON"),
        ("json", "NEWLINE_DELIMITED_JSON"),
        ("csv", "CSV"),
        ("avro", "AVRO"),
        ("orc", "ORC"),
    ],
)
def test_load_from_storage_routes_each_format(file_format: str, expected: str) -> None:
    connection = _RecordingConnection()
    driver = BigQueryDriver(cast("Any", connection))

    driver.load_from_storage("dataset.table", f"gs://bucket/object.{file_format}", file_format=cast("Any", file_format))

    job_config = connection.load_uri_calls[0][2]["job_config"]
    assert job_config.source_format == expected


def test_load_from_storage_rejects_arrow_ipc() -> None:
    connection = _RecordingConnection()
    driver = BigQueryDriver(cast("Any", connection))

    with pytest.raises(StorageCapabilityError):
        driver.load_from_storage("dataset.table", "gs://bucket/object.arrow", file_format=cast("Any", "arrow-ipc"))


def test_build_load_job_config_csv_source_format() -> None:
    assert build_load_job_config("csv", overwrite=False).source_format == "CSV"


@pytest.mark.parametrize("shape", ["glob", "directory", "directory_path"])
def test_load_from_storage_loads_each_local_shard(shape: str, tmp_path: Path) -> None:
    pq.write_table(pa.table({"id": [1, 2]}), tmp_path / "a.parquet")
    pq.write_table(pa.table({"id": [3, 4]}), tmp_path / "b.parquet")
    if shape == "glob":
        source: str | Path = str(tmp_path / "*.parquet")
    elif shape == "directory":
        source = f"{tmp_path}/"
    else:
        source = tmp_path
    loaded: list[int] = []

    def fake_load(self: Any, table: str, data: Any, **_: Any) -> Any:
        loaded.append(data.num_rows)
        return MagicMock(telemetry={})

    driver = BigQueryDriver(connection=MagicMock(), driver_features={"storage_capabilities": _CAPABILITIES})
    with patch.object(BigQueryDriver, "load_from_arrow", fake_load):
        driver.load_from_storage("dataset.table", source, file_format="parquet")

    assert sorted(loaded) == [2, 2]


def test_load_from_storage_keeps_gcs_wildcard_native() -> None:
    connection = _RecordingConnection()
    driver = BigQueryDriver(cast("Any", connection), driver_features={"storage_capabilities": _CAPABILITIES})

    driver.load_from_storage("dataset.table", "gs://bucket/prefix/*.parquet", file_format="parquet")

    assert len(connection.load_uri_calls) == 1
    assert connection.load_uri_calls[0][0] == "gs://bucket/prefix/*.parquet"


def test_load_from_storage_keeps_single_local_file_stream_path(tmp_path: Path) -> None:
    file_path = tmp_path / "single.parquet"
    pq.write_table(pa.table({"id": [1, 2]}), file_path)
    connection = _RecordingConnection()
    driver = BigQueryDriver(cast("Any", connection), driver_features={"storage_capabilities": _CAPABILITIES})

    driver.load_from_storage("dataset.table", file_path, file_format="parquet")

    assert len(connection.load_file_calls) == 1
    assert not connection.load_uri_calls


def test_load_from_storage_keeps_single_non_gcs_uri_stream_path() -> None:
    connection = _RecordingConnection()
    driver = BigQueryDriver(cast("Any", connection), driver_features={"storage_capabilities": _CAPABILITIES})
    pipeline = MagicMock()
    pipeline.stream_read.return_value = iter([b"parquet-bytes"])

    with patch.object(BigQueryDriver, "_storage_pipeline", return_value=pipeline):
        driver.load_from_storage("dataset.table", "s3://bucket/single.parquet", file_format="parquet")

    pipeline.stream_read.assert_called_once_with("s3://bucket/single.parquet")
    assert len(connection.load_file_calls) == 1
    assert not connection.load_uri_calls


def test_is_non_gcs_multi_object_source_returns_false_on_oserror() -> None:
    with patch.object(Path, "is_dir", side_effect=OSError("stat failed")):
        assert _is_non_gcs_multi_object_source("relative/path") is False
