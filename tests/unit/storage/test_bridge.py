# pyright: reportPrivateUsage=false
"""Unit tests for storage bridge ingestion helpers."""

import contextlib
import io
import sqlite3
from collections.abc import AsyncGenerator, Generator
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import aiosqlite
import duckdb
import msgspec
import pyarrow as pa
import pytest
from pydantic import BaseModel

import sqlspec.storage.pipeline as storage_pipeline
import sqlspec.utils.arrow_helpers as arrow_helpers
from sqlspec.adapters.aiomysql import AiomysqlDriver
from sqlspec.adapters.aiomysql import default_statement_config as aiomysql_statement_config
from sqlspec.adapters.aiosqlite import AiosqliteDriver
from sqlspec.adapters.aiosqlite import default_statement_config as aiosqlite_statement_config
from sqlspec.adapters.asyncmy import AsyncmyConnection, AsyncmyDriver
from sqlspec.adapters.asyncmy import default_statement_config as asyncmy_statement_config
from sqlspec.adapters.asyncpg import AsyncpgConnection, AsyncpgDriver
from sqlspec.adapters.asyncpg import default_statement_config as asyncpg_statement_config
from sqlspec.adapters.duckdb import DuckDBDriver
from sqlspec.adapters.duckdb import default_statement_config as duckdb_statement_config
from sqlspec.adapters.mysqlconnector import MysqlConnectorAsyncDriver, MysqlConnectorSyncDriver
from sqlspec.adapters.mysqlconnector import default_statement_config as mysqlconnector_statement_config
from sqlspec.adapters.psqlpy import PsqlpyConnection, PsqlpyDriver
from sqlspec.adapters.psqlpy import default_statement_config as psqlpy_statement_config
from sqlspec.adapters.pymysql import PyMysqlDriver
from sqlspec.adapters.pymysql import default_statement_config as pymysql_statement_config
from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.adapters.sqlite import default_statement_config as sqlite_statement_config
from sqlspec.exceptions import (
    FileExistsInStorageError,
    FileNotFoundInStorageError,
    StorageOperationFailedError,
    StoragePathTraversalError,
)
from sqlspec.protocols import AsyncWritableBytesSink, DirectStreamWriteProtocol, ObjectStoreProtocol, WritableBytesSink
from sqlspec.storage import SyncStoragePipeline, get_storage_bridge_diagnostics, reset_storage_bridge_metrics
from sqlspec.storage.pipeline import AsyncStoragePipeline, StorageDestination
from sqlspec.storage.registry import StorageBackendFactory, StorageRegistry, storage_registry
from sqlspec.typing import FSSPEC_INSTALLED, OBSTORE_INSTALLED
from sqlspec.utils.module_loader import import_optional
from sqlspec.utils.serializers import from_json, reset_serializer_cache, serialize_collection
from sqlspec.utils.type_guards import supports_direct_stream_write
from sqlspec.utils.uuids import uuid4

fsspec_module: Any = import_optional("fsspec")

CAPABILITIES = {
    "arrow_export_enabled": True,
    "arrow_import_enabled": True,
    "parquet_export_enabled": True,
    "parquet_import_enabled": True,
    "partition_strategies": ["fixed"],
}


def test_encode_row_payload_json_returns_bytes() -> None:
    payload = SyncStoragePipeline._encode_row_payload([{"k": "v"}], "json")

    assert isinstance(payload, bytes)
    assert payload == b'[{"k":"v"}]'


def test_encode_row_payload_empty_json_returns_bytes() -> None:
    payload = SyncStoragePipeline._encode_row_payload([], "json")

    assert isinstance(payload, bytes)
    assert payload == b"[]"


def test_encode_row_payload_jsonl_returns_line_delimited_bytes() -> None:
    payload = SyncStoragePipeline._encode_row_payload([{"k": "v"}, {"n": 2}], "jsonl")

    assert payload == b'{"k":"v"}\n{"n":2}\n'


class DummyAsyncpgConnection:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str | None, list[tuple[object, ...]], list[str]]] = []
        self.binary_chunks: list[bytes] = []

    async def copy_records_to_table(
        self, table: str, *, records: list[tuple[object, ...]], columns: list[str], schema_name: str | None = None
    ) -> None:
        self.calls.append((table, schema_name, records, columns))

    async def copy_to_table(
        self,
        table: str,
        *,
        source: Any,
        columns: list[str] | None = None,
        schema_name: str | None = None,
        format: str | None = None,
    ) -> None:
        _ = format
        async for chunk in source:
            self.binary_chunks.append(bytes(chunk))
        self.calls.append((table, schema_name, [], list(columns or [])))


class DummyPsqlpyConnection:
    def __init__(self) -> None:
        self.copy_calls: list[dict[str, Any]] = []
        self.statements: list[str] = []

    async def copy_records_to_table(
        self,
        table_name: str,
        records: "list[tuple[object, ...]]",
        *,
        columns: list[str] | None = None,
        schema_name: str | None = None,
    ) -> int:
        self.copy_calls.append({
            "table": table_name,
            "schema": schema_name,
            "columns": columns or [],
            "records": list(records),
        })
        return len(records)

    async def execute(self, sql: str, params: "list[Any] | None" = None) -> None:
        _ = params
        self.statements.append(sql)

    async def fetch(self, _sql: str, _params: "list[Any] | None" = None) -> Any:
        return SimpleNamespace(result=list)


class DummyAsyncmyCursor:
    def __init__(self, operations: "list[tuple[str, Any, Any | None]]") -> None:
        self.operations = operations

    async def executemany(self, sql: str, params: Any) -> None:
        self.operations.append(("executemany", sql, params))

    async def execute(self, sql: str, params: Any | None = None) -> None:
        self.operations.append(("execute", sql, params))

    async def close(self) -> None:
        return None


class DummyAsyncmyConnection:
    def __init__(self) -> None:
        self.operations: list[tuple[str, Any, Any | None]] = []

    def cursor(self) -> DummyAsyncmyCursor:
        return DummyAsyncmyCursor(self.operations)


class DummyAwaitableCursorConnection(DummyAsyncmyConnection):
    async def cursor(self, *_args: Any, **_kwargs: Any) -> DummyAsyncmyCursor:  # type: ignore[override]
        return DummyAsyncmyCursor(self.operations)


class DummySyncCursor:
    def __init__(self, operations: "list[tuple[str, Any, Any | None]]") -> None:
        self.operations = operations

    def executemany(self, sql: str, params: Any) -> None:
        self.operations.append(("executemany", sql, params))

    def execute(self, sql: str, params: Any | None = None) -> None:
        self.operations.append(("execute", sql, params))

    def close(self) -> None:
        return None


class DummySyncConnection:
    def __init__(self) -> None:
        self.operations: list[tuple[str, Any, Any | None]] = []

    def cursor(self) -> DummySyncCursor:
        return DummySyncCursor(self.operations)


class TrackingAsyncmyDriver(AsyncmyDriver):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.prepare_calls = 0

    def prepare_driver_parameters(self, *args: Any, **kwargs: Any) -> Any:
        self.prepare_calls += 1
        return super().prepare_driver_parameters(*args, **kwargs)


class _CountingStorageBackend:
    backend_type = "counting"

    def __init__(self) -> None:
        self.written_paths: list[str] = []

    async def write_bytes_async(self, path: str, payload: bytes) -> None:
        self.written_paths.append(path)


class _CountingStorageRegistry:
    def __init__(self) -> None:
        self.backend = _CountingStorageBackend()
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def get(self, destination: str, **options: Any) -> _CountingStorageBackend:
        self.calls.append((destination, dict(options)))
        return self.backend


def test_sync_pipeline_caches_empty_option_backend_resolution() -> None:
    registry = _CountingStorageRegistry()
    pipeline = SyncStoragePipeline(registry=cast(Any, registry))

    first_backend, first_path, first_backend_name = pipeline._backend("file:///tmp/payload.jsonl", None)
    second_backend, second_path, second_backend_name = pipeline._backend("file:///tmp/payload.jsonl", {})

    assert first_backend is second_backend
    assert first_backend is cast("Any", registry.backend)
    assert first_path == second_path == "/tmp/payload.jsonl"
    assert first_backend_name == second_backend_name == "counting"
    assert registry.calls == [("file:///tmp/payload.jsonl", {})]

    pipeline.clear_cache()
    pipeline._backend("file:///tmp/payload.jsonl", None)
    assert registry.calls == [("file:///tmp/payload.jsonl", {}), ("file:///tmp/payload.jsonl", {})]


def test_sync_pipeline_bypasses_resolution_cache_for_storage_options() -> None:
    registry = _CountingStorageRegistry()
    pipeline = SyncStoragePipeline(registry=cast(Any, registry))

    pipeline._backend("file:///tmp/payload.jsonl", {"backend": "local"})
    pipeline._backend("file:///tmp/payload.jsonl", {"backend": "local"})

    assert registry.calls == [
        ("file:///tmp/payload.jsonl", {"backend": "local"}),
        ("file:///tmp/payload.jsonl", {"backend": "local"}),
    ]


async def test_async_pipeline_write_reuses_cached_backend_resolution() -> None:
    registry = _CountingStorageRegistry()
    pipeline = AsyncStoragePipeline(registry=cast(Any, registry))
    table = pa.table({"id": [1]})

    await pipeline.write_arrow(table, "file:///tmp/payload.parquet")
    await pipeline.write_arrow(table, "file:///tmp/payload.parquet")

    assert registry.calls == [("file:///tmp/payload.parquet", {})]
    assert registry.backend.written_paths == ["/tmp/payload.parquet", "/tmp/payload.parquet"]

    pipeline.clear_cache()
    await pipeline.write_arrow(table, "file:///tmp/payload.parquet")
    assert registry.calls == [("file:///tmp/payload.parquet", {}), ("file:///tmp/payload.parquet", {})]


@pytest.mark.parametrize("pipeline_type", [SyncStoragePipeline, AsyncStoragePipeline])
@pytest.mark.parametrize("uri", ["file://tmp/payload.jsonl", "FILE://tmp/payload.jsonl"])
def test_pipeline_does_not_cache_relative_file_uri_across_chdir(
    pipeline_type: type[SyncStoragePipeline | AsyncStoragePipeline],
    uri: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dir_a = tmp_path / "dir_a"
    dir_b = tmp_path / "dir_b"
    dir_a.mkdir()
    dir_b.mkdir()
    registry = _ResolutionCountingRegistry()
    pipeline = pipeline_type(registry=registry)

    monkeypatch.chdir(dir_a)
    first_backend, first_path, _ = pipeline._backend(uri, None)
    first_target = pipeline.resolve_destination(uri)

    monkeypatch.chdir(dir_b)
    second_backend, second_path, _ = pipeline._backend(uri, None)
    second_target = pipeline.resolve_destination(uri)

    expected_a = (dir_a / "tmp" / "payload.jsonl").resolve()
    expected_b = (dir_b / "tmp" / "payload.jsonl").resolve()
    assert first_path == expected_a.as_posix()
    assert second_path == expected_b.as_posix()
    assert first_target.uri == str(expected_a)
    assert second_target.uri == str(expected_b)
    assert first_backend is not second_backend
    assert len(registry.calls) == 4


async def test_asyncpg_load_from_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    arrow_table = pa.table({"id": [1, 2], "name": ["alpha", "beta"]})

    async def _fake_read(self, *_: object, **__: object) -> tuple[pa.Table, dict[str, object]]:
        return arrow_table, {"destination": "file://tmp/part-0.parquet", "bytes_processed": 128}

    driver = AsyncpgDriver(
        connection=cast(AsyncpgConnection, DummyAsyncpgConnection()),
        statement_config=aiosqlite_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )
    monkeypatch.setattr(AsyncpgDriver, "_read_storage_arrow", _fake_read)

    job = await driver.load_from_storage("public.ingest_target", "file://tmp/part-0.parquet", file_format="parquet")

    assert driver.connection.calls[0][0] == "ingest_target"
    assert driver.connection.calls[0][1] == "public"
    assert driver.connection.calls[0][3] == ["id", "name"]
    assert job.telemetry["rows_processed"] == arrow_table.num_rows
    assert job.telemetry["destination"] == "public.ingest_target"


def test_duckdb_load_from_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    arrow_table = pa.table({"id": [10, 11], "label": ["east", "west"]})

    def _fake_read(self, *_: object, **__: object) -> tuple[pa.Table, dict[str, object]]:
        return arrow_table, {"destination": "file://tmp/part-1.parquet", "bytes_processed": 256}

    connection = duckdb.connect(database=":memory:")
    connection.execute("CREATE TABLE ingest_target (id INTEGER, label TEXT)")

    driver = DuckDBDriver(
        connection=connection,
        statement_config=asyncmy_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )

    monkeypatch.setattr(DuckDBDriver, "_read_storage_arrow", _fake_read)

    job = driver.load_from_storage("ingest_target", "file://tmp/part-1.parquet", file_format="parquet", overwrite=True)

    rows = connection.execute("SELECT id, label FROM ingest_target ORDER BY id").fetchall()
    assert rows == [(10, "east"), (11, "west")]
    assert job.telemetry["rows_processed"] == arrow_table.num_rows
    assert job.telemetry["destination"] == "ingest_target"


async def test_psqlpy_load_from_arrow_overwrite() -> None:
    arrow_table = pa.table({"id": [7, 8], "name": ["east", "west"]})
    dummy_connection = DummyPsqlpyConnection()
    driver = PsqlpyDriver(
        connection=cast(PsqlpyConnection, dummy_connection),
        statement_config=asyncpg_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )

    job = await driver.load_from_arrow("analytics.ingest_target", arrow_table, overwrite=True)

    assert dummy_connection.statements == ['TRUNCATE TABLE "analytics"."ingest_target"']
    assert dummy_connection.copy_calls[0]["table"] == "ingest_target"
    assert dummy_connection.copy_calls[0]["schema"] == "analytics"
    assert dummy_connection.copy_calls[0]["records"] == [(7, "east"), (8, "west")]
    assert job.telemetry["destination"] == "analytics.ingest_target"
    assert job.telemetry["rows_processed"] == arrow_table.num_rows


async def test_psqlpy_load_from_arrow_passes_nested_values_natively() -> None:
    arrow_table = pa.table({"id": [1], "payload": pa.array([{"name": "alpha"}]), "tags": pa.array([["north", "east"]])})
    dummy_connection = DummyPsqlpyConnection()
    driver = PsqlpyDriver(
        connection=cast(PsqlpyConnection, dummy_connection),
        statement_config=asyncpg_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )

    await driver.load_from_arrow("analytics.events", arrow_table)

    assert dummy_connection.copy_calls[0]["records"] == [(1, {"name": "alpha"}, ["north", "east"])]


async def test_psqlpy_load_from_storage_merges_telemetry(monkeypatch: pytest.MonkeyPatch) -> None:
    arrow_table = pa.table({"id": [1, 2], "name": ["north", "south"]})
    dummy_connection = DummyPsqlpyConnection()
    driver = PsqlpyDriver(
        connection=cast(PsqlpyConnection, dummy_connection),
        statement_config=duckdb_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )

    async def _fake_read(self, *_: object, **__: object) -> tuple[pa.Table, dict[str, object]]:
        return arrow_table, {"destination": "s3://bucket/part-2.parquet", "bytes_processed": 512}

    monkeypatch.setattr(PsqlpyDriver, "_read_storage_arrow", _fake_read)

    job = await driver.load_from_storage("public.delta_load", "s3://bucket/part-2.parquet", file_format="parquet")

    assert dummy_connection.copy_calls[0]["table"] == "delta_load"
    assert dummy_connection.copy_calls[0]["columns"] == ["id", "name"]
    assert job.telemetry["destination"] == "public.delta_load"
    assert job.telemetry["extra"]["source"]["destination"] == "s3://bucket/part-2.parquet"  # type: ignore[index]


async def test_aiosqlite_load_from_arrow_overwrite() -> None:
    connection = await aiosqlite.connect(":memory:")
    try:
        await connection.execute("CREATE TABLE ingest (id INTEGER, name TEXT)")
        await connection.execute("INSERT INTO ingest (id, name) VALUES (99, 'stale')")
        await connection.commit()

        driver = AiosqliteDriver(
            connection=connection,
            statement_config=psqlpy_statement_config,
            driver_features={"storage_capabilities": CAPABILITIES},
        )
        arrow_table = pa.table({"id": [1, 2], "name": ["alpha", "beta"]})

        job = await driver.load_from_arrow("ingest", arrow_table, overwrite=True)

        async with connection.execute("SELECT id, name FROM ingest ORDER BY id") as cursor:
            rows = await cursor.fetchall()
        assert rows == [(1, "alpha"), (2, "beta")]  # type: ignore[comparison-overlap]
        assert job.telemetry["destination"] == "ingest"
        assert job.telemetry["rows_processed"] == arrow_table.num_rows
    finally:
        await connection.close()


async def test_aiosqlite_load_from_arrow_serializes_nested_json_values() -> None:
    connection = await aiosqlite.connect(":memory:")
    try:
        await connection.execute("CREATE TABLE events (id INTEGER, payload TEXT, tags TEXT)")
        await connection.commit()
        driver = AiosqliteDriver(
            connection=connection,
            statement_config=aiosqlite_statement_config,
            driver_features={"storage_capabilities": CAPABILITIES},
        )
        arrow_table = pa.table({
            "id": [1],
            "payload": pa.array([{"name": "alpha"}]),
            "tags": pa.array([["north", "east"]]),
        })

        await driver.load_from_arrow("events", arrow_table)

        async with connection.execute("SELECT id, payload, tags FROM events") as cursor:
            rows = await cursor.fetchall()
        assert rows == [(1, '{"name":"alpha"}', '["north","east"]')]  # type: ignore[comparison-overlap]
    finally:
        await connection.close()


async def test_aiosqlite_load_from_storage_includes_source(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = await aiosqlite.connect(":memory:")
    try:
        await connection.execute("CREATE TABLE raw_data (id INTEGER, label TEXT)")
        await connection.commit()

        driver = AiosqliteDriver(
            connection=connection,
            statement_config=sqlite_statement_config,
            driver_features={"storage_capabilities": CAPABILITIES},
        )
        arrow_table = pa.table({"id": [5], "label": ["gamma"]})

        async def _fake_read(self, *_: object, **__: object) -> tuple[pa.Table, dict[str, object]]:
            return arrow_table, {"destination": "file:///tmp/chunk.parquet", "bytes_processed": 64}

        monkeypatch.setattr(AiosqliteDriver, "_read_storage_arrow", _fake_read)

        job = await driver.load_from_storage("raw_data", "file:///tmp/chunk.parquet", file_format="parquet")

        async with connection.execute("SELECT id, label FROM raw_data") as cursor:
            rows = await cursor.fetchall()
        assert rows == [(5, "gamma")]  # type: ignore[comparison-overlap]
        assert job.telemetry["extra"]["source"]["destination"] == "file:///tmp/chunk.parquet"  # type: ignore[index]
    finally:
        await connection.close()


def test_sqlite_load_from_arrow_overwrite() -> None:
    connection = sqlite3.connect(":memory:")
    try:
        connection.execute("CREATE TABLE staging (id INTEGER, description TEXT)")
        connection.execute("INSERT INTO staging (id, description) VALUES (42, 'legacy')")

        driver = SqliteDriver(
            connection=connection,
            statement_config=sqlite_statement_config,
            driver_features={"storage_capabilities": CAPABILITIES},
        )
        arrow_table = pa.table({"id": [10, 11], "description": ["north", "south"]})

        job = driver.load_from_arrow("staging", arrow_table, overwrite=True)

        rows = connection.execute("SELECT id, description FROM staging ORDER BY id").fetchall()
        normalized_rows = [tuple(row) for row in rows]
        assert normalized_rows == [(10, "north"), (11, "south")]
        assert job.telemetry["rows_processed"] == arrow_table.num_rows
    finally:
        connection.close()


def test_sqlite_load_from_arrow_serializes_nested_json_values() -> None:
    connection = sqlite3.connect(":memory:")
    try:
        connection.execute("CREATE TABLE events (id INTEGER, payload TEXT, tags TEXT)")
        driver = SqliteDriver(
            connection=connection,
            statement_config=sqlite_statement_config,
            driver_features={"storage_capabilities": CAPABILITIES},
        )
        arrow_table = pa.table({
            "id": [1],
            "payload": pa.array([{"name": "alpha"}]),
            "tags": pa.array([["north", "east"]]),
        })

        driver.load_from_arrow("events", arrow_table)

        rows = connection.execute("SELECT id, payload, tags FROM events").fetchall()
        assert rows == [(1, '{"name":"alpha"}', '["north","east"]')]
    finally:
        connection.close()


def test_sqlite_load_from_storage_merges_source(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = sqlite3.connect(":memory:")
    try:
        connection.execute("CREATE TABLE metrics (val INTEGER)")

        driver = SqliteDriver(
            connection=connection,
            statement_config=sqlite_statement_config,
            driver_features={"storage_capabilities": CAPABILITIES},
        )
        arrow_table = pa.table({"val": [99]})

        def _fake_read(self, *_: object, **__: object) -> tuple[pa.Table, dict[str, object]]:
            return arrow_table, {"destination": "s3://bucket/segment.parquet", "bytes_processed": 32}

        monkeypatch.setattr(SqliteDriver, "_read_storage_arrow", _fake_read)

        job = driver.load_from_storage("metrics", "s3://bucket/segment.parquet", file_format="parquet")

        rows = connection.execute("SELECT val FROM metrics").fetchall()
        normalized_rows = [tuple(row) for row in rows]
        assert normalized_rows == [(99,)]
        assert job.telemetry["extra"]["source"]["destination"] == "s3://bucket/segment.parquet"  # type: ignore[index]
    finally:
        connection.close()


async def test_asyncmy_load_from_arrow_overwrite() -> None:
    connection = DummyAsyncmyConnection()
    driver = AsyncmyDriver(
        connection=cast(AsyncmyConnection, connection),
        statement_config=psqlpy_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )
    arrow_table = pa.table({"id": [3], "score": [9.5]})

    job = await driver.load_from_arrow("analytics.scores", arrow_table, overwrite=True)

    assert connection.operations[0][1].startswith("TRUNCATE TABLE `analytics`.`scores`")
    assert connection.operations[1][0] == "executemany"
    assert job.telemetry["destination"] == "analytics.scores"


async def test_asyncmy_load_from_arrow_serializes_nested_json_values() -> None:
    connection = DummyAsyncmyConnection()
    driver = TrackingAsyncmyDriver(
        connection=cast(AsyncmyConnection, connection),
        statement_config=asyncmy_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )
    arrow_table = pa.table({"id": [1], "payload": pa.array([{"name": "alpha"}]), "tags": pa.array([["north", "east"]])})

    await driver.load_from_arrow("analytics.events", arrow_table)

    assert connection.operations[0][0] == "executemany"
    assert connection.operations[0][2] == [(1, '{"name":"alpha"}', '["north","east"]')]
    assert driver.prepare_calls == 1


async def test_asyncmy_load_from_arrow_skips_preparation_for_scalar_columns() -> None:
    connection = DummyAsyncmyConnection()
    driver = TrackingAsyncmyDriver(
        connection=cast(AsyncmyConnection, connection),
        statement_config=asyncmy_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )
    arrow_table = pa.table({"id": [1, 2], "name": ["alpha", "beta"]})

    await driver.load_from_arrow("analytics.events", arrow_table)

    assert connection.operations[0][0] == "executemany"
    assert connection.operations[0][2] == [(1, "alpha"), (2, "beta")]
    assert driver.prepare_calls == 0


def test_arrow_parameter_preparation_decision_is_cached_by_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    arrow_helpers._arrow_schema_needs_preparation.cache_clear()
    calls = 0
    original = arrow_helpers._arrow_type_needs_preparation

    def _spy(data_type: Any) -> bool:
        nonlocal calls
        calls += 1
        return original(data_type)

    monkeypatch.setattr(arrow_helpers, "_arrow_type_needs_preparation", _spy)
    schema = pa.schema([("id", pa.int64()), ("payload", pa.struct([("name", pa.string())]))])
    first_table = pa.Table.from_pylist([{"id": 1, "payload": {"name": "alpha"}}], schema=schema)
    second_table = pa.Table.from_pylist([{"id": 2, "payload": {"name": "beta"}}], schema=schema)

    try:
        assert arrow_helpers.arrow_table_needs_parameter_preparation(first_table) is True
        assert arrow_helpers.arrow_table_needs_parameter_preparation(second_table) is True
        assert calls == 2
        assert arrow_helpers._arrow_schema_needs_preparation.cache_info().hits == 1
    finally:
        arrow_helpers._arrow_schema_needs_preparation.cache_clear()


@pytest.mark.parametrize(
    ("driver_type", "statement_config"),
    [(AiomysqlDriver, aiomysql_statement_config), (MysqlConnectorAsyncDriver, mysqlconnector_statement_config)],
)
async def test_async_mysql_load_from_arrow_serializes_nested_json_values(
    driver_type: type[AiomysqlDriver | MysqlConnectorAsyncDriver], statement_config: Any
) -> None:
    connection = DummyAwaitableCursorConnection()
    driver = driver_type(
        connection=cast(Any, connection),
        statement_config=statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )
    arrow_table = pa.table({"id": [1], "payload": pa.array([{"name": "alpha"}]), "tags": pa.array([["north", "east"]])})

    await driver.load_from_arrow("analytics.events", arrow_table)

    assert connection.operations[0][0] == "executemany"
    assert connection.operations[0][2] == [(1, '{"name":"alpha"}', '["north","east"]')]


@pytest.mark.parametrize(
    ("driver_type", "statement_config"),
    [(PyMysqlDriver, pymysql_statement_config), (MysqlConnectorSyncDriver, mysqlconnector_statement_config)],
)
def test_sync_mysql_load_from_arrow_serializes_nested_json_values(
    driver_type: type[PyMysqlDriver | MysqlConnectorSyncDriver], statement_config: Any
) -> None:
    connection = DummySyncConnection()
    driver = driver_type(
        connection=cast(Any, connection),
        statement_config=statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )
    arrow_table = pa.table({"id": [1], "payload": pa.array([{"name": "alpha"}]), "tags": pa.array([["north", "east"]])})

    driver.load_from_arrow("analytics.events", arrow_table)

    assert connection.operations[0][0] == "executemany"
    assert connection.operations[0][2] == [(1, '{"name":"alpha"}', '["north","east"]')]


async def test_asyncmy_load_from_storage_merges_source(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = DummyAsyncmyConnection()
    driver = AsyncmyDriver(
        connection=cast(AsyncmyConnection, connection),
        statement_config=sqlite_statement_config,
        driver_features={"storage_capabilities": CAPABILITIES},
    )
    arrow_table = pa.table({"id": [11], "score": [8.2]})

    async def _fake_read(self, *_: object, **__: object) -> tuple[pa.Table, dict[str, object]]:
        return arrow_table, {"destination": "s3://bucket/segment.parquet", "bytes_processed": 48, "backend": "fsspec"}

    monkeypatch.setattr(AsyncmyDriver, "_read_storage_arrow", _fake_read)

    job = await driver.load_from_storage("analytics.scores", "s3://bucket/segment.parquet", file_format="parquet")

    assert job.telemetry["extra"]["source"]["backend"] == "fsspec"  # type: ignore[index]


def test_sync_pipeline_write_rows_includes_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    pipeline = SyncStoragePipeline()

    class _Backend:
        backend_type = "test-backend"

        def __init__(self) -> None:
            self.payloads: list[tuple[str, bytes]] = []

        def write_bytes_sync(self, path: str, payload: bytes) -> None:
            self.payloads.append((path, payload))

    backend = _Backend()

    def _fake_resolve(
        self: SyncStoragePipeline, destination: "StorageDestination", backend_options: "dict[str, Any] | None"
    ) -> tuple[_Backend, str, str]:
        return backend, "objects/data.jsonl", backend.backend_type

    monkeypatch.setattr(SyncStoragePipeline, "_backend", _fake_resolve)

    telemetry = pipeline.write_rows([{"id": 1}], "alias://data")
    assert telemetry["backend"] == "test-backend"


def test_sync_pipeline_supports_alias_destinations(tmp_path: "Path") -> None:
    storage_registry.clear()
    alias_name = "storage_bridge_unit_tests"
    storage_registry.register_alias(alias_name, f"file://{tmp_path}", backend="local")
    pipeline = SyncStoragePipeline()

    telemetry = pipeline.write_rows([{"id": 1}], f"alias://{alias_name}/payload.jsonl")

    assert telemetry["destination"].endswith("payload.jsonl")
    storage_registry.clear()


def test_storage_bridge_diagnostics_include_serializer_metrics() -> None:
    reset_storage_bridge_metrics()
    reset_serializer_cache()
    serialize_collection([{"id": 1}])
    diagnostics = get_storage_bridge_diagnostics()
    assert "serializer.size" in diagnostics


class _ResolutionCountingRegistry(StorageRegistry):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[
            tuple[str, str | type[ObjectStoreProtocol] | StorageBackendFactory | None, dict[str, Any]]
        ] = []

    def get(
        self,
        uri_or_alias: str | Path,
        *,
        backend: str | type[ObjectStoreProtocol] | StorageBackendFactory | None = None,
        **kwargs: Any,
    ) -> ObjectStoreProtocol:
        self.calls.append((str(uri_or_alias), backend, kwargs))
        return super().get(uri_or_alias, backend=backend, **kwargs)


@pytest.mark.parametrize("pipeline_type", [SyncStoragePipeline, AsyncStoragePipeline])
@pytest.mark.parametrize(
    ("destination", "options", "protocol"),
    [
        (
            "s3://example-bucket/prefix/file.parquet",
            {"backend": "obstore", "skip_signature": True, "region": "us-east-1"},
            "s3",
        ),
        ("gs://example-bucket/prefix/file.parquet", {"backend": "obstore", "skip_signature": True}, "gs"),
        ("s3://example-bucket/prefix/file.parquet", {"backend": "fsspec", "anon": True}, "s3"),
    ],
)
def test_resolve_destination_remote_uri(
    pipeline_type: type[SyncStoragePipeline | AsyncStoragePipeline],
    destination: str,
    options: dict[str, Any],
    protocol: str,
) -> None:
    pipeline = pipeline_type(registry=StorageRegistry())

    target = pipeline.resolve_destination(destination, options)

    assert target.uri == destination
    assert target.protocol == protocol


@pytest.mark.parametrize("pipeline_type", [SyncStoragePipeline, AsyncStoragePipeline])
@pytest.mark.parametrize("backend", ["obstore", "fsspec"])
def test_resolve_destination_remote_alias_prefix_and_options(
    pipeline_type: type[SyncStoragePipeline | AsyncStoragePipeline], backend: str
) -> None:
    registry = StorageRegistry()
    options = {"skip_signature": True, "region": "us-east-1"} if backend == "obstore" else {"anon": True}
    registry.register_alias("assets", "s3://example-bucket/prefix", backend=backend, base_path="default", **options)
    pipeline = pipeline_type(registry=registry)

    target = pipeline.resolve_destination("alias://assets/sub/file.parquet", {"base_path": "override"})

    assert target.uri == "s3://example-bucket/prefix/override/sub/file.parquet"
    assert target.protocol == "s3"


@pytest.mark.parametrize("pipeline_type", [SyncStoragePipeline, AsyncStoragePipeline])
@pytest.mark.parametrize("path_kind", ["absolute", "relative", "uri"])
def test_resolve_destination_local_path(
    pipeline_type: type[SyncStoragePipeline | AsyncStoragePipeline],
    path_kind: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "folder" / "data file.parquet"
    destination: str | Path = path
    if path_kind == "relative":
        destination = path.relative_to(tmp_path)
    elif path_kind == "uri":
        destination = path.as_uri()
    pipeline = pipeline_type(registry=StorageRegistry())

    target = pipeline.resolve_destination(destination, {"backend": "local"})

    assert target.uri == str(path)
    assert target.protocol == "file"


@pytest.mark.parametrize("pipeline_type", [SyncStoragePipeline, AsyncStoragePipeline])
@pytest.mark.parametrize("backend", ["local", "obstore", "fsspec"])
def test_resolve_destination_local_alias_prefix(
    pipeline_type: type[SyncStoragePipeline | AsyncStoragePipeline], backend: str, tmp_path: Path
) -> None:
    registry = StorageRegistry()
    registry.register_alias("assets", tmp_path.as_uri(), backend=backend, base_path="prefix")
    pipeline = pipeline_type(registry=registry)

    target = pipeline.resolve_destination("alias://assets/sub/file.parquet")

    assert target.uri == str(tmp_path / "prefix" / "sub" / "file.parquet")
    assert target.protocol == "file"


@pytest.mark.parametrize("pipeline_type", [SyncStoragePipeline, AsyncStoragePipeline])
@pytest.mark.parametrize("backend", ["local", "obstore"])
def test_resolve_destination_local_options_preserve_root_guard(
    pipeline_type: type[SyncStoragePipeline | AsyncStoragePipeline], backend: str, tmp_path: Path
) -> None:
    pipeline = pipeline_type(registry=StorageRegistry())

    with pytest.raises(StoragePathTraversalError):
        pipeline.resolve_destination(tmp_path / "file.parquet", {"backend": backend, "base_path": "nested"})


@pytest.mark.parametrize("pipeline_type", [SyncStoragePipeline, AsyncStoragePipeline])
def test_resolve_destination_cache_and_explicit_options(
    pipeline_type: type[SyncStoragePipeline | AsyncStoragePipeline], tmp_path: Path
) -> None:
    registry = _ResolutionCountingRegistry()
    pipeline = pipeline_type(registry=registry, storage_options={"write_options": {"delimiter": "|"}})
    destination = tmp_path / "file.parquet"

    assert pipeline.resolve_destination(destination) == pipeline.resolve_destination(destination, {})
    assert registry.calls == [(str(destination), None, {})]
    pipeline.clear_cache()
    assert pipeline.resolve_destination(destination).uri == str(destination)
    assert len(registry.calls) == 2

    for _ in range(2):
        assert pipeline.resolve_destination(destination, {"backend": "local"}).uri == str(destination)
    assert registry.calls[2:] == [(str(destination), "local", {}), (str(destination), "local", {})]


class _CsvTestBackend:
    """Minimal backend for CSV pipeline tests."""

    backend_type = "test-csv"

    def __init__(self) -> None:
        self.payloads: dict[str, bytes] = {}

    def write_bytes_sync(self, path: str, payload: bytes) -> None:
        self.payloads[path] = payload

    def read_bytes_sync(self, path: str) -> bytes:
        return self.payloads[path]


class _CsvTestRegistry:
    """Minimal registry mapping all destination paths to a test backend."""

    def __init__(self, backend: _CsvTestBackend) -> None:
        self.backend = backend

    def get(self, destination: str, **options: Any) -> _CsvTestBackend:
        return self.backend


def test_write_arrow_csv_default_options() -> None:
    """Write an Arrow table as CSV with default options and verify header + content."""
    backend = _CsvTestBackend()
    pipeline = SyncStoragePipeline(registry=cast(Any, _CsvTestRegistry(backend)))

    table = pa.table({"id": [1, 2], "name": ["alice", "bob"]})
    telemetry = pipeline.write_arrow(table, "output.csv", format_hint="csv")

    assert telemetry["format"] == "csv"
    assert telemetry["rows_processed"] == 2
    payload = backend.payloads["output.csv"]
    text = payload.decode()
    lines = text.strip().split("\n")
    assert lines[0] == '"id","name"'
    assert len(lines) == 3


def test_write_arrow_csv_custom_delimiter() -> None:
    """Write an Arrow table as CSV with pipe delimiter."""
    backend = _CsvTestBackend()
    pipeline = SyncStoragePipeline(registry=cast(Any, _CsvTestRegistry(backend)))

    table = pa.table({"x": [10], "y": [20]})
    pipeline.write_arrow(table, "output.csv", format_hint="csv", storage_options={"write_options": {"delimiter": "|"}})

    payload = backend.payloads["output.csv"]
    text = payload.decode()
    assert "|" in text.split("\n")[0]


def test_write_arrow_csv_uses_pipeline_storage_options() -> None:
    """Write an Arrow table using storage options bound at pipeline construction."""
    backend = _CsvTestBackend()
    pipeline = SyncStoragePipeline(
        registry=cast(Any, _CsvTestRegistry(backend)), storage_options={"write_options": {"delimiter": "|"}}
    )

    table = pa.table({"x": [10], "y": [20]})
    pipeline.write_arrow(table, "output.csv", format_hint="csv")

    payload = backend.payloads["output.csv"]
    text = payload.decode()
    assert "|" in text.split("\n")[0]


def test_write_arrow_csv_no_header() -> None:
    """Write an Arrow table as CSV without header row."""
    backend = _CsvTestBackend()
    pipeline = SyncStoragePipeline(registry=cast(Any, _CsvTestRegistry(backend)))

    table = pa.table({"val": [42, 99]})
    pipeline.write_arrow(
        table, "output.csv", format_hint="csv", storage_options={"write_options": {"include_header": False}}
    )

    payload = backend.payloads["output.csv"]
    text = payload.decode()
    lines = [line for line in text.strip().split("\n") if line]
    assert len(lines) == 2


def test_csv_roundtrip_encode_decode() -> None:
    """Roundtrip: encode Arrow table to CSV bytes, decode back, compare."""
    from sqlspec.storage._arrow_payload import decode_arrow_payload, encode_arrow_payload

    original = pa.table({"id": [1, 2, 3], "score": [9.5, 8.0, 7.2]})
    payload = encode_arrow_payload(original, "csv", compression=None)
    restored = decode_arrow_payload(payload, "csv")

    assert restored.num_rows == original.num_rows
    assert restored.column_names == original.column_names
    assert restored.to_pylist() == original.to_pylist()


def test_read_arrow_csv() -> None:
    """Read a CSV artifact back into an Arrow table via SyncStoragePipeline.read_arrow()."""
    from sqlspec.storage._arrow_payload import encode_arrow_payload

    backend = _CsvTestBackend()
    original = pa.table({"a": [1, 2], "b": ["x", "y"]})
    csv_bytes = encode_arrow_payload(original, "csv", compression=None)
    backend.payloads["input.csv"] = csv_bytes

    pipeline = SyncStoragePipeline(registry=cast(Any, _CsvTestRegistry(backend)))

    table, telemetry = pipeline.read_arrow("input.csv", file_format="csv")
    assert table.num_rows == 2
    assert table.column_names == ["a", "b"]
    assert telemetry["format"] == "csv"


class _SyncBufSink:
    """Synchronous memory buffer sink for direct-stream tests."""

    def __init__(self) -> None:
        self.data = bytearray()

    def write(self, data: bytes, /) -> int | None:
        self.data.extend(data)
        return len(data)


class _AsyncBufSink:
    """Asynchronous memory buffer sink for direct-stream tests."""

    def __init__(self) -> None:
        self.data = bytearray()

    async def write(self, data: bytes, /) -> int | None:
        self.data.extend(data)
        return len(data)


class _OptInDirectBackend:
    """Backend test double implementing DirectStreamWriteProtocol."""

    def supports_direct_arrow_write(self, file_format: str, *, overwrite: bool = True) -> bool:
        return file_format == "parquet" and overwrite

    @contextlib.contextmanager
    def open_write_stream_sync(
        self, path: "str | Path", *, overwrite: bool = True, **kwargs: Any
    ) -> Generator[WritableBytesSink, None, None]:
        yield _SyncBufSink()

    @contextlib.asynccontextmanager
    async def open_write_stream_async(
        self, path: "str | Path", *, overwrite: bool = True, **kwargs: Any
    ) -> AsyncGenerator[AsyncWritableBytesSink, None]:
        yield _AsyncBufSink()


def test_supports_direct_stream_write_plain_stubs_false() -> None:
    """Verify plain storage backend stubs return False for direct-stream capabilities."""
    csv_backend = _CsvTestBackend()
    counting_backend = _CountingStorageBackend()

    assert supports_direct_stream_write(csv_backend) is False
    assert isinstance(csv_backend, DirectStreamWriteProtocol) is False
    assert supports_direct_stream_write(counting_backend) is False
    assert isinstance(counting_backend, DirectStreamWriteProtocol) is False


def test_supports_direct_stream_write_primitives_and_classes_false() -> None:
    """Verify None, primitives, and uninstantiated class objects return False."""
    assert supports_direct_stream_write(None) is False
    assert supports_direct_stream_write("file:///tmp") is False
    assert supports_direct_stream_write(123) is False
    assert supports_direct_stream_write(_OptInDirectBackend) is False


def test_supports_direct_stream_write_partial_stubs_false() -> None:
    """Verify partially implemented or non-callable attribute objects return False."""
    missing_async = SimpleNamespace(
        supports_direct_arrow_write=lambda *a, **k: True, open_write_stream_sync=contextlib.nullcontext
    )
    non_callable_async = SimpleNamespace(
        supports_direct_arrow_write=lambda *a, **k: True,
        open_write_stream_sync=contextlib.nullcontext,
        open_write_stream_async=None,
    )

    assert supports_direct_stream_write(missing_async) is False
    assert supports_direct_stream_write(non_callable_async) is False


async def test_supports_direct_stream_write_opt_in_instance_true() -> None:
    """Verify conforming backend instance passes guard and yields valid sinks."""
    backend = _OptInDirectBackend()

    assert supports_direct_stream_write(backend) is True
    assert isinstance(backend, DirectStreamWriteProtocol) is True
    assert backend.supports_direct_arrow_write("parquet", overwrite=True) is True
    assert backend.supports_direct_arrow_write("parquet", overwrite=False) is False
    assert backend.supports_direct_arrow_write("csv", overwrite=True) is False

    with backend.open_write_stream_sync("out.parquet") as sync_sink:
        assert isinstance(sync_sink, WritableBytesSink) is True
        written = sync_sink.write(b"PAR1")
        assert written == 4
        assert cast(_SyncBufSink, sync_sink).data == b"PAR1"

    async with backend.open_write_stream_async("out.parquet") as async_sink:
        assert isinstance(async_sink, AsyncWritableBytesSink) is True
        written = await async_sink.write(b"PAR1")
        assert written == 4
        assert cast(_AsyncBufSink, async_sink).data == b"PAR1"


def test_storage_lazy_direct_stream_exports() -> None:
    """Verify PEP 562 lazy exports in sqlspec.storage for direct stream and sink encoder symbols."""
    import sqlspec.storage as storage_pkg

    expected_names = (
        "AsyncWritableBytesSink",
        "DirectStreamWriteProtocol",
        "WritableBytesSink",
        "encode_arrow_to_async_sink",
        "encode_arrow_to_sink",
        "supports_direct_stream_write",
    )
    module_dir = dir(storage_pkg)
    for symbol in expected_names:
        assert symbol in storage_pkg.__all__
        assert symbol in module_dir

    from sqlspec.protocols import AsyncWritableBytesSink as ProtoAsyncWritableBytesSink
    from sqlspec.protocols import DirectStreamWriteProtocol as ProtoDirectStreamWriteProtocol
    from sqlspec.protocols import WritableBytesSink as ProtoWritableBytesSink
    from sqlspec.storage import AsyncWritableBytesSink as StorageAsyncWritableBytesSink
    from sqlspec.storage import DirectStreamWriteProtocol as StorageDirectStreamWriteProtocol
    from sqlspec.storage import WritableBytesSink as StorageWritableBytesSink
    from sqlspec.storage import encode_arrow_to_async_sink as storage_encode_arrow_to_async_sink
    from sqlspec.storage import encode_arrow_to_sink as storage_encode_arrow_to_sink
    from sqlspec.storage import supports_direct_stream_write as storage_supports_direct_stream_write
    from sqlspec.storage._arrow_payload import encode_arrow_to_async_sink as payload_encode_arrow_to_async_sink
    from sqlspec.storage._arrow_payload import encode_arrow_to_sink as payload_encode_arrow_to_sink
    from sqlspec.utils.type_guards import supports_direct_stream_write as guard_supports_direct_stream_write

    assert StorageAsyncWritableBytesSink is ProtoAsyncWritableBytesSink
    assert StorageDirectStreamWriteProtocol is ProtoDirectStreamWriteProtocol
    assert StorageWritableBytesSink is ProtoWritableBytesSink
    assert storage_encode_arrow_to_sink is payload_encode_arrow_to_sink
    assert storage_encode_arrow_to_async_sink is payload_encode_arrow_to_async_sink
    assert storage_supports_direct_stream_write is guard_supports_direct_stream_write


@dataclass
class _RowDataclass:
    id: int
    label: str


class _RowStruct(msgspec.Struct):
    id: int
    label: str


class _RowPydantic(BaseModel):
    id: int
    label: str


class _RowDictSubclass(dict[str, Any]):
    pass


class _RecordingRowBackend:
    backend_type = "recording"

    def __init__(self) -> None:
        self.writes: list[tuple[str, bytes, bool]] = []

    def write_bytes_sync(self, path: str, payload: bytes, *, overwrite: bool = True) -> None:
        self.writes.append((path, payload, overwrite))

    async def write_bytes_async(self, path: str, payload: bytes, *, overwrite: bool = True) -> None:
        self.writes.append((path, payload, overwrite))


def _decode_written_rows(payload: bytes, format_hint: str) -> list[dict[str, Any]]:
    if format_hint == "json":
        return cast("list[dict[str, Any]]", from_json(payload))
    if not payload:
        return []
    return [cast("dict[str, Any]", from_json(line)) for line in payload.splitlines() if line]


def _build_write_rows_case(case_name: str) -> tuple[Any, list[dict[str, Any]], int]:
    if case_name == "plain_dicts":
        rows = [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]
        return rows, rows, 0
    if case_name == "empty_list":
        return [], [], 0
    if case_name == "mixed_dict_and_models":
        rows_mixed: list[Any] = [
            {"id": 1, "label": "dict"},
            _RowDataclass(id=2, label="dc"),
            _RowStruct(id=3, label="ms"),
            _RowPydantic(id=4, label="pd"),
        ]
        expected = [
            {"id": 1, "label": "dict"},
            {"id": 2, "label": "dc"},
            {"id": 3, "label": "ms"},
            {"id": 4, "label": "pd"},
        ]
        return rows_mixed, expected, 1
    if case_name == "dataclass_rows":
        return (
            [_RowDataclass(id=1, label="a"), _RowDataclass(id=2, label="b")],
            [{"id": 1, "label": "a"}, {"id": 2, "label": "b"}],
            1,
        )
    if case_name == "msgspec_rows":
        return (
            [_RowStruct(id=1, label="a"), _RowStruct(id=2, label="b")],
            [{"id": 1, "label": "a"}, {"id": 2, "label": "b"}],
            1,
        )
    if case_name == "pydantic_rows":
        return (
            [_RowPydantic(id=1, label="a"), _RowPydantic(id=2, label="b")],
            [{"id": 1, "label": "a"}, {"id": 2, "label": "b"}],
            1,
        )
    if case_name == "dict_subclass":
        return ([_RowDictSubclass(id=1, label="sub")], [{"id": 1, "label": "sub"}], 1)
    if case_name == "tuple_of_dicts":
        return (({"id": 1, "label": "tup"},), [{"id": 1, "label": "tup"}], 1)
    raise ValueError(case_name)


@pytest.mark.parametrize("format_hint", ["jsonl", "json"])
@pytest.mark.parametrize(
    "case_name",
    [
        "plain_dicts",
        "empty_list",
        "mixed_dict_and_models",
        "dataclass_rows",
        "msgspec_rows",
        "pydantic_rows",
        "dict_subclass",
        "tuple_of_dicts",
    ],
)
def test_sync_pipeline_write_rows_plain_dict_fast_path_and_schema_parity(
    monkeypatch: pytest.MonkeyPatch, format_hint: Any, case_name: str
) -> None:
    backend = _RecordingRowBackend()
    pipeline = SyncStoragePipeline()
    monkeypatch.setattr(
        SyncStoragePipeline, "_backend", lambda *_args, **_kwargs: (backend, "out.dat", backend.backend_type)
    )

    serialize_calls = 0
    real_serialize = storage_pipeline.serialize_collection

    def _counting_serialize(items: Any, *args: Any, **kwargs: Any) -> list[Any]:
        nonlocal serialize_calls
        serialize_calls += 1
        return real_serialize(items, *args, **kwargs)

    monkeypatch.setattr(storage_pipeline, "serialize_collection", _counting_serialize)

    rows, expected, expected_serialize_calls = _build_write_rows_case(case_name)
    telemetry = pipeline.write_rows(cast("Any", rows), "out.dat", format_hint=format_hint)

    assert serialize_calls == expected_serialize_calls
    assert telemetry["rows_processed"] == len(expected)
    assert len(backend.writes) == 1
    assert _decode_written_rows(backend.writes[0][1], format_hint) == expected


@pytest.mark.parametrize("format_hint", ["jsonl", "json"])
@pytest.mark.parametrize(
    "case_name",
    [
        "plain_dicts",
        "empty_list",
        "mixed_dict_and_models",
        "dataclass_rows",
        "msgspec_rows",
        "pydantic_rows",
        "dict_subclass",
        "tuple_of_dicts",
    ],
)
async def test_async_pipeline_write_rows_plain_dict_fast_path_and_schema_parity(
    monkeypatch: pytest.MonkeyPatch, format_hint: Any, case_name: str
) -> None:
    backend = _RecordingRowBackend()
    pipeline = AsyncStoragePipeline()
    monkeypatch.setattr(
        AsyncStoragePipeline, "_backend", lambda *_args, **_kwargs: (backend, "out.dat", backend.backend_type)
    )

    serialize_calls = 0
    real_serialize = storage_pipeline.serialize_collection

    def _counting_serialize(items: Any, *args: Any, **kwargs: Any) -> list[Any]:
        nonlocal serialize_calls
        serialize_calls += 1
        return real_serialize(items, *args, **kwargs)

    monkeypatch.setattr(storage_pipeline, "serialize_collection", _counting_serialize)

    rows, expected, expected_serialize_calls = _build_write_rows_case(case_name)
    telemetry = await pipeline.write_rows(cast("Any", rows), "out.dat", format_hint=format_hint)

    assert serialize_calls == expected_serialize_calls
    assert telemetry["rows_processed"] == len(expected)
    assert len(backend.writes) == 1
    assert _decode_written_rows(backend.writes[0][1], format_hint) == expected


@pytest.mark.parametrize(
    ("raw_error", "expected_error"),
    [
        (FileExistsError("exists"), FileExistsInStorageError),
        (FileNotFoundError("missing"), FileNotFoundInStorageError),
        (RuntimeError("boom"), StorageOperationFailedError),
    ],
)
async def test_pipeline_direct_backend_dispatch_normalizes_errors_and_overwrite(
    monkeypatch: pytest.MonkeyPatch, raw_error: Exception, expected_error: type[Exception]
) -> None:
    class _FailingSyncOnlyBackend:
        backend_type = "sync-only"

        def __init__(self) -> None:
            self.overwrite_flags: list[bool] = []

        def write_bytes_sync(self, path: str, payload: bytes, *, overwrite: bool = True) -> None:
            self.overwrite_flags.append(overwrite)
            raise raw_error

        def read_bytes_sync(self, path: str) -> bytes:
            raise raw_error

    class _FailingAsyncBackend:
        backend_type = "async-cap"

        def __init__(self) -> None:
            self.overwrite_flags: list[bool] = []

        async def write_bytes_async(self, path: str, payload: bytes, *, overwrite: bool = True) -> None:
            self.overwrite_flags.append(overwrite)
            raise raw_error

        async def read_bytes_async(self, path: str) -> bytes:
            raise raw_error

    sync_backend = _FailingSyncOnlyBackend()
    sync_pipeline = SyncStoragePipeline()
    monkeypatch.setattr(
        SyncStoragePipeline, "_backend", lambda *_args, **_kwargs: (sync_backend, "item.jsonl", "sync-only")
    )
    with pytest.raises(expected_error):
        sync_pipeline.write_rows([{"id": 1}], "item.jsonl", overwrite=False)
    assert sync_backend.overwrite_flags == [False]
    with pytest.raises(expected_error):
        sync_pipeline.read_bytes_sync("item.jsonl")

    async_pipeline = AsyncStoragePipeline()
    monkeypatch.setattr(
        AsyncStoragePipeline, "_backend", lambda *_args, **_kwargs: (sync_backend, "item.jsonl", "sync-only")
    )
    with pytest.raises(expected_error):
        await async_pipeline.write_rows([{"id": 1}], "item.jsonl", overwrite=False)
    assert sync_backend.overwrite_flags == [False, False]
    with pytest.raises(expected_error):
        await async_pipeline.read_arrow_async("item.jsonl", file_format="jsonl")

    async_backend = _FailingAsyncBackend()
    monkeypatch.setattr(
        AsyncStoragePipeline, "_backend", lambda *_args, **_kwargs: (async_backend, "item.jsonl", "async-cap")
    )
    with pytest.raises(expected_error):
        await async_pipeline.write_rows([{"id": 1}], "item.jsonl", overwrite=False)
    assert async_backend.overwrite_flags == [False]
    with pytest.raises(expected_error):
        await async_pipeline.read_arrow_async("item.jsonl", file_format="jsonl")


class _StubGcsFS:
    """Minimal GCS-like fsspec stub returning bucket-prefixed object keys."""

    root_marker = ""

    def __init__(self, objects: dict[str, bytes]) -> None:
        self._objects = objects

    def find(self, path: str, **kwargs: Any) -> list[str]:
        _ = kwargs
        prefix = path.rstrip("/") + "/"
        return sorted(key for key in self._objects if key.startswith(prefix))

    def glob(self, pattern: str, **kwargs: Any) -> list[str]:
        _ = kwargs
        prefix, _, suffix = pattern.partition("*")
        return sorted(key for key in self._objects if key.startswith(prefix) and key.endswith(suffix))

    def isdir(self, path: str) -> bool:
        prefix = path.rstrip("/") + "/"
        return any(key.startswith(prefix) for key in self._objects)

    def cat_file(self, path: str, **kwargs: Any) -> bytes:
        _ = kwargs
        if path not in self._objects:
            raise FileNotFoundError(path)
        return self._objects[path]

    def open(self, path: str, mode: str = "rb", **kwargs: Any) -> io.BytesIO:
        _ = (mode, kwargs)
        return io.BytesIO(self.cat_file(path))

    def unstrip_protocol(self, name: str) -> str:
        return f"gs://{name}"


@pytest.mark.parametrize(
    "case", ["local-file", "fsspec-file", "fsspec-memory", "fsspec-gs", "obstore-file", "obstore-memory"]
)
@pytest.mark.parametrize("source_suffix", ["dir/", "dir/*.json"], ids=["prefix", "glob"])
async def test_pipeline_list_sources_alias_round_trip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, source_suffix: str
) -> None:
    """Pipeline list_sources and list_sources_async return alias:// URIs that resolve and read back."""
    registry = StorageRegistry()
    payload = b'{"ok": true}'
    mem_root = f"pipe_rel_{uuid4().hex}"
    cleanup_fsspec_mem = False

    if case == "local-file":
        registry.register_alias("src", tmp_path.as_uri(), backend="local", base_path="nested")
        expected_uri = str((tmp_path / "nested" / "dir" / "a.json").resolve())
        registry.get("src").write_bytes_sync("dir/a.json", payload)
    elif case == "fsspec-file":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        registry.register_alias("src", tmp_path.as_uri(), backend="fsspec", base_path="nested")
        expected_uri = str((tmp_path / "nested" / "dir" / "a.json").resolve())
        registry.get("src").write_bytes_sync("dir/a.json", payload)
    elif case == "fsspec-memory":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        registry.register_alias("src", "memory://", backend="fsspec", base_path=mem_root)
        expected_uri = f"memory://{mem_root}/dir/a.json"
        registry.get("src").write_bytes_sync("dir/a.json", payload)
        cleanup_fsspec_mem = True
    elif case == "fsspec-gs":
        if not FSSPEC_INSTALLED:
            pytest.skip("fsspec missing")
        stub = _StubGcsFS({"my-bucket/dir/a.json": payload})
        monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)
        registry.register_alias("src", "gs://my-bucket", backend="fsspec")
        expected_uri = "gs://my-bucket/dir/a.json"
    elif case == "obstore-file":
        if not OBSTORE_INSTALLED:
            pytest.skip("obstore missing")
        registry.register_alias("src", tmp_path.as_uri(), backend="obstore", base_path="nested")
        expected_uri = str((tmp_path / "nested" / "dir" / "a.json").resolve())
        registry.get("src").write_bytes_sync("dir/a.json", payload)
    else:
        if not OBSTORE_INSTALLED:
            pytest.skip("obstore missing")
        registry.register_alias("src", "memory://", backend="obstore", base_path="mybase")
        expected_uri = "memory://mybase/dir/a.json"
        registry.get("src").write_bytes_sync("dir/a.json", payload)

    sync_pipeline = SyncStoragePipeline(registry=registry)
    async_pipeline = AsyncStoragePipeline(registry=registry)
    source = f"alias://src/{source_suffix}"
    expected_source = "alias://src/dir/a.json"
    try:
        assert sync_pipeline.list_sources(source) == [expected_source]
        assert await async_pipeline.list_sources_async(source) == [expected_source]
        assert sync_pipeline.resolve_destination(expected_source).uri == expected_uri
        assert async_pipeline.resolve_destination(expected_source).uri == expected_uri
        assert sync_pipeline.read_bytes_sync(expected_source) == payload
        chunks = [chunk async for chunk in await async_pipeline.stream_read_async(expected_source)]
        assert b"".join(chunks) == payload
    finally:
        if cleanup_fsspec_mem:
            with contextlib.suppress(FileNotFoundError):
                cast("Any", registry.get("src")).fs.rm(mem_root, recursive=True)


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec missing")
@pytest.mark.parametrize("source_kind", ["file-prefix", "file-glob", "gs-prefix", "gs-glob"])
async def test_pipeline_list_sources_direct_uri_fsspec_round_trip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_kind: str
) -> None:
    """Direct non-alias fsspec URIs expand without duplicating bucket or local root paths."""
    payload = b'{"ok": true}'
    options = {"backend": "fsspec"}
    if source_kind.startswith("file-"):
        target_dir = tmp_path / "dir"
        target_dir.mkdir()
        target_file = target_dir / "a.json"
        target_file.write_bytes(payload)
        source = f"{target_dir.as_uri()}/" if source_kind == "file-prefix" else f"{target_dir.as_uri()}/*.json"
        expected_uri = str(target_file.resolve())
    else:
        stub = _StubGcsFS({"my-bucket/dir/a.json": payload})
        monkeypatch.setattr(fsspec_module, "filesystem", lambda _proto, **_kwargs: stub)
        source = "gs://my-bucket/dir/" if source_kind == "gs-prefix" else "gs://my-bucket/dir/*.json"
        expected_uri = "gs://my-bucket/dir/a.json"

    registry = StorageRegistry()
    sync_pipeline = SyncStoragePipeline(registry=registry)
    async_pipeline = AsyncStoragePipeline(registry=registry)

    assert sync_pipeline.list_sources(source, storage_options=options) == [expected_uri]
    assert await async_pipeline.list_sources_async(source, storage_options=options) == [expected_uri]
    assert sync_pipeline.read_bytes_sync(expected_uri, storage_options=options) == payload


@pytest.mark.parametrize(
    ("pattern_suffix", "use_file_uri", "expected_names"),
    [
        ("*", False, ["alpha", "beta"]),
        ("*", True, ["alpha", "beta"]),
        ("sub*/file", False, ["sub1/file"]),
        ("sub*/file", True, ["sub1/file"]),
    ],
)
async def test_pipeline_list_sources_extensionless_local_glob_avoids_wildcard_dir(
    tmp_path: Path, pattern_suffix: str, use_file_uri: bool, expected_names: list[str]
) -> None:
    """Pipeline list_sources handles extensionless local globs without creating literal wildcard directories."""
    root = tmp_path / "inputs"
    (root / "sub1").mkdir(parents=True)
    (root / "alpha").write_bytes(b"1")
    (root / "beta").write_bytes(b"2")
    (root / "sub1" / "file").write_bytes(b"3")

    source = (root / pattern_suffix).as_uri() if use_file_uri else str(root / pattern_suffix)
    expected = [str((root / name).resolve()) for name in expected_names]
    registry = StorageRegistry()
    sync_pipeline = SyncStoragePipeline(registry=registry)
    async_pipeline = AsyncStoragePipeline(registry=registry)

    assert sync_pipeline.list_sources(source) == expected
    assert await async_pipeline.list_sources_async(source) == expected
    assert not (root / "*").exists()
    assert not (root / "sub*").exists()


async def test_async_storage_pipeline_offloads_backend_cache_miss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AsyncStoragePipeline._backend_async offloads cache misses off the event loop via async_."""
    offloaded: list[str] = []
    real_async = storage_pipeline.async_

    def _tracking_async(func: Any) -> Any:
        offloaded.append(getattr(func, "__name__", repr(func)))
        return real_async(func)

    monkeypatch.setattr(storage_pipeline, "async_", _tracking_async)
    pipeline = AsyncStoragePipeline(registry=StorageRegistry())
    target = tmp_path / "payload.txt"
    target.write_bytes(b"abc")

    stream = await pipeline.stream_read_async(str(target))
    chunks = [chunk async for chunk in stream]
    assert b"".join(chunks) == b"abc"
    assert "_resolve_storage_backend" in offloaded
