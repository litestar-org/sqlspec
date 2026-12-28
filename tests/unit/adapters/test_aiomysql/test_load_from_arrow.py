"""Aiomysql load_from_arrow ingest paths (LOAD DATA LOCAL INFILE and executemany)."""

import asyncio
from pathlib import Path
from typing import Any, Self, cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqlspec.adapters.aiomysql.config import AiomysqlConfig
from sqlspec.adapters.aiomysql.driver import AiomysqlDriver

_CAPS: dict[str, Any] = {
    "arrow_export_enabled": True,
    "arrow_import_enabled": True,
    "parquet_export_enabled": False,
    "parquet_import_enabled": False,
    "partition_strategies": [],
}


class _FakeCursor:
    def __init__(self) -> None:
        self.execute_calls: list[str] = []
        self.execute_parameters: list[Any] = []
        self.executemany_calls: list[tuple[str, list[Any]]] = []
        self.loaded_payload: bytes | None = None
        self.rowcount = 0

    async def execute(self, sql: str, parameters: Any = None) -> None:
        self.execute_calls.append(sql)
        self.execute_parameters.append(parameters)
        if sql.startswith("LOAD DATA"):
            self.loaded_payload = await asyncio.to_thread(Path(parameters[0]).read_bytes)

    async def executemany(self, sql: str, params: Any) -> None:
        self.executemany_calls.append((sql, [tuple(row) for row in params]))

    async def close(self) -> None:
        pass


class _FakeConnection:
    def __init__(self) -> None:
        self._cursor = _FakeCursor()

    async def cursor(self, *_args: Any, **_kwargs: Any) -> _FakeCursor:
        return self._cursor


def _make_driver(connection: _FakeConnection, *, enable_local_infile: bool) -> AiomysqlDriver:
    config = AiomysqlConfig(
        connection_config={"local_infile": True},
        driver_features={} if enable_local_infile else {"enable_local_infile_bulk_load": False},
    )
    return AiomysqlDriver(
        connection=cast("Any", connection), driver_features={**config.driver_features, "storage_capabilities": _CAPS}
    )


async def test_load_from_arrow_local_infile_writes_tsv_and_loads() -> None:
    conn = _FakeConnection()
    driver = _make_driver(conn, enable_local_infile=True)

    job = await driver.load_from_arrow("orders", pa.table({"id": [1, 2], "name": ["a", "b"]}))

    assert job.telemetry["rows_processed"] == 2
    assert conn._cursor.loaded_payload == b"1\ta\n2\tb\n"
    assert conn._cursor.execute_calls[0].startswith("LOAD DATA LOCAL INFILE")
    assert conn._cursor.executemany_calls == []


async def test_load_from_arrow_explicit_bulk_disable_uses_executemany() -> None:
    conn = _FakeConnection()
    driver = _make_driver(conn, enable_local_infile=False)

    job = await driver.load_from_arrow("orders", pa.table({"id": [1, 2], "name": ["a", "b"]}))

    assert job.telemetry["rows_processed"] == 2
    assert conn._cursor.execute_calls == []
    insert_sql, rows = conn._cursor.executemany_calls[0]
    assert insert_sql.startswith("INSERT INTO")
    assert rows == [(1, "a"), (2, "b")]


async def test_load_from_arrow_overwrite_truncates_first() -> None:
    conn = _FakeConnection()
    driver = _make_driver(conn, enable_local_infile=True)

    await driver.load_from_arrow("orders", pa.table({"id": [1]}), overwrite=True)

    assert conn._cursor.execute_calls[0] == "TRUNCATE TABLE `orders`"
    assert any(sql.startswith("LOAD DATA") for sql in conn._cursor.execute_calls)


async def test_load_from_storage_reads_parquet_and_delegates(tmp_path: Path) -> None:
    parquet_path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"id": [1, 2], "name": ["a", "b"]}), parquet_path)
    conn = _FakeConnection()
    driver = _make_driver(conn, enable_local_infile=False)

    job = await driver.load_from_storage("orders", str(parquet_path), file_format="parquet")

    assert job.telemetry["rows_processed"] == 2
    insert_sql, rows = conn._cursor.executemany_calls[0]
    assert insert_sql.startswith("INSERT INTO")
    assert rows == [(1, "a"), (2, "b")]


async def test_load_from_arrow_binds_the_infile_path_as_a_parameter() -> None:
    """The temp file name must travel as a bound parameter, never inside the SQL text."""
    conn = _FakeConnection()
    config = AiomysqlConfig(connection_config={"local_infile": True})
    driver = AiomysqlDriver(
        connection=cast("Any", conn), driver_features={**config.driver_features, "storage_capabilities": _CAPS}
    )

    await driver.load_from_arrow("orders", pa.table({"id": [1], "name": ["a"]}))

    statement = conn._cursor.execute_calls[0]
    parameters = conn._cursor.execute_parameters[0]
    assert "LOAD DATA LOCAL INFILE %s INTO TABLE" in statement
    assert parameters[0].endswith(".tsv")
    assert parameters[0] not in statement


async def test_load_from_arrow_percent_in_column_escapes_pyformat() -> None:
    """Percent signs in table or column identifiers must be escaped for pyformat."""
    conn = _FakeConnection()
    driver = _make_driver(conn, enable_local_infile=True)

    job = await driver.load_from_arrow("orders", pa.table({"discount%rate": [1, 2]}))

    assert job.telemetry["rows_processed"] == 2
    assert "(`discount%%rate`)" in conn._cursor.execute_calls[0]


async def test_load_from_arrow_executemany_fallback_escapes_percent_identifiers() -> None:
    """The executemany fallback path escapes literal percent characters in table and column names."""
    conn = _FakeConnection()
    driver = _make_driver(conn, enable_local_infile=False)

    await driver.load_from_arrow("pct%orders", pa.table({"discount%rate": [1, 2]}))

    insert_sql, rows = conn._cursor.executemany_calls[0]
    assert "`pct%%orders`" in insert_sql
    assert "`discount%%rate`" in insert_sql
    assert rows == [(1,), (2,)]


async def test_load_from_arrow_cancelled_writer_cleans_up_tempfile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancelling during temp-file creation waits for the worker thread and unlinks the file."""
    import os
    import tempfile
    from threading import Event

    started = Event()
    release = Event()
    finished = Event()
    created_paths: list[Path] = []
    original_fdopen = os.fdopen
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))

    def _blocking_fdopen(fd: int, *args: Any, **kwargs: Any) -> Any:
        file_obj = original_fdopen(fd, *args, **kwargs)
        created_paths.extend(tmp_path.glob("*.tsv"))

        class _SlowWriter:
            def __enter__(self) -> Self:
                return self

            def __exit__(self, *exc_info: Any) -> None:
                try:
                    file_obj.close()
                finally:
                    finished.set()

            def write(self, data: bytes) -> int:
                written = int(file_obj.write(data))
                file_obj.flush()
                started.set()
                release.wait(timeout=5)
                return written

        return _SlowWriter()

    monkeypatch.setattr(os, "fdopen", _blocking_fdopen)
    conn = _FakeConnection()
    driver = _make_driver(conn, enable_local_infile=True)
    task = asyncio.create_task(driver.load_from_arrow("orders", pa.table({"id": [1]})))
    try:
        assert await asyncio.to_thread(started.wait, 5)
        task.cancel()
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(task), timeout=5)
        assert await asyncio.to_thread(finished.wait, 5)
        assert await asyncio.to_thread(lambda: list(tmp_path.glob("*.tsv"))) == []
        assert conn._cursor.execute_calls == []
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
