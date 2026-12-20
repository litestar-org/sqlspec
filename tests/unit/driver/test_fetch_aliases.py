"""Tests for the fetch method compatibility aliases on real sync and async drivers."""

import inspect
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import attrs
import msgspec
import pydantic
import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.typing import PYARROW_INSTALLED

_ALIAS_PAIRS = (
    ("fetch", "select"),
    ("fetch_one", "select_one"),
    ("fetch_one_or_none", "select_one_or_none"),
    ("fetch_value", "select_value"),
    ("fetch_value_or_none", "select_value_or_none"),
    ("fetch_to_arrow", "select_to_arrow"),
    ("fetch_stream", "select_stream"),
    ("fetch_with_total", "select_with_total"),
)


@pytest.fixture(params=("sync", "async"))
async def arrow_session(request: pytest.FixtureRequest) -> AsyncGenerator[Any, None]:
    """Provide a real in-memory SQLite or aiosqlite session."""
    config: Any = (
        SqliteConfig(connection_config={"database": ":memory:"})
        if request.param == "sync"
        else AiosqliteConfig(connection_config={"database": ":memory:"})
    )
    try:
        async with AsyncExitStack() as stack:
            context = config.provide_session()
            session = (
                stack.enter_context(context) if request.param == "sync" else await stack.enter_async_context(context)
            )
            yield session
    finally:
        closed = config.close_pool()
        if inspect.isawaitable(closed):
            await closed


@pytest.mark.anyio
@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("method", ("select_to_arrow", "fetch_to_arrow"))
@pytest.mark.parametrize("return_format", ("table", "batch", "reader"))
@pytest.mark.parametrize("use_schema", (False, True))
async def test_empty_arrow_query_keeps_projection(
    arrow_session: Any, method: str, return_format: str, use_schema: bool
) -> None:
    """Empty Arrow queries preserve projected column names and explicit Arrow schemas."""
    import pyarrow as pa

    schema = pa.schema((("id", pa.int64()), ("name", pa.string()))) if use_schema else None
    result = getattr(arrow_session, method)(
        "SELECT 1 AS id, 'Ada' AS name WHERE 1 = 0", return_format=return_format, arrow_schema=schema
    )
    if inspect.isawaitable(result):
        result = await result
    data = result.get_data()
    expected = schema if use_schema else pa.schema([("id", pa.null()), ("name", pa.null())])

    assert data.schema == expected
    if return_format == "reader":
        data = data.read_all()
    assert data.num_rows == 0


@pytest.mark.anyio
@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("format_hint", ("parquet", "arrow-ipc", "csv"))
@pytest.mark.parametrize("return_format", ("table", "batch", "reader"))
async def test_empty_arrow_storage_keeps_projection(
    arrow_session: Any, tmp_path: Path, format_hint: Literal["parquet", "arrow-ipc", "csv"], return_format: str
) -> None:
    """Empty select_to_storage exports retain projected columns across formats."""
    from sqlspec.storage._arrow_payload import decode_arrow_payload
    from sqlspec.storage.backends.local import LocalStore

    path = tmp_path / f"empty.{format_hint}"
    job = arrow_session.select_to_storage(
        "SELECT 1 AS id, 'Ada' AS name WHERE 1 = 0", path, format_hint=format_hint, return_format=return_format
    )
    if inspect.isawaitable(job):
        job = await job
    payload = LocalStore(str(tmp_path)).read_bytes_sync(path.name)
    table = decode_arrow_payload(payload, format_hint)

    assert table.column_names == ["id", "name"]
    assert table.num_rows == 0


@pytest.mark.parametrize("base", (SyncDriverAdapterBase, AsyncDriverAdapterBase), ids=("sync", "async"))
@pytest.mark.parametrize(("alias_name", "target_name"), _ALIAS_PAIRS)
def test_fetch_alias_matches_select_signature(base: type[Any], alias_name: str, target_name: str) -> None:
    """Every fetch* compatibility alias matches its select* counterpart signature."""
    alias = getattr(base, alias_name)
    target = getattr(base, target_name)

    assert callable(alias)
    assert inspect.signature(alias).parameters == inspect.signature(target).parameters


class _FetchMsgspecUser(msgspec.Struct):
    id: int
    name: str


class _FetchPydanticUser(pydantic.BaseModel):
    id: int
    name: str


@dataclass
class _FetchDataclassUser:
    id: int
    name: str


@attrs.define
class _FetchAttrsUser:
    id: int
    name: str


_FETCH_SCHEMA_MAP: dict[str, type[Any]] = {
    "msgspec": _FetchMsgspecUser,
    "pydantic": _FetchPydanticUser,
    "dataclass": _FetchDataclassUser,
    "attrs": _FetchAttrsUser,
}


def test_sync_fetch_aliases_match_select_methods_on_sqlite() -> None:
    """All sync fetch* aliases return results identical to select* against a real SQLite table."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            driver.execute_many("INSERT INTO users (id, name) VALUES (?, ?)", [(1, "Ada"), (2, "Lin"), (3, "Grace")])

            assert driver.fetch("SELECT id, name FROM users ORDER BY id") == driver.select(
                "SELECT id, name FROM users ORDER BY id"
            )
            assert driver.fetch_one("SELECT id, name FROM users WHERE id = ?", 1) == driver.select_one(
                "SELECT id, name FROM users WHERE id = ?", 1
            )
            assert driver.fetch_one_or_none("SELECT id, name FROM users WHERE id = ?", 2) == driver.select_one_or_none(
                "SELECT id, name FROM users WHERE id = ?", 2
            )
            assert driver.fetch_one_or_none("SELECT id, name FROM users WHERE id = ?", 999) is None
            assert driver.fetch_value("SELECT COUNT(*) FROM users") == 3
            assert driver.fetch_value("SELECT id FROM users WHERE id = ?", 2, value_type=str) == "2"
            assert driver.fetch_value_or_none("SELECT name FROM users WHERE id = ?", 1) == "Ada"
            assert driver.fetch_value_or_none("SELECT name FROM users WHERE id = ?", 999) is None

            rows, total = driver.fetch_with_total("SELECT id, name FROM users ORDER BY id LIMIT 2")
            expected_rows, expected_total = driver.select_with_total("SELECT id, name FROM users ORDER BY id LIMIT 2")
            assert rows == expected_rows
            assert total == expected_total == 3

            stream_rows = list(driver.fetch_stream("SELECT id, name FROM users ORDER BY id", chunk_size=2))
            select_stream_rows = list(driver.select_stream("SELECT id, name FROM users ORDER BY id", chunk_size=2))
            assert stream_rows == select_stream_rows

            if PYARROW_INSTALLED:
                fetched_arrow = driver.fetch_to_arrow("SELECT id, name FROM users ORDER BY id").get_data()
                selected_arrow = driver.select_to_arrow("SELECT id, name FROM users ORDER BY id").get_data()
                assert fetched_arrow.equals(selected_arrow)
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_async_fetch_aliases_match_select_methods_on_aiosqlite() -> None:
    """All async fetch* aliases return results identical to select* against a real aiosqlite table."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        async with config.provide_session() as driver:
            await driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            await driver.execute_many(
                "INSERT INTO users (id, name) VALUES (?, ?)", [(1, "Ada"), (2, "Lin"), (3, "Grace")]
            )

            assert await driver.fetch("SELECT id, name FROM users ORDER BY id") == await driver.select(
                "SELECT id, name FROM users ORDER BY id"
            )
            assert await driver.fetch_one("SELECT id, name FROM users WHERE id = ?", 1) == await driver.select_one(
                "SELECT id, name FROM users WHERE id = ?", 1
            )
            assert await driver.fetch_one_or_none(
                "SELECT id, name FROM users WHERE id = ?", 2
            ) == await driver.select_one_or_none("SELECT id, name FROM users WHERE id = ?", 2)
            assert await driver.fetch_one_or_none("SELECT id, name FROM users WHERE id = ?", 999) is None
            assert await driver.fetch_value("SELECT COUNT(*) FROM users") == 3
            assert await driver.fetch_value("SELECT id FROM users WHERE id = ?", 2, value_type=str) == "2"
            assert await driver.fetch_value_or_none("SELECT name FROM users WHERE id = ?", 1) == "Ada"
            assert await driver.fetch_value_or_none("SELECT name FROM users WHERE id = ?", 999) is None

            rows, total = await driver.fetch_with_total("SELECT id, name FROM users ORDER BY id LIMIT 2")
            expected_rows, expected_total = await driver.select_with_total(
                "SELECT id, name FROM users ORDER BY id LIMIT 2"
            )
            assert rows == expected_rows
            assert total == expected_total == 3

            stream = driver.fetch_stream("SELECT id, name FROM users ORDER BY id", chunk_size=2)
            assert not inspect.isawaitable(stream)
            stream_rows = [row async for row in stream]
            select_stream_rows = [
                row async for row in driver.select_stream("SELECT id, name FROM users ORDER BY id", chunk_size=2)
            ]
            assert stream_rows == select_stream_rows

            if PYARROW_INSTALLED:
                fetched_arrow = (await driver.fetch_to_arrow("SELECT id, name FROM users ORDER BY id")).get_data()
                selected_arrow = (await driver.select_to_arrow("SELECT id, name FROM users ORDER BY id")).get_data()
                assert fetched_arrow.equals(selected_arrow)
    finally:
        await config.close_pool()


@pytest.mark.parametrize("library", ["msgspec", "pydantic", "dataclass", "attrs"])
def test_sync_fetch_aliases_warm_schema_parity(library: str) -> None:
    """Sync fetch aliases preserve schema hydration parity across warm cache hits."""
    schema_type = _FETCH_SCHEMA_MAP[library]
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE alias_users (id INTEGER PRIMARY KEY, name TEXT)")
            driver.execute("INSERT INTO alias_users (id, name) VALUES (1, 'Ada'), (2, 'Lin')")
            sql_all = "SELECT id, name FROM alias_users ORDER BY id"
            sql_one = "SELECT id, name FROM alias_users WHERE id = ?"
            assert driver.select(sql_all, schema_type=schema_type) == driver.fetch(sql_all, schema_type=schema_type)
            assert driver.select_one(sql_one, 1, schema_type=schema_type) == driver.fetch_one(
                sql_one, 1, schema_type=schema_type
            )
            assert driver.select_one_or_none(sql_one, 2, schema_type=schema_type) == driver.fetch_one_or_none(
                sql_one, 2, schema_type=schema_type
            )
    finally:
        config.close_pool()


@pytest.mark.anyio
@pytest.mark.parametrize("library", ["msgspec", "pydantic", "dataclass", "attrs"])
async def test_async_fetch_aliases_warm_schema_parity(library: str) -> None:
    """Async fetch aliases preserve schema hydration parity across warm cache hits."""
    schema_type = _FETCH_SCHEMA_MAP[library]
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        async with config.provide_session() as driver:
            await driver.execute("CREATE TABLE alias_users (id INTEGER PRIMARY KEY, name TEXT)")
            await driver.execute("INSERT INTO alias_users (id, name) VALUES (1, 'Ada'), (2, 'Lin')")
            sql_all = "SELECT id, name FROM alias_users ORDER BY id"
            sql_one = "SELECT id, name FROM alias_users WHERE id = ?"
            assert await driver.select(sql_all, schema_type=schema_type) == await driver.fetch(
                sql_all, schema_type=schema_type
            )
            assert await driver.select_one(sql_one, 1, schema_type=schema_type) == await driver.fetch_one(
                sql_one, 1, schema_type=schema_type
            )
            assert await driver.select_one_or_none(
                sql_one, 2, schema_type=schema_type
            ) == await driver.fetch_one_or_none(sql_one, 2, schema_type=schema_type)
    finally:
        await config.close_pool()
