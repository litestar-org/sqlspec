"""ADK memory search matches %, _, and the escape character literally on embedded engines."""

import importlib.util
from contextlib import contextmanager
from datetime import UTC, datetime
from inspect import isawaitable
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from sqlspec.extensions.adk import StoredMemory


def _memory(text: str, event_id: str) -> StoredMemory:
    now = datetime.now(UTC)
    return StoredMemory(
        id=str(uuid4()),
        session_id="s1",
        app_name="app",
        user_id="u1",
        scope="user",
        event_id=event_id,
        author="user",
        timestamp=now,
        content_json={"text": text},
        content_text=text,
        metadata_json=None,
        inserted_at=now,
        embedding=None,
    )


def _store(engine: str, tmp_path: Path) -> tuple[Any, Any]:
    if engine == "sqlite":
        from sqlspec.adapters.sqlite import SqliteConfig
        from sqlspec.adapters.sqlite.adk import SqliteADKMemoryStore

        config: Any = SqliteConfig(connection_config={"database": str(tmp_path / "memory.db")})
        return config, SqliteADKMemoryStore(config)
    if engine == "aiosqlite":
        from sqlspec.adapters.aiosqlite import AiosqliteConfig
        from sqlspec.adapters.aiosqlite.adk import AiosqliteADKMemoryStore

        config = AiosqliteConfig(connection_config={"database": str(tmp_path / "memory.db")})
        return config, AiosqliteADKMemoryStore(config)
    if engine == "duckdb":
        from sqlspec.adapters.duckdb import DuckDBConfig
        from sqlspec.adapters.duckdb.adk import DuckDBADKMemoryStore

        config = DuckDBConfig(connection_config={"database": str(tmp_path / "memory.duckdb")})
        return config, DuckDBADKMemoryStore(config)
    if importlib.util.find_spec("adbc_driver_sqlite") is None:
        pytest.skip("adbc_driver_sqlite is not installed")
    from sqlspec.adapters.adbc import AdbcConfig
    from sqlspec.adapters.adbc.adk import AdbcADKMemoryStore

    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": str(tmp_path / "memory.db")})
    return config, AdbcADKMemoryStore(config)


async def _call(result: Any) -> Any:
    return await result if isawaitable(result) else result


@pytest.mark.parametrize("engine", ["sqlite", "aiosqlite", "duckdb", "adbc_sqlite"])
@pytest.mark.parametrize(("query", "expected"), [("100%", ["evt-pct"]), ("a_b", ["evt-us"]), ("!", ["evt-bang"])])
async def test_memory_search_matches_wildcards_literally(
    engine: str, query: str, expected: list[str], tmp_path: Path
) -> None:
    """Simple ADK memory search matches %, _, and ! literally on embedded engines."""
    config, store = _store(engine, tmp_path)
    try:
        await _call(store.create_tables())
        await _call(
            store.insert_memory_entries([
                _memory("100% done", "evt-pct"),
                _memory("100 percent done", "evt-plain"),
                _memory("a_b value", "evt-us"),
                _memory("axb value", "evt-x"),
                _memory("wow! value", "evt-bang"),
            ])
        )
        results = await _call(store.search_entries(query=query, app_name="app", user_id="u1"))
        assert sorted(row["event_id"] for row in results) == expected
    finally:
        await _call(config.close_pool())


@pytest.mark.parametrize(
    ("driver_name", "uri", "query", "expected_clause", "expected_param"),
    [
        ("snowflake", "snowflake://test", " 100%_!x ", "content_text ILIKE ? ESCAPE '!'", "%100!%!_!!x%"),
        ("bigquery", "bigquery://project/dataset", "100%_\\x", "content_text LIKE ?", "%100\\%\\_\\\\x%"),
    ],
)
def test_adbc_memory_search_escapes_wildcards_per_dialect(
    monkeypatch: pytest.MonkeyPatch, driver_name: str, uri: str, query: str, expected_clause: str, expected_param: str
) -> None:
    """ADBC memory search uses dialect-appropriate LIKE escaping for Snowflake and BigQuery."""
    from sqlspec.adapters.adbc import AdbcConfig
    from sqlspec.adapters.adbc.adk import AdbcADKMemoryStore

    config = AdbcConfig(connection_config={"driver_name": driver_name, "uri": uri})
    store = AdbcADKMemoryStore(config)
    executed: list[tuple[str, tuple[Any, ...]]] = []

    cursor = MagicMock()
    cursor.fetchall.return_value = []

    def _capture_execute(sql: str, params: tuple[Any, ...]) -> None:
        executed.append((sql, params))

    cursor.execute.side_effect = _capture_execute
    conn = MagicMock()
    conn.cursor.return_value = cursor

    @contextmanager
    def _fake_connection(_self: Any, *_args: Any, **_kwargs: Any) -> Any:
        yield conn

    monkeypatch.setattr(AdbcConfig, "provide_connection", _fake_connection)
    store.search_entries(query=query, app_name="app", user_id="u1", limit=5)

    sql, params = executed[-1]
    assert expected_clause in sql
    if driver_name == "bigquery":
        assert "ESCAPE" not in sql
    assert params[-2:] == (expected_param, 5)
