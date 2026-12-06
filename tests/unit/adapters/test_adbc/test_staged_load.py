"""Staged and upsert bulk loads through the ADBC sqlite and duckdb drivers."""

import importlib.util
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqlspec.adapters.adbc import AdbcConfig

_DRIVERS = {"sqlite": "adbc_driver_sqlite", "duckdb": "adbc_driver_duckdb"}


@pytest.fixture(params=["sqlite", "duckdb"])
def adbc_session(request: pytest.FixtureRequest, tmp_path: Path) -> "Iterator[tuple[Any, str]]":
    driver_name = _DRIVERS[request.param]
    if importlib.util.find_spec(driver_name) is None:
        pytest.skip(f"{driver_name} is not installed")
    config = AdbcConfig(connection_config={"driver_name": driver_name, "uri": str(tmp_path / "staged.db")})
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name VARCHAR(32))")
            yield session, request.param
    finally:
        config.close_pool()


def _rows(session: Any) -> "list[tuple[int, str]]":
    return [(row["id"], row["name"]) for row in session.select("SELECT id, name FROM t ORDER BY id")]


def _table_names(session: Any, dialect: str) -> "list[str]":
    if dialect == "sqlite":
        sql = (
            "SELECT name FROM sqlite_master WHERE type = 'table' "
            "UNION ALL SELECT name FROM temp.sqlite_master WHERE type = 'table'"
        )
    else:
        sql = "SELECT table_name AS name FROM duckdb_tables()"
    return [row["name"] for row in session.select(sql)]


def test_stage_table_load_reaches_target(adbc_session: "tuple[Any, str]") -> None:
    session, _ = adbc_session
    table = pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})

    session.load_from_arrow("t", table, stage_table=True)

    assert _rows(session) == [(1, "a"), (2, "b"), (3, "c")]


def test_conflict_keys_load_upserts_into_target(adbc_session: "tuple[Any, str]") -> None:
    session, _ = adbc_session
    session.execute("INSERT INTO t (id, name) VALUES (1, 'old'), (2, 'keep')")
    table = pa.table({"id": [1, 3], "name": ["new", "added"]})

    session.load_from_arrow("t", table, conflict_keys=["id"])

    assert _rows(session) == [(1, "new"), (2, "keep"), (3, "added")]


def test_staged_load_leaves_no_stage_table(adbc_session: "tuple[Any, str]") -> None:
    session, dialect = adbc_session
    table = pa.table({"id": [1, 2], "name": ["a", "b"]})

    session.load_from_arrow("t", table, stage_table=True)

    assert _table_names(session, dialect) == ["t"]


def test_drop_indexes_load_without_stage_reaches_target(adbc_session: "tuple[Any, str]") -> None:
    session, dialect = adbc_session
    table = pa.table({"id": [1, 2], "name": ["a", "b"]})

    session.load_from_arrow("t", table, drop_indexes=True)

    assert _rows(session) == [(1, "a"), (2, "b")]
    assert _table_names(session, dialect) == ["t"]


def _parquet_shard(tmp_path: Path) -> str:
    path = tmp_path / "shard.parquet"
    pq.write_table(pa.table({"id": [1, 3], "name": ["new", "added"]}), path)
    return str(path)


@pytest.mark.parametrize("options", [{"stage_table": True}, {"conflict_keys": ["id"]}], ids=["stage", "upsert"])
def test_records_staged_load_reaches_target(adbc_session: "tuple[Any, str]", options: "dict[str, Any]") -> None:
    session, dialect = adbc_session
    session.execute("INSERT INTO t (id, name) VALUES (2, 'keep')")

    job = session.load_from_records("t", [{"id": 1, "name": "new"}, {"id": 3, "name": "added"}], **options)

    assert job.telemetry["rows_processed"] == 2
    assert _rows(session) == [(1, "new"), (2, "keep"), (3, "added")]
    assert _table_names(session, dialect) == ["t"]


@pytest.mark.parametrize("options", [{"stage_table": True}, {"conflict_keys": ["id"]}], ids=["stage", "upsert"])
def test_storage_staged_load_reaches_target(
    adbc_session: "tuple[Any, str]", tmp_path: Path, options: "dict[str, Any]"
) -> None:
    session, dialect = adbc_session
    session.execute("INSERT INTO t (id, name) VALUES (2, 'keep')")

    session.load_from_storage("t", _parquet_shard(tmp_path), file_format="parquet", **options)

    assert _rows(session) == [(1, "new"), (2, "keep"), (3, "added")]
    assert _table_names(session, dialect) == ["t"]


def test_schema_qualified_staged_load_leaves_no_stage_table(adbc_session: "tuple[Any, str]") -> None:
    session, dialect = adbc_session

    session.load_from_arrow("main.t", pa.table({"id": [1, 2], "name": ["a", "b"]}), stage_table=True)

    assert _rows(session) == [(1, "a"), (2, "b")]
    assert _table_names(session, dialect) == ["t"]


def test_quoted_dotted_table_staged_load_reaches_target(adbc_session: "tuple[Any, str]") -> None:
    session, dialect = adbc_session
    session.execute('CREATE TABLE "my.table" (id INTEGER PRIMARY KEY, name VARCHAR(32))')

    session.load_from_arrow('"my.table"', pa.table({"id": [1, 2], "name": ["a", "b"]}), stage_table=True)

    rows = [(row["id"], row["name"]) for row in session.select('SELECT id, name FROM "my.table" ORDER BY id')]
    assert rows == [(1, "a"), (2, "b")]
    assert sorted(_table_names(session, dialect)) == ["my.table", "t"]


@pytest.mark.parametrize(
    "options", [{"stage_table": False, "conflict_keys": ["id"]}, {"stage_table": "   "}], ids=["stage_false", "blank"]
)
def test_disabled_stage_load_writes_main_target_without_temp_shadow(
    adbc_session: "tuple[Any, str]", options: "dict[str, Any]"
) -> None:
    session, dialect = adbc_session

    session.load_from_arrow("t", pa.table({"id": [1, 2], "name": ["a", "b"]}), **options)

    rows = [(row["id"], row["name"]) for row in session.select("SELECT id, name FROM main.t ORDER BY id")]
    assert rows == [(1, "a"), (2, "b")]
    assert _table_names(session, dialect) == ["t"]


def test_qualified_plain_load_reaches_target(adbc_session: "tuple[Any, str]") -> None:
    session, dialect = adbc_session

    session.load_from_arrow("main.t", pa.table({"id": [1, 2], "name": ["a", "b"]}))

    assert _rows(session) == [(1, "a"), (2, "b")]
    assert _table_names(session, dialect) == ["t"]
