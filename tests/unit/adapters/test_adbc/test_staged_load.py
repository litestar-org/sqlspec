"""Staged and upsert bulk loads through the ADBC sqlite and duckdb drivers."""

import importlib.util
import uuid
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


@pytest.fixture
def duckdb_adbc_session(tmp_path: Path) -> "Iterator[Any]":
    if importlib.util.find_spec("adbc_driver_duckdb") is None:
        pytest.skip("adbc_driver_duckdb is not installed")
    config = AdbcConfig(
        connection_config={"driver_name": "adbc_driver_duckdb", "uri": str(tmp_path / "duckdb_chunk.db")}
    )
    try:
        with config.provide_session() as session:
            yield session
    finally:
        config.close_pool()


def _large_typed_arrow_source(*, row_count: int, as_reader: bool) -> "tuple[Any, pa.Table]":
    uids = [str(uuid.UUID(int=idx + 1)) for idx in range(row_count)]
    payloads = [f'{{"idx": {idx}}}' for idx in range(row_count)]
    table = pa.table({"id": list(range(row_count)), "uid": uids, "payload": payloads})
    if as_reader:
        return pa.RecordBatchReader.from_batches(table.schema, table.to_batches()), table
    return table, table


@pytest.mark.parametrize("as_reader", [False, True], ids=["table", "reader"])
@pytest.mark.parametrize(
    ("load_options", "prepopulate"),
    [
        ({}, False),
        ({"stage_table": True, "type_casts": {"uid": "UUID", "payload": "JSON"}}, False),
        ({"stage_table": True, "overwrite": True, "type_casts": {"uid": "UUID", "payload": "JSON"}}, True),
    ],
    ids=["plain", "staged", "staged_overwrite"],
)
def test_duckdb_large_arrow_ingest_with_type_casting(
    duckdb_adbc_session: Any, as_reader: bool, load_options: "dict[str, Any]", prepopulate: bool
) -> None:
    """Real DuckDB ADBC ingests > 2,048 rows with VARCHAR -> UUID/JSON casting across plain and staged loads."""
    row_count = 3000
    duckdb_adbc_session.execute("CREATE TABLE typed_items (id INTEGER, uid UUID, payload JSON)")
    if prepopulate:
        duckdb_adbc_session.execute(
            "INSERT INTO typed_items (id, uid, payload) VALUES (-1, '00000000-0000-0000-0000-000000000000', '{}')"
        )
    source, table = _large_typed_arrow_source(row_count=row_count, as_reader=as_reader)

    job = duckdb_adbc_session.load_from_arrow("typed_items", source, **load_options)

    assert duckdb_adbc_session.select_value("SELECT COUNT(*) FROM typed_items") == row_count
    assert duckdb_adbc_session.select_value("SELECT MIN(id) FROM typed_items") == 0
    last_row = duckdb_adbc_session.select_one(
        "SELECT CAST(uid AS VARCHAR) AS uid_text, json_extract_string(payload, '$.idx') AS idx_val "
        "FROM typed_items WHERE id = 2999"
    )
    assert last_row == {"uid_text": str(uuid.UUID(int=row_count)), "idx_val": "2999"}
    assert _table_names(duckdb_adbc_session, "duckdb") == ["typed_items"]
    if not as_reader and not load_options:
        assert job.telemetry["rows_processed"] == row_count
        assert job.telemetry["bytes_processed"] == table.nbytes


@pytest.mark.parametrize("as_reader", [False, True], ids=["table", "reader"])
def test_duckdb_large_arrow_plain_overwrite_preserves_all_chunks(duckdb_adbc_session: Any, as_reader: bool) -> None:
    """Plain overwrite=True on DuckDB replaces the target in one adbc_ingest call and retains all > 2,048 rows."""
    row_count = 3000
    duckdb_adbc_session.execute("CREATE TABLE overwrite_items (id INTEGER, uid VARCHAR, payload VARCHAR)")
    duckdb_adbc_session.execute("INSERT INTO overwrite_items (id, uid, payload) VALUES (-1, 'stale', 'stale')")
    source, _table = _large_typed_arrow_source(row_count=row_count, as_reader=as_reader)

    duckdb_adbc_session.load_from_arrow("overwrite_items", source, overwrite=True)

    assert duckdb_adbc_session.select_value("SELECT COUNT(*) FROM overwrite_items") == row_count
    assert duckdb_adbc_session.select_value("SELECT MIN(id) FROM overwrite_items") == 0
    assert duckdb_adbc_session.select_value("SELECT MAX(id) FROM overwrite_items") == row_count - 1
