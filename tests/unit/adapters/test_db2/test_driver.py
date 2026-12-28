"""Tests for the IBM Db2 sync and async drivers.

Every test runs in both driver modes through the ``db2_mode`` fixture.
"""

import importlib
from pathlib import Path
from typing import Any

import pytest

import sqlspec.adapters.db2._typing as db2_typing
from sqlspec.adapters.db2.core import create_mapped_exception, default_statement_config, resolve_column_names
from sqlspec.adapters.db2.data_dictionary import Db2AsyncDataDictionary, Db2SyncDataDictionary
from sqlspec.core import SQL
from sqlspec.driver import AsyncRowStream, SyncRowStream
from sqlspec.exceptions import (
    DataError,
    ForeignKeyViolationError,
    QueryTimeoutError,
    SQLParsingError,
    StorageCapabilityError,
    TransactionError,
    UniqueViolationError,
)
from tests.unit.adapters.test_db2._fakes import (
    DriverMode,
    FakeDb2Connection,
    FakeDb2Cursor,
    FakeDb2IntegrityError,
    db2_description,
    db2_error,
)

UNSAFE_SAVEPOINT_NAMES = ["1; DROP TABLE users", "sp-1", "sp 1", "", '"sp"']
DUPLICATE_KEY_TEXT = (
    "One or more values in the INSERT statement, UPDATE statement, or foreign key update caused by a DELETE "
    'statement are not valid because the primary key, unique constraint or unique index identified by "1" '
    'constrains table "DB2INST1.USERS" from having duplicate values for the index key.'
)


@pytest.mark.parametrize(
    ("rows", "expected"),
    [([(1, "Ada"), (2, "Grace")], [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]), ([], [])],
    ids=["rows", "empty"],
)
async def test_execute_maps_db2_row_formats(
    db2_mode: DriverMode, rows: list[tuple[int, str]], expected: list[dict[str, int | str]]
) -> None:
    """Driver maps ibm_db_dbi tuple rows to dictionaries keyed by column name."""
    cursor = FakeDb2Cursor(rows=rows, description=[("id",), ("name",)])
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    result = await db2_mode.call(driver.execute, "SELECT id, name FROM users")

    assert result.get_data() == expected
    assert result.column_names == ["id", "name"]
    assert len(cursor.executed) == 1
    assert cursor.closed is True


@pytest.mark.parametrize("bad_name", UNSAFE_SAVEPOINT_NAMES)
async def test_db2_savepoint_overrides_reject_unsafe_names(db2_mode: DriverMode, bad_name: str) -> None:
    """Savepoint operations must reject unsafe identifiers."""
    driver = db2_mode.driver(FakeDb2Connection())

    with pytest.raises(TransactionError):
        await db2_mode.call(driver.create_savepoint, bad_name)
    with pytest.raises(TransactionError):
        await db2_mode.call(driver.release_savepoint, bad_name)
    with pytest.raises(TransactionError):
        await db2_mode.call(driver.rollback_to_savepoint, bad_name)


async def test_db2_savepoint_overrides_accept_valid_name(db2_mode: DriverMode) -> None:
    """Valid savepoint names format proper Db2 savepoint statements."""
    cursor = FakeDb2Cursor()
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    await db2_mode.call(driver.create_savepoint, "sp1")
    await db2_mode.call(driver.release_savepoint, "sp1")
    await db2_mode.call(driver.rollback_to_savepoint, "sp1")

    assert [call[0] for call in cursor.executed] == [
        "SAVEPOINT sp1 ON ROLLBACK RETAIN CURSORS",
        "RELEASE SAVEPOINT sp1",
        "ROLLBACK TO SAVEPOINT sp1",
    ]


async def test_dispatch_execute_select_compiles_and_collects_rows(db2_mode: DriverMode) -> None:
    """SELECT statement execution compiles with qmark positional style and populates SQLResult."""
    cursor = FakeDb2Cursor(rows=[(1, "Ada")], description=[("id",), ("name",)])
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor), statement_config=default_statement_config)
    statement = SQL("SELECT id, name FROM users WHERE id = ?", 1, statement_config=default_statement_config)

    result = await db2_mode.call(driver.dispatch_execute, db2_mode.cursor(cursor), statement)

    assert cursor.executed == [("SELECT id, name FROM users WHERE id = ?", (1,))]
    assert result.selected_data == [(1, "Ada")]
    assert result.column_names == ["id", "name"]
    assert result.data_row_count == 1


async def test_dispatch_execute_dml_reports_rowcount(db2_mode: DriverMode) -> None:
    """DML execution reports the cursor's rowcount."""
    cursor = FakeDb2Cursor(rowcount=3)
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    result = await db2_mode.call(driver.execute, "UPDATE users SET name = ? WHERE id > ?", ("x", 1))

    assert result.rows_affected == 3
    assert cursor.executed == [("UPDATE users SET name = ? WHERE id > ?", ("x", 1))]


async def test_dispatch_execute_many_uses_executemany_and_rowcount(db2_mode: DriverMode) -> None:
    """execute_many delegates batch parameter sequences to cursor.executemany."""
    cursor = FakeDb2Cursor(rowcount=2)
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor), statement_config=default_statement_config)
    statement = SQL(
        "INSERT INTO users (id) VALUES (?)", [(1,), (2,)], statement_config=default_statement_config, is_many=True
    )

    result = await db2_mode.call(driver.dispatch_execute_many, db2_mode.cursor(cursor), statement)

    assert len(cursor.executed) == 1
    assert cursor.executed[0][0] == "INSERT INTO users (id) VALUES (?)"
    assert list(cursor.executed[0][1]) == [(1,), (2,)]
    assert result.rowcount_override == 2


async def test_dispatch_execute_script(db2_mode: DriverMode) -> None:
    """dispatch_execute_script splits and executes multi-statement scripts."""
    cursor = FakeDb2Cursor()
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor), statement_config=default_statement_config)
    statement = SQL(
        "CREATE TABLE t1 (id INT); CREATE TABLE t2 (id INT);", statement_config=default_statement_config, is_script=True
    )

    result = await db2_mode.call(driver.dispatch_execute_script, db2_mode.cursor(cursor), statement)

    assert result.is_script_result is True
    assert [call[0] for call in cursor.executed] == ["CREATE TABLE t1 (id INT)", "CREATE TABLE t2 (id INT)"]


async def test_dispatch_execute_script_slices_parameters_per_statement(db2_mode: DriverMode) -> None:
    """Multi-statement scripts slice positional parameters across statements by placeholder count."""
    cursor = FakeDb2Cursor()
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor), statement_config=default_statement_config)
    statement = SQL(
        "INSERT INTO t1 VALUES (?); DELETE FROM t2; INSERT INTO t1 VALUES (?, ?);",
        (10, 20, 30),
        statement_config=default_statement_config,
        is_script=True,
    )

    await db2_mode.call(driver.dispatch_execute_script, db2_mode.cursor(cursor), statement)

    assert cursor.executed == [
        ("INSERT INTO t1 VALUES (?)", (10,)),
        ("DELETE FROM t2", ()),
        ("INSERT INTO t1 VALUES (?, ?)", (20, 30)),
    ]


async def test_dispatch_select_stream(db2_mode: DriverMode) -> None:
    """dispatch_select_stream reads rows in fetchmany chunks and closes the cursor."""
    rows = [(1, "Ada"), (2, "Grace"), (3, "Margaret")]
    cursor = FakeDb2Cursor(rows=rows, description=[("id",), ("name",)])
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor), statement_config=default_statement_config)
    statement = SQL("SELECT id, name FROM users", statement_config=default_statement_config)

    stream = driver.dispatch_select_stream(statement, chunk_size=2)
    assert isinstance(stream, AsyncRowStream if db2_mode.is_async else SyncRowStream)

    result_rows = await db2_mode.collect(stream)

    assert result_rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}, {"id": 3, "name": "Margaret"}]
    assert cursor.closed is True


async def test_dispatch_select_stream_skips_non_queries(db2_mode: DriverMode) -> None:
    """Statements that return no rows get no native stream."""
    driver = db2_mode.driver(FakeDb2Connection(), statement_config=default_statement_config)
    statement = SQL("DELETE FROM users", statement_config=default_statement_config)

    assert driver.dispatch_select_stream(statement, chunk_size=2) is None


async def test_select_stream_maps_errors_and_closes_cursor(db2_mode: DriverMode) -> None:
    """A failing streamed query raises the mapped error and closes its cursor."""
    cursor = FakeDb2Cursor(error=db2_error(-204, "42704", '"APP.MISSING" is an undefined name.'))
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    with pytest.raises(SQLParsingError, match="undefined name"):
        await db2_mode.collect(driver.select_stream("SELECT id FROM missing", chunk_size=2))

    assert cursor.closed is True


async def test_exception_handler_maps_db2_error(db2_mode: DriverMode) -> None:
    """The exception handler translates Db2 driver errors into mapped SQLSpecError."""
    handler = db2_mode.exception_handler()
    fake_err = db2_error(-803, "23505", DUPLICATE_KEY_TEXT, cls=FakeDb2IntegrityError)

    async with db2_mode.enter(handler):
        raise fake_err

    assert isinstance(handler.pending_exception, UniqueViolationError)


@pytest.mark.parametrize(
    ("sqlcode", "sqlstate", "expected_cls"),
    [
        (-532, "23504", ForeignKeyViolationError),
        (-302, "22001", DataError),
        (-433, "22001", DataError),
        (-952, "57014", QueryTimeoutError),
    ],
)
def test_create_mapped_exception_maps_additional_sqlcodes(
    sqlcode: int, sqlstate: str, expected_cls: type[Exception]
) -> None:
    """Additional Db2 SQLCODEs (-532, -302, -433, -952) map to their specific exception classes."""
    err = db2_error(sqlcode, sqlstate, f"SQL0{abs(sqlcode)}N error")

    mapped = create_mapped_exception(err)

    assert isinstance(mapped, expected_cls)


async def test_driver_execute_raises_mapped_exception(db2_mode: DriverMode) -> None:
    """driver.execute translates database errors into mapped SQLSpecError."""
    cursor = FakeDb2Cursor(error=db2_error(-803, "23505", DUPLICATE_KEY_TEXT, cls=FakeDb2IntegrityError))
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    with pytest.raises(UniqueViolationError):
        await db2_mode.call(driver.execute, "INSERT INTO users VALUES (1)")


async def test_select_lowercases_implicit_uppercase_columns(db2_mode: DriverMode) -> None:
    """Names Db2 folded to uppercase surface as lowercase keys; quoted mixed case is kept."""
    cursor = FakeDb2Cursor(rows=[("S", 1, 2)], description=db2_description("schema_name", '"MixedCase"', "col_1"))
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    result = await db2_mode.call(driver.execute, 'SELECT schema_name, "MixedCase", col_1 FROM t')

    assert result.column_names == ["schema_name", "MixedCase", "col_1"]
    assert result.get_data() == [{"schema_name": "S", "MixedCase": 1, "col_1": 2}]


async def test_lowercase_column_names_can_be_disabled(db2_mode: DriverMode) -> None:
    """Disabling the feature keeps the names exactly as Db2 reports them."""
    cursor = FakeDb2Cursor(rows=[("S",)], description=db2_description("schema_name"))
    driver = db2_mode.driver(
        FakeDb2Connection(lambda: cursor), driver_features={"enable_lowercase_column_names": False}
    )

    assert await db2_mode.call(driver.select, "SELECT schema_name FROM t") == [{"SCHEMA_NAME": "S"}]


async def test_select_stream_lowercases_implicit_uppercase_columns(db2_mode: DriverMode) -> None:
    """Streamed rows use the same lowercase keys as eager results."""
    cursor = FakeDb2Cursor(rows=[(1, "Ada"), (2, "Grace")], description=db2_description("id", "name"))
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    rows = await db2_mode.collect(driver.select_stream("SELECT id, name FROM users", chunk_size=1))

    assert rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]


async def test_repeated_select_keeps_lowercase_columns_and_normalizes_list_params(db2_mode: DriverMode) -> None:
    """Re-executing a cached query normalizes list parameters to tuples and keeps lowercase keys."""
    executed_params: list[Any] = []

    def make_cursor() -> FakeDb2Cursor:
        return FakeDb2Cursor(rows=[(1,)], description=db2_description("schema_name"), rowcount=4)

    conn = FakeDb2Connection(make_cursor)
    driver = db2_mode.driver(conn)

    first = await db2_mode.call(driver.execute, "SELECT schema_name FROM t WHERE id = ?", [1])
    second = await db2_mode.call(driver.execute, "SELECT schema_name FROM t WHERE id = ?", [1])
    first_update = await db2_mode.call(driver.execute, "UPDATE t SET a = ? WHERE id = ?", [1, 2])
    second_update = await db2_mode.call(driver.execute, "UPDATE t SET a = ? WHERE id = ?", [1, 2])

    for cursor in conn.cursors:
        for _, params in cursor.executed:
            executed_params.append(params)

    assert first.get_data() == [{"schema_name": 1}]
    assert second.get_data() == [{"schema_name": 1}]
    assert (first_update.rows_affected, second_update.rows_affected) == (4, 4)
    assert all(isinstance(params, tuple) for params in executed_params)


def test_resolve_column_names_caps_cache_at_256_entries() -> None:
    """resolve_column_names evicts oldest entries when cache reaches 256 descriptions."""
    cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
    descriptions = [[(f"COL_{i}",)] for i in range(300)]
    for desc in descriptions:
        resolve_column_names(desc, cache, lowercase=True)

    assert len(cache) <= 256


async def test_driver_exposes_matching_data_dictionary(db2_mode: DriverMode) -> None:
    """Each driver exposes the data dictionary of its own mode, created once."""
    driver = db2_mode.driver(FakeDb2Connection())

    dictionary = driver.data_dictionary

    assert isinstance(dictionary, Db2AsyncDataDictionary if db2_mode.is_async else Db2SyncDataDictionary)
    assert driver.data_dictionary is dictionary


async def test_select_stream_inside_active_exception_block(db2_mode: DriverMode) -> None:
    """Consuming select_stream inside an active except block works cleanly without masking exceptions."""
    cursor = FakeDb2Cursor(rows=[(1, "Ada"), (2, "Grace")], description=[("id",), ("name",)])
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))

    try:
        raise ValueError("ambient error")
    except ValueError:
        rows = await db2_mode.collect(driver.select_stream("SELECT id, name FROM users", chunk_size=1))
        assert len(rows) == 2


def test_session_driver_type_resolution_is_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    """Db2SyncSessionContext caches driver class resolution and does not re-import module."""
    import_calls: list[str] = []
    original_import = importlib.import_module

    def _spy_import(name: str, *args: Any, **kwargs: Any) -> Any:
        import_calls.append(name)
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(importlib, "import_module", _spy_import)
    db2_typing._SYNC_DRIVER_CLS = None

    context = db2_typing.Db2SyncSessionContext(
        acquire_connection=FakeDb2Connection,
        release_connection=lambda *args, **kwargs: None,
        statement_config=default_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    with context:
        pass
    with context:
        pass

    db2_driver_imports = [c for c in import_calls if c == "sqlspec.adapters.db2.driver"]
    assert len(db2_driver_imports) == 1


async def test_db2_select_to_storage_writes_parquet(db2_mode: DriverMode, tmp_path: Path) -> None:
    """Db2 sync and async drivers stream query rows to Parquet via select_to_storage and enforce capabilities."""
    pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    config = db2_mode.config(connection_config={"database": "SAMPLE"})
    cursor = FakeDb2Cursor(rows=[(1,), (2,)], description=db2_description("A"))
    driver = config._prepare_driver(
        db2_mode.driver(FakeDb2Connection(lambda: cursor), driver_features=config.driver_features)
    )

    parquet_path = tmp_path / "db2_export.parquet"
    job = await db2_mode.call(
        driver.select_to_storage,
        "SELECT 1 AS a FROM SYSIBM.SYSDUMMY1",
        parquet_path,
        format_hint="parquet",
        batch_size=1,
    )
    assert job.telemetry["rows_processed"] == 2
    assert pq.read_table(parquet_path).to_pylist() == [{"a": 1}, {"a": 2}]
    assert cursor.closed is True

    disabled_driver = db2_mode.driver(
        FakeDb2Connection(), driver_features={"storage_capabilities": {"arrow_export_enabled": False}}
    )
    with pytest.raises(StorageCapabilityError):
        await db2_mode.call(disabled_driver.select_to_storage, "SELECT 1 FROM SYSIBM.SYSDUMMY1", parquet_path)


def test_db2_apply_driver_features_reuses_unchanged_statement_config() -> None:
    """apply_driver_features returns the original StatementConfig when defaults already match."""
    from sqlspec.adapters.db2.core import apply_driver_features

    updated, _ = apply_driver_features(default_statement_config, None)
    assert updated is default_statement_config


async def test_db2_migration_schema_helpers_under_active_exception_and_empty_row(db2_mode: DriverMode) -> None:
    """Migration schema helpers work inside an active except block and guard empty fetchone results."""
    cursor = FakeDb2Cursor(rows=[])
    driver = db2_mode.driver(FakeDb2Connection(lambda: cursor))
    try:
        raise ValueError("ambient error")
    except ValueError:
        await db2_mode.call(driver.set_migration_session_schema, "APP")
        assert driver._migration_schema_restore is None
        assert await db2_mode.call(driver.has_schema, "APP") is False
        driver._migration_schema_restore = "APP"
        await db2_mode.call(driver.reset_migration_session_schema)
        assert driver._migration_schema_restore is None
