"""Unit tests for PydrdaSyncDriver, streaming, transactions, savepoints, and Arrow export."""

import datetime as dt
from decimal import Decimal
from typing import Any

import pytest

from sqlspec.adapters.pydrda.core import default_statement_config
from sqlspec.adapters.pydrda.data_dictionary import PydrdaSyncDataDictionary
from sqlspec.adapters.pydrda.driver import PydrdaSyncDriver, PydrdaSyncExceptionHandler, PydrdaSyncStreamSource
from sqlspec.core import SQL
from sqlspec.core.parameters._registry import get_driver_profile
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
)
from tests.unit.adapters.test_pydrda._fakes import (
    FakePydrdaConnection,
    FakePydrdaCursor,
    FakePydrdaDisconnectByPeer,
    db2_description,
    pydrda_error,
)

UNSAFE_SAVEPOINT_NAMES = ("", "1bad", "sp; DROP TABLE users", "sp-1", "sp 1")


@pytest.mark.parametrize(
    ("lowercase", "description", "rows", "expected_names", "expected_rows"),
    [
        (
            True,
            db2_description("id", "name", '"MixedCase"'),
            [(1, "Ada", "x"), (2, "Grace", "y")],
            ["id", "name", "MixedCase"],
            [{"id": 1, "name": "Ada", "MixedCase": "x"}, {"id": 2, "name": "Grace", "MixedCase": "y"}],
        ),
        (False, db2_description("id", "name"), [(1, "Ada")], ["ID", "NAME"], [{"ID": 1, "NAME": "Ada"}]),
        (True, db2_description("id", "name"), [], ["id", "name"], []),
    ],
    ids=["lowercase_default", "preserve_uppercase", "empty_rows"],
)
def test_execute_maps_rows_and_column_casing(
    lowercase: bool,
    description: list[tuple[Any, ...]],
    rows: list[tuple[Any, ...]],
    expected_names: list[str],
    expected_rows: list[dict[str, Any]],
) -> None:
    """Driver maps Db2 tuple rows to dicts honoring lowercase folding and quoted case."""
    cursor = FakePydrdaCursor(rows=rows, description=description)
    conn = FakePydrdaConnection(cursors=[cursor])
    driver = PydrdaSyncDriver(
        conn, statement_config=default_statement_config, driver_features={"enable_lowercase_column_names": lowercase}
    )

    result = driver.execute("SELECT id, name FROM users")

    assert result.column_names == expected_names
    assert result.get_data() == expected_rows
    assert cursor.closed is True
    assert conn.commits == 0


def test_execute_coerces_bytearray_and_lob_values() -> None:
    """Row collection coerces bytearrays to bytes and CLOB/BLOB readers by DRDA type code."""
    description = [
        ("RAW_BUF", 908, None, None, None, None, True),
        ("DOC_CLOB", 408, None, None, None, None, True),
        ("DOC_BLOB", 404, None, None, None, None, True),
    ]
    rows = [(bytearray(b"\x01\x02"), _FakeLob(b"hello"), _FakeLob(b"\xff\x00"))]
    conn = FakePydrdaConnection(cursors=[FakePydrdaCursor(rows=rows, description=description)])
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config)

    result = driver.execute("SELECT raw_buf, doc_clob, doc_blob FROM docs")

    assert result.get_data() == [{"raw_buf": b"\x01\x02", "doc_clob": "hello", "doc_blob": b"\xff\x00"}]


@pytest.mark.parametrize(
    ("autocommit", "use_begin", "expected_commits_after_two"),
    [(True, False, 2), (True, True, 0), (False, False, 0)],
    ids=["autocommit_on", "inside_begin", "autocommit_off"],
)
def test_autocommit_emulation_on_cache_miss_and_cache_hit(
    autocommit: bool, use_begin: bool, expected_commits_after_two: int
) -> None:
    """Both cache miss and unobserved cache hit honor live autocommit and transaction state."""
    cursors = [FakePydrdaCursor(rowcount=1), FakePydrdaCursor(rowcount=1)]
    conn = FakePydrdaConnection(cursors=cursors)
    driver = PydrdaSyncDriver(conn, statement_config=_cached_statement_config(), autocommit=autocommit)
    if use_begin:
        driver.begin()

    first = driver.execute("INSERT INTO items (id) VALUES (?)", (1,))
    second = driver.execute("INSERT INTO items (id) VALUES (?)", (2,))

    assert first.rows_affected == 1
    assert second.rows_affected == 1
    assert conn.commits == expected_commits_after_two
    assert conn.uncommitted_writes == (0 if expected_commits_after_two == 2 else 2)


def test_cache_hit_autocommit_box_tracks_begin_commit_and_baseline_changes() -> None:
    """Shared autocommit box reflects begin(), commit(), and _set_autocommit_baseline() live."""
    conn = FakePydrdaConnection(
        cursors=[
            FakePydrdaCursor(rowcount=1),
            FakePydrdaCursor(rowcount=1),
            FakePydrdaCursor(rowcount=1),
            FakePydrdaCursor(rowcount=1),
        ]
    )
    driver = PydrdaSyncDriver(conn, statement_config=_cached_statement_config(), autocommit=True)
    sql = "INSERT INTO items (id) VALUES (?)"

    driver.execute(sql, (1,))
    assert conn.commits == 1

    driver.begin()
    driver.execute(sql, (2,))
    assert conn.commits == 1

    driver.commit()
    assert conn.commits == 2

    driver.execute(sql, (3,))
    assert conn.commits == 3

    driver._set_autocommit_baseline(False)
    driver.execute(sql, (4,))
    assert conn.commits == 3


def test_plain_select_never_auto_commits_on_miss_or_hit() -> None:
    """Plain read-only SELECT queries emit zero commits on cache miss and cache hit."""
    desc = db2_description("id")
    conn = FakePydrdaConnection(
        cursors=[FakePydrdaCursor(rows=[(1,)], description=desc), FakePydrdaCursor(rows=[(2,)], description=desc)]
    )
    driver = PydrdaSyncDriver(conn, statement_config=_cached_statement_config(), autocommit=True)

    first = driver.execute("SELECT id FROM items WHERE id = ?", (1,))
    second = driver.execute("SELECT id FROM items WHERE id = ?", (2,))

    assert first.get_data() == [{"id": 1}]
    assert second.get_data() == [{"id": 2}]
    assert conn.commits == 0


@pytest.mark.parametrize(
    ("sql", "autocommit", "use_begin", "expected_commits"),
    [
        ("SELECT id FROM FINAL TABLE (INSERT INTO t (v) VALUES (?))", True, False, 2),
        ("SELECT id FROM FINAL TABLE (INSERT INTO t (v) VALUES (?))", True, True, 0),
        ("SELECT id FROM FINAL TABLE (INSERT INTO t (v) VALUES (?))", False, False, 0),
        ("SELECT id FROM NEW TABLE (UPDATE t SET v = ?)", True, False, 2),
        ("SELECT id FROM OLD TABLE (DELETE FROM t WHERE v = ?)", True, False, 2),
    ],
    ids=["final_table_autocommit", "final_table_in_tx", "final_table_manual", "new_table", "old_table"],
)
def test_data_change_table_reference_returns_rows_and_commits_appropriately(
    sql: str, autocommit: bool, use_begin: bool, expected_commits: int
) -> None:
    """Data-change SELECT statements return rows and auto-commit on both miss and cache hit."""
    desc = db2_description("id")
    conn = FakePydrdaConnection(
        cursors=[FakePydrdaCursor(rows=[(10,)], description=desc), FakePydrdaCursor(rows=[(11,)], description=desc)]
    )
    driver = PydrdaSyncDriver(conn, statement_config=_cached_statement_config(), autocommit=autocommit)
    if use_begin:
        driver.begin()

    first = driver.execute(sql, (1,))
    second = driver.execute(sql, (2,))

    assert first.get_data() == [{"id": 10}]
    assert second.get_data() == [{"id": 11}]
    assert conn.commits == expected_commits


@pytest.mark.parametrize(
    ("params", "per_row_rowcount", "autocommit", "expected_affected", "expected_commits"),
    [
        ([(1,), (2,), (3,), (4,)], -1, True, -1, 1),
        ([(1,), (2,), (3,), (4,)], -1, False, -1, 0),
        ([], -1, True, 0, 0),
        ([(1,), (2,)], 1, True, 2, 1),
    ],
    ids=["pydrda_negative_n_autocommit", "pydrda_negative_n_manual", "empty_batch", "positive_rowcount"],
)
def test_execute_many_normalizes_negative_n_rowcount_and_commits(
    params: list[tuple[int]], per_row_rowcount: int, autocommit: bool, expected_affected: int, expected_commits: int
) -> None:
    """execute_many never leaks pydrda's -N sum, returns 0 on empty batch, and commits once."""
    cursor = FakePydrdaCursor(rowcount=per_row_rowcount)
    conn = FakePydrdaConnection(cursors=[cursor])
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config, autocommit=autocommit)

    result = driver.execute_many("INSERT INTO items (id) VALUES (?)", params)

    assert result.rows_affected == expected_affected
    assert conn.commits == expected_commits
    if params and per_row_rowcount == -1:
        assert cursor.rowcount == -len(params)


@pytest.mark.parametrize(
    ("script_sql", "autocommit", "use_begin", "expected_commits", "expected_count"),
    [
        ("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)", True, False, 1, 2),
        ("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)", True, True, 0, 2),
        ("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)", False, False, 0, 2),
        ("SAVEPOINT sp1 ON ROLLBACK RETAIN CURSORS", True, False, 0, 1),
    ],
    ids=["ddl_dml_autocommit", "ddl_dml_in_tx", "ddl_dml_manual", "savepoint_no_commit"],
)
def test_execute_script_commits_once_for_write_scripts_only(
    script_sql: str, autocommit: bool, use_begin: bool, expected_commits: int, expected_count: int
) -> None:
    """Raw scripts commit once on success only when autocommit is active and writes occur."""
    cursor = FakePydrdaCursor()
    conn = FakePydrdaConnection(cursors=[cursor])
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config, autocommit=autocommit)
    if use_begin:
        driver.begin()

    result = driver.execute_script(script_sql)

    assert result.total_statements == expected_count
    assert result.successful_statements == expected_count
    assert conn.commits == expected_commits


def test_savepoint_operations_emit_db2_syntax_without_autocommit() -> None:
    """Valid savepoint operations emit Db2 syntax and never trigger autocommit."""
    conn = FakePydrdaConnection()
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config, autocommit=True)

    driver.create_savepoint("sp1")
    driver.rollback_to_savepoint("sp1")
    driver.release_savepoint("sp1")

    assert [call[0] for call in conn.executed] == [
        "SAVEPOINT sp1 ON ROLLBACK RETAIN CURSORS",
        "ROLLBACK TO SAVEPOINT sp1",
        "RELEASE SAVEPOINT sp1",
    ]
    assert conn.commits == 0


@pytest.mark.parametrize("bad_name", UNSAFE_SAVEPOINT_NAMES)
def test_savepoint_operations_reject_unsafe_names(bad_name: str) -> None:
    """Unsafe savepoint names raise TransactionError before executing SQL."""
    conn = FakePydrdaConnection()
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config)

    with pytest.raises(TransactionError):
        driver.create_savepoint(bad_name)
    with pytest.raises(TransactionError):
        driver.rollback_to_savepoint(bad_name)
    with pytest.raises(TransactionError):
        driver.release_savepoint(bad_name)
    assert conn.executed == []


def test_transaction_lifecycle_and_release_open_work() -> None:
    """begin/commit/rollback manage UOW state without sending BEGIN SQL and _release_open_work cleans up."""
    conn = FakePydrdaConnection()
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config, autocommit=True)

    assert driver._connection_in_transaction() is False
    driver._release_open_work(autocommit_baseline=True)
    assert conn.rollbacks == 0

    driver.begin()
    driver.begin()
    assert conn.executed == []
    assert driver._connection_in_transaction() is True

    driver._release_open_work(autocommit_baseline=True)
    assert conn.rollbacks == 1
    assert driver._connection_in_transaction() is False

    manual_conn = FakePydrdaConnection(rollback_error=FakePydrdaDisconnectByPeer("lost"))
    manual_driver = PydrdaSyncDriver(manual_conn, statement_config=default_statement_config, autocommit=False)
    assert manual_driver._connection_in_transaction() is True
    manual_driver._release_open_work(autocommit_baseline=False)
    assert manual_conn.closed is True


@pytest.mark.parametrize(
    ("method_name", "error", "expected_cls"),
    [
        ("commit", pydrda_error(-911, "40001", "deadlock"), SQLSpecError),
        ("commit", FakePydrdaDisconnectByPeer("closed"), DatabaseConnectionError),
        ("commit", ConnectionResetError("reset"), DatabaseConnectionError),
        ("rollback", pydrda_error(-900, "08003", "no connection"), DatabaseConnectionError),
        ("rollback", OSError("broken pipe"), DatabaseConnectionError),
    ],
    ids=["commit_drda", "commit_disconnect", "commit_oserror", "rollback_drda", "rollback_oserror"],
)
def test_commit_and_rollback_map_driver_errors(
    method_name: str, error: BaseException, expected_cls: type[SQLSpecError]
) -> None:
    """commit() and rollback() map PYDRDA_DRIVER_ERRORS to SQLSpecError subclasses."""
    conn = FakePydrdaConnection(
        commit_error=error if method_name == "commit" else None,
        rollback_error=error if method_name == "rollback" else None,
    )
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config, autocommit=True)
    driver.begin()

    with pytest.raises(expected_cls) as exc_info:
        getattr(driver, method_name)()

    assert exc_info.value.__cause__ is error
    if method_name == "rollback":
        assert driver._in_transaction is False


@pytest.mark.parametrize(
    ("driver_error", "expected_cls"),
    [
        (pydrda_error(-803, "23505", "Duplicate key"), UniqueViolationError),
        (FakePydrdaDisconnectByPeer("peer disconnected"), DatabaseConnectionError),
        (ConnectionResetError("connection reset by peer"), DatabaseConnectionError),
    ],
    ids=["unique_violation", "disconnect_by_peer", "connection_reset"],
)
def test_exception_handler_maps_driver_errors(driver_error: BaseException, expected_cls: type[SQLSpecError]) -> None:
    """PydrdaSyncExceptionHandler maps pydrda errors, DisconnectByPeer, and OSError."""
    assert PydrdaSyncExceptionHandler.__slots__ == ()
    cursor = FakePydrdaCursor(error=driver_error)
    conn = FakePydrdaConnection(cursors=[cursor])
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config)

    with pytest.raises(expected_cls) as exc_info:
        driver.execute("INSERT INTO users (id) VALUES (?)", (1,))

    assert exc_info.value.__cause__ is driver_error


def test_exception_handler_propagates_non_driver_exceptions() -> None:
    """Exceptions outside PYDRDA_DRIVER_ERRORS propagate untouched."""
    cursor = FakePydrdaCursor(error=ValueError("bad argument"))
    conn = FakePydrdaConnection(cursors=[cursor])
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config)

    with pytest.raises(ValueError, match="bad argument"):
        driver.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1")


def test_dispatch_select_stream_chunks_coerces_and_populates_column_types() -> None:
    """Streaming yields lowercase dicts across chunks, coerces rows, and exposes Arrow column_types."""
    description = [("ID", 496, None, None, None, None, True), ("PAYLOAD", 908, None, None, None, None, True)]
    rows = [(1, bytearray(b"a")), (2, bytearray(b"b")), (3, bytearray(b"c"))]
    cursor = FakePydrdaCursor(rows=rows, description=description)
    conn = FakePydrdaConnection(cursors=[cursor])
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config)

    stmt = SQL("SELECT id, payload FROM items", statement_config=default_statement_config)
    stream = driver.dispatch_select_stream(stmt, chunk_size=2)
    assert stream is not None

    with stream:
        collected = list(stream)

    assert collected == [{"id": 1, "payload": b"a"}, {"id": 2, "payload": b"b"}, {"id": 3, "payload": b"c"}]
    assert cursor.closed is True

    source = PydrdaSyncStreamSource(
        PydrdaSyncDriver(
            FakePydrdaConnection(cursors=[FakePydrdaCursor(rows=rows, description=description)]),
            statement_config=default_statement_config,
        ),
        "SELECT id, payload FROM items",
        None,
        chunk_size=2,
    )
    source.start()
    try:
        first_chunk = source.fetch_chunk()
        assert first_chunk == [{"id": 1, "payload": b"a"}, {"id": 2, "payload": b"b"}]
        assert source.column_types == {"id": "int32", "payload": "binary"}
        assert source.fetch_chunk() == [{"id": 3, "payload": b"c"}]
        assert source.fetch_chunk() == []
    finally:
        source.close()

    non_row_stmt = SQL("INSERT INTO items (id) VALUES (1)", statement_config=default_statement_config)
    assert driver.dispatch_select_stream(non_row_stmt, chunk_size=2) is None


def test_select_to_arrow_preserves_drda_types_on_all_null_columns() -> None:
    """Arrow export preserves int32, decimal128, and timestamp[us] types on all-NULL rows across cache miss and hit."""
    pa = pytest.importorskip("pyarrow")
    description = [
        ("ID", 496, None, None, None, None, True),
        ("AMOUNT", 484, None, None, 10, 2, True),
        ("CREATED_AT", 392, None, None, None, None, True),
    ]
    rows = [(None, None, None)]
    conn = FakePydrdaConnection(
        cursors=[
            FakePydrdaCursor(rows=rows, description=description),
            FakePydrdaCursor(rows=rows, description=description),
        ]
    )
    driver = PydrdaSyncDriver(conn, statement_config=_cached_statement_config())

    miss_table = driver.select_to_arrow("SELECT id, amount, created_at FROM ledger").get_data()
    hit_table = driver.select_to_arrow("SELECT id, amount, created_at FROM ledger").get_data()

    assert isinstance(miss_table, pa.Table)
    assert isinstance(hit_table, pa.Table)
    assert miss_table.schema.field("id").type == pa.int32()
    assert miss_table.schema.field("amount").type == pa.decimal128(10, 2)
    assert miss_table.schema.field("created_at").type == pa.timestamp("us")
    assert hit_table.schema == miss_table.schema


def test_select_to_arrow_converts_typed_db2_values_and_rejects_native_only() -> None:
    """Arrow conversion handles rich Db2 values and rejects native_only=True."""
    pa = pytest.importorskip("pyarrow")
    rows = [
        (
            1,
            Decimal("123.45"),
            3.5,
            "sample",
            b"\x00\x01",
            dt.date(2026, 9, 22),
            dt.datetime(2026, 9, 22, 12, 30, 0),
            True,
        )
    ]
    description = [
        ("ID", 496, None, None, None, None, True),
        ("AMOUNT", 484, None, None, 10, 2, True),
        ("RATIO", 480, None, None, None, None, True),
        ("LABEL", 448, None, None, None, None, True),
        ("RAW", 908, None, None, None, None, True),
        ("DAY", 384, None, None, None, None, True),
        ("TS", 392, None, None, None, None, True),
        ("FLAG", 2436, None, None, None, None, True),
    ]
    conn = FakePydrdaConnection(cursors=[FakePydrdaCursor(rows=rows, description=description)])
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config)

    table = driver.select_to_arrow("SELECT * FROM typed_table").get_data()

    assert isinstance(table, pa.Table)
    assert table["id"].to_pylist() == [1]
    assert table["amount"].to_pylist() == [Decimal("123.45")]
    assert table["ratio"].to_pylist() == [3.5]
    assert table["label"].to_pylist() == ["sample"]
    assert table["raw"].to_pylist() == [b"\x00\x01"]
    assert table["day"].to_pylist() == [dt.date(2026, 9, 22)]
    assert table["ts"].to_pylist() == [dt.datetime(2026, 9, 22, 12, 30, 0)]
    assert table["flag"].to_pylist() == [True]

    with pytest.raises(ImproperConfigurationError, match="does not support native Arrow"):
        driver.select_to_arrow("SELECT id FROM typed_table", native_only=True)


def test_migration_schema_hooks_and_has_schema() -> None:
    """Migration schema hooks capture/restore original quoted schema and query SYSCAT.SCHEMATA."""

    def responder(query: str, args: Any) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]] | None, int]:
        if query == "VALUES CURRENT SCHEMA":
            return [("OrigSchema",)], [("1",)], -1
        if "SYSCAT.SCHEMATA" in query:
            return ([(1,)], [("1",)], -1) if args == ("APP",) else ([], [("1",)], -1)
        return [], None, -1

    conn = FakePydrdaConnection(
        cursors=[
            FakePydrdaCursor(responder=responder),
            FakePydrdaCursor(responder=responder),
            FakePydrdaCursor(responder=responder),
            FakePydrdaCursor(responder=responder),
            FakePydrdaCursor(responder=responder),
        ]
    )
    driver = PydrdaSyncDriver(conn, statement_config=default_statement_config)

    driver.set_migration_session_schema("app")
    driver.set_migration_session_schema("other")
    driver.reset_migration_session_schema()
    driver.reset_migration_session_schema()

    assert [call[0] for call in conn.executed] == [
        "VALUES CURRENT SCHEMA",
        'SET CURRENT SCHEMA "APP"',
        'SET CURRENT SCHEMA "OTHER"',
        'SET CURRENT SCHEMA "OrigSchema"',
    ]

    assert driver.has_schema("app") is True
    assert driver.has_schema("missing") is False


def test_data_dictionary_and_profile_registration() -> None:
    """Driver lazily exposes PydrdaSyncDataDictionary and registers the pydrda profile."""
    driver = PydrdaSyncDriver(FakePydrdaConnection(), statement_config=default_statement_config)

    dd = driver.data_dictionary
    assert isinstance(dd, PydrdaSyncDataDictionary)
    assert driver.data_dictionary is dd
    assert dd.dialect == "db2"
    assert get_driver_profile("pydrda").name == "pydrda"


class _FakeLob:
    """Minimal readable LOB double for row coercion tests."""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return self._payload


def _cached_statement_config() -> Any:
    return default_statement_config.replace(enable_caching=True)
