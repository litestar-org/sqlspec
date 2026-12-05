"""Unit tests for the pg8000 sync driver, COPY streams, row streaming, Arrow export, transactions, and migration hooks."""

import datetime as dt
import io
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest

from sqlspec.adapters.pg8000 import core as pg8000_core
from sqlspec.adapters.pg8000._typing import (
    Pg8000Connection,
    Pg8000Cursor,
    Pg8000DatabaseError,
    Pg8000InterfaceError,
    Pg8000SessionContext,
)
from sqlspec.adapters.pg8000.core import default_statement_config, driver_profile
from sqlspec.adapters.pg8000.data_dictionary import Pg8000DataDictionary
from sqlspec.adapters.pg8000.driver import Pg8000Driver, Pg8000ExceptionHandler
from sqlspec.core import SQL
from sqlspec.core.parameters._registry import get_driver_profile
from sqlspec.exceptions import (
    ConnectionTimeoutError,
    DatabaseConnectionError,
    ImproperConfigurationError,
    ReadOnlyTransactionError,
    SQLSpecError,
    StorageCapabilityError,
    UniqueViolationError,
)
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, make_pg_database_error

__all__ = ()


def test_driver_module_exports_and_profile_registration() -> None:
    """Verify driver module exports, slots, dialect, and profile registry registration."""
    import sqlspec.adapters.pg8000.driver as driver_module

    driver, _ = _make_driver()

    assert driver_module.__all__ == ("Pg8000Cursor", "Pg8000Driver", "Pg8000ExceptionHandler", "Pg8000SessionContext")
    assert Pg8000ExceptionHandler.__slots__ == ()
    assert Pg8000Driver.dialect == "postgres"
    assert get_driver_profile("pg8000") is driver_profile
    assert isinstance(driver.with_cursor(driver.connection), Pg8000Cursor)


def test_driver_import_does_not_eagerly_import_pyarrow() -> None:
    """Verify importing sqlspec.adapters.pg8000.driver does not load pyarrow."""
    proc = subprocess.run(
        [sys.executable, "-c", "import sys, sqlspec.adapters.pg8000.driver; assert 'pyarrow' not in sys.modules"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    ("exc", "expected_cls"),
    [
        (make_pg_database_error("23505", "duplicate key"), UniqueViolationError),
        (Pg8000InterfaceError("connection is closed"), DatabaseConnectionError),
        (TimeoutError("socket timed out"), ConnectionTimeoutError),
        (OSError("broken pipe"), DatabaseConnectionError),
    ],
)
def test_exception_handler_maps_driver_and_transport_errors(
    exc: BaseException, expected_cls: type[SQLSpecError]
) -> None:
    """Verify Pg8000ExceptionHandler captures pg8000 and transport errors on pending_exception."""
    handler = Pg8000ExceptionHandler()

    with handler:
        raise exc

    assert isinstance(handler.pending_exception, expected_cls)
    assert handler.pending_exception.__cause__ is exc


def test_exception_handler_ignores_non_driver_exceptions() -> None:
    """Verify Pg8000ExceptionHandler propagates unrelated Python exceptions."""
    handler = Pg8000ExceptionHandler()

    with pytest.raises(ValueError, match="unrelated"):
        with handler:
            msg = "unrelated"
            raise ValueError(msg)

    assert handler.pending_exception is None


@pytest.mark.parametrize(
    ("sql", "args", "kwargs", "expected_cursor_sql", "expected_wire_sql", "expected_params"),
    [
        (
            "SELECT id, name FROM items WHERE name LIKE 'a%b' AND id = $1",
            (7,),
            {},
            "SELECT id, name FROM items WHERE name LIKE 'a%b' AND id = %s",
            "SELECT id, name FROM items WHERE name LIKE 'a%b' AND id = $1",
            [7],
        ),
        (
            "SELECT id, name FROM items WHERE name LIKE 'a%b' AND id = :item_id",
            (),
            {"item_id": 11},
            "SELECT id, name FROM items WHERE name LIKE 'a%b' AND id = %s",
            "SELECT id, name FROM items WHERE name LIKE 'a%b' AND id = $1",
            [11],
        ),
        (
            "SELECT id, name FROM items WHERE name LIKE 'a%%b' AND id = %s",
            (13,),
            {},
            "SELECT id, name FROM items WHERE name LIKE 'a%%b' AND id = %s",
            "SELECT id, name FROM items WHERE name LIKE 'a%%b' AND id = $1",
            [13],
        ),
        (
            "SELECT '50%', E'50%', $$50%$$, \"col%\", 10 % 3 FROM items WHERE id = $1 -- 50%\n/* 50% */",
            (19,),
            {},
            (
                "SELECT '50%', E'50%', $$50%$$, \"col%\", 10 %% 3 FROM items WHERE id = %s -- 50%\n"
                f"/* 50{'%' if pg8000_core._SUPPORTS_BLOCK_COMMENTS else '%%'} */"
            ),
            "SELECT '50%', E'50%', $$50%$$, \"col%\", 10 % 3 FROM items WHERE id = $1 -- 50%\n/* 50% */",
            [19],
        ),
        (
            "SELECT 10 %% 3 FROM items WHERE id = %s",
            (23,),
            {},
            "SELECT 10 %% 3 FROM items WHERE id = %s",
            "SELECT 10 % 3 FROM items WHERE id = $1",
            [23],
        ),
    ],
)
def test_dispatch_execute_select_escapes_literal_percent_and_captures_column_types(
    sql: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    expected_cursor_sql: str,
    expected_wire_sql: str,
    expected_params: list[Any],
) -> None:
    """Verify SELECT execution escapes bare percents outside literals, preserves quotes/comments, and sets column_types."""
    driver, conn = _make_driver()
    conn.queue_result(rows=[(7, "alpha_beta")], columns=[("id", 23), ("name", 25)], rowcount=1)

    result = driver.execute(sql, *args, **kwargs)

    assert len(conn.executed) == 1
    assert conn.executed[0][0] == expected_cursor_sql
    assert conn.wire_executed[0][0] == expected_wire_sql
    assert list(conn.executed[0][1]) == expected_params
    assert conn.executed[0][2] is None
    assert result.get_data() == [{"id": 7, "name": "alpha_beta"}]
    assert result.column_names == ["id", "name"]
    assert result.get_metadata("column_types") == {"id": "int32", "name": "string"}


@pytest.mark.parametrize(
    ("sql", "params", "cursor_rowcount", "expected_affected"),
    [
        ("INSERT INTO items (name) VALUES ($1)", ("alpha",), 1, 1),
        ("UPDATE items SET name = $1 WHERE id = $2", ("beta", 2), 3, 3),
        ("DELETE FROM items WHERE id = $1", (9,), -1, 0),
    ],
)
def test_dispatch_execute_dml_rowcount(
    sql: str, params: tuple[Any, ...], cursor_rowcount: int, expected_affected: int
) -> None:
    """Verify DML statements report normalized non-negative affected rowcounts."""
    driver, conn = _make_driver()
    conn.queue_result(rows=None, columns=None, rowcount=cursor_rowcount)

    result = driver.execute(sql, *params)

    assert result.rows_affected == expected_affected
    assert result.get_data() == []


@pytest.mark.parametrize(
    ("batch", "per_row_counts", "expected_affected", "expected_calls"),
    [([("a",), ("b",)], [1, 1], 2, 1), ([("a",), ("b",), ("c",)], [-1, -1, -1], 3, 1), ([], [], 0, 0)],
)
def test_dispatch_execute_many_handles_batches_and_empty_input(
    batch: list[tuple[Any, ...]], per_row_counts: list[int], expected_affected: int, expected_calls: int
) -> None:
    """Verify execute_many escapes percents, skips empty batches, and resolves rowcounts."""
    driver, conn = _make_driver()
    for rc in per_row_counts:
        conn.queue_result(rows=None, columns=None, rowcount=rc)

    result = driver.execute_many("INSERT INTO items (tag) VALUES ($1) /* 100% */", batch)

    assert result.rows_affected == expected_affected
    assert len(conn.executemany_calls) == expected_calls


def test_dispatch_execute_script_runs_statements_and_emits_observer_events() -> None:
    """Verify execute_script splits statements, escapes percents, and notifies observers."""
    events: list[Any] = []
    driver, conn = _make_driver()
    driver.attach_observability(ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))))
    conn.queue_result(rows=None, columns=None, rowcount=1)
    conn.queue_result(rows=None, columns=None, rowcount=2)

    result = driver.execute_script(
        "UPDATE items SET tag = '50%', mod_val = 10 % 3 WHERE id = $1; DELETE FROM items WHERE id = $1;", (5,)
    )

    assert result.total_statements == 2
    assert result.successful_statements == 2
    assert len(conn.executed) == 2
    assert conn.executed[0][0] == "UPDATE items SET tag = '50%', mod_val = 10 %% 3 WHERE id = %s"
    assert conn.wire_executed[0][0] == "UPDATE items SET tag = '50%', mod_val = 10 % 3 WHERE id = $1"
    assert len(events) >= 2


def test_execute_cache_hit_falls_back_when_compiled_sql_has_literal_percent() -> None:
    """Verify cached queries with percents fall back cleanly for both quoted literals and bare modulo operators."""
    driver, conn = _make_driver(enable_caching=True)
    sql = "SELECT id, 10 % 3 FROM items WHERE note LIKE '100%ok' AND id = $1"

    conn.queue_result(rows=[(1, 1)], columns=[("id", 23), ("mod_val", 23)], rowcount=1)
    first = driver.execute(sql, 1)
    conn.queue_result(rows=[(2, 1)], columns=[("id", 23), ("mod_val", 23)], rowcount=1)
    second = driver.execute(sql, 2)

    assert first.get_data() == [{"id": 1, "mod_val": 1}]
    assert second.get_data() == [{"id": 2, "mod_val": 1}]
    assert conn.executed[0][0] == "SELECT id, 10 %% 3 FROM items WHERE note LIKE '100%ok' AND id = %s"
    assert conn.executed[1][0] == "SELECT id, 10 %% 3 FROM items WHERE note LIKE '100%ok' AND id = %s"
    assert conn.wire_executed[0][0] == "SELECT id, 10 % 3 FROM items WHERE note LIKE '100%ok' AND id = $1"
    assert conn.wire_executed[1][0] == "SELECT id, 10 % 3 FROM items WHERE note LIKE '100%ok' AND id = $1"


def test_select_to_arrow_cached_empty_result_preserves_oid_schema() -> None:
    """Verify cached zero-row select_to_arrow preserves PostgreSQL OID schema on cache hits."""
    driver, conn = _make_driver(enable_caching=True)
    sql = "SELECT id, name FROM items WHERE id = $1"

    conn.queue_result(rows=[], columns=[("id", 23), ("name", 25)], rowcount=0)
    first = driver.select_to_arrow(sql, 1)
    conn.queue_result(rows=[], columns=[("id", 23), ("name", 25)], rowcount=0)
    second = driver.select_to_arrow(sql, 2)

    expected_fields: list[tuple[str, pa.DataType]] = [("id", pa.int32()), ("name", pa.string())]
    expected_schema = pa.schema(expected_fields)
    assert cast("pa.Table", first.data).schema == expected_schema
    assert cast("pa.Table", second.data).schema == expected_schema


def test_execute_cache_hit_uses_fast_path_for_plain_queries() -> None:
    """Verify repeated queries without literal percents execute through the cached fast path."""
    driver, conn = _make_driver(enable_caching=True)
    sql = "SELECT id FROM items WHERE id = $1"

    conn.queue_result(rows=[(10,)], columns=[("id", 23)], rowcount=1)
    first = driver.execute(sql, 10)
    conn.queue_result(rows=[(20,)], columns=[("id", 23)], rowcount=1)
    second = driver.execute(sql, 20)

    assert first.get_data() == [{"id": 10}]
    assert second.get_data() == [{"id": 20}]
    assert conn.executed == [
        ("SELECT id FROM items WHERE id = %s", [10], None),
        ("SELECT id FROM items WHERE id = %s", [20], None),
    ]


@pytest.mark.parametrize(
    ("payload", "expected_captured"),
    [
        ("1,alpha\n2,beta\n", b"1,alpha\n2,beta\n"),
        (b"1,alpha\n2,beta\n", b"1,alpha\n2,beta\n"),
        (bytearray(b"3,gamma\n"), b"3,gamma\n"),
        (io.BytesIO(b"4,delta\n"), b"4,delta\n"),
        (io.StringIO("5,epsilon\n"), "5,epsilon\n"),
        (None, b""),
        ([], b""),
        ((), b""),
    ],
)
def test_copy_from_stdin_streams_payloads(payload: Any, expected_captured: bytes | str) -> None:
    """Verify COPY FROM STDIN forwards readable streams directly and normalizes empty/buffer payloads."""
    driver, conn = _make_driver()
    conn.queue_result(rows=None, columns=None, rowcount=2)

    result = driver.execute("COPY items (id, name) FROM STDIN WITH (FORMAT CSV)", payload)

    assert result.data is None
    assert result.rows_affected == 2
    assert result.metadata["copy_operation"] == "FROM_STDIN"
    assert conn.copy_in_payloads == [expected_captured]
    executed_sql, _, stream_arg = conn.executed[0]
    assert "FROM STDIN" in executed_sql
    assert stream_arg is not None
    if isinstance(payload, (io.BytesIO, io.StringIO)):
        assert stream_arg is payload


def test_copy_stream_escapes_outside_percent_only() -> None:
    """Verify COPY stream operations escape bare % tokens while preserving quoted percents."""
    driver, conn = _make_driver()
    conn.copy_out_chunks = [b"50%,1\n"]
    conn.queue_result(rows=None, columns=None, rowcount=1)

    result = driver.execute("COPY (SELECT '50%', 10 % 3) TO STDOUT WITH (FORMAT CSV)")

    assert result.get_data() == [{"copy_output": "50%,1\n"}]
    assert conn.executed[0][0] == "COPY (SELECT '50%', 10 %% 3) TO STDOUT WITH (FORMAT CSV)"
    assert conn.wire_executed[0][0] == "COPY (SELECT '50%', 10 % 3) TO STDOUT WITH (FORMAT CSV)"


def test_copy_to_stdout_collects_utf8_stream() -> None:
    """Verify COPY TO STDOUT passes a BytesIO stream and returns decoded copy_output rows."""
    driver, conn = _make_driver()
    conn.copy_out_chunks = [b"1,alpha\n", b"2,utf8-\xc3\xa9\n"]
    conn.queue_result(rows=None, columns=None, rowcount=2)

    result = driver.execute("COPY items TO STDOUT WITH (FORMAT CSV)")

    assert result.get_data() == [{"copy_output": "1,alpha\n2,utf8-é\n"}]
    assert result.rows_affected == 2
    assert result.metadata["copy_operation"] == "TO_STDOUT"
    _, _, stream_arg = conn.executed[0]
    assert isinstance(stream_arg, io.BytesIO)


@pytest.mark.parametrize("copy_sql", ["COPY items FROM '/tmp/items.csv'", "COPY items TO '/tmp/items.csv'"])
def test_copy_server_file_executes_without_client_stream(copy_sql: str) -> None:
    """Verify server-side file COPY executes directly without passing a client stream."""
    driver, conn = _make_driver()
    conn.queue_result(rows=None, columns=None, rowcount=4)

    result = driver.execute(copy_sql)

    assert result.data is None
    assert result.rows_affected == 4
    assert result.metadata["copy_operation"] == "FILE"
    assert conn.executed[0][2] is None


def test_select_stream_full_iteration_and_early_exit() -> None:
    """Verify select_stream yields chunked dict rows and closes cursors on completion and early exit."""
    driver, conn = _make_driver()
    conn.queue_result(
        rows=[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")], columns=[("id", 23), ("name", 25)], rowcount=5
    )

    with driver.select_stream("SELECT id, name FROM items", chunk_size=2) as stream:
        rows = list(stream)

    assert rows == [
        {"id": 1, "name": "a"},
        {"id": 2, "name": "b"},
        {"id": 3, "name": "c"},
        {"id": 4, "name": "d"},
        {"id": 5, "name": "e"},
    ]
    assert conn.cursor_close_calls == 1

    conn.queue_result(rows=[(1, "a"), (2, "b"), (3, "c")], columns=[("id", 23), ("name", 25)], rowcount=3)
    with driver.select_stream("SELECT id, name FROM items", chunk_size=2) as stream:
        first_row = next(iter(stream))

    assert first_row == {"id": 1, "name": "a"}
    assert conn.cursor_close_calls == 2


def test_dispatch_select_stream_returns_none_for_non_row_statement() -> None:
    """Verify dispatch_select_stream returns None for non-row-returning statements."""
    driver, _ = _make_driver()
    stmt = SQL("DELETE FROM items WHERE id = $1", 1, statement_config=driver.statement_config)
    stmt.compile()

    assert driver.dispatch_select_stream(stmt, chunk_size=10) is None


def test_select_to_arrow_empty_result_preserves_oid_schema() -> None:
    """Verify zero-row select_to_arrow builds a typed empty Arrow table from 7-tuple column OIDs."""
    driver, conn = _make_driver()
    conn.queue_result(rows=[], columns=[("id", 23), ("name", 25), ("created_at", 1184)], rowcount=0)

    arrow_result = driver.select_to_arrow("SELECT id, name, created_at FROM items WHERE 1=0")
    table = cast("pa.Table", arrow_result.data)

    assert isinstance(table, pa.Table)
    assert table.num_rows == 0
    expected_fields: list[tuple[str, pa.DataType]] = [
        ("id", pa.int32()),
        ("name", pa.string()),
        ("created_at", pa.timestamp("us", tz="UTC")),
    ]
    assert table.schema == pa.schema(expected_fields)


def test_select_to_arrow_populated_result() -> None:
    """Verify populated select_to_arrow converts selected rows into an Arrow table."""
    driver, conn = _make_driver()
    ts = dt.datetime(2026, 5, 1, 12, 0, 0, tzinfo=dt.UTC)
    conn.queue_result(rows=[(1, "alpha", ts)], columns=[("id", 23), ("name", 25), ("created_at", 1184)], rowcount=1)

    arrow_result = driver.select_to_arrow("SELECT id, name, created_at FROM items")
    table = cast("pa.Table", arrow_result.data)

    assert isinstance(table, pa.Table)
    assert table.num_rows == 1
    assert table.to_pydict() == {"id": [1], "name": ["alpha"], "created_at": [ts]}


def test_select_to_storage_requires_capability_and_writes_parquet(tmp_path: Path) -> None:
    """Verify select_to_storage enforces arrow_export_enabled and writes Arrow output when enabled."""
    driver_no_caps, _ = _make_driver()
    dest = tmp_path / "export.parquet"

    with pytest.raises(StorageCapabilityError):
        driver_no_caps.select_to_storage("SELECT id FROM items", str(dest))

    driver, conn = _make_driver(driver_features={"storage_capabilities": {"arrow_export_enabled": True}})
    conn.queue_result(rows=[(1, "alpha"), (2, "beta")], columns=[("id", 23), ("name", 25)], rowcount=2)

    job = driver.select_to_storage("SELECT id, name FROM items", str(dest), format_hint="parquet")

    assert dest.exists()
    assert job.telemetry["rows_processed"] == 2


@pytest.mark.parametrize("initial_autocommit", [True, False])
@pytest.mark.parametrize("finish_method", ["commit", "rollback"])
def test_transactions_and_savepoints_restore_autocommit(initial_autocommit: bool, finish_method: str) -> None:
    """Verify begin/savepoint/commit/rollback lifecycle under both autocommit modes."""
    conn = FakePg8000Connection(autocommit=initial_autocommit)
    driver, _ = _make_driver(conn)

    driver.begin()
    assert conn.autocommit is False
    assert conn._in_transaction is True
    assert conn.simple_executed == ["BEGIN"]
    assert conn.cursor_calls == 0

    driver.begin()
    assert len(conn.executed) == 1

    driver.create_savepoint("sp1")
    driver.rollback_to_savepoint("sp1")
    driver.release_savepoint("sp1")

    getattr(driver, finish_method)()

    assert conn.autocommit is initial_autocommit
    assert conn._in_transaction is False
    if finish_method == "commit":
        assert conn.commit_calls == 1
    else:
        assert conn.rollback_calls == 1
    executed_sql = [entry[0] for entry in conn.executed]
    assert executed_sql == ["BEGIN", "SAVEPOINT sp1", "ROLLBACK TO SAVEPOINT sp1", "RELEASE SAVEPOINT sp1"]


@pytest.mark.parametrize("already_tracked_active", [False, True])
def test_begin_recovers_from_failed_transaction_status(already_tracked_active: bool) -> None:
    """Verify begin() rolls back IN_FAILED_TRANSACTION (b'E') before starting a fresh transaction."""
    conn = FakePg8000Connection(autocommit=True)
    conn._in_transaction = True
    conn._transaction_status = b"E"
    driver, _ = _make_driver(conn)
    driver._transaction_active = already_tracked_active
    driver._restore_autocommit = already_tracked_active

    driver.begin()

    assert conn.rollback_calls == 1
    assert conn.autocommit is False
    assert conn._in_transaction is True
    assert conn._transaction_status == b"T"
    assert conn.simple_executed == ["BEGIN"]


def test_begin_falls_back_to_cursor_when_execute_simple_is_absent() -> None:
    """Verify begin() falls back to cursor.execute('BEGIN') for test doubles lacking execute_simple."""

    class _MinimalCursor:
        def __init__(self, owner: "_MinimalConn") -> None:
            self._owner = owner

        def execute(self, sql: str) -> None:
            self._owner.executed.append(sql)
            self._owner._in_transaction = True

        def close(self) -> None:
            return None

    class _MinimalConn:
        def __init__(self) -> None:
            self.autocommit = False
            self._in_transaction = False
            self.executed: list[str] = []

        def cursor(self) -> _MinimalCursor:
            return _MinimalCursor(self)

        def commit(self) -> None:
            self._in_transaction = False

        def rollback(self) -> None:
            self._in_transaction = False

    conn = _MinimalConn()
    driver = Pg8000Driver(connection=cast("Pg8000Connection", conn), statement_config=default_statement_config)
    driver.begin()
    assert conn.executed == ["BEGIN"]


@pytest.mark.parametrize(
    ("enable_columnar", "pooler_mode", "expect_set_local"),
    [
        pytest.param(True, "transaction", True, id="columnar-transaction-mode"),
        pytest.param(True, "statement", True, id="columnar-statement-mode"),
        pytest.param(True, "session", False, id="columnar-session-mode"),
        pytest.param(True, "auto", False, id="columnar-auto-mode"),
        pytest.param(False, "transaction", False, id="disabled-transaction-mode"),
    ],
)
def test_begin_emits_set_local_columnar_for_transaction_and_statement_poolers(
    enable_columnar: bool, pooler_mode: str, expect_set_local: bool
) -> None:
    """Verify begin() emits SET LOCAL google_columnar_engine.enable_columnar_scan = 'on' under pooled modes."""
    driver, conn = _make_driver(
        driver_features={"enable_alloydb_columnar": enable_columnar, "pooler_mode": pooler_mode}
    )

    driver.begin()

    expected_sql = "SET LOCAL google_columnar_engine.enable_columnar_scan = 'on'"
    if expect_set_local:
        assert conn.simple_executed == ["BEGIN", expected_sql]
    else:
        assert conn.simple_executed == ["BEGIN"]


def test_begin_restores_autocommit_and_maps_error_on_failure() -> None:
    """Verify begin() restores autocommit=True and raises mapped SQLSpecError on failure."""
    conn = FakePg8000Connection(autocommit=True)
    conn.queue_error(make_pg_database_error("25006", "cannot execute in a read-only transaction"))
    driver, _ = _make_driver(conn)

    with pytest.raises(ReadOnlyTransactionError):
        driver.begin()

    assert conn.autocommit is True
    assert conn._in_transaction is False


def test_commit_and_rollback_map_database_errors() -> None:
    """Verify commit() and rollback() map pg8000 errors into SQLSpec exceptions."""
    conn = FakePg8000Connection()
    driver, _ = _make_driver(conn)

    conn.raise_on_commit = make_pg_database_error("23505", "deferred unique violation")
    with pytest.raises(UniqueViolationError):
        driver.commit()

    conn.raise_on_rollback = Pg8000DatabaseError("generic rollback error")
    with pytest.raises(SQLSpecError, match="Failed to rollback transaction"):
        driver.rollback()


def test_transaction_context_manager_commits_and_rolls_back() -> None:
    """Verify inherited transaction() context manager works with Pg8000Driver."""
    conn = FakePg8000Connection(autocommit=True)
    driver, _ = _make_driver(conn)

    with driver.transaction():
        driver.execute("INSERT INTO items (id) VALUES ($1)", 1)

    assert conn.commit_calls == 1
    assert conn.autocommit is True

    with pytest.raises(RuntimeError, match="abort"), driver.transaction():
        driver.execute("INSERT INTO items (id) VALUES ($1)", 2)
        msg = "abort"
        raise RuntimeError(msg)

    assert conn.rollback_calls == 1
    assert conn.autocommit is True


@pytest.mark.parametrize(
    ("raw_schema", "expected_quoted"),
    [("app_v2", '"app_v2"'), ("App_V2", '"app_v2"'), ('"Mixed""Schema"', '"Mixed""Schema"')],
)
def test_migration_schema_hooks_and_has_schema(raw_schema: str, expected_quoted: str) -> None:
    """Verify PostgreSQL migration schema search_path SQL and has_schema binding."""
    driver, conn = _make_driver()

    driver.set_migration_session_schema(raw_schema)
    driver.set_migration_non_transactional_schema(raw_schema)
    driver.reset_migration_session_schema()

    conn.queue_result(rows=[(1,)], columns=[("?column?", 23)], rowcount=1)
    assert driver.has_schema("app_v2") is True
    conn.queue_result(rows=[], columns=[("?column?", 23)], rowcount=0)
    assert driver.has_schema("missing_schema") is False

    assert conn.executed[0] == (f'SET LOCAL search_path TO {expected_quoted}, "$user", public', (), None)
    assert conn.executed[1] == (f'SET search_path TO {expected_quoted}, "$user", public', (), None)
    assert conn.executed[2] == ("RESET search_path", (), None)
    assert conn.executed[3] == ("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", ("app_v2",), None)
    assert conn.executed[4] == (
        "SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
        ("missing_schema",),
        None,
    )


def test_wal_lsn_helpers() -> None:
    """Verify current_wal_lsn and has_replayed_wal_lsn query execution and validation."""
    driver, conn = _make_driver()
    conn.queue_result(rows=[("0/16B3748",)], columns=[("pg_current_wal_lsn", 25)], rowcount=1)
    assert driver.current_wal_lsn() == "0/16B3748"

    conn.queue_result(rows=[], columns=[("pg_current_wal_lsn", 25)], rowcount=0)
    with pytest.raises(SQLSpecError, match="no current WAL location"):
        driver.current_wal_lsn()

    conn.queue_result(rows=[(True,)], columns=[("coalesce", 16)], rowcount=1)
    assert driver.has_replayed_wal_lsn("0/16B3748") is True

    with pytest.raises(ImproperConfigurationError, match="nonempty string"):
        driver.has_replayed_wal_lsn("   ")


def test_data_dictionary_property_is_lazily_cached() -> None:
    """Verify driver.data_dictionary lazily instantiates and caches Pg8000DataDictionary."""
    driver, _ = _make_driver()
    first = driver.data_dictionary
    second = driver.data_dictionary

    assert isinstance(first, Pg8000DataDictionary)
    assert first is second


def test_session_context_yields_pg8000_driver_and_marks_closed() -> None:
    """Verify Pg8000SessionContext constructs Pg8000Driver and cleans up on exit."""
    conn = FakePg8000Connection()
    released: list[Any] = []

    def acquire() -> Pg8000Connection:
        return cast("Pg8000Connection", conn)

    def release(
        c: Any, *, exc_type: type[BaseException] | None = None, exc_val: BaseException | None = None, exc_tb: Any = None
    ) -> None:
        _ = (exc_type, exc_val, exc_tb)
        released.append(c)

    ctx = Pg8000SessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=default_statement_config,
        driver_features={},
        prepare_driver=lambda drv: drv,
    )

    with ctx as session:
        assert isinstance(session, Pg8000Driver)
        assert session.connection is conn

    assert released == [conn]
    assert session.connection is not conn
    with pytest.raises(SQLSpecError):
        session.execute("SELECT 1")


def test_collect_rows_and_resolve_rowcount_direct_helpers() -> None:
    """Verify driver.collect_rows and driver.resolve_rowcount delegate cleanly."""
    driver, conn = _make_driver()
    cursor = conn.cursor()
    cursor.description = [("id", 23, None, None, None, None, None), ("name", 25, None, None, None, None, None)]
    cursor.rowcount = 4

    rows, col_names, count = driver.collect_rows(cursor, [(1, "a"), (2, "b")])

    assert rows == [(1, "a"), (2, "b")]
    assert col_names == ["id", "name"]
    assert count == 2
    assert driver.resolve_rowcount(cursor) == 4


def _make_driver(
    conn: FakePg8000Connection | None = None,
    *,
    driver_features: dict[str, Any] | None = None,
    enable_caching: bool = False,
) -> tuple[Pg8000Driver, FakePg8000Connection]:
    connection = conn or FakePg8000Connection()
    config = default_statement_config.replace(enable_caching=enable_caching)
    driver = Pg8000Driver(
        connection=cast("Pg8000Connection", connection), statement_config=config, driver_features=driver_features
    )
    return driver, connection
