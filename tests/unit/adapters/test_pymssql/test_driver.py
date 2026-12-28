"""pymssql driver tests."""

import datetime as dt
from typing import Any, cast

import pymssql
import pytest
from pymssql import IntegrityError as PymssqlIntegrityError

from sqlspec import StatementStack
from sqlspec.adapters.pymssql._typing import PymssqlConnection, PymssqlRawCursor, PymssqlSessionContext
from sqlspec.adapters.pymssql.core import default_statement_config
from sqlspec.adapters.pymssql.driver import PymssqlDriver
from sqlspec.core import SQL
from sqlspec.exceptions import (
    ImproperConfigurationError,
    SQLSpecError,
    StackExecutionError,
    TransactionError,
    UniqueViolationError,
)
from tests.unit.adapters.test_pymssql._fakes import FakeConnection, FakeCursor

UNSAFE_SAVEPOINT_NAMES = ["1; DROP TABLE users", "sp-1", "sp 1", "", '"sp"']


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        (
            [{"name": "Ada", "id": 1}, {"name": "Grace", "id": 2}],
            [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}],
        ),
        ([(1, "Ada"), (2, "Grace")], [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}]),
        ([], []),
    ],
    ids=["dict", "tuple", "empty"],
)
def test_execute_maps_pymssql_row_formats(
    rows: list[tuple[int, str] | dict[str, int | str]], expected: list[dict[str, int | str]]
) -> None:
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor(rows=rows, description=[("id",), ("name",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))

    result = driver.execute("SELECT id, name FROM dbo.users")

    assert result.get_data() == expected
    assert result.column_names == ["id", "name"]
    assert len(cursor.calls) == 1


@pytest.mark.parametrize("bad_name", UNSAFE_SAVEPOINT_NAMES)
def test_pymssql_savepoint_overrides_reject_unsafe_names(bad_name: str) -> None:
    """The T-SQL savepoint overrides must reject unsafe identifiers before interpolation."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection()))

    with pytest.raises(TransactionError):
        driver.create_savepoint(bad_name)
    with pytest.raises(TransactionError):
        driver.release_savepoint(bad_name)
    with pytest.raises(TransactionError):
        driver.rollback_to_savepoint(bad_name)


def test_pymssql_savepoint_overrides_accept_valid_name() -> None:
    """A safe savepoint name should pass validation and reach the underlying execute path."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor()
    connection = FakeConnection(cursor)
    driver = PymssqlDriver(cast("PymssqlConnection", connection))

    driver.create_savepoint("sp1")
    driver.rollback_to_savepoint("sp1")

    executed_sql = [call[0] for call in cursor.calls]
    assert "SAVE TRANSACTION sp1" in executed_sql
    assert "ROLLBACK TRANSACTION sp1" in executed_sql


def test_dispatch_execute_select_compiles_to_pyformat_and_collects_rows() -> None:
    """SELECT dispatch should execute pyformat SQL and return fetched rows."""
    from sqlspec.adapters.pymssql.core import default_statement_config
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor(rows=[(1, "Ada")], description=[("id",), ("name",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)), statement_config=default_statement_config)
    statement = SQL("SELECT id, name FROM dbo.users WHERE id = ?", 1, statement_config=default_statement_config)

    result = driver.dispatch_execute(cast("PymssqlRawCursor", cursor), statement)

    assert cursor.calls == [("SELECT id, name FROM dbo.users WHERE id = %s", (1,))]
    assert result.selected_data == [(1, "Ada")]
    assert result.column_names == ["id", "name"]
    assert result.data_row_count == 1


def test_execute_output_into_does_not_fetch_client_rows() -> None:
    """OUTPUT INTO must not fetch a result set that the native cursor does not expose."""

    class OutputIntoCursor(FakeCursor):
        def fetchall(self) -> list[Any]:
            msg = "OUTPUT INTO does not expose a client result set"
            raise AssertionError(msg)

    cursor = OutputIntoCursor(rowcount=1)
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))

    result = driver.execute("INSERT INTO dbo.users OUTPUT inserted.id INTO @ids DEFAULT VALUES")

    assert result.rows_affected == 1
    assert result.get_data() == []


def test_dispatch_execute_many_uses_executemany_and_rowcount() -> None:
    """execute_many dispatch should forward batch parameters to pymssql."""
    from sqlspec.adapters.pymssql.core import default_statement_config
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor(rowcount=2)
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)), statement_config=default_statement_config)
    statement = SQL(
        "INSERT INTO dbo.users (id) VALUES (?)", [(1,), (2,)], statement_config=default_statement_config, is_many=True
    )

    result = driver.dispatch_execute_many(cast("PymssqlRawCursor", cursor), statement)

    assert cursor.many_calls == [("INSERT INTO dbo.users (id) VALUES (%s)", [(1,), (2,)])]
    assert result.rowcount_override == 2
    assert result.is_many_result is True


@pytest.mark.parametrize("finish", ["commit", "rollback"])
def test_autocommit_transaction_is_ended_with_tsql(finish: str) -> None:
    """pymssql ignores commit() and rollback() under autocommit, so the driver ends its own transaction."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor()
    connection = FakeConnection(cursor)
    driver = PymssqlDriver(cast("PymssqlConnection", connection))

    driver.begin()
    getattr(driver, finish)()

    statement = "COMMIT TRANSACTION" if finish == "commit" else "ROLLBACK TRANSACTION"
    assert cursor.calls == [("BEGIN TRANSACTION", None), (f"IF @@TRANCOUNT > 0 {statement}", None)]
    assert driver._connection_in_transaction() is False


@pytest.mark.parametrize("finish", ["commit", "rollback"])
def test_non_autocommit_transaction_uses_connection_boundaries(finish: str) -> None:
    """Without autocommit, pymssql's connection commit() and rollback() end the open transaction."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor()
    connection = FakeConnection(cursor)
    connection.autocommit(False)
    driver = PymssqlDriver(cast("PymssqlConnection", connection))

    driver.begin()
    getattr(driver, finish)()

    assert cursor.calls == []
    assert (connection.commits, connection.rollbacks) == ((1, 0) if finish == "commit" else (0, 1))


def test_begin_reuses_the_open_transaction_without_autocommit() -> None:
    """A connection with autocommit disabled already holds a transaction, so begin issues no SQL."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor()
    connection = FakeConnection(cursor)
    connection.autocommit(False)
    driver = PymssqlDriver(cast("PymssqlConnection", connection))

    driver.begin()

    assert cursor.calls == []
    assert driver._connection_in_transaction() is True
    driver.commit()
    assert driver._connection_in_transaction() is False


def test_exception_handler_maps_pymssql_errors() -> None:
    """pymssql exception handlers should surface mapped SQLSpec exceptions."""
    from sqlspec.adapters.pymssql.driver import PymssqlExceptionHandler

    handler = PymssqlExceptionHandler()

    handled = handler._handle_exception(
        PymssqlIntegrityError, PymssqlIntegrityError("Violation of UNIQUE KEY constraint (2627)")
    )

    assert handled is True
    assert isinstance(handler.pending_exception, UniqueViolationError)


def test_commit_wraps_driver_errors() -> None:
    """Commit failures should be wrapped in SQLSpecError."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    class FailingConnection(FakeConnection):
        def commit(self) -> None:
            raise PymssqlIntegrityError("commit failed")

    driver = PymssqlDriver(cast("PymssqlConnection", FailingConnection()))

    with pytest.raises(SQLSpecError, match="Failed to commit SQL Server transaction"):
        driver.commit()


def test_collect_rows_returns_column_names() -> None:
    """The direct row collection hook should match SyncDriverAdapterBase expectations."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor(description=[("id",), ("name",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))

    rows, column_names, row_count = driver.collect_rows(cast("PymssqlRawCursor", cursor), [(1, "Ada")])

    assert rows == [(1, "Ada")]
    assert column_names == ["id", "name"]
    assert row_count == 1


def test_select_stream_uses_fetchmany_chunks() -> None:
    """The pymssql driver should stream rows with cursor.fetchmany()."""
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor(rows=[(1, "Ada"), (2, "Grace"), (3, "Linus")], description=[("id",), ("name",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))

    with driver.select_stream("SELECT id, name FROM dbo.users", native_only=True, chunk_size=2) as stream:
        rows = list(stream)

    assert rows == [{"id": 1, "name": "Ada"}, {"id": 2, "name": "Grace"}, {"id": 3, "name": "Linus"}]
    assert cursor.calls == [("SELECT id, name FROM dbo.users", None)]
    assert cursor.fetchmany_sizes == [2, 2, 2]
    assert cursor.closed is True


@pytest.mark.parametrize("finish", ["commit", "rollback"])
def test_connection_in_transaction_tracks_successful_boundaries(finish: str) -> None:
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection()))
    assert driver._connection_in_transaction() is False
    driver.begin()
    assert driver._connection_in_transaction() is True
    getattr(driver, finish)()
    assert driver._connection_in_transaction() is False


@pytest.mark.parametrize("operation", ["begin", "commit", "rollback"])
def test_failed_transaction_boundary_preserves_state(operation: str, monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    connection = FakeConnection()
    driver = PymssqlDriver(cast("PymssqlConnection", connection))
    if operation != "begin":
        driver.begin()
    failure = PymssqlIntegrityError("boundary failed")

    def fail(*_args: object) -> None:
        raise failure

    monkeypatch.setattr(connection.cursor_obj, "execute", fail)
    with pytest.raises(SQLSpecError) as caught:
        getattr(driver, operation)()
    assert caught.value.__cause__ is failure
    assert driver._connection_in_transaction() is (operation == "commit")


@pytest.mark.parametrize("fails", [False, True])
def test_execute_stack_preserves_caller_transaction(fails: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    connection = FakeConnection(FakeCursor(rowcount=1))
    driver = PymssqlDriver(cast("PymssqlConnection", connection))
    driver.begin()
    stack = StatementStack().push_execute("INSERT INTO users (id) VALUES (1)")
    if fails:
        failure = RuntimeError("statement failed")
        execute = connection.cursor_obj.execute

        def fail(sql: str, parameters: object = None) -> None:
            execute(sql, parameters)
            if sql.startswith("INSERT"):
                raise failure

        monkeypatch.setattr(connection.cursor_obj, "execute", fail)
        with pytest.raises(StackExecutionError) as caught:
            driver.execute_stack(stack)
        assert caught.value.__cause__ is failure
    else:
        result = driver.execute_stack(stack)
        assert len(result) == 1
        assert result[0].rows_affected == 1
    assert not any("COMMIT" in sql or "ROLLBACK" in sql for sql, _ in connection.cursor_obj.calls)
    assert driver._connection_in_transaction() is True
    assert sum(sql == "BEGIN TRANSACTION" for sql, _ in connection.cursor_obj.calls) == 1
    driver.rollback()
    assert connection.cursor_obj.calls[-1] == ("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION", None)


def test_pymssql_driver_escapes_literal_percent_across_execution_paths() -> None:
    """dispatch_execute, dispatch_execute_script, _execute_cache_hit, and select_stream must escape literal %."""
    from types import SimpleNamespace

    from sqlspec.adapters.pymssql.core import default_statement_config
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor(rows=[(1, "Ada")], description=[("id",), ("name",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)), statement_config=default_statement_config)

    stmt = SQL(
        "SELECT id, name FROM dbo.users WHERE name LIKE '%s3://%' AND id = ?",
        1,
        statement_config=default_statement_config,
    )
    driver.dispatch_execute(cast("PymssqlRawCursor", cursor), stmt)
    assert cursor.calls[-1] == (
        "SELECT id, name FROM dbo.users WHERE name LIKE '%s3://%' AND id = %(_sqlspec_p0)s",
        {"_sqlspec_p0": 1},
    )

    script_stmt = SQL("UPDATE dbo.users SET note = '%data%' WHERE id = ?", 1, statement_config=default_statement_config)
    driver.dispatch_execute_script(cast("PymssqlRawCursor", cursor), script_stmt)
    assert cursor.calls[-1] == ("UPDATE dbo.users SET note = '%data%' WHERE id = %(_sqlspec_p0)s", {"_sqlspec_p0": 1})

    from sqlspec.core.statement import ProcessedState

    cached = SimpleNamespace(
        compiled_sql="SELECT id, name FROM dbo.users WHERE name LIKE '%s3://%' AND id = %s",
        expression=None,
        operation_type="SELECT",
        operation_profile=SimpleNamespace(returns_rows=True, modifies_rows=False),
        input_named_parameters=(),
        processed_state=ProcessedState("", ()),
    )
    driver._execute_cache_hit(
        "SELECT id, name FROM dbo.users WHERE name LIKE '%s3://%' AND id = %s", [7], cast("Any", cached)
    )
    assert cursor.calls[-1] == (
        "SELECT id, name FROM dbo.users WHERE name LIKE '%s3://%' AND id = %(_sqlspec_p0)s",
        {"_sqlspec_p0": 7},
    )

    with driver.select_stream(
        "SELECT id, name FROM dbo.users WHERE name LIKE '%s3://%' AND id = ?", 9, native_only=True
    ) as stream:
        list(stream)
    assert cursor.calls[-1] == (
        "SELECT id, name FROM dbo.users WHERE name LIKE '%s3://%' AND id = %(_sqlspec_p0)s",
        {"_sqlspec_p0": 9},
    )


def test_pymssql_load_from_arrow_truncates_and_inserts_batches() -> None:
    """load_from_arrow should support overwrite mode and batch insert Arrow records via executemany."""
    pa = pytest.importorskip("pyarrow")
    from sqlspec.adapters.pymssql.config import PymssqlConfig
    from sqlspec.adapters.pymssql.driver import PymssqlDriver

    cursor = FakeCursor(rowcount=2)
    connection = FakeConnection(cursor)
    driver = PymssqlDriver(cast("PymssqlConnection", connection), driver_features=PymssqlConfig().driver_features)
    table = pa.table({"id": [1, 2], "label": ["50%", "100%"]})

    job = driver.load_from_arrow("dbo.metrics", table, overwrite=True)

    assert job.telemetry["rows_processed"] == 2
    assert cursor.calls[0] == ("DELETE FROM [dbo].[metrics]", None)
    assert cursor.many_calls == [
        ("INSERT INTO [dbo].[metrics] ([id], [label]) VALUES (%s, %s)", [(1, "50%"), (2, "100%")])
    ]


def test_pymssql_transaction_lifecycle() -> None:
    """begin(), commit(), and rollback() manage transaction active flags and are idempotent."""
    cursor = FakeCursor()
    conn = FakeConnection(cursor)
    conn.autocommit_state = True
    driver = PymssqlDriver(cast("Any", conn))

    driver.begin()
    assert driver._connection_in_transaction() is True
    driver.begin()
    assert driver._connection_in_transaction() is True

    driver.commit()
    assert driver._connection_in_transaction() is False
    driver.commit()
    assert driver._connection_in_transaction() is False

    driver.begin()
    assert driver._connection_in_transaction() is True
    driver.rollback()
    assert driver._connection_in_transaction() is False
    driver.rollback()
    assert driver._connection_in_transaction() is False


def test_cache_hit_fast_path_percent_escape() -> None:
    """Parameterized queries without literal percents take the cache-hit fast path."""
    from types import SimpleNamespace

    from sqlspec.core.statement import ProcessedState

    cursor = FakeCursor(description=[("id",), ("name",)])
    cursor.rows = [(1, "Ada")]
    conn = FakeConnection(cursor)
    driver = PymssqlDriver(cast("Any", conn))
    cached = SimpleNamespace(
        compiled_sql="SELECT [id], [name] FROM [dbo].[users] WHERE [id] = %s",
        expression=None,
        operation_type="SELECT",
        operation_profile=SimpleNamespace(returns_rows=True, modifies_rows=False),
        input_named_parameters=(),
        processed_state=ProcessedState("", ()),
    )

    result = driver._execute_cache_hit(
        "SELECT [id], [name] FROM [dbo].[users] WHERE [id] = %s", (1,), cast("Any", cached)
    )
    assert result.get_data() == [{"id": 1, "name": "Ada"}]


def test_session_context_initialization() -> None:
    """PymssqlSessionContext accepts explicit driver_cls factory without dynamic import."""
    cursor = FakeCursor()
    conn = FakeConnection(cursor)
    context = PymssqlSessionContext(
        acquire_connection=lambda: conn,
        release_connection=lambda *args, **kwargs: None,
        statement_config=default_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_cls=PymssqlDriver,
    )
    with context as driver:
        assert isinstance(driver, PymssqlDriver)


def test_set_migration_session_schema_raises_pending_exception_when_row_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deferred exception checks still run when no identity row is returned."""
    cursor = FakeCursor(rows=[])
    conn = FakeConnection(cursor)
    driver = PymssqlDriver(cast("Any", conn))
    handler = driver.handle_database_exceptions()
    handler.pending_exception = SQLSpecError("deferred migration failure")
    monkeypatch.setattr(PymssqlDriver, "handle_database_exceptions", lambda _self: handler)

    with pytest.raises(SQLSpecError, match="deferred migration failure"):
        driver.set_migration_session_schema("audit")


_NO_PARAMS = object()


class _StrictPymssqlCursor(FakeCursor):
    """Cursor that mirrors pymssql's NoParams sentinel behavior via ``*args``."""

    def __init__(self, rows: "list[Any] | None" = None, description: "list[tuple[str, ...]] | None" = None) -> None:
        super().__init__(rows=rows, description=description)
        self.raw_calls: list[tuple[Any, ...]] = []

    def execute(self, sql: str, parameters: Any = _NO_PARAMS) -> None:
        if parameters is _NO_PARAMS:
            self.raw_calls.append((sql,))
            self.calls.append((sql, None))
        else:
            self.raw_calls.append((sql, parameters))
            self.calls.append((sql, parameters))


@pytest.mark.parametrize(
    ("mode", "sql"),
    [
        ("select", "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%'"),
        ("select", "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%'"),
        ("script", "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%';"),
        ("stream", "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%'"),
        ("stream", "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%' OR t.v LIKE '%data%'"),
    ],
    ids=["select-s3", "select-data", "script-s3", "stream-s3", "stream-both"],
)
def test_parameterless_execution_omits_params_argument(mode: str, sql: str) -> None:
    """Parameterless calls omit the second cursor.execute argument so pymssql skips substitution."""
    cursor = _StrictPymssqlCursor(rows=[(1,)], description=[("c",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))
    if mode == "select":
        assert driver.select(sql) == [{"c": 1}]
    elif mode == "script":
        driver.execute_script(sql)
    else:
        stream = driver.dispatch_select_stream(SQL(sql, statement_config=default_statement_config), chunk_size=10)
        assert stream is not None
        with stream:
            assert list(stream) == [{"c": 1}]
    assert len(cursor.raw_calls) == 1
    assert len(cursor.raw_calls[0]) == 1
    assert "%s3://%" in cursor.raw_calls[0][0] or "%data%" in cursor.raw_calls[0][0]


@pytest.mark.parametrize(
    ("sql", "param", "expected_call"),
    [
        (
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%' AND 1 = ?",
            1,
            ("SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%' AND 1 = %(_sqlspec_p0)s", {"_sqlspec_p0": 1}),
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%' AND 1 = ?",
            1,
            ("SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%' AND 1 = %(_sqlspec_p0)s", {"_sqlspec_p0": 1}),
        ),
        ("SELECT '100% done' AS v, ? AS p", 1, ("SELECT '100% done' AS v, %s AS p", (1,))),
        ("SELECT '%(other)s' AS v, ? AS p", 1, ("SELECT '%(other)s' AS v, %s AS p", (1,))),
    ],
    ids=["like-s3-param", "like-data-param", "percent-done-param", "literal-named-param"],
)
def test_parameterized_literal_percent_binds_by_name(sql: str, param: int, expected_call: "tuple[str, Any]") -> None:
    """Literal %s/%d bind by name; bare % and literal %(name)s stay positional without doubling."""
    cursor = _StrictPymssqlCursor(rows=[(1,)], description=[("c",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))
    driver.select(sql, param)
    assert cursor.raw_calls == [expected_call]


class _QueuedCursor(FakeCursor):
    """Multi-query cursor returning scripted responses in call order."""

    def __init__(self, responses: list[tuple[list[Any], list[tuple[Any, ...]] | None] | Exception]) -> None:
        super().__init__()
        self._responses = list(responses)

    def execute(self, sql: str, parameters: Any = None) -> None:
        self.calls.append((sql, parameters))
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        self.rows, description = response
        self.description = cast("Any", description)


def test_select_to_arrow_resolves_all_null_types_via_dmv_and_concats() -> None:
    """select_to_arrow queries sys.dm_exec_describe_first_result_set for all-NULL ambiguous columns."""
    pa = pytest.importorskip("pyarrow")
    description = [
        ("id", pymssql.NUMBER, None, None, None, None, False),
        ("seen_at", pymssql.BINARY, None, None, None, None, True),
        ("attempts", pymssql.NUMBER, None, None, None, None, True),
        ("score", pymssql.NUMBER, None, None, None, None, True),
        ("label", pymssql.STRING, None, None, None, None, True),
    ]
    cursor = _QueuedCursor([
        ([(1, dt.datetime(2026, 1, 1, 12, 0), 3, 1.5, "ok")], description),
        ([(2, None, None, None, None)], description),
        (
            [
                ("id", "int"),
                ("seen_at", "datetime2(7)"),
                ("attempts", "int"),
                ("score", "float"),
                ("label", "nvarchar(50)"),
            ],
            [("name", pymssql.STRING), ("system_type_name", pymssql.STRING)],
        ),
    ])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))

    first = driver.select_to_arrow("SELECT id, seen_at, attempts, score, label FROM dbo.events WHERE id = ?", 1)
    assert len(cursor.calls) == 1

    second = driver.select_to_arrow("SELECT id, seen_at, attempts, score, label FROM dbo.events WHERE id = ?", 2)
    assert len(cursor.calls) == 3
    assert "sys.dm_exec_describe_first_result_set" in cursor.calls[2][0]
    assert cursor.calls[2][1] == (
        "SELECT id, seen_at, attempts, score, label FROM dbo.events WHERE id = @_sqlspec_d0",
        "@_sqlspec_d0 bigint",
    )

    second_table = second.get_data()
    assert second_table.schema.field("seen_at").type == pa.timestamp("us")
    assert second_table.schema.field("attempts").type == pa.int32()
    assert second_table.schema.field("score").type == pa.float64()
    assert second_table.schema.field("label").type == pa.string()
    assert second.metadata["column_types"] == {
        "id": "null",
        "seen_at": "timestamp",
        "attempts": "int32",
        "score": "float64",
        "label": "string",
    }

    merged = pa.concat_tables([first.get_data(), second_table], promote_options="permissive")
    assert merged.schema.field("seen_at").type == pa.timestamp("us")
    assert merged.schema.field("attempts").type == pa.int64()
    assert merged.schema.field("score").type == pa.float64()
    assert merged.schema.field("label").type == pa.string()


@pytest.mark.parametrize(
    "dmv_response",
    [([], [("name", pymssql.STRING), ("system_type_name", pymssql.STRING)]), RuntimeError("temp table unsupported")],
    ids=["empty-dmv", "dmv-error"],
)
def test_select_to_arrow_keeps_arrow_null_when_dmv_unavailable(dmv_response: Any) -> None:
    """Ambiguous all-NULL columns remain Arrow null when metadata inspection returns no rows or raises."""
    pa = pytest.importorskip("pyarrow")
    description = [
        ("id", pymssql.NUMBER, None, None, None, None, False),
        ("seen_at", pymssql.BINARY, None, None, None, None, True),
        ("created_at", pymssql.DATETIME, None, None, None, None, True),
        ("label", pymssql.STRING, None, None, None, None, True),
    ]
    cursor = _QueuedCursor([
        ([(1, dt.datetime(2026, 1, 1, 12, 0), dt.datetime(2026, 1, 1, 12, 0), "ok")], description),
        ([(2, None, None, None)], description),
        dmv_response,
    ])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))

    first = driver.select_to_arrow("SELECT id, seen_at, created_at, label FROM #tmp").get_data()
    second = driver.select_to_arrow("SELECT id, seen_at, created_at, label FROM #tmp").get_data()

    assert second.schema.field("seen_at").type == pa.null()
    assert second.schema.field("created_at").type == pa.timestamp("us")
    assert second.schema.field("label").type == pa.string()
    merged = pa.concat_tables([first, second], promote_options="permissive")
    assert merged.schema.field("seen_at").type == pa.timestamp("us")


def test_select_to_arrow_skips_dmv_for_unambiguous_or_explicit_schema_and_native_only() -> None:
    """Explicit arrow_schema and unambiguous all-NULL columns avoid DMV queries; native_only raises."""
    pa = pytest.importorskip("pyarrow")
    unambiguous = [
        ("label", pymssql.STRING, None, None, None, None, True),
        ("created_at", pymssql.DATETIME, None, None, None, None, True),
    ]
    ambiguous = [
        ("seen_at", pymssql.BINARY, None, None, None, None, True),
        ("attempts", pymssql.NUMBER, None, None, None, None, True),
    ]
    cursor = _QueuedCursor([([(None, None)], unambiguous), ([(None, None)], ambiguous)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))

    table = driver.select_to_arrow("SELECT label, created_at FROM dbo.events").get_data()
    assert len(cursor.calls) == 1
    assert table.schema.field("label").type == pa.string()
    assert table.schema.field("created_at").type == pa.timestamp("us")

    explicit = pa.schema([("seen_at", pa.timestamp("us")), ("attempts", pa.int64())])
    explicit_table = driver.select_to_arrow(
        "SELECT seen_at, attempts FROM dbo.events", arrow_schema=explicit
    ).get_data()
    assert len(cursor.calls) == 2
    assert explicit_table.schema == explicit

    with pytest.raises(ImproperConfigurationError, match="native Arrow"):
        driver.select_to_arrow("SELECT 1", native_only=True)


def test_stream_source_populates_column_types() -> None:
    """select_stream exposes neutral column_types from cursor.description once started."""
    cursor = FakeCursor(
        rows=[(1, "Ada", None)],
        description=cast("Any", [("id", pymssql.NUMBER), ("name", pymssql.STRING), ("seen_at", pymssql.BINARY)]),
    )
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))
    with driver.select_stream("SELECT id, name, seen_at FROM dbo.users", native_only=True, chunk_size=10) as stream:
        assert next(stream) == {"id": 1, "name": "Ada", "seen_at": None}
        assert stream.column_types == {"id": "null", "name": "string", "seen_at": "null"}


@pytest.mark.parametrize("operation", ["begin", "commit", "rollback"])
def test_pymssql_transaction_boundaries_map_dbapi_errors(operation: str) -> None:
    """begin(), commit(), and rollback() map PymssqlError instances to domain exceptions."""
    from sqlspec.exceptions import DeadlockError

    native = pymssql.OperationalError(1205, b"Transaction was deadlocked")

    class FailingCursor(FakeCursor):
        def execute(self, sql: str, parameters: Any = None) -> None:
            raise native

    class FailingConnection(FakeConnection):
        def __init__(self) -> None:
            super().__init__(FailingCursor())
            self.autocommit_state = True

    driver = PymssqlDriver(cast("PymssqlConnection", FailingConnection()))
    if operation != "begin":
        driver._transaction_active = True
        driver._explicit_transaction = True
    with pytest.raises(DeadlockError) as exc_info:
        getattr(driver, operation)()
    assert exc_info.value.__cause__ is native


def test_pymssql_migration_helpers_and_stream_source_run_inside_active_exception() -> None:
    """Migration helpers and stream source run cleanly inside an active except handler."""
    cursor = FakeCursor(rows=[("dbo", "dbo")], description=[("user_name",), ("schema_name",)])
    driver = PymssqlDriver(cast("PymssqlConnection", FakeConnection(cursor)))
    try:
        raise ValueError("ambient error")
    except ValueError:
        driver.set_migration_session_schema("app")
        assert driver.has_schema("app") is True
        driver.reset_migration_session_schema()
        with driver.select_stream("SELECT 1", native_only=True, chunk_size=5) as stream:
            assert len(list(stream)) == 1
