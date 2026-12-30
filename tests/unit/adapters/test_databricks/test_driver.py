"""Unit tests for Databricks sync driver execution, transactions, async queries, and correlation tags."""

import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.core import build_statement_config, driver_profile
from sqlspec.adapters.databricks.data_dictionary import DatabricksSyncDataDictionary
from sqlspec.adapters.databricks.driver import DatabricksDriver, DatabricksExceptionHandler
from sqlspec.core.parameters._registry import get_driver_profile
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    NotFoundError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
)
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime
from sqlspec.utils.correlation import CorrelationContext
from tests.unit.adapters.test_databricks.conftest import (
    DatabricksConnectionFake,
    DatabricksCursorFake,
    OperationalError,
    ProgrammingError,
    ServerOperationError,
    SessionAlreadyClosedError,
)


class _ClosingStubCursor:
    """Minimal tracked cursor double recording close invocations."""

    def __init__(self, *, fail_close: bool = False) -> None:
        self.fail_close = fail_close
        self.close_count = 0
        self.closed = False

    def close(self) -> None:
        self.close_count += 1
        self.closed = True
        if self.fail_close:
            raise RuntimeError("cursor close failed")


def test_databricks_driver_lazy_import_isolation() -> None:
    """Importing databricks driver must not eagerly import databricks.sql, pandas, or pyarrow."""
    repo_root = Path(__file__).resolve().parents[4]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root)
    script = (
        "import importlib, sys; "
        "importlib.import_module('sqlspec.adapters.databricks.driver'); "
        "forbidden = ('databricks', 'databricks.sql', 'pandas', 'pyarrow'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'Unexpectedly loaded: {loaded}'"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env)
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_databricks_driver_registers_profile_and_exports() -> None:
    """Driver module registers the databricks profile and declares expected class metadata."""
    assert get_driver_profile("databricks") is driver_profile
    assert DatabricksDriver.dialect == "databricks"
    assert DatabricksDriver.native_arrow_export is True


@pytest.mark.parametrize("enable_json_deserialization", [True, False])
@pytest.mark.parametrize("enable_lowercase_column_names", [True, False])
def test_select_normalizes_column_names_and_decodes_variant(
    databricks_connection: DatabricksConnectionFake,
    enable_json_deserialization: bool,
    enable_lowercase_column_names: bool,
) -> None:
    """Single SELECT folds uppercase names, preserves mixed case, decodes VARIANT JSON, and closes cursor."""
    databricks_connection.default_result = {
        "description": [
            ("ID", "INT", None, None, None, None, False),
            ("camelCase", "STRING", None, None, None, None, True),
            ("PAYLOAD", "VARIANT", None, None, None, None, True),
        ],
        "rows": [(7, "kept", '{"k": 1}')],
    }
    driver = DatabricksDriver(
        databricks_connection,
        driver_features={
            "enable_json_deserialization": enable_json_deserialization,
            "enable_lowercase_column_names": enable_lowercase_column_names,
        },
    )
    rows = driver.select("SELECT id, payload FROM t WHERE id = ?", 7)
    id_key = "id" if enable_lowercase_column_names else "ID"
    payload_key = "payload" if enable_lowercase_column_names else "PAYLOAD"
    expected_payload: Any = {"k": 1} if enable_json_deserialization else '{"k": 1}'
    assert rows == [{id_key: 7, "camelCase": "kept", payload_key: expected_payload}]
    sql, params, kwargs = databricks_connection.calls[-1]
    assert "?" in sql
    assert list(params) == [7]
    assert kwargs == {}
    assert databricks_connection.cursors[-1].closed


def test_insert_dml_serializes_variant_json_and_returns_rowcount(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """DML execution serializes JSON payloads, returns rowcount, and yields no selected rows."""
    driver = DatabricksDriver(databricks_connection)
    result = driver.execute("INSERT INTO t (id, payload) VALUES (?, ?)", 1, {"nested": [1, 2]})
    assert result.rows_affected == 1
    assert result.get_data() == []
    _, params, kwargs = databricks_connection.calls[-1]
    assert list(params) == [1, '{"nested":[1,2]}']
    assert kwargs == {}
    assert databricks_connection.cursors[-1].closed


@pytest.mark.parametrize(("paramstyle", "expected_placeholder"), [("qmark", "?"), ("named", ":item_id")])
def test_select_supports_qmark_and_named_paramstyles(
    databricks_connection: DatabricksConnectionFake, paramstyle: str, expected_placeholder: str
) -> None:
    """Driver honors configured qmark and named statement configs."""
    databricks_connection.default_result = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "rows": [(5,)],
    }
    driver = DatabricksDriver(databricks_connection, statement_config=build_statement_config(paramstyle=paramstyle))
    assert driver.select("SELECT id FROM t WHERE id = :item_id", item_id=5) == [{"id": 5}]
    sql, params, _ = databricks_connection.calls[-1]
    assert expected_placeholder in sql
    if paramstyle == "qmark":
        assert list(params) == [5]
    else:
        assert params == {"item_id": 5}


@pytest.mark.parametrize(("batch", "expected_rows", "expected_calls"), [([(1,), (2,)], 2, 1), ([], 0, 0)])
def test_execute_many_and_empty_batch(
    databricks_connection: DatabricksConnectionFake, batch: list[tuple[int]], expected_rows: int, expected_calls: int
) -> None:
    """execute_many forwards non-empty batches to cursor.executemany and skips empty batches."""
    driver = DatabricksDriver(databricks_connection)
    result = driver.execute_many("INSERT INTO t VALUES (?)", batch)
    assert result.rows_affected == expected_rows
    assert len(databricks_connection.calls) == expected_calls
    if expected_calls:
        sql, params, kwargs = databricks_connection.calls[0]
        assert sql == "INSERT INTO t VALUES (?)"
        assert params == [(1,), (2,)]
        assert kwargs == {}
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_execute_script_splits_backticks_and_begin_atomic_blocks(
    databricks_connection: DatabricksConnectionFake,
) -> None:
    """Script execution splits via the databricks dialect preserving backticks and BEGIN ATOMIC blocks."""
    script = (
        "SELECT `a;b` FROM `main`.`default`.`t`; "
        "BEGIN ATOMIC INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); END; "
        "SELECT 2;"
    )
    result = DatabricksDriver(databricks_connection).execute_script(script)
    assert result.total_statements == 3
    assert result.successful_statements == 3
    assert [call[0] for call in databricks_connection.calls] == [
        "SELECT `a;b` FROM `main`.`default`.`t`",
        "BEGIN ATOMIC INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); END;",
        "SELECT 2",
    ]
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_execute_script_with_bound_parameters_and_observers(databricks_connection: DatabricksConnectionFake) -> None:
    """Bound scripts bind parameters per statement and emit per-statement observer events."""
    events: list[Any] = []
    driver = DatabricksDriver(databricks_connection)
    driver.attach_observability(ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))))
    result = driver.execute_script(
        "INSERT INTO t VALUES (:first); INSERT INTO t VALUES (:second);", first=10, second=20
    )
    assert result.total_statements == 2
    assert [(call[0], list(call[1])) for call in databricks_connection.calls] == [
        ("INSERT INTO t VALUES (?)", [10]),
        ("INSERT INTO t VALUES (?)", [20]),
    ]
    script_events = [(event.script_ordinal, event.sql) for event in events if event.script_ordinal is not None]
    assert script_events == [(0, "INSERT INTO t VALUES (?)"), (1, "INSERT INTO t VALUES (?)")]
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_execute_script_emits_observer_events_for_raw_script(databricks_connection: DatabricksConnectionFake) -> None:
    """Raw scripts emit statement observer events with ordinals and close every cursor."""
    events: list[Any] = []
    driver = DatabricksDriver(databricks_connection)
    driver.attach_observability(ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))))
    result = driver.execute_script("CREATE TABLE a (id INT); INSERT INTO a VALUES (1);")
    assert result.total_statements == 2
    script_events = [(event.script_ordinal, event.sql) for event in events if event.script_ordinal is not None]
    assert script_events == [(0, "CREATE TABLE a (id INT)"), (1, "INSERT INTO a VALUES (1)")]
    assert all(cursor.closed for cursor in databricks_connection.cursors)


def test_execute_script_failure_maps_error_and_closes_cursors(
    databricks_connection: DatabricksConnectionFake, fake_databricks_sql: Any
) -> None:
    """Script failure on a later statement maps the Databricks error and closes all cursors."""
    _ = fake_databricks_sql
    databricks_connection.fail_on = "missing_table"
    databricks_connection.failure = ProgrammingError("table missing", sqlstate="42P01")
    with pytest.raises(NotFoundError, match="table missing"):
        DatabricksDriver(databricks_connection).execute_script(
            "INSERT INTO t VALUES (1); INSERT INTO missing_table VALUES (2);"
        )
    assert [call[0] for call in databricks_connection.calls] == [
        "INSERT INTO t VALUES (1)",
        "INSERT INTO missing_table VALUES (2)",
    ]
    assert all(cursor.closed for cursor in databricks_connection.cursors)


@pytest.mark.parametrize(
    ("sql", "expected_read_only"), [("SELECT 1 AS ID", "true"), ("INSERT INTO t (id) VALUES (1)", "false")]
)
def test_correlation_query_tags_use_is_read_only(sql: str, expected_read_only: str) -> None:
    """Correlation query tags merge session tags and mark read-only state via SQL.is_read_only()."""
    connection = DatabricksConnectionFake(query_tags={"team": "analytics", "env": "prod"})
    connection.default_result = {"description": [("ID", "INT", None, None, None, None, False)], "rows": [(1,)]}
    driver = DatabricksDriver(connection, driver_features={"enable_query_tag_correlation": True})

    with CorrelationContext.context("req-123"):
        driver.execute(sql)

    assert connection.calls[-1][2] == {
        "query_tags": {
            "team": "analytics",
            "env": "prod",
            "sqlspec_correlation": "req-123",
            "sqlspec_read_only": expected_read_only,
        }
    }


def test_correlation_query_tags_apply_across_cache_hits() -> None:
    """Repeated identical statements refresh per-request correlation query tags on cache hits."""
    connection = DatabricksConnectionFake(query_tags={"service": "worker"})
    connection.default_result = {"description": [("ID", "INT", None, None, None, None, False)], "rows": [(1,)]}
    driver = DatabricksDriver(connection, driver_features={"enable_query_tag_correlation": True})

    with CorrelationContext.context("corr-1"):
        driver.select("SELECT 1 AS ID")
    with CorrelationContext.context("corr-2"):
        driver.select("SELECT 1 AS ID")

    assert [call[2]["query_tags"] for call in connection.calls] == [
        {"service": "worker", "sqlspec_correlation": "corr-1", "sqlspec_read_only": "true"},
        {"service": "worker", "sqlspec_correlation": "corr-2", "sqlspec_read_only": "true"},
    ]


@pytest.mark.parametrize(("enable_correlation", "correlation_id"), [(False, "req-ignored"), (True, None)])
def test_query_tags_omitted_when_correlation_disabled_or_unset(
    enable_correlation: bool, correlation_id: str | None
) -> None:
    """query_tags kwarg is omitted when correlation is disabled or no correlation ID is active."""
    connection = DatabricksConnectionFake(query_tags={"team": "analytics"})
    connection.default_result = {"description": [("ID", "INT", None, None, None, None, False)], "rows": [(1,)]}
    driver = DatabricksDriver(connection, driver_features={"enable_query_tag_correlation": enable_correlation})

    if correlation_id is not None:
        with CorrelationContext.context(correlation_id):
            driver.select("SELECT 1 AS ID")
    else:
        driver.select("SELECT 1 AS ID")

    assert connection.calls[-1][2] == {}


class _NoPrivateQueryTagsCursor:
    """Minimal cursor double for connections without fake-only _query_tags."""

    def __init__(self, connection: "_NoPrivateQueryTagsConnection") -> None:
        self._connection = connection
        self.description = [("ID", "INT", None, None, None, None, False)]
        self.rowcount = 1

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> "_NoPrivateQueryTagsCursor":
        self._connection.calls.append((sql, parameters, dict(kwargs)))
        return self

    def fetchall(self) -> list[tuple[int]]:
        return [(1,)]

    def close(self) -> None:
        self._connection.cursor_closes += 1


class _NoPrivateQueryTagsConnection:
    """Connection double lacking ``_query_tags``, mirroring real connector handles."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.cursor_closes = 0

    def cursor(self) -> _NoPrivateQueryTagsCursor:
        return _NoPrivateQueryTagsCursor(self)


class _SingleConnPool:
    """Minimal pool double returning a single non-fake connection."""

    def __init__(self, connection: _NoPrivateQueryTagsConnection) -> None:
        self._connection = connection

    @contextmanager
    def get_connection(self) -> Iterator[_NoPrivateQueryTagsConnection]:
        yield self._connection

    def acquire(self) -> _NoPrivateQueryTagsConnection:
        return self._connection

    def release(self, connection: _NoPrivateQueryTagsConnection, *, discard: bool = False) -> None:
        _ = connection, discard


def test_correlation_preserves_configured_tags_without_connection_private_attr() -> None:
    """Configured session QUERY_TAGS and query_tags survive when connection lacks _query_tags."""
    raw_connection = _NoPrivateQueryTagsConnection()
    config = DatabricksConfig(
        connection_config={
            "session_configuration": {"QUERY_TAGS": "env:prod,team:platform"},
            "query_tags": {"service": "warehouse"},
        },
        connection_instance=_SingleConnPool(raw_connection),  # type: ignore[arg-type]
        driver_features={"enable_query_tag_correlation": True},
    )

    with config.provide_session() as driver, CorrelationContext.context("req-456"):
        driver.select("SELECT 1 AS ID")

    assert raw_connection.calls[-1][2] == {
        "query_tags": {
            "env": "prod",
            "team": "platform",
            "service": "warehouse",
            "sqlspec_correlation": "req-456",
            "sqlspec_read_only": "true",
        }
    }


def test_driver_preserves_feature_query_tags_without_connection_private_attr() -> None:
    """Direct DatabricksDriver preserves driver_features query_tags when connection lacks _query_tags."""
    raw_connection = _NoPrivateQueryTagsConnection()
    driver = DatabricksDriver(
        raw_connection,
        driver_features={
            "enable_query_tag_correlation": True,
            "session_configuration": {"QUERY_TAGS": "env:staging"},
            "query_tags": {"owner": "data"},
        },
    )

    with CorrelationContext.context("req-789"):
        driver.select("SELECT 1 AS ID")

    assert raw_connection.calls[-1][2] == {
        "query_tags": {"env": "staging", "owner": "data", "sqlspec_correlation": "req-789", "sqlspec_read_only": "true"}
    }


def test_transactions_default_ignore_transactions_behavior(databricks_connection: DatabricksConnectionFake) -> None:
    """With ignore_transactions=True, begin rejects interactive transactions while commit/rollback are no-ops."""
    driver = DatabricksDriver(databricks_connection)
    with pytest.raises(TransactionError, match="ignore_transactions=False"):
        driver.begin()
    assert driver._connection_in_transaction() is False
    driver.commit()
    driver.rollback()
    assert databricks_connection.calls == []
    assert (databricks_connection.commits, databricks_connection.rollbacks) == (0, 0)


def test_transactions_explicit_ignore_transactions_false() -> None:
    """With ignore_transactions=False, begin/commit/rollback execute and track transaction state."""
    connection = DatabricksConnectionFake(ignore_transactions=False)
    driver = DatabricksDriver(connection)

    driver.begin()
    assert connection.calls[-1][0] == "BEGIN TRANSACTION"
    assert driver._connection_in_transaction() is True

    driver.commit()
    assert connection.commits == 1
    assert driver._connection_in_transaction() is False

    driver.begin()
    assert driver._connection_in_transaction() is True
    driver.rollback()
    assert connection.rollbacks == 1
    assert driver._connection_in_transaction() is False


@pytest.mark.parametrize("operation", ["commit", "rollback"])
def test_transaction_commit_or_rollback_failure_keeps_in_transaction_true(
    operation: str, fake_databricks_sql: Any
) -> None:
    """Failed commit or rollback maps Databricks errors and preserves _in_transaction=True."""
    _ = fake_databricks_sql
    connection = DatabricksConnectionFake(ignore_transactions=False)
    driver = DatabricksDriver(connection)
    driver.begin()
    error = ServerOperationError("transaction conflict", sqlstate="25000")
    if operation == "commit":
        connection.commit_error = error
        with pytest.raises(SQLSpecError, match="transaction conflict"):
            driver.commit()
    else:
        connection.rollback_error = error
        with pytest.raises(SQLSpecError, match="transaction conflict"):
            driver.rollback()
    assert driver._connection_in_transaction() is True


def test_transaction_begin_failure_leaves_in_transaction_false(fake_databricks_sql: Any) -> None:
    """Failed begin() maps Databricks error and keeps _in_transaction=False."""
    _ = fake_databricks_sql
    connection = DatabricksConnectionFake(ignore_transactions=False)
    connection.fail_on = "BEGIN TRANSACTION"
    connection.failure = ServerOperationError("transactions unsupported on table", sqlstate="0A000")
    driver = DatabricksDriver(connection)
    with pytest.raises(SQLSpecError, match="transactions unsupported on table"):
        driver.begin()
    assert driver._connection_in_transaction() is False
    assert connection.cursors[-1].closed is True


@pytest.mark.parametrize("method_name", ["create_savepoint", "release_savepoint", "rollback_to_savepoint"])
def test_savepoints_raise_not_implemented(databricks_connection: DatabricksConnectionFake, method_name: str) -> None:
    """Savepoint operations raise NotImplementedError on Databricks."""
    driver = DatabricksDriver(databricks_connection)
    with pytest.raises(NotImplementedError, match="Databricks does not support savepoints"):
        getattr(driver, method_name)("sp_1")


def test_async_query_execute_and_fetch_select_lifecycle() -> None:
    """execute_async_query keeps cursor open until fetch_async_query_result materializes and closes it."""
    connection = DatabricksConnectionFake(query_tags={"app": "etl"})
    connection.default_result = {
        "description": [
            ("ANSWER", "INT", None, None, None, None, False),
            ("META", "VARIANT", None, None, None, None, True),
        ],
        "rows": [(42, '{"ok": true}')],
    }
    events: list[Any] = []
    driver = DatabricksDriver(connection, driver_features={"enable_query_tag_correlation": True})
    driver.attach_observability(ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))))

    with CorrelationContext.context("async-corr-1"):
        query_id = driver.execute_async_query("SELECT :val AS ANSWER, meta FROM t", val=42)

    assert query_id == "dbx-query-1"
    async_cursor = connection.cursors[-1]
    assert async_cursor.closed is False
    assert connection.calls[-1][2] == {
        "query_tags": {"app": "etl", "sqlspec_correlation": "async-corr-1", "sqlspec_read_only": "true"}
    }

    result = driver.fetch_async_query_result(query_id)
    assert async_cursor.async_result_fetched is True
    assert async_cursor.closed is True
    assert result.get_data() == [{"answer": 42, "meta": {"ok": True}}]
    assert len(events) == 2

    with pytest.raises(NotFoundError, match="dbx-query-1"):
        driver.fetch_async_query_result(query_id)


def test_async_query_dml_fetch_returns_rowcount(databricks_connection: DatabricksConnectionFake) -> None:
    """Async DML fetch without cursor.description returns affected rowcount and closes cursor."""
    driver = DatabricksDriver(databricks_connection)
    query_id = driver.execute_async_query("INSERT INTO t VALUES (?)", 9)
    cursor = databricks_connection.cursors[-1]
    assert cursor.closed is False

    result = driver.fetch_async_query_result(query_id)
    assert result.rows_affected == 1
    assert result.get_data() == []
    assert cursor.async_result_fetched is True
    assert cursor.closed is True


def test_async_query_cancel_closes_cursor_and_clears_tracking(databricks_connection: DatabricksConnectionFake) -> None:
    """cancel_query invokes cursor.cancel(), closes the cursor, and removes query tracking."""
    driver = DatabricksDriver(databricks_connection)
    query_id = driver.execute_async_query("SELECT 1")
    cursor = databricks_connection.cursors[-1]
    assert cursor.closed is False

    driver.cancel_query(query_id)
    assert cursor.cancelled is True
    assert cursor.cancel_count == 1
    assert cursor.closed is True

    with pytest.raises(NotFoundError, match=query_id):
        driver.fetch_async_query_result(query_id)
    with pytest.raises(NotFoundError, match=query_id):
        driver.cancel_query(query_id)


@pytest.mark.parametrize("method_name", ["fetch_async_query_result", "cancel_query"])
def test_async_query_unknown_id_raises_not_found(
    databricks_connection: DatabricksConnectionFake, method_name: str
) -> None:
    """Unknown asynchronous query identifiers raise NotFoundError."""
    driver = DatabricksDriver(databricks_connection)
    with pytest.raises(NotFoundError, match="missing-qid"):
        getattr(driver, method_name)("missing-qid")


def test_async_query_missing_query_id_closes_cursor_and_raises(databricks_connection: DatabricksConnectionFake) -> None:
    """When execute_async leaves cursor.query_id empty, cursor is closed and SQLSpecError is raised."""
    databricks_connection.results["SELECT 1 AS ID"] = {
        "description": [("ID", "INT", None, None, None, None, False)],
        "rows": [(1,)],
        "query_id": "",
    }
    driver = DatabricksDriver(databricks_connection)
    with pytest.raises(SQLSpecError, match="query identifier"):
        driver.execute_async_query("SELECT 1 AS ID")
    assert databricks_connection.cursors[-1].closed is True


@pytest.mark.parametrize("stage", ["submit", "fetch", "cancel"])
def test_async_query_errors_map_and_close_cursor(
    databricks_connection: DatabricksConnectionFake, stage: str, fake_databricks_sql: Any
) -> None:
    """Connector errors during async submit, fetch, or cancel map exceptions and close cursors."""
    _ = fake_databricks_sql
    driver = DatabricksDriver(databricks_connection)
    if stage == "submit":
        databricks_connection.fail_on = "SELECT"
        databricks_connection.failure = ServerOperationError("query canceled", sqlstate="57014")
        with pytest.raises(QueryTimeoutError, match="query canceled"):
            driver.execute_async_query("SELECT 1")
    elif stage == "fetch":
        query_id = driver.execute_async_query("SELECT 1")
        databricks_connection.async_result_error = ServerOperationError("timeout waiting", sqlstate="57014")
        with pytest.raises(QueryTimeoutError, match="timeout waiting"):
            driver.fetch_async_query_result(query_id)
    else:
        query_id = driver.execute_async_query("SELECT 1")
        databricks_connection.cancel_error = OperationalError("cancel denied", http_status=403)
        with pytest.raises(PermissionDeniedError, match="cancel denied"):
            driver.cancel_query(query_id)
    assert all(cursor.closed for cursor in databricks_connection.cursors)


@pytest.mark.parametrize(
    ("error", "expected_type"),
    [
        (ProgrammingError("syntax fail", sqlstate="42601"), SQLParsingError),
        (ServerOperationError("forbidden", http_status=403), PermissionDeniedError),
        (ServerOperationError("canceled", sqlstate="57014"), QueryTimeoutError),
    ],
)
def test_exception_handler_maps_databricks_errors_and_closes_cursor(
    databricks_connection: DatabricksConnectionFake,
    error: BaseException,
    expected_type: type[SQLSpecError],
    fake_databricks_sql: Any,
) -> None:
    """DatabricksExceptionHandler maps connector exceptions outside the context manager and closes cursors."""
    _ = fake_databricks_sql
    databricks_connection.fail_on = "SELECT"
    databricks_connection.failure = error
    with pytest.raises(expected_type):
        DatabricksDriver(databricks_connection).select("SELECT 1")
    assert databricks_connection.cursors[-1].closed


def test_exception_handler_ignores_non_databricks_errors() -> None:
    """Non-Databricks exceptions propagate untouched through DatabricksExceptionHandler."""
    handler = DatabricksExceptionHandler()
    with pytest.raises(ValueError, match="local error"), handler:
        raise ValueError("local error")
    assert handler.pending_exception is None


def test_driver_close_closes_stream_and_async_cursors(databricks_connection: DatabricksConnectionFake) -> None:
    """close() closes and clears tracked stream cursors and async cursors while suppressing close errors."""
    driver = DatabricksDriver(databricks_connection)
    failing_stream = _ClosingStubCursor(fail_close=True)
    healthy_stream = _ClosingStubCursor()
    driver._track_stream_cursor(failing_stream)
    driver._track_stream_cursor(healthy_stream)
    query_id = driver.execute_async_query("SELECT 1")
    async_cursor: DatabricksCursorFake = databricks_connection.cursors[-1]

    driver.close()

    assert failing_stream.closed is True
    assert healthy_stream.closed is True
    assert async_cursor.closed is True
    assert driver._active_stream_cursors == {}
    assert driver._async_cursors == {}
    assert driver._async_statements == {}
    with pytest.raises(NotFoundError, match=query_id):
        driver.fetch_async_query_result(query_id)


def test_data_dictionary_lazy_caching(databricks_connection: DatabricksConnectionFake) -> None:
    """data_dictionary lazily instantiates and caches DatabricksSyncDataDictionary."""
    driver = DatabricksDriver(databricks_connection)
    first = driver.data_dictionary
    second = driver.data_dictionary
    assert isinstance(first, DatabricksSyncDataDictionary)
    assert first is second


@pytest.mark.parametrize("mode", ["select_to_arrow", "select_stream"])
def test_arrow_and_stream_map_cursor_open_errors(
    databricks_connection: DatabricksConnectionFake, fake_databricks_sql: Any, mode: str
) -> None:
    """Cursor acquisition failures in select_to_arrow and Arrow streaming map via DatabricksExceptionHandler."""
    _ = fake_databricks_sql
    cursor_error = SessionAlreadyClosedError("session closed during cursor open")

    def _failing_cursor() -> Any:
        raise cursor_error

    databricks_connection.cursor = _failing_cursor  # type: ignore[method-assign]
    driver = DatabricksDriver(databricks_connection)

    with pytest.raises(DatabaseConnectionError, match="session closed during cursor open") as exc_info:
        if mode == "select_to_arrow":
            driver.select_to_arrow("SELECT 1")
        else:
            with driver.select_stream("SELECT 1") as stream:
                list(stream)

    assert exc_info.value.__cause__ is cursor_error


@pytest.mark.parametrize(
    "operation", ["execute", "begin", "commit", "rollback", "execute_async", "fetch_async", "cancel"]
)
def test_post_close_protection_raises_improper_configuration(
    databricks_connection: DatabricksConnectionFake, operation: str
) -> None:
    """Calling driver operations after _mark_closed() raises ImproperConfigurationError."""
    driver = DatabricksDriver(databricks_connection)
    driver._mark_closed()
    with pytest.raises(ImproperConfigurationError):
        if operation == "execute":
            driver.execute("SELECT 1")
        elif operation == "begin":
            driver.begin()
        elif operation == "commit":
            driver.commit()
        elif operation == "rollback":
            driver.rollback()
        elif operation == "execute_async":
            driver.execute_async_query("SELECT 1")
        elif operation == "fetch_async":
            driver.fetch_async_query_result("dbx-query-1")
        else:
            driver.cancel_query("dbx-query-1")


def test_databricks_driver_caches_output_converter(
    databricks_connection: DatabricksConnectionFake, monkeypatch: pytest.MonkeyPatch
) -> None:
    """DatabricksDriver reuses one DatabricksOutputConverter across collect_rows calls."""
    import sqlspec.adapters.databricks.driver as databricks_driver_module

    created = 0
    original_cls = databricks_driver_module.DatabricksOutputConverter

    def _counting_converter(deserializer: Any = None) -> Any:
        nonlocal created
        created += 1
        return original_cls(deserializer)

    monkeypatch.setattr(databricks_driver_module, "DatabricksOutputConverter", _counting_converter)
    driver = DatabricksDriver(databricks_connection)
    cursor = SimpleNamespace(description=[("PAYLOAD", "VARIANT", None, None, None, None, True)])

    driver.collect_rows(cursor, [('{"a": 1}',)])
    driver.collect_rows(cursor, [('{"a": 2}',)])

    assert created == 1
