import sqlite3
from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock

import pytest
from sqlglot import parse_one

import sqlspec.adapters.sqlite.data_dictionary as sqlite_dd_module
from sqlspec.adapters.sqlite import SqliteConfig, SqliteCursor, SqliteDriver
from sqlspec.adapters.sqlite.core import SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT, default_statement_config, resolve_lastrowid
from sqlspec.adapters.sqlite.data_dictionary import SqliteDataDictionary
from sqlspec.adapters.sqlite.pool import SqliteConnectionPool
from sqlspec.adapters.sqlite.type_converter import json_converter, register_type_handlers, unregister_type_handlers
from sqlspec.core.compiler import OperationType
from sqlspec.data_dictionary.dialects.sqlite import SqliteSyncDataDictionary
from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError


def test_rowid_eligibility_falls_back_when_table_list_is_unavailable() -> None:
    from sqlspec.adapters.sqlite.core import _target_supports_rowid

    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE rowid_target (id INTEGER PRIMARY KEY)")
    connection.execute("CREATE TABLE without_rowid_target (id TEXT PRIMARY KEY) WITHOUT ROWID")
    connection.execute("CREATE TABLE shadowed_without_rowid (rowid TEXT PRIMARY KEY) WITHOUT ROWID")

    class LegacyConnection:
        def execute(self, sql: str, parameters: object = ()) -> sqlite3.Cursor:
            if sql == "PRAGMA table_list":
                raise sqlite3.OperationalError
            return connection.execute(sql, cast("Any", parameters))

    legacy_connection = LegacyConnection()
    try:
        assert _target_supports_rowid(legacy_connection, (None, "rowid_target"))
        assert not _target_supports_rowid(legacy_connection, (None, "without_rowid_target"))
        assert not _target_supports_rowid(legacy_connection, (None, "shadowed_without_rowid"))
    finally:
        connection.close()


def test_pool_no_duplicate_typedef_sqlite_connection_params_not_exported_from_pool() -> None:
    import sqlspec.adapters.sqlite.pool as pool_mod

    assert not hasattr(pool_mod, "SqliteConnectionParams")


def test_pool_no_duplicate_typedef_sqlite_connection_pool_still_importable() -> None:
    from sqlspec.adapters.sqlite.pool import SqliteConnectionPool

    assert SqliteConnectionPool is not None


def test_pool_no_duplicate_typedef_pool_module_all_unchanged() -> None:
    import sqlspec.adapters.sqlite.pool as pool_mod

    assert pool_mod.__all__ == ("SqliteConnectionPool",)


def test_pool_no_duplicate_typedef_canonical_typedef_still_importable_from_config() -> None:
    from sqlspec.adapters.sqlite.config import SqliteConnectionParams

    assert hasattr(SqliteConnectionParams, "__annotations__") or hasattr(SqliteConnectionParams, "__required_keys__")


def test_pool_no_duplicate_typedef_canonical_typedef_importable_from_package() -> None:
    from sqlspec.adapters.sqlite import SqliteConnectionParams

    assert SqliteConnectionParams is not None


def test_pool_no_duplicate_typedef_pool_creates_connection_after_cleanup() -> None:
    from sqlspec.adapters.sqlite.pool import SqliteConnectionPool

    pool = SqliteConnectionPool(connection_parameters={"database": ":memory:"})
    conn = pool.acquire()
    cursor = conn.execute("SELECT 1 AS n")
    row = cursor.fetchone()
    pool.close()
    assert row is not None
    assert row[0] == 1


@pytest.mark.skipif(not SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT, reason="sqlite3 autocommit requires Python 3.12+")
def test_commit_is_durable_under_sqlite_autocommit_mode(tmp_path: Path) -> None:
    """A transaction opened in autocommit mode must be committable."""
    database = str(tmp_path / "autocommit.sqlite")
    connection = sqlite3.connect(database, **cast("Any", {"autocommit": True}))
    driver = SqliteDriver(connection=cast("Any", connection))
    try:
        connection.execute("CREATE TABLE items (id INTEGER)")
        driver.begin()
        connection.execute("INSERT INTO items (id) VALUES (1)")
        driver.commit()

        observer = sqlite3.connect(database)
        try:
            assert observer.execute("SELECT id FROM items").fetchall() == [(1,)]
        finally:
            observer.close()
    finally:
        connection.close()


@pytest.mark.skipif(not SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT, reason="sqlite3 autocommit requires Python 3.12+")
def test_rollback_discards_work_under_sqlite_autocommit_mode(tmp_path: Path) -> None:
    """A rollback in autocommit mode must actually discard the transaction."""
    database = str(tmp_path / "autocommit_rollback.sqlite")
    connection = sqlite3.connect(database, **cast("Any", {"autocommit": True}))
    driver = SqliteDriver(connection=cast("Any", connection))
    try:
        connection.execute("CREATE TABLE items (id INTEGER)")
        driver.begin()
        connection.execute("INSERT INTO items (id) VALUES (1)")
        driver.rollback()

        assert connection.execute("SELECT id FROM items").fetchall() == []
    finally:
        connection.close()


class _AutocommitConnection:
    """Mimics a Python 3.12+ sqlite3 connection in autocommit mode."""

    def __init__(self, in_transaction: bool = True) -> None:
        self.autocommit = True
        self.in_transaction = in_transaction
        self.statements: list[str] = []
        self.commit_calls = 0
        self.rollback_calls = 0

    def execute(self, sql: str, parameters: object = ()) -> None:
        _ = parameters
        self.statements.append(sql)

    def commit(self) -> None:
        self.commit_calls += 1

    def rollback(self) -> None:
        self.rollback_calls += 1


@pytest.mark.parametrize(
    ("method", "statement"), [("commit", "COMMIT"), ("rollback", "ROLLBACK")], ids=["commit", "rollback"]
)
def test_autocommit_mode_ends_transactions_with_an_explicit_statement(
    method: str, statement: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In autocommit mode the no-op driver methods must be replaced by real SQL."""
    monkeypatch.setattr("sqlspec.adapters.sqlite.driver.SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", True)
    connection = _AutocommitConnection()
    driver = SqliteDriver(connection=cast("Any", connection))

    getattr(driver, method)()

    assert connection.statements == [statement]
    assert connection.commit_calls == 0
    assert connection.rollback_calls == 0


@pytest.mark.parametrize("method", ["commit", "rollback"])
def test_autocommit_mode_skips_the_statement_without_an_open_transaction(
    method: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ending a transaction that was never opened must not raise."""
    monkeypatch.setattr("sqlspec.adapters.sqlite.driver.SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", True)
    connection = _AutocommitConnection(in_transaction=False)
    driver = SqliteDriver(connection=cast("Any", connection))

    getattr(driver, method)()

    assert connection.statements == []


@pytest.mark.parametrize(
    ("method", "attribute"), [("commit", "commit_calls"), ("rollback", "rollback_calls")], ids=["commit", "rollback"]
)
def test_legacy_mode_still_uses_the_connection_methods(
    method: str, attribute: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Outside autocommit mode the driver must keep using the DB-API methods."""
    monkeypatch.setattr("sqlspec.adapters.sqlite.driver.SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", False)
    connection = _AutocommitConnection()
    driver = SqliteDriver(connection=cast("Any", connection))

    getattr(driver, method)()

    assert connection.statements == []
    assert getattr(connection, attribute) == 1


class _TrackingCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._rows = rows or []
        self.description = [("id",)] if rows is not None else None
        self.rowcount = len(self._rows) if self._rows else 2
        self.lastrowid = 1
        self.closed = False

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows

    def close(self) -> None:
        self.closed = True


class _TrackingConnection:
    def __init__(self) -> None:
        self.in_transaction = False
        self.cursors: list[_TrackingCursor] = []

    def execute(self, sql: str, parameters: object = ()) -> _TrackingCursor:
        _ = (sql, parameters)
        cursor = _TrackingCursor(rows=[(1,)])
        self.cursors.append(cursor)
        return cursor

    def executemany(self, sql: str, parameters: object) -> _TrackingCursor:
        _ = (sql, parameters)
        cursor = _TrackingCursor()
        self.cursors.append(cursor)
        return cursor


def test_execute_many_closes_cursor() -> None:
    """SqliteDriver.execute_many must close its cursor in finally."""
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    driver = SqliteDriver(connection=connection)
    try:
        result = driver.execute_many("INSERT INTO items (name) VALUES (?)", [("a",), ("b",)])
        assert result.rows_affected == 2
        rows = connection.execute("SELECT name FROM items ORDER BY id").fetchall()
        assert rows == [("a",), ("b",)]
    finally:
        connection.close()


def test_arrow_ingest_rolls_back_when_a_later_batch_conversion_fails() -> None:
    import pyarrow as pa

    batches_prepared = 0

    class _FailingPrepareSqliteDriver(SqliteDriver):
        def prepare_driver_parameters(
            self, parameters: Any, statement_config: Any, is_many: bool = False, prepared_statement: Any = None
        ) -> Any:
            nonlocal batches_prepared
            batches_prepared += 1
            if batches_prepared == 2:
                raise ValueError("conversion failed")
            return super().prepare_driver_parameters(parameters, statement_config, is_many, prepared_statement)

    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE target (value TEXT)")
    driver = _FailingPrepareSqliteDriver(
        connection=connection, driver_features={"storage_capabilities": {"arrow_import_enabled": True}}
    )
    nested_values = pa.table({"value": [[number] for number in range(10001)]})
    try:
        with pytest.raises(ValueError, match="conversion failed"):
            driver.load_from_arrow("target", nested_values)
        assert batches_prepared == 2
        assert connection.in_transaction is False
        assert connection.execute("SELECT COUNT(*) FROM target").fetchone() == (0,)
    finally:
        connection.close()


def test_sqlite_begin_mode_and_arrow_batch_validation() -> None:
    connection = sqlite3.connect(":memory:")
    statements: list[str] = []
    connection.set_trace_callback(statements.append)
    driver = SqliteDriver(connection=connection, driver_features={"default_transaction_mode": "EXCLUSIVE"})
    try:
        driver.begin()
        driver.rollback()
        driver.begin(mode="DEFERRED")
        driver.rollback()
        with pytest.raises((ValueError, ImproperConfigurationError), match="Transaction mode"):
            driver.begin(mode=cast("Any", "INVALID"))
        with pytest.raises(ValueError, match="batch_size"):
            driver.load_from_arrow("sample", cast("Any", None), batch_size=0)
        assert statements == ["BEGIN EXCLUSIVE", "ROLLBACK", "BEGIN DEFERRED", "ROLLBACK"]
    finally:
        connection.close()


@pytest.mark.parametrize("async_adapter", [False, True])
def test_window_registration_checks_native_capability(async_adapter: bool) -> None:
    from types import SimpleNamespace
    from unittest.mock import Mock

    from sqlspec.adapters.aiosqlite.pool import _register_runtime_objects
    from sqlspec.adapters.sqlite.pool import _apply_runtime_setup
    from sqlspec.exceptions import ImproperConfigurationError

    window_class = type("Window", (), {})
    functions = [{"name": "window_sum", "narg": 1, "window_class": window_class}]
    register = Mock()
    native = SimpleNamespace(create_window_function=register)
    if async_adapter:
        _register_runtime_objects(cast("Any", SimpleNamespace(_conn=native)), (), (), functions)
    else:
        _apply_runtime_setup(cast("Any", native), {"custom_window_functions": functions})
    register.assert_called_once_with("window_sum", 1, window_class)
    with pytest.raises(ImproperConfigurationError, match="Python 3"):
        if async_adapter:
            _register_runtime_objects(cast("Any", SimpleNamespace(_conn=object())), (), (), functions)
        else:
            _apply_runtime_setup(cast("Any", object()), {"custom_window_functions": functions})


def test_sqlite_pool_size_and_release_rollback() -> None:
    pool = SqliteConnectionPool(connection_parameters={"database": ":memory:"})
    try:
        conn = pool.acquire()
        assert pool.size() == 1
        conn.execute("CREATE TABLE t (id INTEGER)")
        conn.execute("INSERT INTO t VALUES (1)")
        pool.release(conn)
        assert conn.in_transaction is False
    finally:
        pool.close()
        assert pool.size() == 0


def test_sqlite_config_validates_driver_features() -> None:
    with pytest.raises(ImproperConfigurationError, match="custom_functions"):
        SqliteConfig(
            connection_config={"database": ":memory:"},
            driver_features=cast("Any", {"custom_functions": ["not_a_mapping"]}),
        )
    with pytest.raises(ImproperConfigurationError, match="custom_aggregates"):
        SqliteConfig(
            connection_config={"database": ":memory:"},
            driver_features=cast("Any", {"custom_aggregates": [{"name": "a", "narg": 1}]}),
        )
    with pytest.raises(ImproperConfigurationError, match="default_transaction_mode"):
        SqliteConfig(
            connection_config={"database": ":memory:"},
            driver_features=cast("Any", {"default_transaction_mode": "INVALID"}),
        )


def test_sqlite_json_converter_and_unregister() -> None:
    assert json_converter(b'{"a": 1}') == {"a": 1}
    register_type_handlers()
    unregister_type_handlers()
    assert (dict, sqlite3.PrepareProtocol) not in sqlite3.adapters


def test_sqlite_dispatch_execute_script_emits_events() -> None:
    connection = sqlite3.connect(":memory:")
    try:
        driver = SqliteDriver(connection=connection)
        result = driver.execute_script("CREATE TABLE scr_sync (x INT); INSERT INTO scr_sync VALUES (1);")
        assert result.total_statements == 2
        assert result.successful_statements == 2
    finally:
        connection.close()


def test_sqlite_savepoint_does_not_clear_rowid_target_cache() -> None:
    connection = sqlite3.connect(":memory:")
    try:
        driver = SqliteDriver(connection=connection)
        driver._rowid_target_cache[(None, "test_target")] = True
        driver.create_savepoint("sp1")
        assert (None, "test_target") in driver._rowid_target_cache
        driver.release_savepoint("sp1")
        assert (None, "test_target") in driver._rowid_target_cache
    finally:
        connection.close()


def test_sqlite_cached_query_normalizes_parameters() -> None:
    connection = sqlite3.connect(":memory:")
    try:
        driver = SqliteDriver(connection=connection)
        driver.execute("CREATE TABLE norm_test (val INT)")
        driver.execute("SELECT * FROM norm_test WHERE val = ?", [1])
        res = driver.execute("SELECT * FROM norm_test WHERE val = ?", [1])
        assert res.data == []
    finally:
        connection.close()


def test_sqlite_begin_defaults_to_immediate_and_rejects_invalid_mode() -> None:
    connection = sqlite3.connect(":memory:")
    try:
        driver = SqliteDriver(connection=connection)
        with pytest.raises(ImproperConfigurationError, match="Transaction mode"):
            driver.begin(mode=cast("Any", "INVALID"))
        driver.begin()
        assert connection.in_transaction
        driver.rollback()
    finally:
        connection.close()


def test_sqlite_commit_and_rollback_delegate_to_end_transaction() -> None:
    connection = sqlite3.connect(":memory:")
    try:
        driver = SqliteDriver(connection=connection)
        driver.execute("CREATE TABLE cr_test (x INT)")
        driver.begin()
        driver.execute("INSERT INTO cr_test VALUES (1)")
        driver.commit()
        assert not connection.in_transaction

        driver.begin()
        driver.execute("INSERT INTO cr_test VALUES (2)")
        driver.rollback()
        assert not connection.in_transaction

        res = driver.execute("SELECT count(*) FROM cr_test")
        assert res.data == [(1,)]
    finally:
        connection.close()


def test_sqlite_session_context_initializes_with_driver_class() -> None:
    from sqlspec.adapters.sqlite._typing import SqliteSessionContext

    ctx = SqliteSessionContext(
        acquire_connection=lambda: None,
        release_connection=lambda *_: None,
        statement_config=default_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
        driver_class=SqliteDriver,
    )
    assert ctx._driver_class is SqliteDriver


@pytest.mark.parametrize(
    ("operation_type", "rowcount"),
    [
        ("SELECT", 1),
        ("UPDATE", 1),
        ("DELETE", 1),
        ("DDL", 1),
        ("SCRIPT", 1),
        ("COMMAND", 1),
        ("INSERT", 0),
        ("INSERT", -1),
    ],
)
def test_lastrowid_guard_skips_metadata(operation_type: OperationType, rowcount: int) -> None:
    """Ensure resolve_lastrowid returns None without accessing connection or cursor attributes."""
    connection = Mock(spec=[])
    cursor = Mock(spec=[])
    cache = cast("dict[tuple[str | None, str], bool]", Mock(spec=[]))
    expression = parse_one("INSERT INTO test (value) VALUES ('x')", read="sqlite")

    assert resolve_lastrowid(connection, cursor, operation_type, rowcount, expression, cache) is None


def test_lastrowid_resolution_reaches_metadata_for_successful_insert() -> None:
    """Ensure successful INSERT operations attempt schema and cache metadata resolution."""
    connection = Mock(spec=[])
    cursor = Mock(spec=[])
    cache = cast("dict[tuple[str | None, str], bool]", Mock(spec=[]))
    expression = parse_one("INSERT INTO test (value) VALUES ('x')", read="sqlite")

    with pytest.raises(AttributeError):
        resolve_lastrowid(connection, cursor, "INSERT", 1, expression, cache)


def test_sqlite_non_insert_operations_do_not_query_rowid_metadata() -> None:
    """Ensure non-INSERT statements skip schema pragma queries during execution."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as session:
        session.connection.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)")
        session.connection.execute("INSERT INTO t (id, value) VALUES (1, 'a')")
        session.connection.commit()

        statements: list[str] = []
        session.connection.set_trace_callback(statements.append)
        try:
            first_select = session.execute("SELECT id, value FROM t WHERE id = ?", (1,))
            assert first_select.get_data() == [{"id": 1, "value": "a"}]
            assert first_select.last_inserted_id is None

            second_select = session.execute("SELECT id, value FROM t WHERE id = ?", (1,))
            assert second_select.get_data() == [{"id": 1, "value": "a"}]
            assert second_select.last_inserted_id is None

            first_update = session.execute("UPDATE t SET value = ? WHERE id = ?", ("b", 1))
            assert first_update.rows_affected == 1
            assert first_update.last_inserted_id is None

            second_update = session.execute("UPDATE t SET value = ? WHERE id = ?", ("c", 1))
            assert second_update.rows_affected == 1
            assert second_update.last_inserted_id is None

            delete_res = session.execute("DELETE FROM t WHERE id = ?", (1,))
            assert delete_res.rows_affected == 1
            assert delete_res.last_inserted_id is None

            assert statements
            assert not any("PRAGMA" in sql.upper() for sql in statements)

            statements.clear()
            insert_res = session.execute("INSERT INTO t (value) VALUES (?)", ("z",))
            assert any("PRAGMA table_list" in sql for sql in statements)
            assert insert_res.last_inserted_id == 1
        finally:
            session.connection.set_trace_callback(None)


def test_cached_select_maps_errors_raised_while_fetching_rows() -> None:
    def fail_on_second_row(value: int) -> int:
        if value == 2:
            msg = "row two is unreadable"
            raise ValueError(msg)
        return value

    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            session.connection.create_function("checked", 1, fail_on_second_row)
            session.execute("CREATE TABLE checked_rows (id INTEGER PRIMARY KEY)")
            session.execute("INSERT INTO checked_rows (id) VALUES (?)", (1,))
            statement = "SELECT checked(id) FROM checked_rows ORDER BY id"
            assert session.execute(statement).get_data() == [{"checked(id)": 1}]
            session.execute("INSERT INTO checked_rows (id) VALUES (?)", (2,))

            with pytest.raises(SQLSpecError):
                session.execute(statement)
    finally:
        config.close_pool()


def test_cursor_context_closes_the_cursor_and_ignores_a_failing_close() -> None:
    closed: list[str] = []

    class FailingCursor:
        def close(self) -> None:
            closed.append("close")
            raise sqlite3.ProgrammingError("Cannot operate on a closed database.")

    class Connection:
        def cursor(self) -> FailingCursor:
            return FailingCursor()

    with SqliteCursor(cast("Any", Connection())) as cursor:
        assert isinstance(cursor, FailingCursor)
    assert closed == ["close"]

    with pytest.raises(ValueError, match="statement failed"), SqliteCursor(cast("Any", Connection())):
        raise ValueError("statement failed")
    assert closed == ["close", "close"]


def test_sqlite_data_dictionary_subclass_contract() -> None:
    """SqliteDataDictionary inherits directly from SqliteSyncDataDictionary."""
    assert issubclass(SqliteDataDictionary, SqliteSyncDataDictionary)
    assert SqliteDataDictionary.dialect == "sqlite"
    assert sqlite_dd_module.__all__ == ("SqliteDataDictionary",)

    connection = sqlite3.connect(":memory:")
    try:
        driver = SqliteDriver(connection=connection)
        assert isinstance(driver.data_dictionary, SqliteDataDictionary)
        assert isinstance(driver.data_dictionary, SqliteSyncDataDictionary)
        version = driver.data_dictionary.get_version(driver)
        assert version is not None
        expected_parts = tuple(int(part) for part in sqlite3.sqlite_version.split(".")[:3])
        assert (version.major, version.minor, version.patch) == expected_parts
    finally:
        connection.close()


class _ClosedConnection:
    """Mimics a closed Python 3.12+ sqlite3 connection."""

    def _closed(self) -> Any:
        raise sqlite3.ProgrammingError("Cannot operate on a closed database.")

    in_transaction = property(_closed)
    autocommit = property(_closed)

    def commit(self) -> None:
        self._closed()

    def rollback(self) -> None:
        self._closed()


@pytest.mark.parametrize("operation", ["commit", "rollback"])
def test_end_transaction_on_closed_connection_with_autocommit_support_is_silent(
    operation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Commit and rollback on a closed connection stay silent when autocommit is supported."""
    monkeypatch.setattr("sqlspec.adapters.sqlite.driver.SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", True)
    driver = SqliteDriver(connection=cast("Any", _ClosedConnection()))

    getattr(driver, operation)()


@pytest.mark.parametrize("operation", ["commit", "rollback"])
def test_end_transaction_on_real_closed_connection_is_silent(operation: str) -> None:
    """Commit and rollback on a closed real sqlite3 connection stay silent."""
    connection = sqlite3.connect(":memory:")
    connection.close()
    driver = SqliteDriver(connection=connection)

    getattr(driver, operation)()
