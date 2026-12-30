"""asyncpg transaction control uses the native transaction handle."""

import inspect
from asyncio import CancelledError
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest

from sqlspec.adapters.asyncpg.config import AsyncpgConfig
from sqlspec.adapters.asyncpg.core import AsyncpgStreamSource, build_postgres_storage_params_sql
from sqlspec.adapters.asyncpg.driver import AsyncpgDriver, AsyncpgExceptionHandler
from sqlspec.adapters.asyncpg.events.backend import AsyncpgEventsBackend, AsyncpgHybridEventsBackend
from sqlspec.adapters.asyncpg.litestar.store import AsyncpgStore
from sqlspec.core import SQL, SQLResult, StatementConfig, StatementStack
from sqlspec.exceptions import DatabaseConnectionError, DeadlockError, QueryTimeoutError


async def test_storage_bridge_writes_client_converted_rows_without_native_export(tmp_path: Path) -> None:
    """Client-side storage export works without claiming native Arrow export."""
    parquet = pytest.importorskip("pyarrow.parquet")
    connection = AsyncMock()
    connection.fetch.return_value = [{"name": "Ada", "value": 1}]
    config = AsyncpgConfig()
    driver = AsyncpgDriver(cast("Any", connection), driver_features=config.driver_features)
    target = tmp_path / "asyncpg.parquet"

    job = await driver.select_to_storage("SELECT name, value FROM storage_rows", target, format_hint="parquet")

    assert config.storage_capabilities()["arrow_export_enabled"] is False
    assert job.telemetry["rows_processed"] == 1
    assert parquet.read_table(target).to_pylist() == [{"name": "Ada", "value": 1}]


class _FakeTransaction:
    def __init__(self, record: "list[str]", nested: bool = False) -> None:
        self._record = record
        self.nested = nested

    async def start(self) -> None:
        self._record.append("savepoint" if self.nested else "start")

    async def commit(self) -> None:
        self._record.append("commit")

    async def rollback(self) -> None:
        self._record.append("rollback")


class _FakeConnection:
    """Mirrors asyncpg's refusal to mix manual SQL with transaction handles."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.transaction_calls: list[str] = []
        self._depth = 0

    async def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> str:
        self.statements.append(sql)
        return "SELECT 0"

    def transaction(self) -> _FakeTransaction:
        nested = self._depth > 0
        self._depth += 1
        return _FakeTransaction(self.transaction_calls, nested=nested)

    def is_in_transaction(self) -> bool:
        return self._depth > 0


async def test_begin_uses_the_native_transaction_handle() -> None:
    connection = _FakeConnection()
    driver = AsyncpgDriver(cast("Any", connection))

    await driver.begin()

    assert connection.transaction_calls == ["start"]
    assert connection.statements == []


async def test_a_second_begin_does_not_open_a_savepoint() -> None:
    connection = _FakeConnection()
    driver = AsyncpgDriver(cast("Any", connection))

    await driver.begin()
    await driver.begin()

    assert connection.transaction_calls == ["start"]


async def test_commit_after_a_repeated_begin_commits_the_outer_transaction() -> None:
    connection = _FakeConnection()
    driver = AsyncpgDriver(cast("Any", connection))

    await driver.begin()
    await driver.begin()
    await driver.commit()

    assert connection.transaction_calls == ["start", "commit"]
    assert connection.statements == []


async def test_rollback_releases_the_handle_so_a_later_begin_starts_fresh() -> None:
    connection = _FakeConnection()
    driver = AsyncpgDriver(cast("Any", connection))

    await driver.begin()
    await driver.rollback()
    connection._depth = 0
    await driver.begin()

    assert connection.transaction_calls == ["start", "rollback", "start"]


async def test_a_stream_can_open_a_transaction_after_driver_begin() -> None:
    """asyncpg refuses transaction() inside a manually started transaction."""
    connection = _FakeConnection()
    driver = AsyncpgDriver(cast("Any", connection))

    await driver.begin()

    assert connection.statements == []
    assert connection.is_in_transaction() is True


async def test_stream_source_reuses_outer_transaction_without_savepoint() -> None:
    """AsyncpgStreamSource should not start a nested savepoint when already in a transaction."""
    connection = _FakeConnection()
    cursor = MagicMock(_portal_name="portal", _close_portal=AsyncMock(), fetch=AsyncMock(return_value=[]))
    connection.cursor = AsyncMock(return_value=cursor)  # type: ignore[attr-defined]
    driver = AsyncpgDriver(cast("Any", connection))

    await driver.begin()
    source = AsyncpgStreamSource(driver, "SELECT 1", (), 10)
    await source.start()
    await source.close()

    assert connection.transaction_calls == ["start"]
    cursor._close_portal.assert_awaited_once_with(None)


async def test_stream_start_failure_retires_connection_when_rollback_fails() -> None:
    """A failed startup rollback retires the socket while preserving the cursor failure."""
    tx = MagicMock()
    tx.start = AsyncMock()
    tx.rollback = AsyncMock(side_effect=RuntimeError("connection lost"))
    conn = MagicMock()
    conn.transaction = MagicMock(return_value=tx)
    conn.is_in_transaction = MagicMock(return_value=False)
    conn.cursor = AsyncMock(side_effect=ValueError("cursor failed"))
    conn.close = AsyncMock()
    driver = AsyncpgDriver(cast("Any", conn))

    source = AsyncpgStreamSource(driver, "SELECT 1", (), 10)
    with pytest.raises(ValueError, match="cursor failed"):
        await source.start()
    assert source._transaction is None  # pyright: ignore[reportPrivateUsage]
    conn.close.assert_awaited_once()


@pytest.mark.parametrize("owns_transaction", [False, True])
@pytest.mark.parametrize("error", [False, True])
async def test_stream_closes_portal_before_owned_transaction(owns_transaction: bool, error: bool) -> None:
    """The native portal closes before transaction control without ending a caller transaction."""
    calls: list[str] = []
    connection = MagicMock()
    driver = AsyncpgDriver(cast("Any", connection))
    source = AsyncpgStreamSource(driver, "SELECT 1", (), 10, 4.0)
    cursor = MagicMock()
    cursor._portal_name = "portal"
    cursor._close_portal = AsyncMock(side_effect=lambda _: calls.append("portal"))
    source._cursor = cursor  # pyright: ignore[reportPrivateUsage]
    source._connection = connection  # pyright: ignore[reportPrivateUsage]
    if owns_transaction:
        source._transaction = MagicMock(  # pyright: ignore[reportPrivateUsage]
            commit=AsyncMock(side_effect=lambda: calls.append("commit")),
            rollback=AsyncMock(side_effect=lambda: calls.append("rollback")),
        )

    await source.close(error=error)

    assert calls == (["portal", "rollback" if error else "commit"] if owns_transaction else ["portal"])
    cursor._close_portal.assert_awaited_once_with(4.0)


@pytest.mark.parametrize("failure", [RuntimeError("portal close failed"), CancelledError()])
async def test_stream_cleanup_failure_retires_connection(failure: BaseException) -> None:
    """Failed or cancelled portal cleanup cannot return a dirty socket to the pool."""
    connection = MagicMock(close=AsyncMock())
    driver = AsyncpgDriver(cast("Any", connection))
    source = AsyncpgStreamSource(driver, "SELECT 1", (), 10)
    source._cursor = MagicMock(  # pyright: ignore[reportPrivateUsage]
        _portal_name="portal", _close_portal=AsyncMock(side_effect=failure)
    )
    source._connection = connection  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(type(failure)):
        await source.close(error=True)
    connection.close.assert_awaited_once()


async def test_begin_resets_stale_transaction_and_maps_exceptions() -> None:
    """begin() should reset stale _transaction when connection is not in transaction and map errors."""
    connection = _FakeConnection()
    driver = AsyncpgDriver(cast("Any", connection))
    await driver.begin()
    connection._depth = 0
    await driver.begin()
    assert connection.transaction_calls == ["start", "start"]

    failing_tx = MagicMock()
    failing_tx.start = AsyncMock(side_effect=asyncpg.exceptions.DeadlockDetectedError("deadlock"))
    failing_conn = MagicMock()
    failing_conn.transaction = MagicMock(return_value=failing_tx)
    failing_conn.is_in_transaction = MagicMock(return_value=False)
    failing_driver = AsyncpgDriver(cast("Any", failing_conn))
    with pytest.raises(DeadlockError):
        await failing_driver.begin()


class _ClaimingTransaction:
    """Mirrors asyncpg claiming the connection before BEGIN and keeping the claim when BEGIN fails."""

    def __init__(self, connection: "_ClaimedConnection") -> None:
        self._connection = connection

    async def start(self) -> None:
        self._connection._top_xact = self
        raise asyncpg.exceptions.DeadlockDetectedError("deadlock")


class _ClaimedConnection:
    __slots__ = ("_top_xact",)

    def __init__(self) -> None:
        self._top_xact: Any = None

    def transaction(self) -> _ClaimingTransaction:
        return _ClaimingTransaction(self)

    def is_in_transaction(self) -> bool:
        return False


class _SlottedPoolProxy:
    """Mirrors asyncpg's pool proxy: slotted, forwarding attribute reads to the wrapped connection."""

    __slots__ = ("_con",)

    def __init__(self, connection: _ClaimedConnection) -> None:
        self._con = connection

    def __getattr__(self, name: str) -> Any:
        return getattr(self._con, name)


@pytest.mark.parametrize("pooled", [False, True], ids=["raw-connection", "pool-proxy"])
async def test_failed_begin_releases_the_transaction_claim(pooled: bool) -> None:
    """A failed BEGIN must not leave the connection claimed, or the next begin becomes a savepoint."""
    raw_connection = _ClaimedConnection()
    connection = _SlottedPoolProxy(raw_connection) if pooled else raw_connection
    driver = AsyncpgDriver(cast("Any", connection))

    with pytest.raises(DeadlockError):
        await driver.begin()

    assert raw_connection._top_xact is None


async def test_commit_and_rollback_skip_raw_sql_when_not_in_transaction() -> None:
    """commit() and rollback() should not execute raw COMMIT/ROLLBACK when connection is not in transaction."""
    connection = _FakeConnection()
    driver = AsyncpgDriver(cast("Any", connection))

    await driver.commit()
    await driver.rollback()

    assert connection.statements == []


async def test_execute_stack_uses_cached_statement_without_manual_prepare() -> None:
    """execute_stack should use _execute_cached_statement and parse affected rows without connection.prepare."""
    conn = MagicMock()
    conn.is_in_transaction = MagicMock(return_value=True)
    conn.execute = AsyncMock(return_value="UPDATE 3")
    conn.prepare = AsyncMock()
    driver = AsyncpgDriver(cast("Any", conn))

    stack = StatementStack().push_execute("UPDATE items SET name = :name WHERE id = :id", {"name": "a", "id": 1})
    results = await driver.execute_stack(stack)

    assert len(results) == 1
    assert results[0].rows_affected == 3
    conn.prepare.assert_not_awaited()
    conn.execute.assert_awaited_once()


async def test_copy_operation_parses_quoted_table_with_dot_and_forwards_timeout() -> None:
    """COPY FROM STDIN should preserve quoted table names containing periods and forward timeouts."""
    conn = MagicMock()
    conn.copy_to_table = AsyncMock()
    driver = AsyncpgDriver(cast("Any", conn))

    config = StatementConfig(dialect="postgres", execution_args={"postgres_copy_data": "1\talpha\n", "timeout": 7.5})
    stmt = SQL('COPY "my.schema"."my.table" (id, name) FROM STDIN', statement_config=config)
    await driver._handle_copy_operation(cast("Any", conn), stmt)  # pyright: ignore[reportPrivateUsage]

    conn.copy_to_table.assert_awaited_once()
    call = conn.copy_to_table.await_args
    assert call.args == ("my.table",)
    assert call.kwargs["schema_name"] == "my.schema"
    assert call.kwargs["timeout"] == 7.5


def test_litestar_store_ddl_folds_autovacuum_into_create_table() -> None:
    """AsyncpgStore._table_ddl should include autovacuum settings inside WITH (...) without ALTER TABLE."""
    config = AsyncpgConfig(
        extension_config={
            "litestar": {
                "fillfactor": 75,
                "autovacuum_vacuum_scale_factor": 0.04,
                "autovacuum_analyze_scale_factor": 0.01,
            }
        }
    )
    store = AsyncpgStore(config)
    ddl = store._table_ddl()  # pyright: ignore[reportPrivateUsage]

    assert "ALTER TABLE" not in ddl
    assert "fillfactor = 75" in ddl
    assert "autovacuum_vacuum_scale_factor = 0.04" in ddl
    assert "autovacuum_analyze_scale_factor = 0.01" in ddl


async def test_events_backends_manage_transactions_correctly() -> None:
    """Hybrid _publish_durable wraps in begin/commit while native publish omits spurious commit."""
    calls: list[str] = []
    driver = MagicMock()
    driver.begin = AsyncMock(side_effect=lambda: calls.append("begin"))
    driver.execute = AsyncMock(side_effect=lambda *_: calls.append("execute"))
    driver.commit = AsyncMock(side_effect=lambda: calls.append("commit"))
    driver.rollback = AsyncMock(side_effect=lambda: calls.append("rollback"))

    @asynccontextmanager
    async def fake_session(*_a: Any, **_k: Any) -> AsyncGenerator[Any, None]:
        yield driver

    config = MagicMock()
    config.is_async = True
    config.get_observability_runtime.return_value = MagicMock()
    config.provide_session = fake_session

    queue = MagicMock()
    queue._insert_statement = "INSERT INTO q VALUES (:event_id)"
    queue._statement_config = StatementConfig(dialect="postgres")

    hybrid = AsyncpgHybridEventsBackend(config, queue)
    await hybrid.publish("chan", {"x": 1})
    assert calls == ["begin", "execute", "execute", "commit"]

    calls.clear()
    native = AsyncpgEventsBackend(config)
    await native.publish("chan", {"x": 1})
    assert calls == ["execute"]


async def test_create_connection_consumes_no_pool_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    sentinel = MagicMock()
    connect = AsyncMock(return_value=sentinel)
    monkeypatch.setattr("sqlspec.adapters.asyncpg.config.asyncpg_connect", connect)
    monkeypatch.setattr(AsyncpgConfig, "_init_connection", AsyncMock())
    config = AsyncpgConfig(connection_config={"host": "localhost", "min_size": 1, "max_size": 1})

    connection = await config.create_connection()

    assert connection is sentinel
    assert config.connection_instance is None
    assert "min_size" not in connect.call_args.kwargs
    assert "max_size" not in connect.call_args.kwargs


async def test_create_connection_drops_every_pool_only_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    """asyncpg.connect() takes no **kwargs, so a pool-only setting reaching it is a TypeError."""
    connect = AsyncMock(return_value=MagicMock())
    monkeypatch.setattr("sqlspec.adapters.asyncpg.config.asyncpg_connect", connect)
    monkeypatch.setattr(AsyncpgConfig, "_init_connection", AsyncMock())
    config = AsyncpgConfig(
        connection_config={
            "host": "localhost",
            "min_size": 1,
            "max_size": 2,
            "reset": AsyncMock(),
            "setup": AsyncMock(),
        }
    )

    await config.create_connection()

    accepted = set(inspect.signature(asyncpg.connect).parameters)
    assert set(connect.call_args.kwargs) <= accepted


async def test_asyncpg_begin_rollback_on_set_local_failure() -> None:
    """A failure during SET LOCAL in begin() must rollback the native transaction and raise mapped error."""
    conn = MagicMock()
    tx = AsyncMock()
    conn.transaction.return_value = tx
    conn.execute = AsyncMock(side_effect=RuntimeError("columnar scan configuration error"))
    conn.is_in_transaction.return_value = False

    driver = AsyncpgDriver(
        cast("Any", conn), driver_features={"enable_alloydb_columnar": True, "pooler_mode": "transaction"}
    )
    with pytest.raises(Exception):
        await driver.begin()
    assert driver._transaction is None
    tx.rollback.assert_awaited_once()


async def test_asyncpg_dispatch_execute_script_with_parameters_and_observers() -> None:
    """dispatch_execute_script executes sub-statements, emits observer events, and returns cursor."""
    conn = MagicMock()
    conn.execute = AsyncMock(return_value="CREATE 1")
    driver = AsyncpgDriver(cast("Any", conn))

    stmt = SQL("CREATE TABLE t1 (id int); CREATE TABLE t2 (id int);")
    result = await driver.dispatch_execute_script(cast("Any", conn), stmt)

    assert result.is_script_result is True
    assert result.statement_count == 2
    assert result.successful_statements == 2
    assert result.cursor_result is conn


async def test_asyncpg_execute_stack_in_outer_transaction_does_not_commit_or_rollback() -> None:
    """execute_stack with continue_on_error inside an outer transaction must not commit or rollback."""
    conn = MagicMock()
    conn.is_in_transaction = MagicMock(return_value=True)

    async def execute(sql: str) -> str:
        if sql == "UPDATE t SET x = 2":
            raise RuntimeError("failed op")
        return "UPDATE 1" if sql.startswith("UPDATE") else ""

    conn.execute = AsyncMock(side_effect=execute)

    driver = AsyncpgDriver(cast("Any", conn))
    driver._transaction = MagicMock()

    stack = (
        StatementStack()
        .push_execute("UPDATE t SET x = 1")
        .push_execute("UPDATE t SET x = 2")
        .push_execute("UPDATE t SET x = 3")
    )

    results = await driver.execute_stack(stack, continue_on_error=True)
    assert len(results) == 3
    assert results[0].result is not None
    assert results[1].error is not None
    assert results[2].rows_affected == 1
    assert driver._transaction is not None
    commands = [call.args[0] for call in conn.execute.await_args_list]
    savepoints = [command.removeprefix("SAVEPOINT ") for command in commands if command.startswith("SAVEPOINT ")]
    assert len(savepoints) == 3
    assert commands == [
        f"SAVEPOINT {savepoints[0]}",
        "UPDATE t SET x = 1",
        f"RELEASE SAVEPOINT {savepoints[0]}",
        f"SAVEPOINT {savepoints[1]}",
        "UPDATE t SET x = 2",
        f"ROLLBACK TO SAVEPOINT {savepoints[1]}",
        f"RELEASE SAVEPOINT {savepoints[1]}",
        f"SAVEPOINT {savepoints[2]}",
        "UPDATE t SET x = 3",
        f"RELEASE SAVEPOINT {savepoints[2]}",
    ]


async def test_asyncpg_exception_mapping_timeout_and_interface_errors() -> None:
    """AsyncpgExceptionHandler and create_mapped_exception map TimeoutError and InterfaceError/OSError."""
    driver = AsyncpgDriver(cast("Any", MagicMock()))

    handler = driver.handle_database_exceptions()
    with pytest.raises(QueryTimeoutError):
        async with handler:
            raise TimeoutError("query timed out")
        driver._check_pending_exception(handler)

    handler2 = driver.handle_database_exceptions()
    with pytest.raises(DatabaseConnectionError):
        async with handler2:
            raise OSError("connection reset by peer")
        driver._check_pending_exception(handler2)


async def test_asyncpg_truncate_and_copy_map_errors() -> None:
    """Truncate and copy operations map errors rather than leaking unmapped exceptions."""
    conn = MagicMock()
    conn.execute = AsyncMock(side_effect=RuntimeError("truncate table failed"))
    driver = AsyncpgDriver(cast("Any", conn))

    with pytest.raises(Exception) as exc_info:
        await driver.load_from_records("users", [{"id": 1}], overwrite=True)
    assert not isinstance(exc_info.value, RuntimeError) or isinstance(exc_info.value, DatabaseConnectionError)


def test_asyncpg_build_postgres_storage_params_sql() -> None:
    """build_postgres_storage_params_sql consolidates storage and autovacuum clauses."""
    settings = {"fillfactor": 85, "autovacuum_vacuum_scale_factor": 0.05, "autovacuum_analyze_scale_factor": 0.02}
    clause = build_postgres_storage_params_sql(settings, include_autovacuum=True)
    assert "WITH (" in clause
    assert "fillfactor = 85" in clause
    assert "autovacuum_vacuum_scale_factor = 0.05" in clause
    assert "autovacuum_analyze_scale_factor = 0.02" in clause


def test_asyncpg_events_validate_listener_pool_capacity_skips_when_direct_dsn() -> None:
    """_validate_listener_pool_capacity should not enforce pool size when direct_dsn is configured."""
    from sqlspec.adapters.asyncpg.events.backend import _validate_listener_pool_capacity

    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://localhost/test", "max_size": 1},
        driver_features={"direct_dsn": "postgresql://localhost/direct"},
    )
    _validate_listener_pool_capacity(config)


def test_asyncpg_events_parse_notify_payload_handles_malformed_json() -> None:
    """Malformed NOTIFY payload does not raise and returns None safely."""
    from sqlspec.adapters.asyncpg.events.backend import (
        _extract_batch_size,
        _extract_event_id,
        _extract_marker_id,
        _parse_notify_payload,
    )

    bad_payload = "not valid json {{"
    assert _parse_notify_payload(bad_payload) is None
    assert _extract_event_id(bad_payload) is None
    assert _extract_batch_size(bad_payload) == 0
    assert _extract_marker_id(bad_payload) is None

    good_payload = '{"event_id": "e1", "batch_size": 5, "marker_id": "m1"}'
    parsed = _parse_notify_payload(good_payload)
    assert parsed is not None
    assert _extract_event_id(parsed) == "e1"
    assert _extract_batch_size(parsed) == 5
    assert _extract_marker_id(parsed) == "m1"


def test_asyncpg_events_resolve_listener_config_allows_mapping_direct_dsn() -> None:
    """_resolve_listener_config accepts Mapping for direct_dsn without raising."""
    from sqlspec.adapters.asyncpg.events._hub import AsyncpgListenerHub

    config = AsyncpgConfig(
        connection_config={"dsn": "postgresql://localhost/test"},
        driver_features={"pooler_mode": "transaction", "direct_dsn": {"host": "localhost", "database": "direct_db"}},
    )
    hub = AsyncpgListenerHub(config)
    resolved = hub._resolve_listener_config()
    assert resolved is not None


async def test_asyncpg_cache_hit_with_cursor() -> None:
    """AsyncpgDriver executes cached queries directly on connection via _execute_cache_hit_with_cursor."""
    conn = MagicMock()
    conn.fetch = AsyncMock(return_value=[{"val": 42}])
    conn.execute = AsyncMock(return_value="UPDATE 1")

    driver = AsyncpgDriver(cast("Any", conn))
    res1 = await driver.execute("SELECT 42")
    assert res1.data == [{"val": 42}]

    res2 = await driver.execute("SELECT 42")
    assert res2.data == [{"val": 42}]
    assert conn.fetch.call_count == 2

    upd1 = await driver.execute("UPDATE t SET x = 1")
    assert upd1.rows_affected == 1

    upd2 = await driver.execute("UPDATE t SET x = 1")
    assert upd2.rows_affected == 1
    assert conn.execute.call_count == 2


@pytest.mark.parametrize("enable_json_codecs", [True, False])
async def test_hybrid_publish_durable_respects_json_codec_setting(enable_json_codecs: bool) -> None:
    """Hybrid _publish_durable avoids double-encoding JSONB when json codecs are active."""
    executed_statements: list[SQL] = []
    driver = MagicMock()
    driver.begin = AsyncMock()
    driver.commit = AsyncMock()
    driver.rollback = AsyncMock()

    async def capture_execute(statement: SQL) -> None:
        executed_statements.append(statement)

    driver.execute = AsyncMock(side_effect=capture_execute)

    @asynccontextmanager
    async def fake_session(*_a: Any, **_k: Any) -> AsyncGenerator[Any, None]:
        yield driver

    config = MagicMock()
    config.is_async = True
    config.driver_features = {"enable_json_codecs": enable_json_codecs}
    config.get_observability_runtime.return_value = MagicMock()
    config.provide_session = fake_session

    queue = MagicMock()
    queue._insert_statement = "INSERT INTO q (payload_json, metadata_json) VALUES (:payload_json, :metadata_json)"
    queue._statement_config = StatementConfig(dialect="postgres")

    hybrid = AsyncpgHybridEventsBackend(config, queue)
    await hybrid.publish("chan", {"k": 1}, {"source": "test"})

    insert_stmt = executed_statements[0]
    notify_stmt = executed_statements[1]
    assert insert_stmt.named_parameters["payload_json"] == ({"k": 1} if enable_json_codecs else '{"k":1}')
    assert insert_stmt.named_parameters["metadata_json"] == (
        {"source": "test"} if enable_json_codecs else '{"source":"test"}'
    )
    assert isinstance(notify_stmt.positional_parameters[1], str)


async def test_asyncpg_execute_stack_native_honors_begin_and_columnar_setup() -> None:
    """_execute_stack_native runs AlloyDB columnar setup and delegates to subclass begin() hooks."""
    conn = MagicMock()
    tx = AsyncMock()
    tx.__aenter__ = AsyncMock()
    tx.__aexit__ = AsyncMock(return_value=False)
    conn.transaction.return_value = tx
    conn.is_in_transaction.return_value = False
    conn.fetch = AsyncMock(return_value=[])
    conn.execute = AsyncMock(return_value="SET")

    driver = AsyncpgDriver(
        cast("Any", conn), driver_features={"enable_alloydb_columnar": True, "pooler_mode": "transaction"}
    )
    stack = StatementStack().push_execute("SELECT 1")

    results = await driver.execute_stack(stack)

    assert len(results) == 1
    tx.__aenter__.assert_awaited_once()
    tx.__aexit__.assert_awaited_once()
    conn.execute.assert_awaited_once_with("SET LOCAL google_columnar_engine.enable_columnar_scan = 'on'")

    events: list[str] = []

    class _CustomBeginDriver(AsyncpgDriver):
        async def begin(self) -> None:
            events.append("begin")

        async def commit(self) -> None:
            events.append("commit")

        async def rollback(self) -> None:
            events.append("rollback")

    sub_driver = _CustomBeginDriver(cast("Any", conn))
    sub_results = await sub_driver.execute_stack(stack)

    assert len(sub_results) == 1
    assert events == ["begin", "commit"]


async def test_asyncpg_execute_stack_routes_copy_through_special_handling(monkeypatch: pytest.MonkeyPatch) -> None:
    """COPY operations in StatementStack bypass the prepared-statement fast path."""
    conn = MagicMock()
    tx = AsyncMock()
    conn.transaction.return_value = tx
    conn.is_in_transaction.return_value = False
    conn.execute = AsyncMock(return_value="COPY 1")
    driver = AsyncpgDriver(cast("Any", conn))
    special = AsyncMock(return_value=SQLResult(data=None, rows_affected=1))
    cached_exec = AsyncMock()
    monkeypatch.setattr(AsyncpgDriver, "dispatch_special_handling", special)
    monkeypatch.setattr(AsyncpgDriver, "_execute_cached_statement", cached_exec)

    stack = StatementStack().push_execute("COPY users TO STDOUT")
    results = await driver.execute_stack(stack)

    assert len(results) == 1
    special.assert_awaited_once()
    cached_exec.assert_not_awaited()


def test_asyncpg_exception_handler_maps_interface_error() -> None:
    """AsyncpgExceptionHandler maps asyncpg.InterfaceError directly via AsyncpgInterfaceError."""
    handler = AsyncpgExceptionHandler()
    err = asyncpg.InterfaceError("connection is closed")

    assert handler._handle_exception(type(err), err) is True
    assert isinstance(handler.pending_exception, DatabaseConnectionError)
    assert handler.pending_exception.__cause__ is err
