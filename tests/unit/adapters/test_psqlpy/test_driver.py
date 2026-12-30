"""Unit tests for PsqlpyDriver wire-level sqlcommenter and _dml_count_query cache preservation."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, patch

import pytest

from sqlspec.adapters.psqlpy import PsqlpyConfig
from sqlspec.adapters.psqlpy import core as psqlpy_core
from sqlspec.adapters.psqlpy.core import build_statement_config
from sqlspec.adapters.psqlpy.driver import PsqlpyDriver, PsqlpyExceptionHandler
from sqlspec.core import SQL
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.exceptions import UniqueViolationError


async def test_storage_bridge_writes_client_converted_rows_without_native_export(tmp_path: Path) -> None:
    """Client-side storage export works without claiming native Arrow export."""
    parquet = pytest.importorskip("pyarrow.parquet")
    cursor = SimpleNamespace(
        start=AsyncMock(),
        fetchmany=AsyncMock(
            side_effect=[SimpleNamespace(result=lambda: [{"name": "Ada", "value": 1}]), SimpleNamespace(result=list)]
        ),
        close=lambda: None,
    )
    transaction = SimpleNamespace(
        begin=AsyncMock(), commit=AsyncMock(), rollback=AsyncMock(), cursor=lambda *_args, **_kwargs: cursor
    )
    connection = SimpleNamespace(transaction=lambda: transaction)
    config = PsqlpyConfig()
    driver = PsqlpyDriver(cast("Any", connection), driver_features=config.driver_features)
    target = tmp_path / "psqlpy.parquet"

    job = await driver.select_to_storage("SELECT name, value FROM storage_rows", target, format_hint="parquet")

    assert config.storage_capabilities()["arrow_export_enabled"] is False
    assert job.telemetry["rows_processed"] == 1
    assert parquet.read_table(target).to_pylist() == [{"name": "Ada", "value": 1}]


async def test_psqlpy_dispatch_execute_preserves_dml_count_query_lru_cache_under_sqlcommenter() -> None:
    """Executing the same DML across 5 traceparent contexts causes only 1 _dml_count_query cache miss."""
    psqlpy_core._dml_count_query.cache_clear()
    fetched_queries: list[str] = []

    class _FakeResult:
        def result(self) -> list[dict[str, int]]:
            return [{psqlpy_core._DML_COUNT_COLUMN: 1}]

    def _fake_fetch(query: str, _params: Any) -> _FakeResult:
        fetched_queries.append(query)
        return _FakeResult()

    connection = SimpleNamespace(fetch=AsyncMock(side_effect=_fake_fetch), execute=AsyncMock())
    stmt_config = build_statement_config().replace(
        enable_sqlcommenter=True, sqlcommenter_enable_context=True, sqlcommenter_enable_traceparent=True
    )
    driver = PsqlpyDriver(connection=cast("Any", connection), statement_config=stmt_config)

    for idx in range(5):
        span_id = f"{idx + 1:016x}"
        with (
            patch(
                "sqlspec.core.sqlcommenter.get_trace_context",
                return_value=("0af7651916cd43dd8448eb211c80319c", span_id),
            ),
            SQLCommenterContext.scope({"route": f"/items/{idx}"}),
        ):
            stmt = driver.prepare_statement("UPDATE items SET qty = $1", (idx,))
            await driver.dispatch_execute(cast("Any", connection), stmt)

    cache_info = psqlpy_core._dml_count_query.cache_info()
    assert cache_info.misses == 1
    assert cache_info.hits == 4
    assert len(fetched_queries) == 5
    assert "0000000000000001" in fetched_queries[0]
    assert "0000000000000005" in fetched_queries[4]


async def test_psqlpy_dispatch_execute_script_pooler_mode_disables_prepared() -> None:
    """dispatch_execute_script in pooler mode passes prepared=False and emits script observer events."""
    from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime

    cursor = AsyncMock()
    cursor.execute = AsyncMock()
    driver = PsqlpyDriver(
        connection=cast("Any", cursor),
        statement_config=build_statement_config(),
        driver_features={"pooler_mode": "transaction"},
    )
    observed_events: list[Any] = []
    obs_config = ObservabilityConfig(statement_observers=(observed_events.append,))
    driver._observability = ObservabilityRuntime(obs_config)  # pyright: ignore[reportPrivateUsage]

    stmt = SQL("SELECT 1; SELECT 2", is_script=True, statement_config=build_statement_config())
    result = await driver.dispatch_execute_script(cast("Any", cursor), stmt)

    assert result.statement_count == 2
    assert result.successful_statements == 2
    assert cursor.execute.await_count == 2
    for call_args in cursor.execute.await_args_list:
        assert call_args.kwargs.get("prepared") is False

    assert len(observed_events) == 2
    assert observed_events[0].operation == "SCRIPT"
    assert observed_events[0].script_statement_count == 2


async def test_psqlpy_transaction_methods_raise_mapped_exceptions() -> None:
    """begin, commit, and rollback wrap driver errors in mapped exceptions."""
    from psqlpy.exceptions import OperationalError as PsqlpyOperationalError

    from sqlspec.exceptions import DatabaseConnectionError

    conn = AsyncMock()
    conn.in_transaction = False
    conn.execute = AsyncMock(side_effect=PsqlpyOperationalError("server closed the connection unexpectedly"))

    driver = PsqlpyDriver(connection=cast("Any", conn), statement_config=build_statement_config())

    with pytest.raises(DatabaseConnectionError):
        await driver.begin()

    driver._transaction_active = True  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(DatabaseConnectionError):
        await driver.commit()

    driver._transaction_active = True  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(DatabaseConnectionError):
        await driver.rollback()


async def test_psqlpy_prepare_parameters_with_casts_zero_allocation() -> None:
    """prepare_parameters_with_casts returns original sequence when no coercion or cast is needed."""
    from sqlspec.adapters.psqlpy.core import _EMPTY_PARAMETER_CASTS, prepare_parameters_with_casts

    params = (1, "two", 3.0)
    cfg = build_statement_config()
    result = prepare_parameters_with_casts(params, _EMPTY_PARAMETER_CASTS, cfg)
    assert result is params


async def test_psqlpy_execute_cache_hit_direct_fast_path() -> None:
    """_execute_cache_hit executes directly on connection without calling _execute_cached_statement."""
    conn = AsyncMock()
    conn.fetch = AsyncMock(return_value=[{"col": 1}])
    driver = PsqlpyDriver(connection=cast("Any", conn), statement_config=build_statement_config())
    statement = SQL("SELECT 1 AS col", statement_config=driver.statement_config)
    statement.compile()
    driver._cache_statement(statement)
    cached = driver._stmt_cache.get(statement.raw_sql)
    assert cached is not None

    result = await driver._execute_cache_hit("SELECT 1 AS col", (), cached)
    assert result.data == [{"col": 1}]
    assert conn.fetch.await_count == 1


@pytest.mark.parametrize("query", ["UPDATE items SET qty = 1", "UPDATE items SET qty = ?"])
async def test_psqlpy_cached_dml_preserves_rowcount(query: str) -> None:
    """DML without RETURNING retains its affected-row count after the query is cached."""
    native_result = SimpleNamespace(result=lambda: [{psqlpy_core._DML_COUNT_COLUMN: 3}])
    connection = SimpleNamespace(fetch=AsyncMock(return_value=native_result), execute=AsyncMock())
    driver = PsqlpyDriver(connection=cast("Any", connection))
    parameters = (1,) if "?" in query else ()

    results = [await driver.execute(query, *parameters) for _ in range(2)]

    assert [result.rows_affected for result in results] == [3, 3]
    assert connection.fetch.await_count == 2


async def test_psqlpy_cached_query_maps_native_errors() -> None:
    """A warmed cache retains the same exception translation and cause as ordinary execution."""
    from psqlpy.exceptions import ConnectionExecuteError

    native_result = SimpleNamespace(result=lambda: [{"value": 1}])
    native_error = ConnectionExecuteError("duplicate key value violates unique constraint items_pk")
    connection = SimpleNamespace(fetch=AsyncMock(side_effect=[native_result, native_error]))
    driver = PsqlpyDriver(connection=cast("Any", connection))

    assert (await driver.execute("SELECT 1 AS value")).get_data() == [{"value": 1}]
    with pytest.raises(UniqueViolationError) as error:
        await driver.execute("SELECT 1 AS value")
    assert error.value.__cause__ is native_error


@pytest.mark.parametrize("binary_copy", [False, True], ids=["records", "binary"])
async def test_psqlpy_load_from_arrow_stops_after_first_copy_failure(binary_copy: bool) -> None:
    """A failed COPY stops the batch stream and preserves the first native cause."""
    import pyarrow as pa
    from psqlpy.exceptions import ConnectionExecuteError

    first_error = ConnectionExecuteError("duplicate key value violates unique constraint items_pk")
    later_error = ConnectionExecuteError("later copy network drop")
    copy = AsyncMock(side_effect=[first_error, later_error])
    conn = SimpleNamespace(
        binary_copy_to_table=copy,
        copy_records_to_table=copy,
        fetch=AsyncMock(return_value=SimpleNamespace(result=lambda: [])),
    )
    driver = PsqlpyDriver(
        connection=cast("Any", conn),
        statement_config=build_statement_config(),
        driver_features={"enable_pgcopy_binary": binary_copy, "storage_capabilities": {"arrow_import_enabled": True}},
    )
    batches = [pa.record_batch({"id": [value]}) for value in (1, 2)]
    reader = pa.RecordBatchReader.from_batches(batches[0].schema, batches)

    with pytest.raises(UniqueViolationError) as exc_info:
        await driver.load_from_arrow("items", reader)

    assert copy.await_count == 1
    assert exc_info.value.__cause__ is first_error


def test_psqlpy_driver_class_cached_in_resolve() -> None:
    """_resolve_psqlpy_driver caches the resolved driver class."""
    from sqlspec.adapters.psqlpy._typing import _resolve_psqlpy_driver

    cls1 = _resolve_psqlpy_driver()
    cls2 = _resolve_psqlpy_driver()
    assert cls1 is cls2
    assert cls1 is PsqlpyDriver


@pytest.mark.parametrize("method", ["commit", "rollback"])
@pytest.mark.parametrize(
    ("tx_active", "conn_in_tx", "expected_calls"),
    [(False, False, 0), (True, False, 1), (False, True, 1)],
    ids=["idle", "driver-active", "conn-in-transaction"],
)
async def test_psqlpy_driver_commit_and_rollback_guard_on_open_transaction(
    method: str, tx_active: bool, conn_in_tx: bool, expected_calls: int
) -> None:
    """PsqlpyDriver.commit() and rollback() emit SQL only when a transaction is open."""
    conn = SimpleNamespace(execute=AsyncMock(), in_transaction=AsyncMock(return_value=conn_in_tx))
    driver = PsqlpyDriver(connection=cast("Any", conn), statement_config=build_statement_config())
    driver._transaction_active = tx_active  # pyright: ignore[reportPrivateUsage]

    await getattr(driver, method)()

    assert conn.execute.await_count == expected_calls
    if expected_calls:
        conn.execute.assert_awaited_once_with(method.upper())
    assert driver._transaction_active is False  # pyright: ignore[reportPrivateUsage]


async def test_psqlpy_load_from_arrow_does_not_double_enter_exception_handler(monkeypatch: pytest.MonkeyPatch) -> None:
    """load_from_arrow enters PsqlpyExceptionHandler once per operation without nesting."""
    import pyarrow as pa
    from psqlpy.exceptions import ConnectionExecuteError

    enter_count = 0
    depth = 0
    max_depth = 0
    original_aenter = PsqlpyExceptionHandler.__aenter__
    original_aexit = PsqlpyExceptionHandler.__aexit__

    async def _counting_aenter(self: PsqlpyExceptionHandler) -> PsqlpyExceptionHandler:
        nonlocal enter_count, depth, max_depth
        enter_count += 1
        depth += 1
        max_depth = max(max_depth, depth)
        return await original_aenter(self)

    async def _counting_aexit(self: PsqlpyExceptionHandler, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool | None:
        nonlocal depth
        depth -= 1
        return await original_aexit(self, exc_type, exc_val, exc_tb)

    monkeypatch.setattr(PsqlpyExceptionHandler, "__aenter__", _counting_aenter)
    monkeypatch.setattr(PsqlpyExceptionHandler, "__aexit__", _counting_aexit)
    conn = SimpleNamespace(
        execute=AsyncMock(),
        fetch=AsyncMock(return_value=SimpleNamespace(result=lambda: [])),
        copy_records_to_table=AsyncMock(),
    )
    driver = PsqlpyDriver(
        connection=cast("Any", conn),
        statement_config=build_statement_config(),
        driver_features={"storage_capabilities": {"arrow_import_enabled": True}},
    )
    table = pa.table({"id": [1]})

    await driver.load_from_arrow("items", table, overwrite=True)

    assert enter_count == 3
    assert max_depth == 1
    conn.fetch.side_effect = ConnectionExecuteError("duplicate key value violates unique constraint items_pk")
    with pytest.raises(UniqueViolationError):
        await driver.load_from_arrow("items", table)
    assert max_depth == 1
