"""Unit tests for observability helpers."""

import asyncio
import builtins
import hashlib
import logging
import sys
import time
import zlib
from collections.abc import Iterable
from contextlib import contextmanager
from pathlib import Path
from types import ModuleType
from typing import Any, Literal, Self, cast
from unittest.mock import patch

import pytest

from sqlspec import RedactionConfig, SQLSpec, StatementObserver
from sqlspec.adapters.adbc.driver import AdbcDriver
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.config import LifecycleConfig
from sqlspec.core import SQL, ArrowResult, StatementConfig
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.data_dictionary import ColumnMetadata, ForeignKeyMetadata, IndexMetadata, TableMetadata
from sqlspec.driver import SyncDataDictionaryBase, SyncDriverAdapterBase
from sqlspec.exceptions import MissingDependencyError, SQLSpecError
from sqlspec.observability import (
    GCPLogFormatter,
    LifecycleDispatcher,
    LoggingConfig,
    ObservabilityConfig,
    ObservabilityRuntime,
    SamplingConfig,
    StatementEvent,
    TelemetryConfig,
    compute_sql_hash,
    get_trace_context,
    resolve_db_system,
)
from sqlspec.observability._common import redact_sql_literals, resolve_effective_db_system
from sqlspec.observability._diagnostics import collect_diagnostics
from sqlspec.observability._observer import SQL_LOGGER_NAME, _maybe_truncate_parameters, create_statement_observer
from sqlspec.observability._spans import SpanManager
from sqlspec.storage import StorageTelemetry
from sqlspec.storage.pipeline import (
    record_storage_diagnostic_event,
    reset_storage_bridge_events,
    reset_storage_bridge_metrics,
)
from sqlspec.utils.correlation import CorrelationContext
from tests.conftest import requires_interpreted, requires_patchable_internals

_LIFECYCLE_EVENTS = (
    "on_pool_create",
    "on_pool_destroying",
    "on_pool_destroy",
    "on_connection_create",
    "on_connection_destroy",
    "on_session_start",
    "on_session_end",
    "on_query_start",
    "on_query_complete",
    "on_error",
)


class _NoOpExceptionHandler:
    """No-op exception handler for testing.

    Implements the SyncExceptionHandler protocol but never maps exceptions.
    """

    __slots__ = ("pending_exception",)

    def __init__(self) -> None:
        self.pending_exception: Exception | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        return False


def _lifecycle_config(hooks: dict[str, list[Any]]) -> "LifecycleConfig":
    return cast("LifecycleConfig", hooks)


class _FakeSpan:
    def __init__(self, name: str, attributes: dict[str, Any]) -> None:
        self.name = name
        self.attributes = attributes
        self.closed = False
        self.exception: Exception | None = None

    def end(self) -> None:
        self.closed = True

    def record_exception(self, error: Exception) -> None:
        self.exception = error

    def set_attribute(self, name: str, value: Any) -> None:
        self.attributes[name] = value


class _FakeSpanManager:
    def __init__(self) -> None:
        self.is_enabled = True
        self.started: list[_FakeSpan] = []
        self.finished: list[_FakeSpan] = []

    def start_span(self, name: str, attributes: dict[str, Any]) -> _FakeSpan:
        correlation = attributes.get("correlation_id")
        if correlation is not None:
            attributes.setdefault("sqlspec.correlation_id", correlation)
        span = _FakeSpan(name, dict(attributes))
        self.started.append(span)
        return span

    def start_query_span(self, **attributes: Any) -> _FakeSpan:
        return self.start_span("sqlspec.query", attributes)

    def end_span(self, span: _FakeSpan | None, error: Exception | None = None) -> None:
        if span is None:
            return
        if error is not None:
            span.record_exception(error)
        span.end()
        self.finished.append(span)


class _ArrowResultStub:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, Any, Any, Any]] = []
        self.data: Any = None
        self.metadata: dict[str, Any] = {}

    def write_to_storage_sync(
        self, destination: Any, *, format_hint: Any = None, storage_options: Any = None, pipeline: Any = None
    ) -> dict[str, Any]:
        self.calls.append((destination, format_hint, storage_options, pipeline))
        return {
            "destination": str(destination),
            "backend": "local",
            "bytes_processed": 1,
            "rows_processed": 1,
            "format": format_hint or "jsonl",
        }


class _FakeSyncPipeline:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, Any]] = []

    def read_arrow(self, source: Any, *, file_format: str, storage_options: Any = None) -> tuple[str, dict[str, Any]]:
        _ = storage_options
        self.calls.append((source, file_format))
        return (
            "table",
            {
                "destination": str(source),
                "backend": "s3",
                "bytes_processed": 10,
                "rows_processed": 5,
                "format": file_format,
            },
        )


class _DummyDictionary(SyncDataDictionaryBase):
    def get_version(self, driver: "_DummyDriver") -> None:
        _ = driver

    def get_feature_flag(self, driver: "_DummyDriver", feature: str) -> bool:
        _ = driver, feature
        return False

    def get_optimal_type(self, driver: "_DummyDriver", type_category: str) -> str:
        _ = driver, type_category
        return "TEXT"

    def get_tables(self, driver: "_DummyDriver", schema: "str | None" = None) -> "list[TableMetadata]":
        _ = (driver, schema)
        return []

    def get_columns(
        self, driver: "_DummyDriver", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ColumnMetadata]":
        _ = (driver, table, schema)
        return []

    def get_indexes(
        self, driver: "_DummyDriver", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[IndexMetadata]":
        _ = (driver, table, schema)
        return []

    def get_foreign_keys(
        self, driver: "_DummyDriver", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ForeignKeyMetadata]":
        _ = (driver, table, schema)
        return []


class _DummyCursor:
    rowcount = 1


class _DummyDriver(SyncDriverAdapterBase):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._dictionary = _DummyDictionary()
        super().__init__(*args, **kwargs)

    @property
    def data_dictionary(self) -> SyncDataDictionaryBase:
        return self._dictionary

    def with_cursor(self, connection: Any):
        @contextmanager
        def _cursor() -> Any:
            yield _DummyCursor()

        return _cursor()

    def handle_database_exceptions(self) -> "_NoOpExceptionHandler":
        return _NoOpExceptionHandler()

    def begin(self) -> None:  # pragma: no cover - unused in tests
        return None

    def rollback(self) -> None:  # pragma: no cover - unused in tests
        return None

    def commit(self) -> None:  # pragma: no cover - unused in tests
        return None

    def dispatch_special_handling(self, cursor: Any, statement: SQL):
        _ = cursor, statement

    def dispatch_execute(self, cursor: Any, statement: SQL):
        _ = cursor, statement
        return self.create_execution_result(
            cursor_result=None,
            rowcount_override=1,
            special_data={},
            selected_data=None,
            column_names=None,
            data_row_count=None,
            statement_count=None,
            successful_statements=None,
            is_script_result=False,
            is_select_result=False,
            is_many_result=False,
        )

    def dispatch_execute_many(self, cursor: Any, statement: SQL):
        _ = cursor, statement
        return self.create_execution_result(
            cursor_result=None,
            rowcount_override=1,
            special_data={},
            selected_data=None,
            column_names=None,
            data_row_count=None,
            statement_count=None,
            successful_statements=None,
            is_script_result=False,
            is_select_result=False,
            is_many_result=True,
        )


def test_observability_config_merge_combines_hooks_and_observers() -> None:
    """Merged configs should merge lifecycle hooks and observers."""

    base = ObservabilityConfig(lifecycle=_lifecycle_config({"on_query_start": [lambda ctx: ctx]}), print_sql=False)
    observer_called = []

    def observer(_event: Any) -> None:
        observer_called.append(True)

    override = ObservabilityConfig(
        lifecycle=_lifecycle_config({"on_query_start": [lambda ctx: ctx]}),
        print_sql=True,
        statement_observers=(observer,),
    )

    merged = ObservabilityConfig.merge(base, override)

    assert merged.print_sql is True
    assert merged.statement_observers is not None
    assert len(merged.statement_observers) == 1
    dispatcher = LifecycleDispatcher(cast("dict[str, Iterable[Any]]", merged.lifecycle))
    assert dispatcher.has_query_start is True
    dispatcher.emit_query_start({"foo": "bar"})
    assert observer_called == []  # observers run via runtime, dispatcher unaffected


def test_lifecycle_dispatcher_guard_attributes_always_accessible() -> None:
    """All guard attributes should be accessible even with no hooks (mypyc compatibility)."""

    dispatcher = LifecycleDispatcher(None)
    assert dispatcher.has_pool_create is False
    assert dispatcher.has_pool_destroying is False
    assert dispatcher.has_pool_destroy is False
    assert dispatcher.has_connection_create is False
    assert dispatcher.has_connection_destroy is False
    assert dispatcher.has_session_start is False
    assert dispatcher.has_session_end is False
    assert dispatcher.has_query_start is False
    assert dispatcher.has_query_complete is False
    assert dispatcher.has_error is False

    dispatcher_with_hooks = LifecycleDispatcher(cast("dict[str, Iterable[Any]]", {"on_query_start": [lambda ctx: ctx]}))
    assert dispatcher_with_hooks.has_query_start is True
    assert dispatcher_with_hooks.has_pool_create is False


def test_lifecycle_dispatcher_register_hook_flips_guard_and_runs() -> None:
    """register_hook adds a callback at runtime and flips its guard flag."""

    dispatcher = LifecycleDispatcher(None)
    assert dispatcher.has_pool_destroying is False

    invoked: list[dict[str, Any]] = []

    def _hook(ctx: dict[str, Any]) -> None:
        invoked.append(ctx)

    dispatcher.register_hook("on_pool_destroying", _hook)
    assert dispatcher.has_pool_destroying is True
    dispatcher.emit_pool_destroying_sync({"pool": "x"})
    assert invoked == [{"pool": "x"}]


def test_lifecycle_dispatcher_async_emit_awaits_coroutines() -> None:
    """emit_pool_destroying_async awaits coroutine returns from hooks."""

    dispatcher = LifecycleDispatcher(None)
    seen: list[str] = []

    async def _async_hook(ctx: dict[str, Any]) -> None:
        await asyncio.sleep(0)
        seen.append(cast(str, ctx.get("pool")))

    def _sync_hook(ctx: dict[str, Any]) -> None:
        seen.append("sync:" + cast(str, ctx.get("pool")))

    dispatcher.register_hook("on_pool_destroying", _async_hook)
    dispatcher.register_hook("on_pool_destroying", _sync_hook)

    asyncio.run(dispatcher.emit_pool_destroying_async({"pool": "p"}))
    assert seen == ["p", "sync:p"]


@pytest.mark.parametrize("event_name", _LIFECYCLE_EVENTS)
def test_lifecycle_dispatcher_async_emit_awaits_all_events(event_name: str) -> None:
    dispatcher = LifecycleDispatcher(None)
    seen: list[str] = []

    async def _hook(ctx: dict[str, Any]) -> None:
        await asyncio.sleep(0)
        seen.append(cast(str, ctx["event"]))

    dispatcher.register_hook(cast(Any, event_name), _hook)
    method = getattr(dispatcher, f"emit_{event_name.removeprefix('on_')}_async")
    asyncio.run(method({"event": event_name}))

    assert seen == [event_name]


@pytest.mark.parametrize("event_name", _LIFECYCLE_EVENTS)
def test_lifecycle_dispatcher_legacy_emit_aliases_stay_sync(event_name: str) -> None:
    dispatcher = LifecycleDispatcher(None)
    seen: list[str] = []

    def _hook(ctx: dict[str, Any]) -> None:
        seen.append(cast(str, ctx["event"]))

    dispatcher.register_hook(cast(Any, event_name), _hook)
    method = getattr(dispatcher, f"emit_{event_name.removeprefix('on_')}")
    method({"event": event_name})

    assert seen == [event_name]


@pytest.mark.parametrize("event_name", _LIFECYCLE_EVENTS)
def test_observability_runtime_async_emit_awaits_all_events(event_name: str) -> None:
    runtime = ObservabilityRuntime(config_name="test")
    seen: list[str] = []

    async def _hook(_ctx: dict[str, Any]) -> None:
        await asyncio.sleep(0)
        seen.append(event_name)

    runtime.register_lifecycle_hook(event_name, _hook)
    method = getattr(runtime, f"emit_{event_name.removeprefix('on_')}_async")
    if event_name == "on_error":
        asyncio.run(method(RuntimeError("boom")))
    elif event_name.startswith("on_query_"):
        asyncio.run(method(sql="SELECT 1"))
    else:
        asyncio.run(method(object()))

    assert seen == [event_name]


def test_observability_runtime_async_lifecycle_span_closes_after_hook() -> None:
    runtime = ObservabilityRuntime(config_name="test")
    span_manager = _FakeSpanManager()
    runtime.span_manager = span_manager
    states: list[bool] = []

    async def _hook(_ctx: dict[str, Any]) -> None:
        states.append(bool(span_manager.finished))

    runtime.register_lifecycle_hook("on_connection_create", _hook)
    asyncio.run(runtime.emit_connection_create_async(object()))

    assert states == [False]
    assert len(span_manager.finished) == 1


def test_lifecycle_dispatcher_counts_events() -> None:
    """Lifecycle dispatcher should count emitted events for diagnostics."""

    dispatcher = LifecycleDispatcher(
        cast("dict[str, Iterable[Any]]", {"on_query_start": [lambda ctx: ctx], "on_query_complete": [lambda ctx: ctx]})
    )
    dispatcher.emit_query_start({})
    dispatcher.emit_query_complete({})
    dispatcher.emit_query_complete({})
    snapshot = dispatcher.snapshot(prefix="test-config")
    assert snapshot["test-config.lifecycle.query_start"] == 1
    assert snapshot["test-config.lifecycle.query_complete"] == 2


def test_runtime_statement_event_redaction() -> None:
    """Runtime should redact SQL and parameters before notifying observers."""

    observed: list[dict[str, Any]] = []

    def observer(event: Any) -> None:
        observed.append(event.as_dict())

    config = ObservabilityConfig(
        redaction=RedactionConfig(mask_literals=True, mask_parameters=True),
        statement_observers=(cast(StatementObserver, observer),),
    )
    runtime = ObservabilityRuntime(config, bind_key="primary", config_name="TestConfig")

    runtime.emit_statement_event(
        sql="select * from users where email='secret'",
        parameters={"email": "secret@example.com"},
        driver="DummyDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
    )

    assert observed, "Observer should capture at least one event"
    event = observed[0]
    assert "'***'" in event["sql"]
    assert event["parameters"] == {"email": "***"}


def test_runtime_emits_pool_events_with_context() -> None:
    """Emit helpers should forward base context to lifecycle hooks."""

    captured: list[dict[str, Any]] = []

    def hook(context: dict[str, Any]) -> None:
        captured.append(context)

    runtime = ObservabilityRuntime(
        ObservabilityConfig(lifecycle=_lifecycle_config({"on_pool_create": [hook], "on_pool_destroy": [hook]})),
        bind_key="primary",
        config_name="TestConfig",
    )

    runtime.emit_pool_create("pool-obj")
    runtime.emit_pool_destroy("pool-obj")

    assert len(captured) == 2
    assert captured[0]["config"] == "TestConfig"
    assert captured[0]["bind_key"] == "primary"
    assert captured[1]["config"] == "TestConfig"


def test_lifecycle_spans_emit_even_without_hooks() -> None:
    """Lifecycle emissions should still create spans when no hooks exist."""

    runtime = ObservabilityRuntime(ObservabilityConfig(), bind_key="primary", config_name="DummyAdapter")
    fake_manager = _FakeSpanManager()
    runtime.span_manager = cast(Any, fake_manager)

    runtime.emit_connection_create(object())
    runtime.emit_connection_destroy(object())

    span_names = [span.name for span in fake_manager.finished]
    assert "sqlspec.lifecycle.connection.create" in span_names
    assert "sqlspec.lifecycle.connection.destroy" in span_names


def test_driver_dispatch_records_query_span() -> None:
    """Driver dispatch should start and finish query spans."""

    span_manager = _FakeSpanManager()
    runtime = ObservabilityRuntime(ObservabilityConfig(), config_name="DummyAdapter")
    runtime.span_manager = cast(Any, span_manager)

    statement_config = StatementConfig()
    driver = _DummyDriver(connection=object(), statement_config=statement_config, observability=runtime)
    statement = SQL("SELECT 1", statement_config=statement_config)

    with CorrelationContext.context("query-correlation"):
        driver.dispatch_statement_execution(statement, driver.connection)

    assert span_manager.started, "Query span should start"
    assert span_manager.finished, "Query span should finish"
    assert span_manager.started[0].name == "sqlspec.query"
    assert span_manager.started[0].attributes["adapter"] == "DummyAdapter"
    assert span_manager.started[0].attributes["sqlspec.correlation_id"] == "query-correlation"
    assert span_manager.finished[0].closed is True


@requires_interpreted
def test_driver_dispatch_computes_single_sql_hash_for_span_and_observer() -> None:
    observed: list[dict[str, Any]] = []

    def observer(event: Any) -> None:
        observed.append(event.as_dict())

    span_manager = _FakeSpanManager()
    runtime = ObservabilityRuntime(
        ObservabilityConfig(print_sql=True, statement_observers=(cast(StatementObserver, observer),)),
        config_name="DummyAdapter",
    )
    runtime.span_manager = cast(Any, span_manager)
    statement_config = StatementConfig()
    driver = _DummyDriver(connection=object(), statement_config=statement_config, observability=runtime)
    statement = SQL("SELECT 1", statement_config=statement_config)

    with patch("sqlspec.observability._runtime.compute_sql_hash", return_value="precomputed") as hash_mock:
        driver.dispatch_statement_execution(statement, driver.connection)

    assert hash_mock.call_count == 1
    assert span_manager.started[0].attributes["connection_info"]["sqlspec.statement.hash"] == "precomputed"
    assert observed[0]["sql_hash"] == "precomputed"


def test_runtime_query_span_omits_sql_unless_print_sql_enabled() -> None:
    """Query spans should only include SQL when print_sql is enabled."""

    span_manager = _FakeSpanManager()
    runtime = ObservabilityRuntime(ObservabilityConfig(print_sql=False), config_name="DummyAdapter")
    runtime.span_manager = cast(Any, span_manager)

    runtime.start_query_span("SELECT 1", "SELECT", "DummyDriver")

    assert span_manager.started[0].attributes["sql"] == ""
    assert span_manager.started[0].attributes["connection_info"]["sqlspec.statement.hash"]
    assert span_manager.started[0].attributes["connection_info"]["sqlspec.statement.length"] == len("SELECT 1")

    span_manager_enabled = _FakeSpanManager()
    runtime_enabled = ObservabilityRuntime(ObservabilityConfig(print_sql=True), config_name="DummyAdapter")
    runtime_enabled.span_manager = cast(Any, span_manager_enabled)

    runtime_enabled.start_query_span("SELECT 1", "SELECT", "DummyDriver")

    assert span_manager_enabled.started[0].attributes["sql"] == "SELECT 1"


def test_storage_span_records_telemetry_attributes() -> None:
    """Storage spans should capture telemetry attributes when ending."""

    runtime = ObservabilityRuntime(ObservabilityConfig(), config_name="TestConfig")
    span_manager = _FakeSpanManager()
    runtime.span_manager = cast(Any, span_manager)
    span = runtime.start_storage_span("write", destination="alias://foo", format_label="parquet")
    telemetry: StorageTelemetry = {
        "destination": "alias://foo",
        "backend": "s3",
        "bytes_processed": 1024,
        "rows_processed": 8,
        "format": "parquet",
        "duration_s": 0.5,
    }
    runtime.end_storage_span(span, telemetry=telemetry)

    assert span_manager.finished, "Storage span should finish"
    assert span_manager.finished[0].attributes["sqlspec.storage.backend"] == "s3"


@requires_interpreted
def test_write_storage_helper_emits_span() -> None:
    """Storage driver helper should wrap sync writes with spans."""

    runtime = ObservabilityRuntime(ObservabilityConfig(), config_name="DummyAdapter")
    span_manager = _FakeSpanManager()
    runtime.span_manager = cast(Any, span_manager)
    statement_config = StatementConfig()
    driver = _DummyDriver(connection=object(), statement_config=statement_config, observability=runtime)
    result_stub = _ArrowResultStub()

    with CorrelationContext.context("test-correlation"):
        telemetry = driver._write_storage_result(  # pyright: ignore[reportPrivateUsage]
            cast(ArrowResult, result_stub), "alias://bucket/object"
        )

    assert telemetry["backend"] == "local"
    assert telemetry["correlation_id"] == "test-correlation"
    assert any(span.name == "sqlspec.storage.write" for span in span_manager.finished)


@requires_interpreted
def test_read_storage_helper_emits_span() -> None:
    """Reading from storage via helper should emit spans and return telemetry."""

    runtime = ObservabilityRuntime(ObservabilityConfig(), config_name="DummyAdapter")
    span_manager = _FakeSpanManager()
    runtime.span_manager = cast(Any, span_manager)
    statement_config = StatementConfig()
    driver = _DummyDriver(connection=object(), statement_config=statement_config, observability=runtime)
    pipeline = _FakeSyncPipeline()
    driver.storage_pipeline_factory = lambda: pipeline  # type: ignore[misc,assignment]

    with CorrelationContext.context("read-correlation"):
        _table, telemetry = driver._read_storage_arrow(  # pyright: ignore[reportPrivateUsage]
            "alias://bucket/data", file_format="parquet"
        )

    assert telemetry["backend"] == "s3"
    assert telemetry["correlation_id"] == "read-correlation"
    assert pipeline.calls, "Pipeline should be invoked"
    assert any(span.name == "sqlspec.storage.read" for span in span_manager.finished)


def test_telemetry_snapshot_includes_recent_storage_jobs() -> None:
    """Telemetry snapshot should surface recent storage jobs with correlation metadata."""

    reset_storage_bridge_metrics()
    reset_storage_bridge_events()

    spec = SQLSpec()
    spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))

    record_storage_diagnostic_event({
        "destination": "alias://bucket/path",
        "backend": "s3",
        "bytes_processed": 512,
        "rows_processed": 8,
        "config": "SqliteConfig",
        "bind_key": "default",
        "correlation_id": "diag-test",
    })

    snapshot = spec.telemetry_snapshot()
    recent_jobs = snapshot.get("storage_bridge.recent_jobs")
    assert recent_jobs, "Recent storage jobs should be included in diagnostics"
    assert recent_jobs[0]["correlation_id"] == "diag-test"


def test_telemetry_snapshot_includes_loader_metrics(tmp_path: "Path") -> None:
    """Telemetry snapshot should expose loader metric counters after a load."""

    sql_path = tmp_path / "queries.sql"
    sql_path.write_text("-- name: example\nSELECT 1;\n", encoding="utf-8")

    spec = SQLSpec()
    spec.load_sql_files(sql_path)

    snapshot = spec.telemetry_snapshot()
    assert "SQLFileLoader.loader.load.invocations" in snapshot
    assert snapshot["SQLFileLoader.loader.files.loaded"] >= 1


def test_disabled_runtime_avoids_lifecycle_counters() -> None:
    """Drivers should skip lifecycle hooks entirely when none are registered."""

    runtime = ObservabilityRuntime()
    statement_config = StatementConfig()
    driver = _DummyDriver(connection=object(), statement_config=statement_config, observability=runtime)
    statement = SQL("SELECT 1", statement_config=statement_config)

    driver.dispatch_statement_execution(statement, driver.connection)

    snapshot = runtime.lifecycle_snapshot()
    assert all(value == 0 for value in snapshot.values())


def test_runtime_with_lifecycle_hooks_records_counters() -> None:
    """Lifecycle counters should increment when hooks are configured."""

    captured: list[dict[str, Any]] = []

    def hook(ctx: dict[str, Any]) -> None:
        captured.append(ctx)

    runtime = ObservabilityRuntime(
        ObservabilityConfig(lifecycle=_lifecycle_config({"on_query_start": [hook]})), config_name="DummyConfig"
    )
    statement_config = StatementConfig()
    driver = _DummyDriver(connection=object(), statement_config=statement_config, observability=runtime)
    statement = SQL("SELECT 1", statement_config=statement_config)

    driver.dispatch_statement_execution(statement, driver.connection)

    snapshot = runtime.lifecycle_snapshot()
    assert snapshot["DummyConfig.lifecycle.query_start"] == 1
    assert captured, "Hook should have been invoked"


def test_resolve_db_system_asyncpg() -> None:
    assert resolve_db_system("AsyncpgDriver") == "postgresql"


def test_resolve_db_system_sqlite() -> None:
    assert resolve_db_system("SqliteDriver") == "sqlite"
    assert resolve_db_system("AiosqliteDriver") == "sqlite"


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("sybase", "sybase"),
        ("SybaseDriver", "sybase"),
        ("SybaseConfig", "sybase"),
        ("SYBASEdriver", "sybase"),
        ("sqlanywhere", "sqlanywhere"),
        ("SqlanywhereDriver", "sqlanywhere"),
        ("SqlanywhereConfig", "sqlanywhere"),
        ("SQLanyWHEREdriver", "sqlanywhere"),
    ],
)
def test_resolve_db_system_sap_adapters(name: str, expected: str) -> None:
    assert resolve_db_system(name) == expected


def test_resolve_db_system_unknown() -> None:
    assert resolve_db_system("UnknownDriver") == "other_sql"


def test_resolve_db_system_is_lru_cached() -> None:
    resolve_db_system.cache_clear()

    assert resolve_db_system("AsyncpgDriver") == "postgresql"
    assert resolve_db_system("AsyncpgDriver") == "postgresql"

    assert resolve_db_system.cache_info().hits == 1


def test_compute_sql_hash() -> None:
    sql = "SELECT 1"
    expected = hashlib.sha256(sql.encode("utf-8"), usedforsecurity=False).hexdigest()[:16]
    assert compute_sql_hash(sql) == expected


def test_compute_sql_hash_returns_16_char_hex_string() -> None:
    first_hash = compute_sql_hash("SELECT 1")
    second_hash = compute_sql_hash("SELECT 2")

    assert len(first_hash) == 16
    assert first_hash != second_hash
    assert first_hash.islower()
    assert all(character in "0123456789abcdef" for character in first_hash)


def test_get_trace_context_without_otel(monkeypatch) -> None:
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "opentelemetry":
            raise ImportError("missing")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    assert get_trace_context() == (None, None)


def test_get_trace_context_with_otel(monkeypatch) -> None:
    opentelemetry_module = ModuleType("opentelemetry")
    trace_module = ModuleType("opentelemetry.trace")

    class FakeSpanContext:
        is_valid = True
        trace_id = int("0" * 31 + "1", 16)
        span_id = int("0" * 15 + "2", 16)

    class FakeSpan:
        def is_recording(self) -> bool:
            return True

        def get_span_context(self) -> "FakeSpanContext":
            return FakeSpanContext()

    def get_current_span() -> "FakeSpan":
        return FakeSpan()

    monkeypatch.setattr(trace_module, "get_current_span", get_current_span, raising=False)
    monkeypatch.setattr(opentelemetry_module, "trace", trace_module, raising=False)

    monkeypatch.setitem(sys.modules, "opentelemetry", opentelemetry_module)
    monkeypatch.setitem(sys.modules, "opentelemetry.trace", trace_module)

    trace_id, span_id = get_trace_context()
    assert trace_id == "00000000000000000000000000000001"
    assert span_id == "0000000000000002"


def test_parameter_allow_list_preserves_scalar_and_sequence_values() -> None:
    """Verify parameter_allow_list preserves allowed scalar and sequence values while masking others."""
    observed: list[dict[str, Any]] = []
    config = ObservabilityConfig(
        redaction=RedactionConfig(mask_parameters=True, parameter_allow_list=("tenant_id", "ids")),
        statement_observers=(lambda event: observed.append(event.as_dict()),),
    )
    runtime = ObservabilityRuntime(config)
    runtime.emit_statement_event(
        sql="SELECT * FROM items WHERE tenant_id = :tenant_id",
        parameters={"tenant_id": "acme", "ids": [1, 2, 3], "secret": "xyz"},
        driver="SqliteDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
    )
    assert observed[0]["parameters"] == {"tenant_id": "acme", "ids": [1, 2, 3], "secret": "***"}


def test_lifecycle_hooks_redact_sql_and_parameters() -> None:
    """Verify on_query_start, on_query_complete, and on_error redact SQL literals and parameters."""
    captured: list[dict[str, Any]] = []
    config = ObservabilityConfig(
        redaction=RedactionConfig(mask_literals=True, mask_parameters=True, parameter_allow_list=("tenant_id",)),
        lifecycle=_lifecycle_config({
            "on_query_start": [captured.append],
            "on_query_complete": [captured.append],
            "on_error": [captured.append],
        }),
    )
    runtime = ObservabilityRuntime(config)
    runtime.emit_query_start_sync(sql="SELECT 'secret'", parameters={"tenant_id": "acme", "pw": "hunter2"})
    runtime.emit_query_complete_sync(sql="SELECT 'secret'", parameters={"tenant_id": "acme", "pw": "hunter2"})
    runtime.emit_error_sync(
        RuntimeError("fail"), sql="SELECT 'secret'", parameters={"tenant_id": "acme", "pw": "hunter2"}
    )
    assert len(captured) == 3
    for ctx in captured:
        assert ctx["sql"] == "SELECT '***'"
        assert ctx["parameters"] == {"tenant_id": "acme", "pw": "***"}


def test_sql_literal_redaction_handles_backslash_and_dollar_quotes() -> None:
    """Verify _redact_sql masks backslash-escaped quotes and dollar-quoted strings."""
    observed: list[dict[str, Any]] = []
    config = ObservabilityConfig(
        redaction=RedactionConfig(mask_literals=True),
        statement_observers=(lambda event: observed.append(event.as_dict()),),
    )
    runtime = ObservabilityRuntime(config)
    runtime.emit_statement_event(
        sql=r"SELECT 'admin\'s secret', $$top_secret$$, $tag$tagged_secret$tag$",
        parameters=None,
        driver="AsyncpgDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
    )
    redacted_sql = observed[0]["sql"]
    assert "secret" not in redacted_sql
    assert redacted_sql == "SELECT '***'"


def test_precomputed_sql_hash_hashes_sanitized_sql_when_mask_literals_enabled() -> None:
    """Verify precomputed_sql_hash is recomputed on redacted SQL when mask_literals is active."""
    observed: list[dict[str, Any]] = []
    config = ObservabilityConfig(
        redaction=RedactionConfig(mask_literals=True),
        statement_observers=(lambda event: observed.append(event.as_dict()),),
    )
    runtime = ObservabilityRuntime(config)
    raw_sql = "SELECT * FROM users WHERE ssn = '123-45-6789'"
    raw_hash = compute_sql_hash(raw_sql)
    expected_redacted_hash = compute_sql_hash("SELECT * FROM users WHERE ssn = '***'")
    runtime.emit_statement_event(
        sql=raw_sql,
        parameters=None,
        driver="SqliteDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
        precomputed_sql_hash=raw_hash,
    )
    assert observed[0]["sql_hash"] == expected_redacted_hash


def test_deterministic_sampling_uses_salted_crc32() -> None:
    """Verify deterministic sampling mixes a per-process salt with zlib.crc32."""
    from sqlspec.observability._sampling import _PROCESS_SALT

    cid = "cross-process-cid-99"
    assert len(_PROCESS_SALT) == 16
    expected_bucket = zlib.crc32(_PROCESS_SALT + cid.encode("utf-8")) % SamplingConfig.HASH_MODULUS
    rate_above = (expected_bucket + 1.5) / SamplingConfig.HASH_MODULUS
    rate_below = expected_bucket / SamplingConfig.HASH_MODULUS
    assert SamplingConfig(sample_rate=rate_above, deterministic=True).should_sample(correlation_id=cid) is True
    assert SamplingConfig(sample_rate=rate_below, deterministic=True).should_sample(correlation_id=cid) is False


def test_statement_observer_exception_is_isolated() -> None:
    """Verify exceptions raised by a StatementObserver do not abort subsequent observers or callers."""
    observed: list[str] = []

    def bad_observer(_event: Any) -> None:
        msg = "observer boom"
        raise RuntimeError(msg)

    def good_observer(event: Any) -> None:
        observed.append(event.sql)

    config = ObservabilityConfig(statement_observers=(bad_observer, good_observer))
    runtime = ObservabilityRuntime(config)
    runtime.emit_statement_event(
        sql="SELECT 1",
        parameters=None,
        driver="SqliteDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
    )
    assert observed == ["SELECT 1"]


def test_register_lifecycle_hook_updates_is_idle() -> None:
    """Verify register_lifecycle_hook updates is_idle from True to False."""
    runtime = ObservabilityRuntime()
    assert runtime.is_idle is True
    runtime.register_lifecycle_hook("on_query_start", lambda _ctx: None)
    assert runtime.is_idle is False


def _drive_registry_provider(spec: SQLSpec, config: Any, provider_name: str) -> None:
    """Enter and exit one registry-provided session or connection for a sync or async config."""
    provider = getattr(spec, provider_name)
    if not config.is_async:
        try:
            with provider(config):
                pass
        finally:
            config.close_pool()
        return

    async def _drive() -> None:
        try:
            async with provider(config):
                pass
        finally:
            await config.close_pool()

    asyncio.run(_drive())


@pytest.mark.parametrize("config_type", [SqliteConfig, AiosqliteConfig])
@pytest.mark.parametrize(
    ("event_name", "provider_name"),
    [
        ("on_connection_create", "provide_session"),
        ("on_session_start", "provide_session"),
        ("on_session_end", "provide_session"),
        ("on_connection_destroy", "provide_session"),
        ("on_connection_create", "provide_connection"),
        ("on_connection_destroy", "provide_connection"),
    ],
)
def test_runtime_registered_lifecycle_hook_fires_through_registry(
    config_type: Any, event_name: str, provider_name: str
) -> None:
    """A session or connection hook registered after construction fires with telemetry disabled."""
    spec = SQLSpec()
    config = spec.add_config(config_type(connection_config={"database": ":memory:"}))
    fired: list[str] = []

    def _hook(_context: dict[str, Any]) -> None:
        fired.append(event_name)

    config.get_observability_runtime().register_lifecycle_hook(event_name, _hook)
    _drive_registry_provider(spec, config, provider_name)

    assert fired == [event_name]


@pytest.mark.parametrize(
    ("config_name", "driver", "db_system", "expected"),
    [
        ("SQLSpecConfig", "AsyncpgDriver", None, "postgresql"),
        ("AdbcConfig", "AdbcDriver", "teradata", "teradata"),
        ("AdbcConfig", "AdbcDriver", "snowflake", "snowflake"),
        ("AdbcConfig", "AdbcDriver", "postgresql", "postgresql"),
        ("AdbcConfig", "AdbcDriver", None, "adbc"),
        ("AdbcConfig", "UnmappedCustomDriver", None, "adbc"),
        ("TeradataConfig", "TeradataDriver", None, "teradata"),
        ("VantageConfig", "AdbcDriver", None, "teradata"),
        ("SnowflakeConfig", "SnowflakeDriver", None, "snowflake"),
        ("SybaseConfig", "PymssqlDriver", None, "sybase"),
        ("SqlanywhereConfig", "SqlanywhereDriver", None, "sqlanywhere"),
        ("SQLSpecConfig", "SybaseDriver", None, "sybase"),
        ("SQLSpecConfig", "SqlanywhereDriver", None, "sqlanywhere"),
        ("SQLSpecConfig", "PymssqlDriver", None, "mssql"),
        ("SQLSpecConfig", "UnknownDriver", None, "other_sql"),
    ],
)
def test_span_manager_attaches_context_and_resolves_db_system(
    config_name: str, driver: str, db_system: str | None, expected: str
) -> None:
    """Emit matching database identifiers in statement events and exported spans."""
    trace_sdk = pytest.importorskip("opentelemetry.sdk.trace")
    export_sdk = pytest.importorskip("opentelemetry.sdk.trace.export")
    in_memory_export = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")
    assert resolve_db_system("CockroachAsyncpgConfig") == "cockroachdb"
    assert resolve_db_system("PymssqlDriver") == "mssql"
    assert resolve_db_system("MariaDBConfig") == "mariadb"
    assert resolve_effective_db_system(config_name, driver, db_system) == expected

    exporter = in_memory_export.InMemorySpanExporter()
    provider = trace_sdk.TracerProvider()
    provider.add_span_processor(export_sdk.SimpleSpanProcessor(exporter))
    observed: list[dict[str, Any]] = []
    runtime = ObservabilityRuntime(
        ObservabilityConfig(
            statement_observers=(lambda e: observed.append(e.as_dict()),),
            telemetry=TelemetryConfig(enable_spans=True, provider_factory=lambda: provider),
        ),
        config_name=config_name,
    )
    try:
        span = runtime.start_query_span("SELECT 1", "SELECT", driver, db_system=db_system)
        runtime.emit_statement_event(
            sql="SELECT 1",
            parameters=None,
            driver=driver,
            operation="SELECT",
            execution_mode="single",
            is_many=False,
            is_script=False,
            rows_affected=1,
            duration_s=0.01,
            storage_backend=None,
            db_system=db_system,
        )
        runtime.span_manager.end_span(span)

        assert observed[0]["db_system"] == expected
        exported_spans = exporter.get_finished_spans()
        assert len(exported_spans) == 1
        assert exported_spans[0].attributes["db.system"] == expected
    finally:
        provider.shutdown()


@pytest.mark.parametrize(("driver", "visible"), [("AsyncmyDriver", False), ("AsyncpgDriver", True)])
def test_span_error_message_redacts_with_span_dialect(driver: str, visible: bool) -> None:
    """Redact span error text with the span's database dialect."""
    trace_sdk = pytest.importorskip("opentelemetry.sdk.trace")
    export_sdk = pytest.importorskip("opentelemetry.sdk.trace.export")
    in_memory_export = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    exporter = in_memory_export.InMemorySpanExporter()
    provider = trace_sdk.TracerProvider()
    provider.add_span_processor(export_sdk.SimpleSpanProcessor(exporter))
    manager = SpanManager(TelemetryConfig(enable_spans=True, provider_factory=lambda: provider))
    try:
        span = manager.start_query_span(
            driver=driver, adapter="SQLSpecConfig", bind_key=None, sql="SELECT 1", operation="SELECT"
        )
        manager.end_span(span, RuntimeError('near "secret-token": syntax error'))

        description = exporter.get_finished_spans()[0].status.description
        assert ("secret-token" in description) is visible
    finally:
        provider.shutdown()


class _StubAdbcCursor:
    """Minimal ADBC cursor stub for unit testing observability dispatch."""

    __slots__ = ("description", "rowcount")

    def __init__(self) -> None:
        self.description: Any = None
        self.rowcount = 1

    def execute(self, sql: str, parameters: Any = None) -> None:
        _ = sql, parameters

    def close(self) -> None:
        return None


class _StubAdbcConnection:
    """Minimal ADBC connection stub for unit testing session isolation."""

    __slots__ = ()

    def cursor(self) -> _StubAdbcCursor:
        return _StubAdbcCursor()

    def adbc_get_info(self) -> dict[str, Any]:
        return {}


def test_adbc_shared_observability_runtime_isolates_db_system_across_sessions() -> None:
    """Shared ObservabilityRuntime across ADBC dialects emits per-session db_system without sticky state."""
    trace_sdk = pytest.importorskip("opentelemetry.sdk.trace")
    export_sdk = pytest.importorskip("opentelemetry.sdk.trace.export")
    in_memory_export = pytest.importorskip("opentelemetry.sdk.trace.export.in_memory_span_exporter")

    standalone_teradata = AdbcDriver(cast("Any", _StubAdbcConnection()), dialect="teradata")
    standalone_sql = AdbcDriver(cast("Any", _StubAdbcConnection()), dialect="sql")
    standalone_postgres = AdbcDriver(cast("Any", _StubAdbcConnection()), dialect="postgres")
    assert standalone_teradata.observability.config_name == "AdbcDriver"
    assert standalone_teradata.observability_db_system == "teradata"
    assert standalone_sql.observability_db_system is None
    assert standalone_postgres.observability_db_system is None

    exporter = in_memory_export.InMemorySpanExporter()
    provider = trace_sdk.TracerProvider()
    provider.add_span_processor(export_sdk.SimpleSpanProcessor(exporter))
    observed_events: list[dict[str, Any]] = []
    query_start_contexts: list[dict[str, Any]] = []
    shared_runtime = ObservabilityRuntime(
        ObservabilityConfig(
            lifecycle=_lifecycle_config({"on_query_start": [query_start_contexts.append]}),
            statement_observers=(lambda event: observed_events.append(event.as_dict()),),
            telemetry=TelemetryConfig(enable_spans=True, provider_factory=lambda: provider),
        ),
        config_name="AdbcConfig",
    )

    try:
        teradata_session = AdbcDriver(cast("Any", _StubAdbcConnection()), dialect="teradata")
        sql_session = AdbcDriver(cast("Any", _StubAdbcConnection()), dialect="sql")
        postgres_session = AdbcDriver(cast("Any", _StubAdbcConnection()), dialect="postgres")
        teradata_session.attach_observability(shared_runtime)
        sql_session.attach_observability(shared_runtime)
        postgres_session.attach_observability(shared_runtime)

        teradata_session.execute("DELETE FROM items")
        sql_session.execute("DELETE FROM items")
        postgres_session.execute("DELETE FROM items")
        sql_session.execute_script("DELETE FROM items; UPDATE items SET id = 1")
        teradata_session.execute_script("DELETE FROM items; UPDATE items SET id = 1")

        assert [ctx.get("db_system") for ctx in query_start_contexts] == ["teradata", None, None, None, "teradata"]
        assert "db_system" not in query_start_contexts[1]
        assert [ev["db_system"] for ev in observed_events] == [
            "teradata",
            "adbc",
            "adbc",
            "adbc",
            "adbc",
            "adbc",
            "teradata",
            "teradata",
            "teradata",
        ]
        exported_spans = exporter.get_finished_spans()
        assert [span.attributes["db.system"] for span in exported_spans] == [
            "teradata",
            "adbc",
            "adbc",
            "adbc",
            "teradata",
        ]
    finally:
        provider.shutdown()


def test_observability_config_diagnostics_and_logging(caplog) -> None:
    """Verify sampling merge, diagnostics prefixing, hook validation, and GCP log formatting."""
    base = ObservabilityConfig(sampling=SamplingConfig(sample_rate=0.5, force_sample_slow_queries_ms=500.0))
    override_partial = ObservabilityConfig(sampling=SamplingConfig(sample_rate=0.2))
    merged_partial = ObservabilityConfig.merge(base, override_partial)
    assert merged_partial.sampling is not None
    assert merged_partial.sampling.force_sample_slow_queries_ms == 500.0

    override_disable = ObservabilityConfig(sampling=SamplingConfig(sample_rate=0.2, force_sample_slow_queries_ms=None))
    merged_disable = ObservabilityConfig.merge(base, override_disable)
    assert merged_disable.sampling is not None
    assert merged_disable.sampling.force_sample_slow_queries_ms is None

    diag = collect_diagnostics([("db1", {"lifecycle.query_start": 2}), ("db2", {"lifecycle.query_start": 3})])
    assert diag["db1.lifecycle.query_start"] == 2.0
    assert diag["db2.lifecycle.query_start"] == 3.0

    dispatcher = LifecycleDispatcher()
    with pytest.raises(ValueError, match="Unsupported lifecycle event"):
        dispatcher.register_hook(cast(Any, "on_invalid_event"), lambda _ctx: None)

    caplog.set_level(logging.INFO, logger="sqlspec.sql")
    runtime_gcp = ObservabilityRuntime(
        ObservabilityConfig(print_sql=True, cloud_formatter=GCPLogFormatter(project_id="my-gcp-proj"))
    )
    runtime_gcp.emit_statement_event(
        sql="SELECT 1",
        parameters=None,
        driver="SqliteDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
        started_at=12.34,
        transaction_state="in_transaction",
        prepared_statement=True,
    )
    sql_records = [r for r in caplog.records if r.name == "sqlspec.sql"]
    assert sql_records
    last_record = sql_records[-1]
    assert last_record.__dict__.get("severity") == "INFO"
    assert last_record.__dict__.get("sqlspec.transaction_state") == "in_transaction"
    assert last_record.__dict__.get("sqlspec.prepared_statement") is True
    assert cast(float, last_record.__dict__.get("started_at")) >= 1_000_000_000.0

    span_manager = _FakeSpanManager()
    runtime_gcp.span_manager = cast(Any, span_manager)
    runtime_gcp.emit_pool_destroying_sync(object())
    assert any(s.name == "sqlspec.lifecycle.pool.destroying" for s in span_manager.finished)

    storage_span = runtime_gcp.start_storage_span(
        "write", destination="s3://user:secret_pass@bucket/path/file.parquet?X-Amz-Signature=secret"
    )
    assert storage_span.attributes["sqlspec.storage.destination"] == "s3://bucket/path/file.parquet"

    orig_telemetry: StorageTelemetry = {
        "destination": "s3://user:secret@bucket/key?sig=123",
        "backend": "s3",
        "bytes_processed": 10,
        "rows_processed": 1,
    }
    annotated = runtime_gcp.annotate_storage_telemetry(orig_telemetry)
    assert annotated is not orig_telemetry
    assert "config" not in orig_telemetry

    truncated_batch, was_truncated = _maybe_truncate_parameters([[1, 2, 3, 4], [5, 6, 7, 8]], max_items=2)
    assert was_truncated is True
    assert truncated_batch == [[1, 2], [5, 6]]


def test_fast_path_with_observability_spans_and_error_recording(tmp_path: Path) -> None:
    """Fast-path cached query execution records spans and span exceptions when observability is active."""
    spec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "obs_spans.db")},
        observability_config=ObservabilityConfig(print_sql=True),
    )
    spec.add_config(config)

    try:
        with spec.provide_session(config) as session:
            span_manager = _FakeSpanManager()
            assert session._observability is not None
            session._observability.span_manager = cast("Any", span_manager)
            assert session._stmt_cache_enabled is True

            session.execute("CREATE TABLE t_span (id INTEGER PRIMARY KEY)")
            span_manager.started.clear()
            span_manager.finished.clear()

            session.execute("INSERT INTO t_span (id) VALUES (?)", (1,))
            session.execute("INSERT INTO t_span (id) VALUES (?)", (2,))
            assert len(span_manager.finished) == 2
            assert span_manager.finished[0].attributes["operation"] == "INSERT"
            assert span_manager.finished[1].attributes["operation"] == "INSERT"
            assert span_manager.finished[1].exception is None

            with pytest.raises(SQLSpecError):
                session.execute("INSERT INTO t_span (id) VALUES (?)", (1,))
            assert len(span_manager.finished) == 3
            assert isinstance(span_manager.finished[2].exception, SQLSpecError)
    finally:
        config.close_pool()


def test_fast_path_statement_cache_preserved_with_sqlcommenter_and_refreshes_wire_comment(tmp_path: Path) -> None:
    """enable_sqlcommenter=True preserves _stmt_cache_enabled and refreshes dynamic comments on cache hits."""
    observed_events: list[Any] = []
    stmt_config = StatementConfig(
        dialect="sqlite",
        enable_sqlcommenter=True,
        sqlcommenter_enable_context=True,
        sqlcommenter_enable_traceparent=True,
    )
    spec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "obs_sqlcommenter.db")},
        statement_config=stmt_config,
        observability_config=ObservabilityConfig(statement_observers=(observed_events.append,)),
    )
    spec.add_config(config)

    try:
        with spec.provide_session(config) as session:
            assert session._stmt_cache_enabled is True
            session.execute("CREATE TABLE t_comment (id INTEGER PRIMARY KEY, val TEXT)")
            observed_events.clear()

            with (
                patch(
                    "sqlspec.core.sqlcommenter.get_trace_context",
                    return_value=("0af7651916cd43dd8448eb211c80319c", "1111111111111111"),
                ),
                SQLCommenterContext.scope({"route": "/first"}),
            ):
                res1 = session.execute("SELECT val FROM t_comment WHERE id = ?", (1,))

            cached_entry = session._stmt_cache.get("SELECT val FROM t_comment WHERE id = ?")
            assert cached_entry is not None
            assert "traceparent=" not in cached_entry.compiled_sql
            assert "route=" not in cached_entry.compiled_sql

            with (
                patch(
                    "sqlspec.core.sqlcommenter.get_trace_context",
                    return_value=("0af7651916cd43dd8448eb211c80319c", "2222222222222222"),
                ),
                SQLCommenterContext.scope({"route": "/second"}),
            ):
                res2 = session.execute("SELECT val FROM t_comment WHERE id = ?", (1,))

            assert len(observed_events) == 2
            assert "1111111111111111" in observed_events[0].sql
            assert "route='%2Ffirst'" in observed_events[0].sql
            assert "2222222222222222" in observed_events[1].sql
            assert "1111111111111111" not in observed_events[1].sql
            assert "route='%2Fsecond'" in observed_events[1].sql
            assert "route='%2Ffirst'" not in observed_events[1].sql
            assert "1111111111111111" in res1.statement.compile()[0]
            assert "2222222222222222" in res2.statement.compile()[0]
    finally:
        config.close_pool()


def test_statement_event_profile_and_script_index_fields(caplog: Any) -> None:
    """StatementEvent exposes profile, script_statement_index, and script_statement_count fields."""
    observed: list[Any] = []
    caplog.set_level(logging.INFO, logger="sqlspec.sql")
    runtime = ObservabilityRuntime(
        ObservabilityConfig(print_sql=True, statement_observers=(observed.append,)), config_name="DuckDBConfig"
    )
    sample_profile = {"format": "json", "latency": 0.0012, "children": []}
    runtime.emit_statement_event(
        sql="SELECT 1",
        parameters=None,
        driver="DuckDBDriver",
        operation="SCRIPT",
        execution_mode="single",
        is_many=False,
        is_script=True,
        rows_affected=0,
        duration_s=0.002,
        storage_backend=None,
        profile=sample_profile,
        script_statement_index=0,
        script_statement_count=2,
    )
    assert len(observed) == 1
    ev = observed[0]
    assert ev.profile == sample_profile
    assert ev.script_statement_index == 0
    assert ev.script_statement_count == 2
    ev_dict = ev.as_dict()
    assert ev_dict["profile"] == sample_profile
    assert ev_dict["script_statement_index"] == 0
    assert ev_dict["script_statement_count"] == 2
    sql_records = [r for r in caplog.records if r.name == "sqlspec.sql"]
    assert sql_records
    last_record = sql_records[-1]
    assert last_record.__dict__.get("db.statement.profile") == sample_profile
    assert last_record.__dict__.get("sqlspec.script.statement_index") == 0
    assert last_record.__dict__.get("sqlspec.script.statement_count") == 2


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("snowflake", "snowflake"),
        ("SnowflakeConfig", "snowflake"),
        ("adbc_driver_snowflake.dbapi.connect", "snowflake"),
        ("AdbcConfig[snowflake]", "snowflake"),
        ("AdbcConfig", "adbc"),
    ],
)
def test_resolve_db_system_snowflake(name: str, expected: str) -> None:
    """Snowflake identity takes precedence over the ADBC transport name."""
    assert resolve_db_system(name) == expected


@pytest.mark.parametrize("flags", [0, 1])
def test_w3c_trace_context_preserves_remote_span_sampling(flags: int) -> None:
    from opentelemetry import trace
    from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags, TraceState

    from sqlspec.observability import get_w3c_trace_context

    context = SpanContext(
        trace_id=1,
        span_id=2,
        is_remote=True,
        trace_flags=TraceFlags(flags),
        trace_state=TraceState([("vendor", "value")]),
    )
    with trace.use_span(NonRecordingSpan(context)):
        assert get_w3c_trace_context() == (f"00-{'1':0>32}-{'2':0>16}-{flags:02x}", "vendor=value")


def test_w3c_trace_context_sqlcommenter_fallback() -> None:
    from sqlspec.core.sqlcommenter import SQLCommenterContext
    from sqlspec.observability import get_w3c_trace_context

    with SQLCommenterContext.scope({"traceparent": "00-parent", "tracestate": "vendor=state"}):
        assert get_w3c_trace_context() == ("00-parent", "vendor=state")
    assert get_w3c_trace_context() == (None, "")


@pytest.mark.parametrize(
    ("raw_sql", "expected_sql"),
    [
        (
            "-- user's note\nSELECT * FROM t WHERE token = 's3cr3t'",
            "-- user's note\nSELECT * FROM t WHERE token = '***'",
        ),
        ("/* block's note */\nSELECT 'secret'", "/* block's note */\nSELECT '***'"),
        ("SELECT \"col's_name\", 'secret' FROM t", "SELECT \"col's_name\", '***' FROM t"),
        ("SELECT $tag$secret 'nested'$tag$ FROM t", "SELECT '***' FROM t"),
        ("SELECT $$dollar$$ FROM t", "SELECT '***' FROM t"),
        ("SELECT $1, $2 FROM t WHERE name = 'alice'", "SELECT $1, $2 FROM t WHERE name = '***'"),
        ("SELECT * FROM t WHERE name LIKE'a%'", "SELECT * FROM t WHERE name LIKE'***'"),
        ("SELECT `col's_name`, `esc``'col`, 'secret' FROM `t`", "SELECT `col's_name`, `esc``'col`, '***' FROM `t`"),
        ("SELECT E'it\\'s', N'uni', B'101', X'ff'", "SELECT '***', '***', '***', '***'"),
        ("SELECT 'line1\\\nline2', 'secret'", "SELECT '***', '***'"),
        ("SELECT 'secret\\", "SELECT '***'"),
        ("SELECT 'secret\\\\", "SELECT '***'"),
        ("SELECT * FROM t WHERE token = 'unclosed", "SELECT * FROM t WHERE token = '***'"),
        ("SELECT $tag$unclosed payload", "SELECT '***'"),
        ("SELECT 'C:\\', 'secret'", "SELECT '***'"),
        ("SELECT 'C:\\', 'secret', 'unclosed", "SELECT '***'"),
        ("SELECT 'C:\\' WHERE id = 42 AND name = 'alice'", "SELECT '***'"),
        ("SELECT 'C:\\\\', 'secret'", "SELECT '***', '***'"),
        ("SELECT 'C:\\\\\\', 'secret'", "SELECT '***'"),
        (r"SELECT 'foo\', bar'", "SELECT '***'"),
        (r"SELECT 'admin\'s secret'", "SELECT '***'"),
        (r"SELECT 'it\';SECRET'", "SELECT '***'"),
        (r"SELECT 'it\');SECRET'", "SELECT '***'"),
        (r"SELECT 'a\', 9SECRET'", "SELECT '***'"),
        (r"SELECT 'it\';SELECT 'secret'", "SELECT '***'"),
        (r"SELECT 'it\');SELECT 'secret'", "SELECT '***'"),
        (r"SELECT 'a\', 9, 'secret'", "SELECT '***'"),
        (r"SELECT E'admin\'s secret', $$top_secret$$, $tag$tagged_secret$tag$", "SELECT '***', '***', '***'"),
        ("SELECT N'uni', B'101', X'ff', q'[secret]', nq'[secret]'", "SELECT '***', '***', '***', '***', '***'"),
        ("SELECT eq'secret', DO$$secret$$, v$1, v$session FROM t", "SELECT eq'***', DO'***', v$1, v$session FROM t"),
        ("SELECT 0xDEADbeef, 0x1_A2, 1e5, ident_0x1 FROM t", "SELECT ***, ***, ***, ident_0x1 FROM t"),
        (
            "SELECT q'[secret ] quote]', NQ'!it!s!', Q'{a}', q'<b/>', q'(c)' FROM t",
            "SELECT '***', '***', '***', '***', '***' FROM t",
        ),
        ("SELECT colq'[1]' FROM t", "SELECT colq'***' FROM t"),
        ("SELECT q'[unclosed bracket", "SELECT '***'"),
        ("SELECT q'!unclosed bang", "SELECT '***'"),
        (
            "SELECT 42, 3.14, .5, 1., 1e5, 1.5e-10, 0xDEADbeef, $1, :2, ?3, col_42 FROM t1",
            "SELECT ***, ***, ***, ***, ***, ***, ***, $1, :2, ?3, col_42 FROM t1",
        ),
        (
            '-- keep 42\n/* keep 99 */\nSELECT "col 42", `col 7` FROM t WHERE a = -42 AND b = 1_000',
            '-- keep 42\n/* keep 99 */\nSELECT "col 42", `col 7` FROM t WHERE a = -*** AND b = ***',
        ),
    ],
)
def test_redact_sql_literals_preserves_comments_and_identifiers(raw_sql: str, expected_sql: str) -> None:
    """redact_sql_literals masks single, dollar, alternative-quoted, and numeric literals cleanly."""
    assert redact_sql_literals(raw_sql) == expected_sql


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ("SELECT '" + ("a" * 50_000), "SELECT '***'"),
        ("SELECT $tag$" + ("a" * 50_000), "SELECT '***'"),
        ("SELECT '" + ("a\\'" * 15_000) + "tail\\", "SELECT '***'"),
        ("SELECT `" + ("a``" * 20_000), "SELECT `" + ("a``" * 20_000)),
        ("SELECT q'[" + ("a]" * 25_000), "SELECT '***'"),
        ("SELECT q'!" + ("a" * 50_000), "SELECT '***'"),
    ],
)
def test_redact_sql_literals_linear_time_on_large_unclosed_literals(payload: str, expected: str) -> None:
    """redact_sql_literals finishes in linear time on large unclosed and backslash-heavy literals."""
    start = time.perf_counter()
    result = redact_sql_literals(payload)
    elapsed = time.perf_counter() - start
    assert result == expected
    assert elapsed < 2.0


def test_span_manager_end_span_redacts_recorded_exception() -> None:
    """SpanManager.end_span masks SQL literals in recorded span exception events and preserves exception type."""
    pytest.importorskip("opentelemetry.sdk.trace")
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    manager = SpanManager(TelemetryConfig(enable_spans=True, provider_factory=lambda: provider))

    span = manager.start_query_span(
        driver="SqliteDriver", adapter="SqliteConfig", bind_key="primary", sql="SELECT '***'", operation="SELECT"
    )
    inner_msg = f"inner raw literal '{'cause'}-{'secret'}' {99}"
    outer_msg = f"failed executing INSERT INTO t VALUES ('{'row'}-{'secret'}', {12345})"
    try:
        try:
            raise RuntimeError(inner_msg)
        except RuntimeError as inner:
            raise SQLSpecError(outer_msg) from inner
    except SQLSpecError as outer:
        manager.end_span(span, error=outer)

    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    recorded = finished[0]
    assert recorded.status.description is not None
    assert "row-secret" not in recorded.status.description
    assert "12345" not in recorded.status.description
    assert "'***'" in recorded.status.description
    assert recorded.events
    exc_event = recorded.events[0]
    assert exc_event.name == "exception"
    attrs = exc_event.attributes or {}
    assert attrs.get("exception.type") == "sqlspec.exceptions.SQLSpecError"
    exc_message = str(attrs.get("exception.message", ""))
    exc_trace = str(attrs.get("exception.stacktrace", ""))
    assert "row-secret" not in exc_message
    assert "12345" not in exc_message
    assert "row-secret" not in exc_trace
    assert "cause-secret" not in exc_trace
    assert "'***'" in exc_message


@pytest.mark.parametrize("redaction", [RedactionConfig(mask_literals=True), RedactionConfig(mask_parameters=True)])
def test_create_statement_event_redacts_profile_strings_without_mutating_input(redaction: RedactionConfig) -> None:
    """create_statement_event masks string values inside nested profile dicts without mutating caller data."""
    runtime = ObservabilityRuntime(ObservabilityConfig(redaction=redaction), config_name="DuckDBConfig")
    original_profile: dict[str, Any] = {
        "query_name": "SELECT * FROM t WHERE token = 'secret-val'",
        "operator_name": "SEQ_SCAN",
        "extra_info": ["filter: x = 999 AND y = 'nested-secret'", ("k", "SELECT q'[alt]'")],
        "timing": 0.01,
        "children": [{"extra_info": {"sql": "SELECT 42 WHERE name = 'child-secret'"}, "children": []}],
    }

    event = runtime.create_statement_event(
        sql="SELECT 1",
        parameters=None,
        driver="DuckDBDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
        profile=original_profile,
    )

    assert event.profile is not None
    assert event.profile["query_name"] == "SELECT * FROM t WHERE token = '***'"
    assert event.profile["extra_info"] == ["filter: x = *** AND y = '***'", ("k", "SELECT '***'")]
    assert event.profile["children"][0]["extra_info"]["sql"] == "SELECT *** WHERE name = '***'"
    assert event.profile["timing"] == 0.01
    assert original_profile["query_name"] == "SELECT * FROM t WHERE token = 'secret-val'"
    assert original_profile["children"][0]["extra_info"]["sql"] == "SELECT 42 WHERE name = 'child-secret'"


def test_create_statement_event_preserves_profile_when_redaction_disabled() -> None:
    """create_statement_event leaves profile strings unchanged when literal and parameter masking are off."""
    runtime = ObservabilityRuntime(ObservabilityConfig(), config_name="DuckDBConfig")
    original_profile = {"query_name": "SELECT 'raw' WHERE id = 7"}

    event = runtime.create_statement_event(
        sql="SELECT 1",
        parameters=None,
        driver="DuckDBDriver",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
        profile=original_profile,
    )

    assert event.profile == {"query_name": "SELECT 'raw' WHERE id = 7"}


def test_get_trace_context_caches_otel_trace_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """get_trace_context resolves opentelemetry.trace once per process instead of re-importing per query."""
    import builtins

    import sqlspec.observability._common as obs_common

    obs_common._reset_otel_trace_cache()
    real_import = builtins.__import__
    import_attempts = 0

    def _counting_import(name: str, *args: Any, **kwargs: Any) -> Any:
        nonlocal import_attempts
        if name == "opentelemetry" or name.startswith("opentelemetry."):
            import_attempts += 1
        return real_import(name, *args, **kwargs)

    try:
        monkeypatch.setattr(builtins, "__import__", _counting_import)
        obs_common.get_trace_context()
        first_count = import_attempts
        obs_common.get_trace_context()
        obs_common.get_w3c_trace_context()
        assert import_attempts == first_count
    finally:
        obs_common._reset_otel_trace_cache()


@pytest.mark.parametrize(
    ("exit_mode", "expected_enabled"),
    [
        pytest.param("missing_dependency", False, marks=requires_patchable_internals),
        pytest.param("import_error", False, marks=requires_patchable_internals),
        pytest.param("valid_provider", True),
    ],
)
def test_span_manager_resolve_api_exits_sync_is_enabled(
    exit_mode: str, expected_enabled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """All three SpanManager._resolve_api() exit paths keep _is_enabled synchronized with is_enabled."""
    provider: Any = None
    if exit_mode == "missing_dependency":

        def _raise_missing() -> None:
            raise MissingDependencyError("opentelemetry", install_package="opentelemetry")

        monkeypatch.setattr("sqlspec.observability._spans.ensure_opentelemetry", _raise_missing)
        manager = SpanManager(TelemetryConfig(enable_spans=True))
    elif exit_mode == "import_error":

        def _noop_ensure() -> None:
            return None

        def _raise_import(name: str) -> Any:
            raise ImportError(name)

        monkeypatch.setattr("sqlspec.observability._spans.ensure_opentelemetry", _noop_ensure)
        monkeypatch.setattr("sqlspec.observability._spans.import_module", _raise_import)
        manager = SpanManager(TelemetryConfig(enable_spans=True))
    else:
        trace_sdk = pytest.importorskip("opentelemetry.sdk.trace")
        provider = trace_sdk.TracerProvider()
        manager = SpanManager(TelemetryConfig(enable_spans=True, provider_factory=lambda: provider))

    try:
        assert manager._is_enabled is expected_enabled
        assert manager.is_enabled is expected_enabled
        assert manager._is_enabled is manager.is_enabled
        if not expected_enabled:
            assert manager._enabled is False
            assert manager._tracer is None
            assert manager.start_span("sqlspec.custom") is None
            assert (
                manager.start_query_span(
                    driver="SqliteDriver", adapter="SqliteConfig", bind_key=None, sql="SELECT 1", operation="SELECT"
                )
                is None
            )
        else:
            span = manager.start_span("sqlspec.custom")
            assert span is not None
            manager.end_span(span)
    finally:
        if provider is not None:
            provider.shutdown()


def test_observability_runtime_tracks_idle_lifecycle_and_generation_across_hooks_and_span_manager(
    tmp_path: Path,
) -> None:
    """ObservabilityRuntime tracks idle, session lifecycle, and hook_generation without redundant cached attributes."""
    runtime = ObservabilityRuntime(ObservabilityConfig(), config_name="DummyAdapter")
    assert not hasattr(runtime, "_is_idle")
    assert not hasattr(runtime, "_has_session_lifecycle")
    assert runtime.is_idle is True
    assert runtime.has_session_lifecycle is False
    assert runtime.hook_generation == 0
    assert isinstance(runtime.span_manager, SpanManager)

    fake_manager = _FakeSpanManager()
    runtime.span_manager = cast("Any", fake_manager)
    assert runtime.span_manager is fake_manager
    assert runtime.hook_generation == 1
    assert runtime.is_idle is False
    assert runtime.has_session_lifecycle is True

    fake_manager.is_enabled = False
    assert runtime.is_idle is True
    assert runtime.has_session_lifecycle is False

    fake_manager.is_enabled = True
    assert runtime.is_idle is False
    assert runtime.has_session_lifecycle is True

    native_disabled = SpanManager(TelemetryConfig(enable_spans=False))
    runtime.span_manager = native_disabled
    assert runtime.span_manager is native_disabled
    assert runtime.hook_generation == 2
    assert runtime.is_idle is True
    assert runtime.has_session_lifecycle is False

    runtime.register_lifecycle_hook("on_session_start", lambda _ctx: None)
    assert runtime.hook_generation == 3
    assert runtime.is_idle is False
    assert runtime.has_session_lifecycle is True

    spec = SQLSpec()
    config = SqliteConfig(connection_config={"database": str(tmp_path / "idle_swap.db")})
    spec.add_config(config)
    try:
        with spec.provide_session(config) as session:
            assert session._observability is not None
            assert session._observability.is_idle is True
            assert session._has_active_observability is False
            session.execute("SELECT 1")
            assert session._stmt_cache_enabled is True
            session_span_manager = _FakeSpanManager()
            session._observability.span_manager = cast("Any", session_span_manager)
            assert session._observability.is_idle is False
            assert session._observability.has_session_lifecycle is True
            session.execute("SELECT 1")
            assert session._has_active_observability is True
            assert len(session_span_manager.finished) == 1
    finally:
        config.close_pool()


def test_statement_event_and_runtime_support_profile_and_script_ordinals(caplog: pytest.LogCaptureFixture) -> None:
    """StatementEvent and ObservabilityRuntime preserve profile, script_ordinal, and script_statement_count."""
    captured: list[StatementEvent] = []
    config = ObservabilityConfig(statement_observers=(captured.append,))
    runtime = ObservabilityRuntime(config=config, bind_key="duck", config_name="DuckDBConfig")
    profile_payload = {"cpu_time": 0.01, "children": [{"operator_type": "SEQ_SCAN"}]}

    direct_event = runtime.create_statement_event(
        sql="SELECT 1",
        parameters=(),
        driver="DuckDBDriver",
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=True,
        rows_affected=1,
        duration_s=0.002,
        storage_backend=None,
        profile=profile_payload,
        script_ordinal=0,
        script_statement_count=3,
    )
    assert direct_event.profile == profile_payload
    assert direct_event.script_ordinal == 0
    assert direct_event.script_statement_index == 0
    assert direct_event.script_statement_count == 3

    runtime.emit_statement_event(
        sql="SELECT 1",
        parameters=(),
        driver="DuckDBDriver",
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=True,
        rows_affected=1,
        duration_s=0.002,
        storage_backend=None,
        profile=profile_payload,
        script_ordinal=0,
        script_statement_count=3,
    )
    assert len(captured) == 1
    assert captured[0].profile == profile_payload
    assert captured[0].script_ordinal == 0
    assert captured[0].script_statement_count == 3
    as_dict = captured[0].as_dict()
    assert as_dict["profile"] == profile_payload
    assert as_dict["script_ordinal"] == 0
    assert as_dict["script_statement_count"] == 3

    observer = create_statement_observer(LoggingConfig())
    with caplog.at_level(logging.INFO, logger=SQL_LOGGER_NAME):
        observer(captured[0])
    record = caplog.records[-1]
    assert getattr(record, "db.statement.profile") == profile_payload
    assert getattr(record, "sqlspec.script.ordinal") == 0
    assert getattr(record, "sqlspec.script.statement_count") == 3


def test_runtime_redacts_and_hashes_sql_once_when_spans_and_observers_are_active(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Query span start and statement event emission share a single literal redaction and SQL hash pass."""
    from sqlspec.observability import _runtime as runtime_mod

    redact_calls = 0
    hash_calls = 0
    real_redact = runtime_mod.redact_sql_literals
    real_hash = runtime_mod.compute_sql_hash

    def _counting_redact(sql: str, *, dialect: str | None = None) -> str:
        nonlocal redact_calls
        redact_calls += 1
        return real_redact(sql, dialect=dialect)

    def _counting_hash(sql: str) -> str:
        nonlocal hash_calls
        hash_calls += 1
        return real_hash(sql)

    monkeypatch.setattr(runtime_mod, "redact_sql_literals", _counting_redact)
    monkeypatch.setattr(runtime_mod, "compute_sql_hash", _counting_hash)

    observed: list[StatementEvent] = []
    runtime = ObservabilityRuntime(
        ObservabilityConfig(
            print_sql=True, redaction=RedactionConfig(mask_literals=True), statement_observers=(observed.append,)
        ),
        config_name="SqliteConfig",
    )
    fake_span_manager = _FakeSpanManager()
    runtime.span_manager = fake_span_manager

    raw_sql = "SELECT * FROM users WHERE email = 'alice@example.com' AND age > 42"
    span = runtime.start_query_span(raw_sql, "SELECT", "SqliteDriver")
    assert span is not None
    runtime.emit_statement_event(
        sql=raw_sql,
        parameters=(),
        driver="SqliteDriver",
        operation="SELECT",
        execution_mode="sync",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.01,
        storage_backend=None,
    )
    runtime.end_span(span)

    assert redact_calls == 1
    assert hash_calls == 1
    assert len(observed) == 1
    expected_sql = real_redact(raw_sql, dialect="sqlite")
    assert observed[0].sql == expected_sql
    assert observed[0].sql_hash == real_hash(expected_sql)


def test_redaction_config_caches_parameter_allow_set_and_refreshes_on_mutation() -> None:
    """RedactionConfig caches parameter_allow_list as a frozenset and invalidates on attribute replacement."""
    cfg = RedactionConfig(mask_parameters=True, parameter_allow_list=("tenant_id", "region"))
    first = cfg.get_parameter_allow_set()
    second = cfg.get_parameter_allow_set()
    assert first is second
    assert first == frozenset({"tenant_id", "region"})

    cfg.parameter_allow_list = ("org_id",)
    refreshed = cfg.get_parameter_allow_set()
    assert refreshed is not first
    assert refreshed == frozenset({"org_id"})


def test_runtime_skips_end_span_when_span_is_none() -> None:
    """Lifecycle helpers and end_span do not invoke span_manager.end_span when span is None."""
    end_calls = 0

    class _TrackingSpanManager(_FakeSpanManager):
        def end_span(self, span: _FakeSpan | None, error: Exception | None = None) -> None:
            nonlocal end_calls
            end_calls += 1
            super().end_span(span, error=error)

    runtime = ObservabilityRuntime(ObservabilityConfig())
    tracking_span_manager = _TrackingSpanManager()
    tracking_span_manager.is_enabled = False
    runtime.span_manager = tracking_span_manager

    runtime.emit_pool_create_sync(object())
    runtime.emit_connection_create_sync(object())
    runtime.emit_session_start_sync(object())
    runtime.emit_session_end_sync(object())
    runtime.end_span(None)

    assert end_calls == 0


def test_span_manager_end_span_records_base_exception_and_cleans_tokens() -> None:
    """SpanManager.end_span handles BaseException, detaches context tokens, and clears tracking dicts."""
    detached: list[Any] = []
    recorded: list[tuple[Any, Any]] = []
    statuses: list[Any] = []
    ended: list[bool] = []

    class _Status:
        def __init__(self, code: Any, description: str) -> None:
            self.code = code
            self.description = description

    class _StatusCode:
        ERROR = "ERROR"

    class _ContextAPI:
        def detach(self, token: Any) -> None:
            detached.append(token)

    class _Span:
        def record_exception(self, error: BaseException, attributes: dict[str, Any] | None = None) -> None:
            recorded.append((error, attributes))

        def set_status(self, status: Any) -> None:
            statuses.append(status)

        def end(self) -> None:
            ended.append(True)

    manager = SpanManager(TelemetryConfig(enable_spans=False))
    manager._context_api = _ContextAPI()
    manager._status_cls = _Status
    manager._status_code_cls = _StatusCode
    span = _Span()
    token = object()
    manager._span_tokens[id(span)] = token
    manager._span_db_systems[id(span)] = "sqlite"

    manager.end_span(span, error=asyncio.CancelledError("cancelled 'secret'"))

    assert detached == [token]
    assert id(span) not in manager._span_tokens
    assert id(span) not in manager._span_db_systems
    assert len(recorded) == 1
    assert "CancelledError" in recorded[0][1]["exception.type"]
    assert "'secret'" not in str(recorded[0][0])
    assert len(statuses) == 1
    assert statuses[0].code == "ERROR"
    assert ended == [True]


def test_runtime_end_span_methods_accept_base_exception_and_end_span() -> None:
    """ObservabilityRuntime end_*_span methods accept BaseException and still call span_manager.end_span."""
    recorded: list[tuple[Any, BaseException | None]] = []

    class _BaseExcSpanManager(_FakeSpanManager):
        def end_span(self, span: _FakeSpan | None, error: BaseException | None = None) -> None:
            recorded.append((span, error))
            super().end_span(span, error=cast("Any", error))

    runtime = ObservabilityRuntime(ObservabilityConfig())
    runtime.span_manager = _BaseExcSpanManager()
    err = asyncio.CancelledError("task cancelled")
    span1 = _FakeSpan("custom", {})
    span2 = _FakeSpan("migration", {})
    span3 = _FakeSpan("storage", {})

    runtime.end_span(span1, error=err)
    runtime.end_migration_span(span2, duration_ms=12, error=err)
    runtime.end_storage_span(span3, error=err)

    assert recorded == [(span1, err), (span2, err), (span3, err)]
    assert span1.closed and span2.closed and span3.closed


@pytest.mark.parametrize(
    ("raw_dest", "expected"),
    [
        ("s3://user:secret@bucket/key?token=abc#frag", "s3://bucket/key"),
        ("s3://user:secret@[invalid/key?token=abc#frag", "s3://[invalid/key"),
        ("/tmp/export.parquet", "/tmp/export.parquet"),
    ],
)
def test_sanitize_storage_destination_handles_credentials_and_malformed_uris(raw_dest: str, expected: str) -> None:
    """_sanitize_storage_destination strips credentials, query, and fragment even on malformed URIs."""
    assert ObservabilityRuntime._sanitize_storage_destination(raw_dest) == expected
