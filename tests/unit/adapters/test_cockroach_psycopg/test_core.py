# pyright: reportArgumentType=false
"""Unit tests for CockroachDB psycopg retry helpers."""

import inspect
import re
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from psycopg import errors as pg_errors
from psycopg import pq

from sqlspec.adapters.cockroach_psycopg import CockroachPsycopgRetryConfig
from sqlspec.adapters.cockroach_psycopg.core import (
    build_connection_config,
    build_statement_config,
    calculate_backoff_seconds,
    create_mapped_exception,
    is_retryable_error,
    native_export_telemetry,
    resolve_follower_read_options,
    sanitize_native_storage_uri,
)
from sqlspec.adapters.cockroach_psycopg.driver import CockroachPsycopgAsyncDriver, CockroachPsycopgSyncDriver
from sqlspec.adapters.psycopg.driver import PsycopgAsyncDriver, PsycopgSyncDriver
from sqlspec.exceptions import ConnectionTimeoutError, ReadOnlyTransactionError
from sqlspec.utils.routing import RoutingContext


def test_cockroach_psycopg_retry_config_default_values() -> None:
    """Default config should have sensible retry defaults."""
    config = CockroachPsycopgRetryConfig()
    assert config.max_retries == 10
    assert config.base_delay_ms == 50.0
    assert config.max_delay_ms == 5000.0
    assert config.enable_logging is True


def test_cockroach_psycopg_retry_config_custom_values() -> None:
    """Config should accept custom values."""
    config = CockroachPsycopgRetryConfig(max_retries=5, base_delay_ms=100.0, max_delay_ms=2000.0, enable_logging=False)
    assert config.max_retries == 5
    assert config.base_delay_ms == 100.0
    assert config.max_delay_ms == 2000.0
    assert config.enable_logging is False


def test_cockroach_psycopg_retry_config_from_features_with_empty_dict() -> None:
    """from_features with empty dict should return defaults."""
    config = CockroachPsycopgRetryConfig.from_features({})
    assert config.max_retries == 10
    assert config.base_delay_ms == 50.0
    assert config.max_delay_ms == 5000.0
    assert config.enable_logging is True


def test_cockroach_psycopg_retry_config_from_features_with_custom_values() -> None:
    """from_features should extract values from driver features."""
    features = {
        "max_retries": 3,
        "retry_delay_base_ms": 25.0,
        "retry_delay_max_ms": 1000.0,
        "enable_retry_logging": False,
    }
    config = CockroachPsycopgRetryConfig.from_features(features)
    assert config.max_retries == 3
    assert config.base_delay_ms == 25.0
    assert config.max_delay_ms == 1000.0
    assert config.enable_logging is False


def test_cockroach_psycopg_retry_config_from_features_type_coercion() -> None:
    """from_features should coerce string values to appropriate types."""
    features = {"max_retries": "5", "retry_delay_base_ms": "100", "retry_delay_max_ms": "3000"}
    config = CockroachPsycopgRetryConfig.from_features(features)
    assert config.max_retries == 5
    assert config.base_delay_ms == 100.0
    assert config.max_delay_ms == 3000.0


def test_cockroach_psycopg_retry_config_slots_class_is_mutable() -> None:
    """Config should keep slots while allowing runtime updates."""
    config = CockroachPsycopgRetryConfig()
    config.max_retries = 5
    assert config.max_retries == 5


def test_is_retryable_error_sqlstate_40001_is_retryable() -> None:
    """SQLSTATE 40001 (serialization failure) should be retryable."""

    class MockErrorWith40001(BaseException):
        sqlstate = "40001"

    assert is_retryable_error(MockErrorWith40001()) is True


def test_is_retryable_error_other_sqlstate_not_retryable() -> None:
    """Other SQLSTATEs should not be retryable."""

    class MockErrorWithOtherState(BaseException):
        sqlstate = "23505"

    assert is_retryable_error(MockErrorWithOtherState()) is False


def test_is_retryable_error_error_without_sqlstate_not_retryable() -> None:
    """Errors without sqlstate attribute should not be retryable."""
    assert is_retryable_error(ValueError("test")) is False
    assert is_retryable_error(RuntimeError("test")) is False


def test_is_retryable_error_none_sqlstate_not_retryable() -> None:
    """Errors with None sqlstate should not be retryable."""

    class MockErrorWithNone(BaseException):
        sqlstate: str | None = None

    assert is_retryable_error(MockErrorWithNone()) is False


def test_calculate_backoff_seconds_first_attempt_base_delay() -> None:
    """First attempt (0) should use base delay with jitter."""
    config = CockroachPsycopgRetryConfig(base_delay_ms=100.0, max_delay_ms=5000.0)
    delay = calculate_backoff_seconds(0, config)
    assert 0.0 <= delay <= 0.2


def test_calculate_backoff_seconds_exponential_growth() -> None:
    """Delays should grow exponentially with attempt number."""
    config = CockroachPsycopgRetryConfig(base_delay_ms=100.0, max_delay_ms=10000.0)
    delays = []
    for _ in range(10):
        delay_0 = calculate_backoff_seconds(0, config)
        delay_1 = calculate_backoff_seconds(1, config)
        delay_2 = calculate_backoff_seconds(2, config)
        delays.append((delay_0, delay_1, delay_2))
    avg_delay_0 = sum(d[0] for d in delays) / len(delays)
    avg_delay_1 = sum(d[1] for d in delays) / len(delays)
    avg_delay_2 = sum(d[2] for d in delays) / len(delays)
    assert avg_delay_1 > avg_delay_0
    assert avg_delay_2 > avg_delay_1


def test_calculate_backoff_seconds_respects_max_delay() -> None:
    """Delay should not exceed max_delay_ms."""
    config = CockroachPsycopgRetryConfig(base_delay_ms=100.0, max_delay_ms=500.0)
    delay = calculate_backoff_seconds(10, config)
    assert delay <= 0.5


def test_calculate_backoff_seconds_returns_seconds() -> None:
    """Delay should be returned in seconds, not milliseconds."""
    config = CockroachPsycopgRetryConfig(base_delay_ms=1000.0, max_delay_ms=5000.0)
    delay = calculate_backoff_seconds(0, config)
    assert delay <= 2.0


def test_calculate_backoff_seconds_jitter_variation() -> None:
    """Multiple calls should produce different delays due to jitter."""
    config = CockroachPsycopgRetryConfig(base_delay_ms=100.0, max_delay_ms=5000.0)
    delays = [calculate_backoff_seconds(1, config) for _ in range(20)]
    assert len(set(delays)) > 1


@pytest.mark.parametrize("pin", [False, True])
def test_primary_consistency_overrides_explicit_follower_bound(pin: bool) -> None:
    scope = RoutingContext.scope() if pin else RoutingContext.primary("orders")
    with scope:
        if pin:
            RoutingContext.mark_write("orders")
        assert resolve_follower_read_options(
            {}, follower_reads=True, staleness="'-10s'", read_only_session=True, bind_key="orders"
        ) == (False, None, True)


def test_follower_defaults_and_context_bounds() -> None:
    assert resolve_follower_read_options({}, follower_reads=True) == (True, "follower_read_timestamp()", False)
    with RoutingContext.replica("orders", max_staleness_seconds=3):
        assert resolve_follower_read_options({}, bind_key="orders") == (True, "'-3s'", False)
        assert resolve_follower_read_options({}, follower_reads=True, staleness="'-8s'", bind_key="orders") == (
            True,
            "'-8s'",
            False,
        )
    with RoutingContext.replica("orders", max_staleness_seconds=0):
        assert resolve_follower_read_options({}, follower_reads=True, bind_key="orders") == (False, None, False)


def test_native_read_only_exception_keeps_cause() -> None:
    class NativeReadOnlyError(Exception):
        sqlstate = "25006"

    native = NativeReadOnlyError("read-only transaction")
    mapped = create_mapped_exception(native)
    assert isinstance(mapped, ReadOnlyTransactionError)
    assert mapped.__cause__ is native


def test_create_mapped_exception_signature_parity() -> None:
    """CockroachDB psycopg create_mapped_exception exposes the standard logger keyword argument."""
    sig = inspect.signature(create_mapped_exception)
    assert list(sig.parameters.keys()) == ["error", "logger"]
    assert sig.parameters["logger"].kind == inspect.Parameter.KEYWORD_ONLY
    assert sig.parameters["logger"].default is None

    mock_logger = MagicMock()
    mapped = create_mapped_exception(pg_errors.CannotConnectNow("cannot connect now"), logger=mock_logger)
    assert isinstance(mapped, ConnectionTimeoutError)


def test_build_connection_config_merges_managed_options() -> None:
    """Managed options replace existing copies while preserving unrelated options."""
    built = build_connection_config({
        "dsn": "postgresql://localhost:26257/defaultdb",
        "options": "--application_name=app -c statement_timeout=1000",
        "statement_timeout": 2500,
        "default_transaction_use_follower_reads": True,
    })
    assert built["conninfo"] == "postgresql://localhost:26257/defaultdb"
    assert built["options"] == (
        "--application_name=app -c statement_timeout=2500 -c default_transaction_use_follower_reads=on"
    )


def test_cockroach_psycopg_sync_load_from_storage_rejects_read_only_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sync load_from_storage fails closed on read-only sessions even on idle autocommit connections."""
    conn: Any = SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE))
    driver = CockroachPsycopgSyncDriver(
        conn,
        statement_config=build_statement_config(),
        driver_features={"enable_native_storage": True, "read_only_session": True},
    )
    execute_native = MagicMock()
    monkeypatch.setattr(CockroachPsycopgSyncDriver, "_execute_native_storage", execute_native)
    monkeypatch.setattr(
        CockroachPsycopgSyncDriver,
        "_storage_pipeline",
        lambda _self: SimpleNamespace(
            resolve_destination=lambda _target: SimpleNamespace(protocol="s3", uri="s3://b/k")
        ),
    )

    with pytest.raises(ReadOnlyTransactionError):
        driver.load_from_storage("items", "s3://b/k.parquet", file_format="parquet")
    execute_native.assert_not_called()


async def test_cockroach_psycopg_async_load_from_storage_rejects_read_only_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Async load_from_storage fails closed on read-only sessions even on idle autocommit connections."""
    conn: Any = SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE))
    driver = CockroachPsycopgAsyncDriver(
        conn,
        statement_config=build_statement_config(),
        driver_features={"enable_native_storage": True, "read_only_session": True},
    )
    execute_native = AsyncMock()
    monkeypatch.setattr(CockroachPsycopgAsyncDriver, "_execute_native_storage", execute_native)
    monkeypatch.setattr(
        CockroachPsycopgAsyncDriver,
        "_storage_pipeline",
        lambda _self: SimpleNamespace(
            resolve_destination=lambda _target: SimpleNamespace(protocol="s3", uri="s3://b/k")
        ),
    )

    with pytest.raises(ReadOnlyTransactionError):
        await driver.load_from_storage("items", "s3://b/k.parquet", file_format="parquet")
    execute_native.assert_not_awaited()


@pytest.mark.parametrize(
    "sql", ["WITH d AS (DELETE FROM items RETURNING *) SELECT * FROM d", "SELECT nextval('items_seq')"]
)
@pytest.mark.parametrize("read_only_session", [False, True])
def test_cockroach_psycopg_sync_select_to_storage_guards_unsafe_selects(
    monkeypatch: pytest.MonkeyPatch, sql: str, read_only_session: bool
) -> None:
    """Unsafe SELECT statements bypass native EXPORT on sync driver and raise on read-only sessions."""
    conn: Any = SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE))
    driver = CockroachPsycopgSyncDriver(
        conn,
        statement_config=build_statement_config(),
        driver_features={"enable_native_storage": True, "read_only_session": read_only_session},
    )
    execute_native = MagicMock()
    fallback_job = object()
    monkeypatch.setattr(CockroachPsycopgSyncDriver, "_execute_native_storage", execute_native)
    monkeypatch.setattr(
        CockroachPsycopgSyncDriver,
        "_storage_pipeline",
        lambda _self: SimpleNamespace(
            resolve_destination=lambda _target: SimpleNamespace(protocol="s3", uri="s3://b/out")
        ),
    )
    monkeypatch.setattr(PsycopgSyncDriver, "select_to_storage", MagicMock(return_value=fallback_job))

    if read_only_session:
        with pytest.raises(ReadOnlyTransactionError):
            driver.select_to_storage(sql, "s3://b/out", format_hint="parquet")
    else:
        job: Any = driver.select_to_storage(sql, "s3://b/out", format_hint="parquet")
        assert job is fallback_job
    execute_native.assert_not_called()


@pytest.mark.parametrize(
    "sql", ["WITH d AS (DELETE FROM items RETURNING *) SELECT * FROM d", "SELECT nextval('items_seq')"]
)
@pytest.mark.parametrize("read_only_session", [False, True])
async def test_cockroach_psycopg_async_select_to_storage_guards_unsafe_selects(
    monkeypatch: pytest.MonkeyPatch, sql: str, read_only_session: bool
) -> None:
    """Unsafe SELECT statements bypass native EXPORT on async driver and raise on read-only sessions."""
    conn: Any = SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE))
    driver = CockroachPsycopgAsyncDriver(
        conn,
        statement_config=build_statement_config(),
        driver_features={"enable_native_storage": True, "read_only_session": read_only_session},
    )
    execute_native = AsyncMock()
    fallback_job = object()
    monkeypatch.setattr(CockroachPsycopgAsyncDriver, "_execute_native_storage", execute_native)
    monkeypatch.setattr(
        CockroachPsycopgAsyncDriver,
        "_storage_pipeline",
        lambda _self: SimpleNamespace(
            resolve_destination=lambda _target: SimpleNamespace(protocol="s3", uri="s3://b/out")
        ),
    )
    monkeypatch.setattr(PsycopgAsyncDriver, "select_to_storage", AsyncMock(return_value=fallback_job))

    if read_only_session:
        with pytest.raises(ReadOnlyTransactionError):
            await driver.select_to_storage(sql, "s3://b/out", format_hint="parquet")
    else:
        job: Any = await driver.select_to_storage(sql, "s3://b/out", format_hint="parquet")
        assert job is fallback_job
    execute_native.assert_not_awaited()


def test_cockroach_psycopg_native_export_telemetry_sanitizes_uri_credentials() -> None:
    """Native export telemetry strips userinfo and query parameters while retaining scheme, host, and path."""
    raw_uri = "s3://access_key:secret_key@bucket-name:9000/exports/prefix?AWS_ACCESS_KEY_ID=abc&AWS_SECRET_ACCESS_KEY=xyz#frag"
    assert sanitize_native_storage_uri(raw_uri) == "s3://bucket-name:9000/exports/prefix"

    telemetry = native_export_telemetry([{"filename": "out.parquet", "rows": 2, "bytes": 16}], raw_uri, "s3", "parquet")
    assert telemetry["destination"] == "s3://bucket-name:9000/exports/prefix"


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_cockroach_psycopg_select_to_storage_sanitizes_telemetry_but_binds_full_uri(
    monkeypatch: pytest.MonkeyPatch, asynchronous: bool
) -> None:
    """Driver select_to_storage binds full URI to SQL while recording sanitized telemetry destination."""
    raw_uri = "gs://user:pass@bucket/prefix?CREDENTIALS=secret_blob"
    conn: Any = SimpleNamespace(autocommit=True, info=SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE))
    driver_cls = CockroachPsycopgAsyncDriver if asynchronous else CockroachPsycopgSyncDriver
    driver: Any = driver_cls(
        conn, statement_config=build_statement_config(), driver_features={"enable_native_storage": True}
    )
    execute_native = (
        AsyncMock(return_value=[{"filename": "part-0.parquet", "rows": 3, "bytes": 24}])
        if asynchronous
        else MagicMock(return_value=[{"filename": "part-0.parquet", "rows": 3, "bytes": 24}])
    )
    monkeypatch.setattr(driver_cls, "_execute_native_storage", execute_native)
    monkeypatch.setattr(
        driver_cls,
        "_storage_pipeline",
        lambda _self: SimpleNamespace(resolve_destination=lambda _target: SimpleNamespace(protocol="gs", uri=raw_uri)),
    )

    job = (
        await driver.select_to_storage("SELECT 1", "gs://bucket/prefix", format_hint="parquet")
        if asynchronous
        else driver.select_to_storage("SELECT 1", "gs://bucket/prefix", format_hint="parquet")
    )

    assert execute_native.call_args.args[1] == [raw_uri]
    assert job.telemetry["destination"] == "gs://bucket/prefix"


@pytest.mark.parametrize(
    ("declared_type", "value", "expected_wrapper"),
    [
        ("jsonb", [], "Jsonb"),
        ("jsonb", (), "Jsonb"),
        ("jsonb", {"a": 1}, "Jsonb"),
        ("json", [], "Json"),
        ("json", (), "Json"),
        ("json", [1, 2], "Json"),
    ],
)
def test_cockroach_psycopg_declared_json_coercer_wraps_values(
    declared_type: str, value: Any, expected_wrapper: str
) -> None:
    """CockroachDB psycopg statement config wraps declared json/jsonb values via its local coercer."""
    coercer = build_statement_config().parameter_config.declared_json_coercer
    assert coercer is not None
    wrapped = coercer(value, declared_type)
    assert type(wrapped).__name__ == expected_wrapper
    assert wrapped.obj == value


@pytest.mark.parametrize(
    ("error", "expected_name"),
    [
        (pg_errors.InvalidPassword("bad password"), "PermissionDeniedError"),
        (pg_errors.DiskFull("disk full"), "OperationalError"),
        (pg_errors.OutOfMemory("out of memory"), "OperationalError"),
        (pg_errors.TransactionRollback("rollback"), "TransactionError"),
        (pg_errors.IoError("io error"), "OperationalError"),
        (pg_errors.AdminShutdown("shutdown"), "ConnectionTimeoutError"),
    ],
)
def test_cockroach_psycopg_create_mapped_exception_classifies_sqlstate_first(
    error: BaseException, expected_name: str
) -> None:
    """CockroachDB psycopg maps OperationalError subclasses by SQLSTATE before the broad fallback."""
    import psycopg

    from sqlspec.exceptions import DatabaseConnectionError

    mapped = create_mapped_exception(error)
    assert type(mapped).__name__ == expected_name
    assert mapped.__cause__ is error

    bare_operational = psycopg.OperationalError("connection lost")
    assert isinstance(create_mapped_exception(bare_operational), DatabaseConnectionError)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("method", ["execute_many", "execute_script", "load_from_arrow", "load_from_records"])
async def test_cockroach_psycopg_read_only_session_blocks_write_paths(is_async: bool, method: str) -> None:
    """read_only_session rejects batch, script, Arrow, and record writes across sync and async drivers."""
    conn: Any = SimpleNamespace(
        autocommit=True,
        info=SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE),
        cursor=MagicMock(),
        execute=AsyncMock() if is_async else MagicMock(),
    )
    driver_cls = CockroachPsycopgAsyncDriver if is_async else CockroachPsycopgSyncDriver
    driver: Any = driver_cls(
        conn, statement_config=build_statement_config(), driver_features={"read_only_session": True}
    )
    assert driver._execute_many_hit_executor is None

    with pytest.raises(ReadOnlyTransactionError):
        if method == "execute_many":
            call = driver.execute_many("INSERT INTO items (id) VALUES ($1)", [(1,)])
        elif method == "execute_script":
            call = driver.execute_script("DELETE FROM items;")
        elif method == "load_from_arrow":
            call = driver.load_from_arrow("items", object())
        else:
            call = driver.load_from_records("items", [{"id": 1}])
        if inspect.isawaitable(call):
            await call

    conn.cursor.return_value.execute.assert_not_called()
    conn.cursor.return_value.executemany.assert_not_called()


def test_cockroach_psycopg_sync_select_stream_defers_follower_read_transaction() -> None:
    """dispatch_select_stream waits until start() before opening a follower-read transaction."""
    from sqlspec.core import SQL

    conn: Any = MagicMock()
    conn.autocommit = True
    conn.info = SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE)
    tx_ctx = MagicMock()
    tx_ctx.__enter__.return_value = tx_ctx
    conn.transaction.return_value = tx_ctx
    cursor = MagicMock()
    cursor.description = [SimpleNamespace(name="id", type_code=23)]
    conn.cursor.return_value = cursor

    driver = CockroachPsycopgSyncDriver(
        conn, statement_config=build_statement_config(), driver_features={"enable_follower_reads": True}
    )
    stmt = SQL("SELECT id FROM items", statement_config=driver.statement_config)
    stmt.compile()

    stream = driver.dispatch_select_stream(stmt, 10)
    assert stream is not None
    assert driver._transaction_active is False
    conn.execute.assert_not_called()

    stream._source.start()
    conn.execute.assert_called_once()
    assert "AS OF SYSTEM TIME" in conn.execute.call_args.args[0]
    stream._source.close()


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (pg_errors.UndefinedTable("missing"), True),
        (SimpleNamespace(sqlstate="42P01"), True),
        (ValueError("unrelated"), False),
    ],
)
def test_cockroach_psycopg_litestar_store_missing_table_error(is_async: bool, exc: Any, expected: bool) -> None:
    """CockroachPsycopgAsyncStore and CockroachPsycopgSyncStore detect missing-table errors."""
    from sqlspec.adapters.cockroach_psycopg.litestar.store import CockroachPsycopgAsyncStore, CockroachPsycopgSyncStore

    store_cls = CockroachPsycopgAsyncStore if is_async else CockroachPsycopgSyncStore
    store = object.__new__(store_cls)
    assert store._is_missing_table_error(exc) is expected


def test_cockroach_psycopg_build_connection_config_none_and_scheme() -> None:
    """build_connection_config treats None Cockroach options as unset and rewrites cockroachdb://."""
    built = build_connection_config({
        "dsn": None,
        "url": "cockroachdb://u:p@h1:26257/db",
        "default_transaction_use_follower_reads": None,
        "results_buffer_size": None,
        "statement_timeout": None,
        "idle_in_transaction_session_timeout": None,
    })
    assert built["conninfo"] == "postgresql://u:p@h1:26257/db"
    assert "options" not in built


def test_cockroach_psycopg_managed_options_pattern_is_precompiled() -> None:
    """Managed options regex is compiled once at module scope and reused by build_connection_config."""
    from sqlspec.adapters.cockroach_psycopg import core as crdb_core

    assert isinstance(crdb_core._MANAGED_OPTIONS_PATTERN, re.Pattern)
    built = build_connection_config({
        "options": "--statement_timeout=10 -c custom_opt=1",
        "idle_in_transaction_session_timeout": 50,
    })
    assert built["options"] == "-c custom_opt=1 -c statement_timeout=10 -c idle_in_transaction_session_timeout=50"
