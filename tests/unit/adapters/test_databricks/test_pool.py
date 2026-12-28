"""Unit tests for DatabricksConnectionPool lifecycle, health checks, and safe closed tracking."""

import asyncio
import gc
import sys
import threading
from collections.abc import Callable
from types import ModuleType, SimpleNamespace
from typing import Any, cast

import pytest

from sqlspec.adapters.databricks import pool as pool_module
from sqlspec.adapters.databricks.pool import DatabricksConnectionPool
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    MissingDependencyError,
    PermissionDeniedError,
)
from sqlspec.exceptions import OperationalError as SQLSpecOperationalError
from sqlspec.utils.module_loader import reset_dependency_cache
from tests.unit.adapters.test_databricks.conftest import (
    DatabricksConnectionFake,
    NotSupportedError,
    OperationalError,
    RequestError,
    SessionAlreadyClosedError,
    install_fake_databricks_sql,
)

BASE_PARAMS: dict[str, Any] = {
    "server_hostname": "adb-12345.1.azuredatabricks.net",
    "http_path": "/sql/1.0/warehouses/abc123",
    "access_token": "test-token-placeholder",
}


def _install_fake_sql(monkeypatch: pytest.MonkeyPatch, *, connect: Callable[..., Any] | None = None) -> ModuleType:
    """Install fake databricks.sql modules and clear optional import caches."""
    module = install_fake_databricks_sql(monkeypatch, connect=connect)
    reset_dependency_cache("databricks.sql")
    reset_dependency_cache("databricks.sql.exc")
    return module


class _NonWeakrefConnection:
    """Slotted connection double without ``__weakref__`` support."""

    __slots__ = ("close_count", "open", "rollbacks")

    def __init__(self) -> None:
        self.open = True
        self.close_count = 0
        self.rollbacks = 0

    def rollback(self) -> None:
        """Record a rollback call."""
        self.rollbacks += 1

    def close(self) -> None:
        """Mark the non-weakrefable connection closed."""
        self.close_count += 1
        self.open = False


class _NoRollbackConnection:
    """Minimal connection double exposing no ``rollback`` method."""

    def __init__(self) -> None:
        self.open = True
        self.close_count = 0

    def close(self) -> None:
        """Mark the connection closed."""
        self.close_count += 1
        self.open = False


class _RecordingObservabilityRuntime:
    """Recording observability runtime stub for connection lifecycle hooks."""

    def __init__(
        self,
        *,
        create_outcomes: list[BaseException | None] | None = None,
        destroy_outcomes: list[BaseException | None] | None = None,
    ) -> None:
        self.created: list[Any] = []
        self.destroyed: list[Any] = []
        self._create_outcomes = list(create_outcomes or [])
        self._destroy_outcomes = list(destroy_outcomes or [])

    def emit_connection_create_sync(self, connection: Any) -> None:
        self.created.append(connection)
        if self._create_outcomes:
            outcome = self._create_outcomes.pop(0)
            if outcome is not None:
                raise outcome

    def emit_connection_destroy_sync(self, connection: Any) -> None:
        self.destroyed.append(connection)
        if self._destroy_outcomes:
            outcome = self._destroy_outcomes.pop(0)
            if outcome is not None:
                raise outcome


@pytest.mark.parametrize(
    "options",
    [
        {"min_size": -1},
        {"min_size": True},
        {"max_size": 0},
        {"max_size": True},
        {"min_size": 2, "max_size": 1},
        {"timeout": 0},
        {"timeout": -1.5},
        {"timeout": float("nan")},
        {"timeout": float("inf")},
        {"timeout": True},
        {"recycle_seconds": -1},
        {"recycle_seconds": True},
        {"health_check_interval": -1},
        {"health_check_interval": float("nan")},
        {"health_check_interval": float("inf")},
        {"health_check_interval": True},
    ],
)
def test_invalid_pool_settings(options: dict[str, Any]) -> None:
    """Reject invalid numeric, boolean, and non-finite pool configuration values."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksConnectionPool(BASE_PARAMS, **options)


def test_capacity_timeout_and_reuse(fake_databricks_sql: Any) -> None:
    """Enforce max_size timeout and reuse healthy handles after release."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, timeout=0.01)
    connection = cast("Any", pool.acquire())
    with pytest.raises(DatabaseConnectionError, match="Timed out"):
        pool.acquire()
    pool.release(connection)
    reused = pool.acquire()
    assert reused is connection
    assert len(fake_databricks_sql.created_connections) == 1
    assert pool.checked_out() == 1
    pool.release(reused)
    assert connection.rollbacks == 2
    pool.close()
    assert connection.close_count == 1


def test_idle_health_check_select_1_reuses_healthy_handle(
    monkeypatch: pytest.MonkeyPatch, fake_databricks_sql: Any
) -> None:
    """Run SELECT 1 on a temporary cursor when idle duration exceeds health_check_interval."""
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(pool_module.time, "monotonic", lambda: clock.now)
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=2, recycle_seconds=0, health_check_interval=10.0)
    first = cast("Any", pool.acquire())
    pool.release(first)

    clock.now = 5.0
    reused_before_interval = pool.acquire()
    assert reused_before_interval is first
    assert first.calls == []
    pool.release(reused_before_interval)

    clock.now = 15.0
    reused_after_interval = pool.acquire()
    assert reused_after_interval is first
    assert len(fake_databricks_sql.created_connections) == 1
    assert [call[0] for call in first.calls] == ["SELECT 1"]
    assert len(first.cursors) == 1
    assert first.cursors[0].closed is True
    assert first.cursors[0].close_count == 1
    pool.release(reused_after_interval)
    pool.close()


@pytest.mark.parametrize(
    "ping_error",
    [SessionAlreadyClosedError("session expired"), RuntimeError("transport reset")],
    ids=["session_already_closed", "generic_runtime_error"],
)
def test_idle_health_check_replaces_broken_handle(
    monkeypatch: pytest.MonkeyPatch, fake_databricks_sql: Any, ping_error: Exception
) -> None:
    """Discard idle handle when SELECT 1 health check fails and replace within max_size."""
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(pool_module.time, "monotonic", lambda: clock.now)
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, recycle_seconds=0, health_check_interval=5.0)
    first = cast("Any", pool.acquire())
    pool.release(first)

    first.fail_on = "SELECT 1"
    first.failure = ping_error
    clock.now = 10.0

    replacement = cast("Any", pool.acquire())
    assert replacement is not first
    assert replacement is fake_databricks_sql.created_connections[1]
    assert first.close_count == 1
    assert first.open is False
    assert first.cursors[0].closed is True
    assert pool.size() == 1
    assert pool.checked_out() == 1
    pool.release(replacement)
    pool.close()


def test_safe_closed_tracking_uses_weakset_and_drops_collected_handle(fake_databricks_sql: Any) -> None:
    """Track closed handles via WeakSet and entry flags without id() integer sets."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=2, recycle_seconds=0, health_check_interval=60.0)
    first = cast("Any", pool.acquire())
    pool.release(first, discard=True)

    assert first in pool._closed_connections

    fake_databricks_sql.created_connections.clear()
    del first
    gc.collect()
    assert len(pool._closed_connections) == 0

    fresh = cast("Any", pool.acquire())
    assert fresh.open is True
    assert fresh not in pool._closed_connections
    pool.release(fresh)
    reused = pool.acquire()
    assert reused is fresh
    pool.release(reused)
    pool.close()


def test_closed_connection_is_never_reused_on_acquire_or_release(fake_databricks_sql: Any) -> None:
    """Detect externally closed handles via open=False and avoid reusing them."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, recycle_seconds=0, health_check_interval=60.0)
    first = cast("Any", pool.acquire())
    pool.release(first)
    first.close()

    second = cast("Any", pool.acquire())
    assert second is not first
    assert second is fake_databricks_sql.created_connections[1]
    assert first.open is False
    assert first.close_count == 2

    second.close()
    pool.release(second)
    assert second.rollbacks == 0
    assert second.open is False
    assert second.close_count == 2
    assert pool.size() == 0
    pool.close()


def test_non_weakrefable_connection_tracked_via_entry_closed_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """Suppress TypeError for non-weakrefable connections while honoring entry.closed."""
    created: list[_NonWeakrefConnection] = []

    def connect(**_: Any) -> _NonWeakrefConnection:
        conn = _NonWeakrefConnection()
        created.append(conn)
        return conn

    _install_fake_sql(monkeypatch, connect=connect)
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, recycle_seconds=0, health_check_interval=60.0)
    conn = cast("Any", pool.acquire())
    pool.release(conn, discard=True)
    assert conn.close_count == 1
    assert pool.size() == 0

    standalone = cast("Any", pool.new_connection())
    pool.discard_connection(standalone)
    assert standalone.close_count == 1
    pool.close()


@pytest.mark.parametrize(
    "rollback_error",
    [SessionAlreadyClosedError("session closed"), OSError("socket reset")],
    ids=["session_already_closed", "os_error"],
)
def test_release_rollback_failure_discards_and_replaces_handle(
    fake_databricks_sql: Any, rollback_error: Exception
) -> None:
    """Destroy handle and restore capacity when rollback raises on release."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1)
    first = cast("Any", pool.acquire())
    first.rollback_error = rollback_error
    pool.release(first)

    assert pool.size() == 0
    assert first.close_count == 1
    assert first in pool._closed_connections

    replacement = cast("Any", pool.acquire())
    assert replacement is fake_databricks_sql.created_connections[1]
    pool.release(replacement)
    pool.close()


@pytest.mark.parametrize(
    ("extra_params", "expect_reused"),
    [
        ({}, True),
        ({"ignore_transactions": True}, True),
        ({"ignore_transactions": False}, False),
        ({"extra": {"ignore_transactions": False}}, False),
        (
            {
                "server_hostname": None,
                "http_path": None,
                "dsn": "databricks://adb-12345.1.azuredatabricks.net/main/default?http_path=/sql/1.0/warehouses/abc123&ignore_transactions=false",
            },
            False,
        ),
    ],
    ids=[
        "default_ignore_transactions_true",
        "explicit_ignore_transactions_true",
        "explicit_ignore_transactions_false",
        "extra_ignore_transactions_false",
        "dsn_ignore_transactions_false",
    ],
)
def test_release_not_supported_error_respects_ignore_transactions(
    fake_databricks_sql: Any, extra_params: dict[str, Any], expect_reused: bool
) -> None:
    """Suppress NotSupportedError on rollback only when ignore_transactions is True."""
    params = {**BASE_PARAMS, **extra_params}
    pool = DatabricksConnectionPool(params, max_size=1, health_check_interval=60.0)
    first = cast("Any", pool.acquire())
    first.rollback_error = NotSupportedError("transactions disabled")
    pool.release(first)

    if expect_reused:
        assert pool.size() == 1
        assert first.close_count == 0
        reused = pool.acquire()
        assert reused is first
        pool.release(reused)
    else:
        assert pool.size() == 0
        assert first.close_count == 1
        replacement = pool.acquire()
        assert replacement is fake_databricks_sql.created_connections[1]
        pool.release(replacement)
    pool.close()


def test_release_skips_rollback_when_connection_has_no_rollback_method(monkeypatch: pytest.MonkeyPatch) -> None:
    """Return healthy handles cleanly when connection objects omit rollback."""
    created: list[_NoRollbackConnection] = []

    def connect(**_: Any) -> _NoRollbackConnection:
        conn = _NoRollbackConnection()
        created.append(conn)
        return conn

    _install_fake_sql(monkeypatch, connect=connect)
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, health_check_interval=60.0)
    conn = pool.acquire()
    pool.release(conn)
    assert pool.size() == 1
    assert pool.acquire() is conn
    pool.release(conn)
    pool.close()


def test_nested_get_connection_and_cross_thread_timeout(fake_databricks_sql: Any) -> None:
    """Share one lease across nested contexts on one thread and time out a second thread."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, timeout=0.05)
    errors: list[BaseException] = []

    def contend() -> None:
        try:
            with pool.get_connection():
                pass
        except BaseException as exc:
            errors.append(exc)

    with pool.get_connection() as outer:
        with pool.get_connection() as inner:
            assert inner is outer
            assert pool.checked_out() == 1
            worker = threading.Thread(target=contend)
            worker.start()
            worker.join(timeout=2.0)

    assert len(errors) == 1
    assert isinstance(errors[0], DatabaseConnectionError)
    assert "Timed out" in str(errors[0])
    assert pool.checked_out() == 0
    assert len(fake_databricks_sql.created_connections) == 1
    pool.close()


def test_nested_error_discards_handle_even_when_caught(fake_databricks_sql: Any) -> None:
    """Discard leased handle when an inner nested context raises, even if caught."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1)
    with pool.get_connection():
        with pytest.raises(ValueError, match="boom"), pool.get_connection():
            raise ValueError("boom")
    assert pool.size() == 0
    assert fake_databricks_sql.created_connections[0].close_count == 1
    pool.close()


def test_nested_get_connection_in_other_asyncio_task_takes_new_lease(fake_databricks_sql: Any) -> None:
    """Isolate re-entrant leases per asyncio task while sharing nested leases within one task."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=2)

    async def scenario() -> tuple[Any, Any, Any]:
        outer_open = asyncio.Event()
        other_done = asyncio.Event()
        seen: dict[str, Any] = {}

        async def first() -> None:
            with pool.get_connection() as outer:
                seen["outer"] = outer
                with pool.get_connection() as nested:
                    seen["nested"] = nested
                    outer_open.set()
                    await other_done.wait()

        async def second() -> None:
            await outer_open.wait()
            with pool.get_connection() as other:
                seen["other"] = other
            other_done.set()

        await asyncio.gather(first(), second())
        return seen["outer"], seen["nested"], seen["other"]

    outer, nested, other = asyncio.run(scenario())
    assert nested is outer
    assert other is not outer
    assert len(fake_databricks_sql.created_connections) == 2
    pool.close()


@pytest.mark.parametrize(
    "operation_name",
    [
        "check_pid",
        "acquire",
        "release",
        "close",
        "size",
        "checked_out",
        "new_connection",
        "discard_connection",
        "get_connection",
    ],
)
def test_fork_guard_precedes_all_pool_operations(
    monkeypatch: pytest.MonkeyPatch, fake_databricks_sql: Any, operation_name: str
) -> None:
    """Refuse all pool operations with DatabaseConnectionError after a process fork."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=2)
    leased = pool.acquire()
    standalone = pool.new_connection()
    monkeypatch.setattr(pool_module.os, "getpid", lambda: -1)

    operations: dict[str, Any] = {
        "check_pid": pool.check_pid,
        "acquire": pool.acquire,
        "release": lambda: pool.release(leased),
        "close": pool.close,
        "size": pool.size,
        "checked_out": pool.checked_out,
        "new_connection": pool.new_connection,
        "discard_connection": lambda: pool.discard_connection(standalone),
        "get_connection": lambda: pool.get_connection().__enter__(),
    }
    with pytest.raises(DatabaseConnectionError, match="process fork"):
        operations[operation_name]()


def test_standalone_leases_capacity_observability_and_error_cleanup(fake_databricks_sql: Any) -> None:
    """Bound standalone leases to max_size, emit hooks, and free slots even when close raises."""
    runtime = _RecordingObservabilityRuntime()
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, timeout=0.01, observability_runtime=cast("Any", runtime))
    conn = cast("Any", pool.new_connection())
    assert runtime.created == [conn]

    with pytest.raises(DatabaseConnectionError, match="Timed out"):
        pool.new_connection()

    conn.close_error = RuntimeError("close boom")
    with pytest.raises(RuntimeError, match="close boom"):
        pool.discard_connection(conn)
    assert conn in pool._closed_connections
    assert runtime.destroyed == [conn]

    conn.close_error = None
    pool.discard_connection(conn)
    assert runtime.destroyed == [conn]

    replacement = cast("Any", pool.new_connection())
    assert replacement is fake_databricks_sql.created_connections[1]
    pool.discard_connection(replacement)
    pool.close()


def test_standalone_create_hook_failure_closes_connection_and_frees_slot(fake_databricks_sql: Any) -> None:
    """Close connection and release semaphore slot when create observability hook fails."""
    runtime = _RecordingObservabilityRuntime(create_outcomes=[ValueError("hook failed"), None])
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, timeout=0.01, observability_runtime=cast("Any", runtime))
    with pytest.raises(ValueError, match="hook failed"):
        pool.new_connection()
    first = fake_databricks_sql.created_connections[0]
    assert first.close_count == 1
    assert first in pool._closed_connections

    conn = pool.new_connection()
    pool.discard_connection(conn)
    pool.close()


def test_missing_sdk_raises_missing_dependency_and_restores_capacity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Raise MissingDependencyError referencing databricks-sql-connector when SDK is absent."""
    monkeypatch.setitem(sys.modules, "databricks.sql", None)
    reset_dependency_cache("databricks.sql")
    try:
        pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1)
        with pytest.raises(MissingDependencyError, match=r"databricks-sql-connector") as exc_info:
            pool.acquire()
        assert "sqlspec[databricks]" in str(exc_info.value)
        assert pool.size() == 0
    finally:
        reset_dependency_cache("databricks.sql")


@pytest.mark.parametrize(
    ("native_error", "expected_type"),
    [
        (RequestError("unauthorized", http_status=401), PermissionDeniedError),
        (SessionAlreadyClosedError("session closed"), DatabaseConnectionError),
        (OperationalError("queue overflow", http_status=429), SQLSpecOperationalError),
    ],
    ids=["http_401_permission_denied", "session_closed_connection_error", "http_429_operational"],
)
def test_connect_maps_databricks_errors_with_cause(
    monkeypatch: pytest.MonkeyPatch, native_error: Exception, expected_type: type[Exception]
) -> None:
    """Map Databricks SDK connect failures via create_mapped_exception and preserve __cause__."""

    def failing_connect(**_: Any) -> Any:
        raise native_error

    _install_fake_sql(monkeypatch, connect=failing_connect)
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1)
    with pytest.raises(expected_type) as exc_info:
        pool.acquire()
    assert exc_info.value.__cause__ is native_error
    assert pool.size() == 0


def test_open_connection_validates_required_endpoint(fake_databricks_sql: Any) -> None:
    """Require server_hostname and http_path via normalize_connection_params(require_endpoint=True)."""
    pool = DatabricksConnectionPool({"access_token": "test-token-placeholder"}, max_size=1)
    with pytest.raises(ImproperConfigurationError, match="server_hostname"):
        pool.acquire()
    assert pool.size() == 0


def test_min_size_warmup_and_warmup_failure_closes_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pre-warm min_size connections and close partial connections when warmup fails."""
    fake_sql = _install_fake_sql(monkeypatch)
    warm_pool = DatabricksConnectionPool(BASE_PARAMS, min_size=2, max_size=2)
    assert warm_pool.size() == 2
    warm_pool.close()
    assert [conn.close_count for conn in fake_sql.created_connections] == [1, 1]

    opened: list[DatabricksConnectionFake] = []

    def fail_second(**kwargs: Any) -> DatabricksConnectionFake:
        if len(opened) == 1:
            raise OSError("second warmup failed")
        conn = DatabricksConnectionFake(connect_kwargs=kwargs)
        opened.append(conn)
        return conn

    _install_fake_sql(monkeypatch, connect=fail_second)
    with pytest.raises(OSError, match="second warmup failed"):
        DatabricksConnectionPool(BASE_PARAMS, min_size=2, max_size=2)
    assert opened[0].close_count == 1


def test_recycles_expired_connection_on_acquire_and_release(
    monkeypatch: pytest.MonkeyPatch, fake_databricks_sql: Any
) -> None:
    """Discard expired connections when age reaches recycle_seconds."""
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(pool_module.time, "monotonic", lambda: clock.now)
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=2, recycle_seconds=10, health_check_interval=60.0)
    first = cast("Any", pool.acquire())
    pool.release(first)
    clock.now = 11.0
    second = cast("Any", pool.acquire())
    assert second is fake_databricks_sql.created_connections[1]
    assert first.close_count == 1

    clock.now = 25.0
    pool.release(second)
    assert second.close_count == 1
    assert pool.size() == 0
    pool.close()


def test_close_drains_active_leases_and_propagates_first_destroy_error(fake_databricks_sql: Any) -> None:
    """Close idle entries, propagate first destroy hook error, and drain returning leases."""
    runtime = _RecordingObservabilityRuntime(destroy_outcomes=[RuntimeError("first destroy boom"), None, None])
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=3, observability_runtime=cast("Any", runtime))
    first = cast("Any", pool.acquire())
    second = cast("Any", pool.acquire())
    active = cast("Any", pool.acquire())
    pool.release(first)
    pool.release(second)

    with pytest.raises(RuntimeError, match="first destroy boom"):
        pool.close()
    assert first.close_count == 1
    assert second.close_count == 1
    assert pool.size() == 1

    pool.release(active)
    assert active.close_count == 1
    assert len(runtime.destroyed) == 3
    assert pool.size() == 0
    with pytest.raises(DatabaseConnectionError, match="closed"):
        pool.acquire()


def test_release_unowned_connection_raises(fake_databricks_sql: Any) -> None:
    """Reject releasing a connection that is not an active lease of the pool."""
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1)
    with pytest.raises(DatabaseConnectionError, match="not an active lease"):
        pool.release(cast("Any", DatabricksConnectionFake()))
    pool.close()


def test_pool_closed_during_physical_connect_discards_handle(monkeypatch: pytest.MonkeyPatch) -> None:
    """Discard newly opened handle when pool closes concurrently during physical connect."""
    entered = threading.Event()
    proceed = threading.Event()
    created: list[DatabricksConnectionFake] = []

    def slow_connect(**kwargs: Any) -> DatabricksConnectionFake:
        entered.set()
        proceed.wait(timeout=2.0)
        conn = DatabricksConnectionFake(connect_kwargs=kwargs)
        created.append(conn)
        return conn

    _install_fake_sql(monkeypatch, connect=slow_connect)
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1)
    errors: list[BaseException] = []

    def worker() -> None:
        try:
            pool.acquire()
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=worker)
    thread.start()
    assert entered.wait(timeout=2.0)
    pool.close()
    proceed.set()
    thread.join(timeout=2.0)

    assert len(errors) == 1
    assert isinstance(errors[0], DatabaseConnectionError)
    assert "closed during acquisition" in str(errors[0])
    assert created[0].close_count == 1
    assert pool.size() == 0


def test_failed_create_observability_hook_restores_capacity(fake_databricks_sql: Any) -> None:
    """Close physical handle and decrement capacity when create hook raises during acquire."""
    runtime = _RecordingObservabilityRuntime(create_outcomes=[ValueError("create hook failed"), None])
    pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, observability_runtime=cast("Any", runtime))
    with pytest.raises(ValueError, match="create hook failed"):
        pool.acquire()
    assert pool.size() == 0
    assert fake_databricks_sql.created_connections[0].close_count == 1

    connection = pool.acquire()
    assert connection is fake_databricks_sql.created_connections[1]
    assert len(runtime.created) == 2
    pool.release(connection)
    pool.close()


def test_on_connection_create_hook_wired_into_pool_and_config(fake_databricks_sql: Any) -> None:
    """on_connection_create runs for pooled connections and closes the handle if the hook raises."""
    from sqlspec.adapters.databricks import DatabricksConfig

    seen: list[Any] = []
    config = DatabricksConfig(connection_config=BASE_PARAMS, driver_features={"on_connection_create": seen.append})
    pool = config._create_pool()
    connection = pool.acquire()
    assert seen == [connection]
    pool.release(connection)
    pool.close()

    def _fail(_conn: Any) -> None:
        raise RuntimeError("hook failed")

    failing_pool = DatabricksConnectionPool(BASE_PARAMS, max_size=1, on_connection_create=_fail)
    with pytest.raises(RuntimeError, match="hook failed"):
        failing_pool.acquire()
    assert fake_databricks_sql.created_connections[-1].close_count == 1
    assert failing_pool.size() == 0
