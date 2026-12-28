"""Direct unit tests for compiled SyncBoundedConnectionPool and SyncTaskConnectionPool."""

import ast
import asyncio
import importlib
import os
import subprocess
import sys
import threading
import time
import weakref
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from sqlspec.driver._pool import SyncBoundedConnectionPool, SyncTaskConnectionPool, _PooledEntry, _TaskConnectionHolder
from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, ImproperConfigurationError

__all__ = (
    "test_all_twelve_sync_adapter_pools_inherit_base_with_zero_cross_adapter_imports",
    "test_async_bounded_pool_checkout_evicts_when_health_check_raises",
    "test_async_bounded_pool_release_and_discard_preserve_semaphore_during_close",
    "test_sync_bounded_pool_acquire_recovers_when_health_check_raises",
    "test_sync_bounded_pool_close_drains_active_and_rejects_new_acquires",
    "test_sync_bounded_pool_concurrent_checkout_and_exhaustion_timeout",
    "test_sync_bounded_pool_dead_connection_replacement_on_health_check",
    "test_sync_bounded_pool_drop_evicts_active_and_idle_connections",
    "test_sync_bounded_pool_fork_guard_rejects_child_pid",
    "test_sync_bounded_pool_idle_connection_recycling",
    "test_sync_bounded_pool_max_overflow_caps_idle_retention",
    "test_sync_bounded_pool_release_recovers_when_prepare_for_reuse_raises",
    "test_sync_bounded_pool_reset_failure_evicts_and_replaces",
    "test_sync_bounded_pool_supports_weakrefs",
    "test_sync_bounded_pool_validation_rejects_invalid_bounds",
    "test_sync_pool_import_defers_asyncio",
    "test_sync_task_pool_acquire_retries_when_close_advances_generation",
    "test_sync_task_pool_concurrency_timeout_recycle_drop_and_close",
    "test_sync_task_pool_nested_discard_releases_depth_and_permit",
)

_SYNC_ADAPTER_POOLS: tuple[tuple[str, str], ...] = (
    ("adbc", "AdbcConnectionPool"),
    ("databricks", "DatabricksConnectionPool"),
    ("db2", "Db2SyncConnectionPool"),
    ("mssql_python", "MssqlPythonConnectionPool"),
    ("pg8000", "Pg8000ConnectionPool"),
    ("pydrda", "PydrdaSyncConnectionPool"),
    ("pymssql", "PymssqlConnectionPool"),
    ("pymysql", "PyMysqlConnectionPool"),
    ("snowflake", "SnowflakeConnectionPool"),
    ("sqlanywhere", "SqlanywhereConnectionPool"),
    ("sybase", "SybaseConnectionPool"),
    ("teradata", "TeradataConnectionPool"),
)


class _DummyConnection:
    """In-memory connection double tracking lifecycle hooks for base pool tests."""

    def __init__(self, conn_id: int) -> None:
        self.conn_id = conn_id
        self.alive = True
        self.closed = False
        self.close_count = 0
        self.rollbacks = 0
        self.resets = 0
        self.reset_result = True
        self.reset_error: Exception | None = None
        self.rollback_error: Exception | None = None
        self.alive_error: BaseException | None = None
        self.alive_hook: Callable[[], None] | None = None
        self.prepare_error: BaseException | None = None

    def rollback(self) -> None:
        if self.rollback_error is not None:
            raise self.rollback_error
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True
        self.close_count += 1


class _DirectBoundedPool(SyncBoundedConnectionPool):
    """Concrete subclass of SyncBoundedConnectionPool for direct behavioral testing."""

    __slots__ = ("_counter", "created")

    def __init__(self, **kwargs: Any) -> None:
        self._counter = 0
        self.created: list[_DummyConnection] = []
        super().__init__(**kwargs)

    def _create_connection(self) -> _DummyConnection:
        self._counter += 1
        conn = _DummyConnection(self._counter)
        self.created.append(conn)
        return conn

    def _is_connection_alive(self, connection: _DummyConnection) -> bool:
        if connection.alive_hook is not None:
            connection.alive_hook()
        if connection.alive_error is not None:
            raise connection.alive_error
        return connection.alive and not connection.closed

    def _rollback_connection(self, connection: _DummyConnection) -> bool:
        connection.rollback()
        return True

    def _reset_connection(self, connection: _DummyConnection) -> bool:
        if connection.reset_error is not None:
            raise connection.reset_error
        connection.resets += 1
        return connection.reset_result

    def _prepare_for_reuse(self, entry: _PooledEntry, release_token: Any = None) -> bool:
        if entry.connection.prepare_error is not None:
            raise entry.connection.prepare_error
        return super()._prepare_for_reuse(entry, release_token)


class _DirectTaskPool(SyncTaskConnectionPool):
    """Concrete subclass of SyncTaskConnectionPool for direct behavioral testing."""

    __slots__ = ("_counter", "created", "discard_on_release")

    def __init__(self, **kwargs: Any) -> None:
        self._counter = 0
        self.created: list[_DummyConnection] = []
        self.discard_on_release = False
        super().__init__({"database": "unit_db"}, adapter_name="unit_sync", **kwargs)

    def _open_connection(self) -> _DummyConnection:
        self._counter += 1
        conn = _DummyConnection(self._counter)
        self.created.append(conn)
        return conn

    def _is_connection_alive(self, connection: _DummyConnection) -> bool:
        return connection.alive and not connection.closed

    def _reset_connection(self, connection: _DummyConnection) -> bool:
        if connection.reset_error is not None:
            raise connection.reset_error
        connection.resets += 1
        return connection.reset_result

    def _should_discard_on_release(self, connection: _DummyConnection, holder: _TaskConnectionHolder) -> bool:
        return self.discard_on_release


def test_sync_bounded_pool_concurrent_checkout_and_exhaustion_timeout() -> None:
    """Concurrent workers share bounded capacity and raise ConnectionTimeoutError when exhausted."""
    pool = _DirectBoundedPool(max_size=2, timeout=0.05)
    barrier = threading.Barrier(2)
    active_ids: list[int] = []
    errors: list[BaseException] = []

    def hold_slot() -> None:
        conn = pool.acquire()
        try:
            active_ids.append(conn.conn_id)
            barrier.wait(timeout=2.0)
            time.sleep(0.08)
        finally:
            pool.release(conn)

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            f1 = executor.submit(hold_slot)
            f2 = executor.submit(hold_slot)
            deadline = time.monotonic() + 2.0
            while pool.checked_out() < 2 and time.monotonic() < deadline:
                time.sleep(0.005)
            assert pool.checked_out() == 2
            assert pool.idle() == 0
            try:
                pool.acquire()
            except BaseException as exc:
                errors.append(exc)
            f1.result(timeout=3.0)
            f2.result(timeout=3.0)

        assert len(errors) == 1
        assert isinstance(errors[0], ConnectionTimeoutError)
        assert len(set(active_ids)) == 2
        assert pool.size() == 2
        assert pool.idle() == 2
        assert pool.checked_out() == 0
    finally:
        pool.close()


def test_sync_bounded_pool_max_overflow_caps_idle_retention() -> None:
    """Overflow connections expand concurrent capacity up to max_size + max_overflow and close on release."""
    pool = _DirectBoundedPool(max_size=2, max_overflow=2, timeout=0.02)
    try:
        c1 = pool.acquire()
        c2 = pool.acquire()
        c3 = pool.acquire()
        c4 = pool.acquire()
        assert pool.size() == 4
        assert pool.checked_out() == 4
        assert pool.idle() == 0

        with pytest.raises(ConnectionTimeoutError):
            pool.acquire()

        pool.release(c1)
        pool.release(c2)
        assert pool.idle() == 2
        assert pool.size() == 4

        pool.release(c3)
        pool.release(c4)
        assert c3.closed is True
        assert c4.closed is True
        assert c1.closed is False
        assert c2.closed is False
        assert pool.idle() == 2
        assert pool.size() == 2
        assert pool.checked_out() == 0
    finally:
        pool.close()


def test_sync_bounded_pool_drop_evicts_active_and_idle_connections() -> None:
    """drop() removes and closes either a checked-out or an idle connection and frees its capacity slot."""
    pool = _DirectBoundedPool(max_size=2, timeout=0.05)
    try:
        active = pool.acquire()
        idle_conn = pool.acquire()
        pool.release(idle_conn)
        assert (pool.size(), pool.checked_out(), pool.idle()) == (2, 1, 1)

        pool.drop(active)
        assert active.closed is True
        assert (pool.size(), pool.checked_out(), pool.idle()) == (1, 0, 1)

        pool.drop(idle_conn)
        assert idle_conn.closed is True
        assert (pool.size(), pool.checked_out(), pool.idle()) == (0, 0, 0)

        replacement = pool.acquire()
        assert replacement.conn_id == 3
        pool.release(replacement)
    finally:
        pool.close()


def test_sync_bounded_pool_idle_connection_recycling(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connections exceeding recycle_seconds are closed and replaced on acquire and release."""
    clock = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])

    pool = _DirectBoundedPool(max_size=1, recycle_seconds=10, health_check_interval=60.0)
    try:
        first = pool.acquire()
        pool.release(first)
        assert pool.idle() == 1

        clock[0] = 112.0
        second = pool.acquire()
        assert second is not first
        assert first.closed is True
        assert pool.size() == 1

        clock[0] = 130.0
        pool.release(second)
        assert second.closed is True
        assert pool.size() == 0
        assert pool.idle() == 0
    finally:
        pool.close()


def test_sync_bounded_pool_dead_connection_replacement_on_health_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """Idle connections failing _is_connection_alive past health_check_interval are closed and replaced."""
    clock = [500.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])

    pool = _DirectBoundedPool(max_size=1, recycle_seconds=0, health_check_interval=5.0)
    try:
        first = pool.acquire()
        pool.release(first)
        first.alive = False

        clock[0] = 502.0
        assert pool.acquire() is first
        pool.release(first)

        clock[0] = 510.0
        replacement = pool.acquire()
        assert replacement is not first
        assert first.closed is True
        assert pool.size() == 1
        pool.release(replacement)
    finally:
        pool.close()


def test_sync_bounded_pool_reset_failure_evicts_and_replaces() -> None:
    """Connections whose _reset_connection returns False or raises are closed and replaced cleanly."""
    pool = _DirectBoundedPool(max_size=1, recycle_seconds=0, health_check_interval=60.0)
    try:
        c1 = pool.acquire()
        pool.release(c1)
        assert c1.rollbacks == 1
        assert c1.resets == 1
        assert pool.idle() == 1

        reused = pool.acquire()
        assert reused is c1
        reused.reset_result = False
        pool.release(reused)
        assert c1.closed is True
        assert pool.size() == 0

        c2 = pool.acquire()
        assert c2 is not c1
        c2.reset_error = RuntimeError("reset boom")
        pool.release(c2)
        assert c2.closed is True
        assert pool.size() == 0

        c3 = pool.acquire()
        assert c3.conn_id == 3
        pool.release(c3)
    finally:
        pool.close()


def test_sync_bounded_pool_close_drains_active_and_rejects_new_acquires() -> None:
    """close() immediately closes idle handles, drains checked-out leases on return, and rejects acquires."""
    pool = _DirectBoundedPool(max_size=2)
    idle_conn = pool.acquire()
    active_conn = pool.acquire()
    pool.release(idle_conn)

    pool.close()
    assert idle_conn.closed is True
    assert active_conn.closed is False
    assert (pool.size(), pool.checked_out(), pool.idle()) == (1, 1, 0)

    with pytest.raises(DatabaseConnectionError, match="closed"):
        pool.acquire()

    pool.release(active_conn)
    assert active_conn.closed is True
    assert (pool.size(), pool.checked_out(), pool.idle()) == (0, 0, 0)


def test_sync_bounded_pool_fork_guard_rejects_child_pid(monkeypatch: pytest.MonkeyPatch) -> None:
    """PID mismatch after fork raises DatabaseConnectionError before touching inherited locks."""
    pool = _DirectBoundedPool(max_size=1)
    conn = pool.acquire()
    child_pid = os.getpid() + 100
    monkeypatch.setattr(os, "getpid", lambda: child_pid)

    for operation in (pool.acquire, lambda: pool.release(conn), lambda: pool.drop(conn), pool.close, pool.size):
        with pytest.raises(DatabaseConnectionError, match="fork"):
            operation()


def test_sync_bounded_pool_supports_weakrefs() -> None:
    """SyncBoundedConnectionPool supports weak references for process-level pool registries."""
    pool = _DirectBoundedPool(max_size=1)
    ref = weakref.ref(pool)
    assert ref() is pool
    pool.close()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"min_size": -1},
        {"max_size": 0},
        {"max_size": True},
        {"min_size": 3, "max_size": 2},
        {"max_overflow": -1},
        {"max_overflow": True},
        {"timeout": -1.0},
        {"timeout": float("nan")},
        {"recycle_seconds": -1},
        {"health_check_interval": -1.0},
    ],
)
def test_sync_bounded_pool_validation_rejects_invalid_bounds(kwargs: dict[str, Any]) -> None:
    """Invalid bounds, overflow, timeout, or interval settings raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        _DirectBoundedPool(**kwargs)


def test_sync_task_pool_concurrency_timeout_recycle_drop_and_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """SyncTaskConnectionPool enforces permit timeout, wall-clock recycle, reset, drop(), and close()."""
    clock = [1000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    pool = _DirectTaskPool(
        max_size=1,
        acquire_timeout=0.03,
        recycle_seconds=20,
        health_check_interval=5.0,
        use_permit_limiter=True,
        reset_session_on_release=True,
        skip_checks_when_nested=True,
        reentrant_short_circuit=True,
    )
    try:
        first = pool.acquire()
        assert pool.checked_out() == 1
        assert pool.size() == 1

        contender_errors: list[BaseException] = []

        def contend() -> None:
            try:
                pool.acquire()
            except BaseException as exc:
                contender_errors.append(exc)

        thread = threading.Thread(target=contend)
        thread.start()
        thread.join(timeout=2.0)
        assert len(contender_errors) == 1
        assert isinstance(contender_errors[0], ConnectionTimeoutError)

        pool.release(first)
        assert first.rollbacks == 1
        assert first.resets == 1
        assert pool.checked_out() == 0

        clock[0] = 1025.0
        second = pool.acquire()
        assert second is not first
        assert first.closed is True

        pool.drop(second)
        assert second.closed is True
        assert pool.size() == 0
        assert pool.checked_out() == 0

        async def park_and_check() -> int:
            async def worker() -> None:
                with pool.get_connection():
                    pass

            await asyncio.create_task(worker())
            await asyncio.sleep(0)
            return pool.idle()

        assert asyncio.run(park_and_check()) == 1
    finally:
        pool.close()
    assert pool.size() == 0
    assert pool.idle() == 0


def test_all_twelve_sync_adapter_pools_inherit_base_with_zero_cross_adapter_imports() -> None:
    """Every consolidated sync adapter pool inherits SyncBoundedConnectionPool and imports zero sibling adapters."""
    repo_root = Path(__file__).resolve().parents[3]
    for adapter_name, class_name in _SYNC_ADAPTER_POOLS:
        module = importlib.import_module(f"sqlspec.adapters.{adapter_name}.pool")
        pool_cls = getattr(module, class_name)
        assert issubclass(pool_cls, SyncBoundedConnectionPool), (
            f"{adapter_name}.{class_name} must inherit SyncBoundedConnectionPool"
        )

        pool_path = repo_root / "sqlspec" / "adapters" / adapter_name / "pool.py"
        tree = ast.parse(pool_path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("sqlspec.adapters."):
                imported_adapter = node.module.split(".")[2]
                assert imported_adapter == adapter_name, (
                    f"{pool_path} imports sibling adapter {imported_adapter}: {node.module}"
                )
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.startswith("sqlspec.adapters."):
                        imported_adapter = alias.name.split(".")[2]
                        assert imported_adapter == adapter_name, (
                            f"{pool_path} imports sibling adapter {imported_adapter}: {alias.name}"
                        )


def test_sync_bounded_pool_acquire_recovers_when_health_check_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """_is_connection_alive exceptions evict broken connections and BaseExceptions free capacity for waiters."""
    clock = [200.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])

    pool = _DirectBoundedPool(max_size=1, recycle_seconds=0, health_check_interval=1.0, timeout=1.0)
    try:
        first = pool.acquire()
        pool.release(first)
        first.alive_error = RuntimeError("probe boom")

        clock[0] = 205.0
        second = pool.acquire()
        assert second is not first
        assert first.closed is True
        assert (pool.size(), pool.checked_out(), pool.idle()) == (1, 1, 0)
        pool.release(second)

        probe_entered = threading.Event()
        release_probe = threading.Event()

        def _pause_in_probe() -> None:
            probe_entered.set()
            release_probe.wait(timeout=2.0)

        second.alive_hook = _pause_in_probe
        second.alive_error = KeyboardInterrupt("probe interrupted")

        clock[0] = 210.0
        prober_errors: list[BaseException] = []
        waiter_connections: list[_DummyConnection] = []
        waiter_errors: list[BaseException] = []
        waiter_started = threading.Event()

        def run_prober() -> None:
            try:
                pool.acquire()
            except BaseException as exc:
                prober_errors.append(exc)

        def run_waiter() -> None:
            waiter_started.set()
            try:
                waiter_connections.append(pool.acquire())
            except BaseException as exc:
                waiter_errors.append(exc)

        prober = threading.Thread(target=run_prober)
        waiter = threading.Thread(target=run_waiter)
        prober.start()
        assert probe_entered.wait(timeout=2.0)
        waiter.start()
        assert waiter_started.wait(timeout=2.0)
        time.sleep(0.02)
        release_probe.set()

        prober.join(timeout=2.0)
        waiter.join(timeout=2.0)

        assert len(prober_errors) == 1
        assert isinstance(prober_errors[0], KeyboardInterrupt)
        assert second.closed is True
        assert waiter_errors == []
        assert len(waiter_connections) == 1
        third = waiter_connections[0]
        assert third is not second
        pool.release(third)
        assert (pool.size(), pool.checked_out(), pool.idle()) == (1, 0, 1)
    finally:
        pool.close()


@pytest.mark.parametrize("error", [RuntimeError("prepare boom"), KeyboardInterrupt("prepare interrupted")])
def test_sync_bounded_pool_release_recovers_when_prepare_for_reuse_raises(error: BaseException) -> None:
    """Exceptions raised from _prepare_for_reuse destroy the connection, free _total_count, and wake waiters."""
    pool = _DirectBoundedPool(max_size=1, recycle_seconds=0, health_check_interval=60.0, timeout=1.0)
    try:
        standalone = pool.acquire()
        standalone.prepare_error = error
        with pytest.raises(type(error)):
            pool.release(standalone)
        assert standalone.closed is True
        assert (pool.size(), pool.checked_out(), pool.idle()) == (0, 0, 0)

        held = pool.acquire()
        held.prepare_error = error
        waiter_started = threading.Event()
        waiter_connections: list[_DummyConnection] = []
        waiter_errors: list[BaseException] = []

        def run_waiter() -> None:
            waiter_started.set()
            try:
                waiter_connections.append(pool.acquire())
            except BaseException as exc:
                waiter_errors.append(exc)

        waiter = threading.Thread(target=run_waiter)
        waiter.start()
        assert waiter_started.wait(timeout=2.0)
        time.sleep(0.02)

        with pytest.raises(type(error)):
            pool.release(held)

        waiter.join(timeout=2.0)
        assert held.closed is True
        assert waiter_errors == []
        assert len(waiter_connections) == 1
        replacement = waiter_connections[0]
        assert replacement is not held
        pool.release(replacement)
        assert (pool.size(), pool.checked_out(), pool.idle()) == (1, 0, 1)
    finally:
        pool.close()


def test_sync_task_pool_nested_discard_releases_depth_and_permit() -> None:
    """Nested discard via release(..., discard=True) or _should_discard_on_release releases depth and permit."""
    pool = _DirectTaskPool(max_size=1, acquire_timeout=0.05, use_permit_limiter=True, skip_checks_when_nested=True)
    try:
        outer = pool.acquire()
        inner = pool.acquire()
        assert inner is outer
        assert pool.checked_out() == 2

        pool.release(inner, discard=True)
        assert outer.closed is True
        assert pool.checked_out() == 0
        assert pool.size() == 0

        pool.release(outer)
        assert pool.checked_out() == 0

        replacement = pool.acquire()
        assert replacement is not outer
        assert pool.checked_out() == 1
        pool.release(replacement)
        assert pool.checked_out() == 0

        outer_hook = pool.acquire()
        inner_hook = pool.acquire()
        assert inner_hook is outer_hook
        assert pool.checked_out() == 2

        pool.discard_on_release = True
        pool.release(inner_hook)
        pool.discard_on_release = False
        assert outer_hook.closed is True
        assert pool.checked_out() == 0
        assert pool.size() == 0

        pool.release(outer_hook)
        assert pool.checked_out() == 0

        worker_result: list[_DummyConnection] = []
        worker_errors: list[BaseException] = []

        def acquire_on_worker() -> None:
            try:
                conn = pool.acquire()
                worker_result.append(conn)
                pool.release(conn)
            except BaseException as exc:
                worker_errors.append(exc)

        thread = threading.Thread(target=acquire_on_worker)
        thread.start()
        thread.join(timeout=2.0)
        assert worker_errors == []
        assert len(worker_result) == 1
        assert worker_result[0] is not outer_hook
        assert pool.checked_out() == 0

        async def acquire_nested_detached() -> _DummyConnection:
            async def worker() -> _DummyConnection:
                c1: _DummyConnection = pool.acquire()
                c2: _DummyConnection = pool.acquire()
                assert c2 is c1
                return c1

            detached_conn = await asyncio.create_task(worker())
            await asyncio.sleep(0)
            return detached_conn

        detached = asyncio.run(acquire_nested_detached())
        assert pool.checked_out() == 2
        assert detached in pool._detached_holders
        pool.release(detached, discard=True)
        assert detached.closed is True
        assert pool.checked_out() == 0
        assert pool._detached_holders == {}

        after_detached = pool.acquire()
        assert after_detached is not detached
        pool.release(after_detached)
        assert pool.checked_out() == 0
    finally:
        pool.close()


def test_sync_pool_import_defers_asyncio() -> None:
    """Importing and running sqlspec.driver._pool sync paths leaves asyncio unloaded."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, sqlspec.driver._pool as pool_mod; "
                "assert pool_mod._current_async_task() is None; "
                'assert "asyncio" not in sys.modules'
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_sync_task_pool_acquire_retries_when_close_advances_generation() -> None:
    """SyncTaskConnectionPool.acquire re-acquires from the new limiter when close advances _generation."""
    pool = _DirectTaskPool(max_size=1, acquire_timeout=1.0, use_permit_limiter=True)
    pool.acquire()
    acquired_from_waiter: list[_DummyConnection] = []
    errors: list[BaseException] = []
    waiter_started = threading.Event()
    old_limiter = pool._limiter
    assert old_limiter is not None

    class _SignalingLimiter:
        def __init__(self, inner: threading.BoundedSemaphore) -> None:
            self._inner = inner

        def acquire(self, timeout: float = -1) -> bool:
            waiter_started.set()
            return self._inner.acquire(timeout=timeout)

        def release(self) -> None:
            self._inner.release()

    pool._limiter = _SignalingLimiter(old_limiter)  # type: ignore[assignment]

    def _waiter() -> None:
        try:
            acquired_from_waiter.append(pool.acquire())
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=_waiter)
    thread.start()
    assert waiter_started.wait(timeout=2.0)
    time.sleep(0.02)
    pool.close()
    assert pool._limiter is not None
    old_limiter.release()
    thread.join(timeout=2.0)

    assert errors == []
    assert len(acquired_from_waiter) == 1
    waiter_holder = pool._holder_for_connection(acquired_from_waiter[0])
    assert waiter_holder is not None
    assert waiter_holder.has_permit is True
    assert waiter_holder.permit_limiter is pool._limiter
    assert waiter_holder.generation == pool._generation
    pool.release(acquired_from_waiter[0])
    pool.close()


@pytest.mark.parametrize("method", ["release", "discard"])
async def test_async_bounded_pool_release_and_discard_preserve_semaphore_during_close(method: str) -> None:
    """AsyncBoundedConnectionPool.release and discard wake blocked waiters even when close runs concurrently."""
    from sqlspec.driver._pool import AsyncBoundedConnectionPool

    close_started = asyncio.Event()
    allow_close = asyncio.Event()

    class _AsyncConn:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.closed = False

        async def rollback(self) -> None:
            return None

        async def close(self) -> None:
            self.closed = True

    class _SlowCloseAsyncPool(AsyncBoundedConnectionPool):
        def __init__(self) -> None:
            super().__init__({"database": "unit"}, adapter_name="unit_async", max_size=1, acquire_timeout=1.0)
            self.counter = 0

        async def new_connection(self) -> _AsyncConn:
            self.counter += 1
            return _AsyncConn(self.counter)

        async def _close_connection(self, connection: _AsyncConn, *, suppress_errors: bool = True) -> None:
            close_started.set()
            await allow_close.wait()
            await super()._close_connection(connection, suppress_errors=suppress_errors)

    pool = _SlowCloseAsyncPool()
    conn = await pool.acquire()
    waiter = asyncio.create_task(pool.acquire())
    await asyncio.sleep(0.01)
    await pool.close()
    finisher = asyncio.create_task(getattr(pool, method)(conn))
    await close_started.wait()
    assert pool._semaphore_instance is not None
    assert pool._in_flight_releases == 1
    allow_close.set()
    await finisher
    with pytest.raises(DatabaseConnectionError, match="closed"):
        await asyncio.wait_for(waiter, timeout=0.5)
    assert pool._semaphore_instance is None
    assert pool._in_flight_releases == 0


async def test_async_bounded_pool_checkout_evicts_when_health_check_raises() -> None:
    """AsyncBoundedConnectionPool._checkout evicts dead idle connections when _is_connection_alive raises."""
    from sqlspec.driver._pool import AsyncBoundedConnectionPool

    class _AsyncConn:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.closed = False
            self.ping_error: Exception | None = None

        async def rollback(self) -> None:
            return None

        async def close(self) -> None:
            self.closed = True

    class _HealthCheckAsyncPool(AsyncBoundedConnectionPool):
        def __init__(self) -> None:
            super().__init__(
                {"database": "unit"},
                adapter_name="unit_async",
                max_size=1,
                health_check_interval=0.0,
                recycle_seconds=0,
            )
            self.counter = 0

        async def new_connection(self) -> _AsyncConn:
            self.counter += 1
            return _AsyncConn(self.counter)

        async def _is_connection_alive(self, connection: _AsyncConn) -> bool:
            if connection.ping_error is not None:
                raise connection.ping_error
            return True

    pool = _HealthCheckAsyncPool()
    first = await pool.acquire()
    first.ping_error = OSError("socket dropped")
    await pool.release(first)
    await asyncio.sleep(0.01)

    replacement = await pool.acquire()
    assert replacement is not first
    assert first.closed is True
    assert replacement.idx == 2
    await pool.release(replacement)
    await pool.close()
