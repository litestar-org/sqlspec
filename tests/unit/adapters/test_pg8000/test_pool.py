"""Unit tests for sqlspec.adapters.pg8000.pool."""

import asyncio
import os
import threading
import time
from typing import Any, cast

import pg8000.dbapi
import pytest

from sqlspec.adapters.pg8000._typing import Pg8000InterfaceError
from sqlspec.adapters.pg8000.pool import Pg8000ConnectionPool
from sqlspec.exceptions import ConnectionTimeoutError, ImproperConfigurationError
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, FakePg8000Module


class _TaskPoolFakeConnection:
    """Minimal connection double matching test_task_keyed_sync_pools.FakeConnection."""

    autocommit_state = True

    def __init__(self) -> None:
        self.closed = False
        self.in_transaction = False
        self.rollbacks = 0

    def close(self) -> None:
        self.closed = True

    def rollback(self) -> None:
        if self.closed:
            msg = "rollback on a closed connection"
            raise RuntimeError(msg)
        self.rollbacks += 1
        self.in_transaction = False

    def get_autocommit(self) -> bool:
        return self.autocommit_state


@pytest.mark.parametrize("invalid_max_size", [0, -1, -10, True, False, 1.5, "2"])
def test_pool_rejects_invalid_max_size(invalid_max_size: Any) -> None:
    """Invalid max_size values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="max_size"):
        Pg8000ConnectionPool({"host": "localhost"}, max_size=invalid_max_size)


@pytest.mark.parametrize("invalid_timeout", [-0.01, -5, float("nan"), float("inf"), float("-inf"), True, False, "10"])
def test_pool_rejects_invalid_acquire_timeout(invalid_timeout: Any) -> None:
    """Invalid acquire_timeout values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="acquire_timeout"):
        Pg8000ConnectionPool({"host": "localhost"}, acquire_timeout=invalid_timeout)


@pytest.mark.parametrize(("max_size", "acquire_timeout"), [(None, 0.0), (1, 0), (4, 15.5)])
def test_pool_accepts_valid_bounds(max_size: int | None, acquire_timeout: float) -> None:
    """Valid max_size and acquire_timeout settings construct cleanly."""
    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=max_size, acquire_timeout=acquire_timeout)
    assert pool.size() == 0
    assert pool.checked_out() == 0


def test_new_connection_strips_pool_keys_and_applies_autocommit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pool-only keys are stripped before calling pg8000.dbapi.connect and autocommit is applied."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)

    params: dict[str, Any] = {
        "host": "db.internal",
        "port": 5432,
        "user": "app",
        "password": "test-token-placeholder",
        "database": "warehouse",
        "pool_recycle_seconds": 120,
        "health_check_interval": 10.0,
        "max_size": 4,
        "acquire_timeout": 5.0,
        "auth_token_provider": None,
        "connection_creator": None,
        "autocommit": True,
    }
    pool = Pg8000ConnectionPool(params)
    conn = cast("FakePg8000Connection", pool.new_connection())

    assert len(fake_dbapi.connect_calls) == 1
    assert fake_dbapi.connect_calls[0] == {
        "host": "db.internal",
        "port": 5432,
        "user": "app",
        "password": "test-token-placeholder",
        "database": "warehouse",
    }
    assert conn.autocommit is True
    assert pool.size() == 0


def test_new_connection_read_only_and_on_connection_create(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read-only mode executes SET SESSION CHARACTERISTICS and runs on_connection_create."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    seen: list[Any] = []

    pool = Pg8000ConnectionPool({"host": "localhost", "user": "app"}, read_only=True, on_connection_create=seen.append)
    conn = cast("FakePg8000Connection", pool.new_connection())

    assert len(seen) == 1
    assert seen[0] is conn
    assert [sql for sql, _, _ in conn.executed] == ["SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY"]
    assert conn.commit_calls == 1
    assert conn._in_transaction is False


def test_new_connection_initializer_takes_precedence_and_closes_on_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """connection_initializer overrides default read_only/hook setup and closes connection on error."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    events: list[str] = []

    def init_ok(connection: Any) -> None:
        events.append(f"init:{connection.autocommit}")

    pool = Pg8000ConnectionPool(
        {"host": "localhost", "user": "app"},
        read_only=True,
        on_connection_create=lambda _: events.append("hook"),
        connection_initializer=init_ok,
    )
    conn = cast("FakePg8000Connection", pool.new_connection())
    assert events == ["init:False"]
    assert conn.executed == []

    def init_fail(_connection: Any) -> None:
        msg = "initializer exploded"
        raise RuntimeError(msg)

    failing_pool = Pg8000ConnectionPool({"host": "localhost"}, connection_initializer=init_fail)
    with pytest.raises(RuntimeError, match="initializer exploded"):
        failing_pool.new_connection()
    assert fake_dbapi.connections[-1].closed is True


def test_thread_local_nested_acquire_and_multi_thread_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Same thread reuses 1 connection without deadlocking max_size=1; two threads get distinct handles."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=1, health_check_interval=3600.0)

    with pool.get_connection() as outer:
        assert pool.checked_out() == 1
        with pool.get_connection() as inner:
            assert inner is outer
            assert pool.checked_out() == 2
        assert pool.checked_out() == 1
    assert pool.checked_out() == 0
    assert pool.size() == 1

    unbounded = Pg8000ConnectionPool({"host": "localhost"}, health_check_interval=3600.0)
    barrier = threading.Barrier(2)
    seen: list[Any] = []
    lock = threading.Lock()

    def worker() -> None:
        with unbounded.get_connection() as conn:
            with lock:
                seen.append(conn)
            barrier.wait(timeout=5.0)

    threads = [threading.Thread(target=worker), threading.Thread(target=worker)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)

    assert len(seen) == 2
    assert seen[0] is not seen[1]
    unbounded.close()
    pool.close()


def test_max_size_timeout_and_permit_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """Second thread raises ConnectionTimeoutError while max_size=1 is held and succeeds after release."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=1, acquire_timeout=0.05, health_check_interval=3600.0)

    first_held = threading.Event()
    release_first = threading.Event()
    second_errors: list[BaseException] = []
    second_conns: list[Any] = []

    def holder_thread() -> None:
        with pool.get_connection():
            first_held.set()
            release_first.wait(timeout=5.0)

    def contender_thread() -> None:
        first_held.wait(timeout=5.0)
        try:
            with pool.get_connection() as conn:
                second_conns.append(conn)
        except BaseException as exc:
            second_errors.append(exc)

    t1 = threading.Thread(target=holder_thread)
    t2 = threading.Thread(target=contender_thread)
    t1.start()
    t2.start()
    t2.join(timeout=5.0)
    assert len(second_errors) == 1
    assert isinstance(second_errors[0], ConnectionTimeoutError)

    release_first.set()
    t1.join(timeout=5.0)

    with pool.get_connection() as conn:
        assert conn is not None
    assert pool.checked_out() == 0
    pool.close()


def test_acquire_releases_permit_when_connect_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """Failed connection creation does not leak a concurrency permit."""
    attempts = 0

    def flaky_connect(**kwargs: Any) -> FakePg8000Connection:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            msg = "transient connect failure"
            raise OSError(msg)
        return FakePg8000Connection(connect_kwargs=kwargs)

    monkeypatch.setattr(pg8000.dbapi, "connect", flaky_connect)
    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=1, acquire_timeout=0.05)

    with pytest.raises(OSError, match="transient connect failure"):
        pool.acquire()

    assert pool.checked_out() == 0
    with pool.get_connection() as conn:
        assert conn is not None
    assert pool.checked_out() == 0
    pool.close()


def test_fork_guard_resets_child_state_without_closing_parent_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """PID change clears inherited state without closing parent sockets and opens a fresh child connection."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    current_pid = os.getpid()
    monkeypatch.setattr(os, "getpid", lambda: current_pid)

    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=1, health_check_interval=3600.0)
    parent_conn = cast("FakePg8000Connection", pool.acquire())
    assert pool.size() == 1
    assert pool.checked_out() == 1

    monkeypatch.setattr(os, "getpid", lambda: current_pid + 1)
    assert pool.checked_out() == 0
    assert pool.size() == 0

    with pool.get_connection() as raw_child:
        child_conn = cast("FakePg8000Connection", raw_child)
        assert child_conn is not parent_conn
        assert parent_conn.closed is False
        assert parent_conn.close_calls == 0
        assert pool.size() == 1
        assert pool.checked_out() == 1

    pool.close()
    assert parent_conn.closed is False
    assert parent_conn.close_calls == 0
    assert child_conn.closed is True


@pytest.mark.parametrize("close_mode", ["usock_none", "explicit_close"])
def test_double_close_safety_across_release_discard_and_close(monkeypatch: pytest.MonkeyPatch, close_mode: str) -> None:
    """Closed handles never raise InterfaceError during release, discard, or pool.close and are replaced."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=1, health_check_interval=3600.0)

    conn1 = cast("FakePg8000Connection", pool.acquire())
    if close_mode == "usock_none":
        conn1._usock = None
    else:
        conn1.close()

    pool.release(cast("Any", conn1))
    assert pool.checked_out() == 0
    assert pool.size() == 0

    conn2 = cast("FakePg8000Connection", pool.acquire())
    assert conn2 is not conn1
    conn2._usock = None
    pool.discard(cast("Any", conn2))
    assert pool.checked_out() == 0
    assert pool.size() == 0

    conn3 = cast("FakePg8000Connection", pool.acquire())
    assert conn3 is not conn2
    conn3.close()
    pool.close()
    pool.close()
    assert pool.size() == 0

    with pool.get_connection() as reopened:
        assert reopened is not conn3
    pool.close()


@pytest.mark.parametrize("autocommit", [False, True])
def test_health_check_runs_select_1_and_rolls_back_when_not_autocommit(
    monkeypatch: pytest.MonkeyPatch, autocommit: bool
) -> None:
    """Idle connections past health_check_interval run SELECT 1 and roll back only when autocommit is False."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    clock = [1000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    pool = Pg8000ConnectionPool(
        {"host": "localhost", "autocommit": autocommit}, health_check_interval=10.0, recycle_seconds=3600
    )

    with pool.get_connection() as raw_first:
        first = cast("FakePg8000Connection", raw_first)
    rollbacks_before = first.rollback_calls

    clock[0] = 1020.0
    with pool.get_connection() as raw_second:
        second = cast("FakePg8000Connection", raw_second)
        assert second is first
        assert [sql for sql, _, _ in first.executed] == ["SELECT 1"]
        assert first.cursor_close_calls == 1
        assert first._in_transaction is False
        expected_rollbacks = rollbacks_before if autocommit else rollbacks_before + 1
        assert first.rollback_calls == expected_rollbacks

    pool.close()


def test_nested_acquire_does_not_health_check_or_rollback_active_checkout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nested acquire past health_check_interval reuses active handle without rolling back in-flight work."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    clock = [1000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    pool = Pg8000ConnectionPool({"host": "localhost"}, health_check_interval=5.0, recycle_seconds=10)
    with pool.get_connection() as raw_outer:
        outer = cast("FakePg8000Connection", raw_outer)
        outer._in_transaction = True
        clock[0] = 2000.0
        with pool.get_connection() as raw_inner:
            assert raw_inner is outer
            assert outer._in_transaction is True
            assert outer.executed == []
    pool.close()


def test_health_check_failure_and_recycle_age_replace_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Failed SELECT 1 health check and exceeded recycle_seconds both retire and replace the handle."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    clock = [1000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])

    pool = Pg8000ConnectionPool({"host": "localhost"}, health_check_interval=10.0, recycle_seconds=100)

    with pool.get_connection() as raw_first:
        first = cast("FakePg8000Connection", raw_first)

    first.queue_error(Pg8000InterfaceError("broken pipe"))
    clock[0] = 1020.0
    with pool.get_connection() as raw_second:
        second = cast("FakePg8000Connection", raw_second)
        assert second is not first
        assert first.closed is True

    clock[0] = 1200.0
    with pool.get_connection() as raw_third:
        third = cast("FakePg8000Connection", raw_third)
        assert third is not second
        assert second.closed is True

    pool.close()


def test_auth_token_provider_refreshes_password_per_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """auth_token_provider generates a fresh password for every new pg8000 connection."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    tokens = iter(["test-token-placeholder-1", "test-token-placeholder-2", "test-token-placeholder-3"])

    pool = Pg8000ConnectionPool({"host": "localhost", "user": "iam_user"}, auth_token_provider=lambda: next(tokens))

    c1 = cast("FakePg8000Connection", pool.new_connection())
    c2 = cast("FakePg8000Connection", pool.new_connection())
    assert c1.connect_kwargs["password"] == "test-token-placeholder-1"
    assert c2.connect_kwargs["password"] == "test-token-placeholder-2"

    created_via_factory: list[FakePg8000Connection] = []

    def custom_factory() -> Any:
        conn = FakePg8000Connection()
        created_via_factory.append(conn)
        return conn

    factory_pool = Pg8000ConnectionPool(
        {"host": "localhost"}, connection_factory=custom_factory, auth_token_provider=lambda: next(tokens)
    )
    c3 = factory_pool.new_connection()
    assert c3 is created_via_factory[0]
    assert next(tokens) == "test-token-placeholder-3"


def test_reset_session_on_release_runs_discard_all_and_reinitializes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Outermost release rolls back, runs DISCARD ALL under autocommit=True, restores autocommit, and re-initializes."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    init_calls: list[bool] = []
    autocommit_during_discard: list[bool] = []

    def track_execute(operation: str, _args: Any, _stream: Any) -> None:
        if operation == "DISCARD ALL":
            autocommit_during_discard.append(fake_dbapi.connections[0].autocommit)

    pool = Pg8000ConnectionPool(
        {"host": "localhost", "autocommit": False},
        reset_session_on_release=True,
        connection_initializer=lambda conn: init_calls.append(bool(conn.autocommit)),
        health_check_interval=3600.0,
    )

    with pool.get_connection() as raw_conn:
        conn = cast("FakePg8000Connection", raw_conn)
        conn.execute_handler = track_execute
        assert init_calls == [False]

    assert conn.rollback_calls == 1
    assert [sql for sql, _, _ in conn.executed] == ["DISCARD ALL"]
    assert autocommit_during_discard == [True]
    assert conn.autocommit is False
    assert init_calls == [False, False]
    assert conn.closed is False

    def fail_discard(operation: str, _args: Any, _stream: Any) -> Any:
        if operation == "DISCARD ALL":
            return RuntimeError("discard failed")
        return None

    with pool.get_connection() as raw_conn2:
        conn2 = cast("FakePg8000Connection", raw_conn2)
        assert conn2 is conn
        conn2.execute_handler = fail_discard

    assert conn.autocommit is False
    assert conn.closed is True
    assert pool.size() == 0
    pool.close()


def test_release_rollback_failure_retires_and_reraises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rollback failure on outermost release retires the handle, releases permit, and re-raises."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=1, health_check_interval=3600.0)

    conn = cast("FakePg8000Connection", pool.acquire())
    conn.raise_on_rollback = RuntimeError("rollback boom")

    with pytest.raises(RuntimeError, match="rollback boom"):
        pool.release(cast("Any", conn))

    assert conn.closed is True
    assert pool.checked_out() == 0
    assert pool.size() == 0

    with pool.get_connection() as replacement:
        assert replacement is not conn
    pool.close()


def test_discard_closes_checked_out_connection_and_releases_permit(monkeypatch: pytest.MonkeyPatch) -> None:
    """discard() detaches and closes the connection, adjusts checked_out, and frees the concurrency permit."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    pool = Pg8000ConnectionPool({"host": "localhost"}, max_size=1, acquire_timeout=0.05, health_check_interval=3600.0)

    with pool.get_connection() as raw_conn:
        conn = cast("FakePg8000Connection", raw_conn)
        assert pool.checked_out() == 1
        assert pool.size() == 1
        pool.discard(raw_conn)
        assert conn.closed is True
        assert pool.checked_out() == 0
        assert pool.size() == 0

    assert pool.checked_out() == 0
    pool.discard(cast("Any", conn))

    with pool.get_connection() as raw_fresh:
        fresh = cast("FakePg8000Connection", raw_fresh)
        assert fresh is not conn
        assert fresh.closed is False
    pool.close()


def test_dead_thread_connection_pruned_on_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connections bound to exited threads are closed and pruned when size() runs."""
    fake_dbapi = FakePg8000Module()
    monkeypatch.setattr(pg8000.dbapi, "connect", fake_dbapi.connect)
    pool = Pg8000ConnectionPool({"host": "localhost"}, health_check_interval=3600.0)
    captured: list[FakePg8000Connection] = []

    def worker() -> None:
        with pool.get_connection() as raw_conn:
            captured.append(cast("FakePg8000Connection", raw_conn))

    thread = threading.Thread(target=worker)
    thread.start()
    thread.join(timeout=5.0)

    assert len(captured) == 1
    assert pool.size() == 0
    assert captured[0].closed is True
    pool.close()


@pytest.mark.anyio
async def test_asyncio_task_parking_cap_and_in_transaction_retirement() -> None:
    """Finished task connections park up to 8 and reuse; in-transaction handles retire instead of parking."""
    created: list[FakePg8000Connection] = []

    def make_conn() -> FakePg8000Connection:
        conn = FakePg8000Connection(autocommit=True)
        created.append(conn)
        return conn

    pool = Pg8000ConnectionPool(
        {"host": "localhost"}, health_check_interval=3600.0, connection_factory=cast("Any", make_conn)
    )

    barrier = asyncio.Event()
    arrived = 0

    async def worker() -> None:
        nonlocal arrived
        with pool.get_connection():
            arrived += 1
            if arrived == 10:
                barrier.set()
            await barrier.wait()

    await asyncio.gather(*(asyncio.create_task(worker()) for _ in range(10)))
    await asyncio.sleep(0)

    assert len(created) == 10
    assert sum(not conn.closed for conn in created) == 8
    assert sum(conn.closed for conn in created) == 2

    reused: list[FakePg8000Connection] = []

    async def claim_and_dirty() -> None:
        with pool.get_connection() as raw_conn:
            reused.append(cast("FakePg8000Connection", raw_conn))
        reused[-1]._in_transaction = True

    await asyncio.create_task(claim_and_dirty())
    await asyncio.sleep(0)
    assert reused[0] in created
    assert reused[0].closed is True
    pool.close()


@pytest.mark.anyio
async def test_task_keyed_fake_connection_without_usock_compatibility(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pool works with FakeConnection doubles that omit _usock and expose get_autocommit()."""
    created: list[_TaskPoolFakeConnection] = []

    def make_conn(_self: Any) -> Any:
        conn = _TaskPoolFakeConnection()
        created.append(conn)
        return conn

    monkeypatch.setattr(Pg8000ConnectionPool, "new_connection", make_conn)
    monkeypatch.setattr(_TaskPoolFakeConnection, "autocommit_state", False)
    pool = Pg8000ConnectionPool({"host": "localhost"}, health_check_interval=3600.0)

    async def open_in_child() -> tuple[Any, Any]:
        lease = pool.get_connection()
        return lease, lease.__enter__()

    lease, conn = await asyncio.create_task(open_in_child())
    await asyncio.sleep(0)
    assert not conn.closed
    lease.__exit__(None, None, None)
    assert conn.rollbacks == 1
    assert not conn.closed

    async def reuse() -> Any:
        with pool.get_connection() as handle:
            return handle

    assert await asyncio.create_task(reuse()) is conn
    assert len(created) == 1
    pool.close()


@pytest.mark.anyio
async def test_parked_handle_outlives_finished_loop_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """Parked task handles are detached from loop threads and remain reusable after thread exit."""
    created: list[_TaskPoolFakeConnection] = []

    def make_conn(_self: Any) -> Any:
        conn = _TaskPoolFakeConnection()
        created.append(conn)
        return conn

    monkeypatch.setattr(Pg8000ConnectionPool, "new_connection", make_conn)
    pool = Pg8000ConnectionPool({"host": "localhost"}, health_check_interval=3600.0)

    async def use() -> None:
        with pool.get_connection():
            pass

    def run_loop() -> None:
        async def main() -> None:
            await asyncio.create_task(use())
            await asyncio.sleep(0)

        asyncio.run(main())

    thread = threading.Thread(target=run_loop)
    thread.start()
    thread.join(timeout=5.0)
    assert len(created) == 1
    assert pool.size() == 1
    assert not created[0].closed

    async def reuse() -> Any:
        with pool.get_connection() as handle:
            return handle

    assert await asyncio.create_task(reuse()) is created[0]
    assert not created[0].closed
    pool.close()


def test_reentrant_mid_lease_closed_connection_preserves_permit_accounting() -> None:
    """Nested acquire on a closed mid-lease connection returns it until outer release retires and frees permit."""
    created: list[FakePg8000Connection] = []

    def make_conn() -> FakePg8000Connection:
        conn = FakePg8000Connection(autocommit=True)
        created.append(conn)
        return conn

    pool = Pg8000ConnectionPool(
        {"host": "localhost"},
        max_size=1,
        acquire_timeout=0.05,
        health_check_interval=3600.0,
        connection_factory=cast("Any", make_conn),
    )

    outer = cast("FakePg8000Connection", pool.acquire())
    assert pool.checked_out() == 1
    outer.close()

    inner = cast("FakePg8000Connection", pool.acquire())
    assert inner is outer
    assert len(created) == 1
    assert pool.checked_out() == 2

    pool.release(cast("Any", inner))
    assert pool.checked_out() == 1
    assert pool.size() == 1

    pool.release(cast("Any", outer))
    assert outer.closed is True
    assert pool.checked_out() == 0
    assert pool.size() == 0

    replacement = cast("FakePg8000Connection", pool.acquire())
    assert replacement is not outer
    assert len(created) == 2
    pool.release(cast("Any", replacement))
    pool.close()


def test_replace_holder_clears_connection_before_create_failure() -> None:
    """Failed _create_connection during replacement leaves holder.connection as None and frees permit."""
    created: list[FakePg8000Connection] = []
    should_fail = False

    def make_conn() -> FakePg8000Connection:
        if should_fail:
            msg = "reconnect failed"
            raise OSError(msg)
        conn = FakePg8000Connection(autocommit=True)
        created.append(conn)
        return conn

    pool = Pg8000ConnectionPool(
        {"host": "localhost"},
        max_size=1,
        acquire_timeout=0.05,
        health_check_interval=3600.0,
        connection_factory=cast("Any", make_conn),
    )

    first = cast("FakePg8000Connection", pool.acquire())
    pool.release(cast("Any", first))
    first.close()
    should_fail = True

    with pytest.raises(OSError, match="reconnect failed"):
        pool.acquire()

    assert first.closed is True
    assert pool._current_holder().connection is None
    assert pool.size() == 0
    assert pool.checked_out() == 0

    should_fail = False
    second = cast("FakePg8000Connection", pool.acquire())
    assert second is not first
    assert len(created) == 2
    pool.release(cast("Any", second))
    pool.close()
