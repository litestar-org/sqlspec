"""Pydrda tenant strategies set, verify, and restore session global variables."""

import asyncio
from inspect import isawaitable
from typing import Any

import drda
import pytest

from sqlspec.adapters.pydrda import tenant as pydrda_tenant
from sqlspec.adapters.pydrda.pool import _is_sync_connection_open
from sqlspec.adapters.pydrda.tenant import (
    DEFAULT_PYDRDA_TENANT_VARIABLE,
    PydrdaAsyncGlobalVariableStrategy,
    PydrdaAsyncTenantLease,
    PydrdaSyncGlobalVariableStrategy,
    PydrdaSyncTenantLease,
    validate_global_variable,
)
from sqlspec.core.tenant import TenantLeaseState
from sqlspec.exceptions import ImproperConfigurationError, TenantCleanupError, TenantContextError
from sqlspec.utils.tenant import TenantContext, TenantContextPayload
from tests.unit.adapters.test_pydrda._fakes import FakeSocket

pytestmark = pytest.mark.anyio


class GlobalVariableSession:
    """Model Db2 DRDA session global variables at the cursor boundary."""

    def __init__(
        self, asynchronous: bool, values: dict[str, str | None] | None = None, *, sync_cursor_factory: bool = False
    ) -> None:
        self.asynchronous = asynchronous
        self.sync_cursor_factory = sync_cursor_factory
        self.values: dict[str, str | None] = dict(values or {})
        self.statements: list[tuple[str, tuple[Any, ...]]] = []
        self.corrupt = False
        self.fail = False
        self.rollback_fail = False
        self.use_custom_row = False
        self.custom_row: Any = None
        self.closed = 0
        self.rollbacks = 0
        self.cursor_closes = 0
        self._row: tuple[str | None, ...] | None = None

    def close(self) -> None:
        self.closed += 1

    def rollback(self) -> Any:
        def _do_rollback() -> None:
            if self.rollback_fail:
                msg = "rollback failed"
                raise RuntimeError(msg)
            self.rollbacks += 1

        if self.asynchronous:

            async def _async_rollback() -> None:
                _do_rollback()

            return _async_rollback()
        _do_rollback()
        return None

    def _execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.statements.append((sql, tuple(params)))
        if self.fail:
            msg = "driver failure"
            raise RuntimeError(msg)
        if sql.startswith("SET "):
            target = sql[4:].split(" = ")[0].strip("()")
            names = [part.strip() for part in target.split(",")]
            updates = {
                name: ("corrupted" if self.corrupt else value) for name, value in zip(names, params, strict=True)
            }
            self.values.update(updates)
            return
        columns = sql[len("SELECT ") : sql.index(" FROM SYSIBM.SYSDUMMY1")].split(", ")
        self._row = tuple(self.values.get(column) for column in columns)

    def _fetchone(self) -> Any:
        if self.use_custom_row:
            return self.custom_row
        return self._row

    def cursor(self) -> Any:
        session = self

        class SyncCursor:
            def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
                session._execute(sql, params)

            def fetchone(self) -> Any:
                return session._fetchone()

            def close(self) -> None:
                session.cursor_closes += 1

        class AsyncCursor:
            async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
                session._execute(sql, params)

            async def fetchone(self) -> Any:
                return session._fetchone()

            async def close(self) -> None:
                session.cursor_closes += 1

        if self.asynchronous:
            if self.sync_cursor_factory:
                return AsyncCursor()

            async def open_cursor() -> AsyncCursor:
                return AsyncCursor()

            return open_cursor()
        return SyncCursor()


class FakeSyncPool:
    """Minimal synchronous pool stand-in exposing new_connection."""

    def __init__(self, session: GlobalVariableSession) -> None:
        self.session = session
        self.created = 0

    def new_connection(self) -> GlobalVariableSession:
        self.created += 1
        return self.session


class FakeSyncConfig:
    """Minimal synchronous config stand-in exposing provide_pool."""

    def __init__(self, pool: FakeSyncPool) -> None:
        self.pool = pool

    def provide_pool(self) -> FakeSyncPool:
        return self.pool


class FakeAsyncPool:
    """Minimal asynchronous pool stand-in tracking acquire, release, and discard."""

    def __init__(self, session: GlobalVariableSession) -> None:
        self.session = session
        self.acquired: list[GlobalVariableSession] = []
        self.released: list[GlobalVariableSession] = []
        self.discarded: list[GlobalVariableSession] = []

    async def acquire(self) -> GlobalVariableSession:
        self.acquired.append(self.session)
        return self.session

    async def release(self, connection: GlobalVariableSession) -> None:
        self.released.append(connection)

    async def discard(self, connection: GlobalVariableSession) -> None:
        self.discarded.append(connection)


class FakeAsyncConfig:
    """Minimal asynchronous config stand-in exposing async provide_pool."""

    def __init__(self, pool: FakeAsyncPool) -> None:
        self.pool = pool

    async def provide_pool(self) -> FakeAsyncPool:
        return self.pool


async def _invoke(function: Any, *args: Any) -> Any:
    result = function(*args)
    return await result if isawaitable(result) else result


def test_module_exports_and_default_variable() -> None:
    assert DEFAULT_PYDRDA_TENANT_VARIABLE == "APP.CURRENT_TENANT_ID"
    assert pydrda_tenant.__all__ == (
        "DEFAULT_PYDRDA_TENANT_VARIABLE",
        "PydrdaAsyncGlobalVariableStrategy",
        "PydrdaAsyncTenantLease",
        "PydrdaSyncGlobalVariableStrategy",
        "PydrdaSyncTenantLease",
        "validate_global_variable",
    )


@pytest.mark.parametrize(
    ("raw_name", "expected"),
    [
        ("app.current_tenant_id", "APP.CURRENT_TENANT_ID"),
        ("APP.CURRENT_TENANT_ID", "APP.CURRENT_TENANT_ID"),
        ("schema_1.var_2", "SCHEMA_1.VAR_2"),
        (f"{'a' * 128}.{'b' * 128}", f"{'A' * 128}.{'B' * 128}"),
    ],
)
def test_validate_global_variable_valid(raw_name: str, expected: str) -> None:
    assert validate_global_variable(raw_name) == expected


@pytest.mark.parametrize(
    "invalid_name",
    [
        "bad",
        "1schema.var",
        "schema.1var",
        "schema.var; DROP TABLE users",
        "",
        "a.b.c",
        123,
        None,
        f"{'a' * 129}.var",
        f"schema.{'b' * 129}",
    ],
)
def test_validate_global_variable_invalid(invalid_name: object) -> None:
    with pytest.raises(ImproperConfigurationError):
        validate_global_variable(invalid_name)


@pytest.mark.parametrize(
    ("strategy_cls", "kwargs"),
    [
        (PydrdaSyncGlobalVariableStrategy, {"tenant_variable": "bad"}),
        (PydrdaAsyncGlobalVariableStrategy, {"tenant_variable": "1schema.var"}),
        (PydrdaSyncGlobalVariableStrategy, {"variable_keys": {"": "app.role"}}),
        (PydrdaAsyncGlobalVariableStrategy, {"variable_keys": {123: "app.role"}}),
        (PydrdaSyncGlobalVariableStrategy, {"variable_keys": {"role": "bad"}}),
        (PydrdaSyncGlobalVariableStrategy, {"variable_keys": {"dup": "app.current_tenant_id"}}),
        (PydrdaAsyncGlobalVariableStrategy, {"variable_keys": {"a": "app.role", "b": "APP.ROLE"}}),
    ],
)
def test_strategy_rejects_invalid_or_duplicate_configuration(strategy_cls: type[Any], kwargs: dict[str, Any]) -> None:
    with pytest.raises(ImproperConfigurationError):
        strategy_cls(**kwargs)


@pytest.mark.parametrize(("asynchronous", "sync_cursor_factory"), [(False, False), (True, False), (True, True)])
async def test_checkout_and_checkin_single_variable(asynchronous: bool, sync_cursor_factory: bool) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(
        asynchronous, values={"APP.CURRENT_TENANT_ID": "prior-tenant"}, sync_cursor_factory=sync_cursor_factory
    )
    payload = TenantContextPayload(tenant_id="tenant-a")

    state = await _invoke(strategy.checkout, session, payload)

    assert state.payload == payload
    assert state.baseline == {"APP.CURRENT_TENANT_ID": "prior-tenant"}
    assert session.values == {"APP.CURRENT_TENANT_ID": "tenant-a"}
    assert session.statements == [
        ("SELECT APP.CURRENT_TENANT_ID FROM SYSIBM.SYSDUMMY1", ()),
        ("SET APP.CURRENT_TENANT_ID = ?", ("tenant-a",)),
        ("SELECT APP.CURRENT_TENANT_ID FROM SYSIBM.SYSDUMMY1", ()),
    ]
    assert session.rollbacks == 0
    assert session.cursor_closes == 1

    await _invoke(strategy.checkin, session, state)

    assert session.values == {"APP.CURRENT_TENANT_ID": "prior-tenant"}
    assert session.statements[3:] == [
        ("SET APP.CURRENT_TENANT_ID = ?", ("prior-tenant",)),
        ("SELECT APP.CURRENT_TENANT_ID FROM SYSIBM.SYSDUMMY1", ()),
    ]
    assert session.rollbacks == 1
    assert session.cursor_closes == 2


@pytest.mark.parametrize(("asynchronous", "sync_cursor_factory"), [(False, False), (True, False), (True, True)])
async def test_checkout_and_checkin_multiple_variables(asynchronous: bool, sync_cursor_factory: bool) -> None:
    variable_keys = {"role": "app.current_role", "region": "app.current_region"}
    strategy: Any = (
        PydrdaAsyncGlobalVariableStrategy(variable_keys=variable_keys)
        if asynchronous
        else PydrdaSyncGlobalVariableStrategy(variable_keys=variable_keys)
    )
    session = GlobalVariableSession(
        asynchronous,
        values={"APP.CURRENT_TENANT_ID": None, "APP.CURRENT_REGION": "eu", "APP.CURRENT_ROLE": None},
        sync_cursor_factory=sync_cursor_factory,
    )
    payload = TenantContextPayload(tenant_id="tenant-a", variables={"role": "analyst", "region": "us"})

    state = await _invoke(strategy.checkout, session, payload)

    assert state.baseline == {"APP.CURRENT_TENANT_ID": None, "APP.CURRENT_REGION": "eu", "APP.CURRENT_ROLE": None}
    assert session.values == {
        "APP.CURRENT_TENANT_ID": "tenant-a",
        "APP.CURRENT_REGION": "us",
        "APP.CURRENT_ROLE": "analyst",
    }
    assert session.statements == [
        ("SELECT APP.CURRENT_TENANT_ID, APP.CURRENT_REGION, APP.CURRENT_ROLE FROM SYSIBM.SYSDUMMY1", ()),
        (
            "SET (APP.CURRENT_TENANT_ID, APP.CURRENT_REGION, APP.CURRENT_ROLE) = (?, ?, ?)",
            ("tenant-a", "us", "analyst"),
        ),
        ("SELECT APP.CURRENT_TENANT_ID, APP.CURRENT_REGION, APP.CURRENT_ROLE FROM SYSIBM.SYSDUMMY1", ()),
    ]

    await _invoke(strategy.checkin, session, state)

    assert session.values == {"APP.CURRENT_TENANT_ID": None, "APP.CURRENT_REGION": "eu", "APP.CURRENT_ROLE": None}
    assert session.statements[3:] == [
        ("SET (APP.CURRENT_TENANT_ID, APP.CURRENT_REGION, APP.CURRENT_ROLE) = (?, ?, ?)", (None, "eu", None)),
        ("SELECT APP.CURRENT_TENANT_ID, APP.CURRENT_REGION, APP.CURRENT_ROLE FROM SYSIBM.SYSDUMMY1", ()),
    ]
    assert session.rollbacks == 1


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_checkout_rejects_unmapped_payload_variable(asynchronous: bool) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(asynchronous)
    payload = TenantContextPayload(tenant_id="tenant-a", variables={"unknown": "value"})

    with pytest.raises(TenantContextError, match="without a"):
        await _invoke(strategy.checkout, session, payload)
    assert session.statements == []


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_checkin_noop_when_baseline_empty(asynchronous: bool) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(asynchronous)
    state = TenantLeaseState(TenantContextPayload(tenant_id="tenant-a"), {})

    await _invoke(strategy.checkin, session, state)

    assert session.statements == []
    assert session.rollbacks == 0


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_corrupt_readback_on_checkout_raises_tenant_context_error(asynchronous: bool) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(asynchronous)
    session.corrupt = True
    payload = TenantContextPayload(tenant_id="tenant-a")

    with pytest.raises(TenantContextError, match="verification failed"):
        await _invoke(strategy.checkout, session, payload)
    assert session.cursor_closes == 1


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_corrupt_readback_on_checkin_raises_tenant_cleanup_error(asynchronous: bool) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(asynchronous, values={"APP.CURRENT_TENANT_ID": "prior"})
    state = await _invoke(strategy.checkout, session, TenantContextPayload(tenant_id="tenant-a"))
    session.corrupt = True

    with pytest.raises(TenantCleanupError, match="restore verification failed"):
        await _invoke(strategy.checkin, session, state)
    assert session.rollbacks == 0
    assert session.cursor_closes == 2


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_driver_error_on_checkout_and_checkin_chains_cause(asynchronous: bool) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(asynchronous)
    session.fail = True

    with pytest.raises(TenantContextError) as checkout_exc:
        await _invoke(strategy.checkout, session, TenantContextPayload(tenant_id="tenant-a"))
    assert isinstance(checkout_exc.value.__cause__, RuntimeError)
    assert session.cursor_closes == 1

    state = TenantLeaseState(TenantContextPayload(tenant_id="tenant-a"), {"APP.CURRENT_TENANT_ID": None})
    with pytest.raises(TenantCleanupError) as checkin_exc:
        await _invoke(strategy.checkin, session, state)
    assert isinstance(checkin_exc.value.__cause__, RuntimeError)
    assert session.cursor_closes == 2


@pytest.mark.parametrize(
    ("asynchronous", "bad_row"),
    [(False, None), (False, ("a", "b")), (False, (123,)), (True, None), (True, ("a", "b")), (True, (123,))],
)
async def test_unexpected_row_on_checkout_raises_tenant_context_error(asynchronous: bool, bad_row: Any) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(asynchronous)
    session.use_custom_row = True
    session.custom_row = bad_row

    with pytest.raises(TenantContextError) as exc_info:
        await _invoke(strategy.checkout, session, TenantContextPayload(tenant_id="tenant-a"))
    assert isinstance(exc_info.value.__cause__, ValueError)


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_rollback_failure_on_checkin_raises_tenant_cleanup_error_with_cause(asynchronous: bool) -> None:
    strategy: Any = PydrdaAsyncGlobalVariableStrategy() if asynchronous else PydrdaSyncGlobalVariableStrategy()
    session = GlobalVariableSession(asynchronous, values={"APP.CURRENT_TENANT_ID": "prior"})
    state = await _invoke(strategy.checkout, session, TenantContextPayload(tenant_id="tenant-a"))
    session.rollback_fail = True

    with pytest.raises(TenantCleanupError, match="verification unit of work") as exc_info:
        await _invoke(strategy.checkin, session, state)
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert str(exc_info.value.__cause__) == "rollback failed"


def test_sync_tenant_lease_normal_lifecycle() -> None:
    session = GlobalVariableSession(asynchronous=False, values={"APP.CURRENT_TENANT_ID": None})
    pool = FakeSyncPool(session)
    config = FakeSyncConfig(pool)
    strategy = PydrdaSyncGlobalVariableStrategy()
    lease = PydrdaSyncTenantLease(config, strategy)

    with TenantContext.bind(TenantContextPayload(tenant_id="tenant-sync")):
        connection = lease.acquire()
        assert connection is session
        assert session.values["APP.CURRENT_TENANT_ID"] == "tenant-sync"
        lease.release()

    assert pool.created == 1
    assert session.values["APP.CURRENT_TENANT_ID"] is None
    assert session.rollbacks == 2
    assert session.closed == 1


@pytest.mark.parametrize("failure_mode", ["corrupt", "rollback_fail"])
def test_sync_tenant_lease_fail_closed_closes_connection(failure_mode: str) -> None:
    session = GlobalVariableSession(asynchronous=False, values={"APP.CURRENT_TENANT_ID": None})
    pool = FakeSyncPool(session)
    config = FakeSyncConfig(pool)
    strategy = PydrdaSyncGlobalVariableStrategy()
    lease = PydrdaSyncTenantLease(config, strategy)

    with TenantContext.bind(TenantContextPayload(tenant_id="tenant-sync")):
        connection = lease.acquire()
        assert connection is session
        setattr(session, failure_mode, True)
        with pytest.raises(TenantCleanupError):
            lease.release()

    assert session.closed == 1


async def test_async_tenant_lease_normal_lifecycle() -> None:
    session = GlobalVariableSession(asynchronous=True, values={"APP.CURRENT_TENANT_ID": None})
    pool = FakeAsyncPool(session)
    config = FakeAsyncConfig(pool)
    strategy = PydrdaAsyncGlobalVariableStrategy()
    lease = PydrdaAsyncTenantLease(config, strategy)

    with TenantContext.bind(TenantContextPayload(tenant_id="tenant-async")):
        connection = await lease.acquire()
        assert connection is session
        assert session.values["APP.CURRENT_TENANT_ID"] == "tenant-async"
        await lease.release()

    assert pool.acquired == [session]
    assert pool.released == [session]
    assert pool.discarded == []
    assert session.values["APP.CURRENT_TENANT_ID"] is None
    assert session.rollbacks == 2


@pytest.mark.parametrize("failure_mode", ["corrupt", "rollback_fail"])
async def test_async_tenant_lease_fail_closed_discards_connection(failure_mode: str) -> None:
    session = GlobalVariableSession(asynchronous=True, values={"APP.CURRENT_TENANT_ID": None})
    pool = FakeAsyncPool(session)
    config = FakeAsyncConfig(pool)
    strategy = PydrdaAsyncGlobalVariableStrategy()
    lease = PydrdaAsyncTenantLease(config, strategy)

    with TenantContext.bind(TenantContextPayload(tenant_id="tenant-async")):
        connection = await lease.acquire()
        assert connection is session
        setattr(session, failure_mode, True)
        with pytest.raises(TenantCleanupError):
            await lease.release()

    assert pool.acquired == [session]
    assert pool.released == []
    assert pool.discarded == [session]


@pytest.mark.parametrize("phase", ["checkout", "checkin"])
@pytest.mark.parametrize("primary_kind", ["cancelled", "drda_error"])
async def test_async_strategy_preserves_primary_error_when_cursor_close_raises(phase: str, primary_kind: str) -> None:
    """Primary ``CancelledError`` and ``drda.Error`` are not masked when ``cursor.close()`` also raises."""
    primary_exc: BaseException = (
        asyncio.CancelledError() if primary_kind == "cancelled" else drda.OperationalError("08003:Lost connection")
    )

    class _DualFailingAsyncCursor:
        def __init__(self) -> None:
            self.closed = False

        async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
            del sql, params
            raise primary_exc

        async def fetchone(self) -> Any:
            return None

        async def close(self) -> None:
            self.closed = True
            msg = "secondary close failure"
            raise RuntimeError(msg)

    class _DualFailingAsyncConn:
        def __init__(self) -> None:
            self.last_cursor: _DualFailingAsyncCursor | None = None

        def cursor(self) -> _DualFailingAsyncCursor:
            self.last_cursor = _DualFailingAsyncCursor()
            return self.last_cursor

    strategy = PydrdaAsyncGlobalVariableStrategy()
    conn = _DualFailingAsyncConn()
    payload = TenantContextPayload(tenant_id="tenant-a")
    state = TenantLeaseState(payload, {"APP.CURRENT_TENANT_ID": "prior"})

    if primary_kind == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            if phase == "checkout":
                await strategy.checkout(conn, payload)
            else:
                await strategy.checkin(conn, state)
    else:
        expected_wrapper = TenantContextError if phase == "checkout" else TenantCleanupError
        with pytest.raises(expected_wrapper) as exc_info:
            if phase == "checkout":
                await strategy.checkout(conn, payload)
            else:
                await strategy.checkin(conn, state)
        assert exc_info.value.__cause__ is primary_exc

    assert conn.last_cursor is not None
    assert conn.last_cursor.closed is True


def test_sync_tenant_lease_forces_socket_close_when_connection_close_raises() -> None:
    """``PydrdaSyncTenantLease`` closes ``connection.sock`` even if ``connection.close()`` raises."""

    class _BrokenCloseSession(GlobalVariableSession):
        def __init__(self) -> None:
            super().__init__(asynchronous=False, values={"APP.CURRENT_TENANT_ID": None})
            self.sock = FakeSocket(fd=11)

        def is_connect(self) -> bool:
            return bool(self.sock)

        def close(self) -> None:
            self.closed += 1
            msg = "RDBRLLBCK send failed"
            raise BrokenPipeError(msg)

    release_session = _BrokenCloseSession()
    lease = PydrdaSyncTenantLease(FakeSyncConfig(FakeSyncPool(release_session)), PydrdaSyncGlobalVariableStrategy())
    with TenantContext.bind(TenantContextPayload(tenant_id="tenant-sync")):
        lease.acquire()
        assert _is_sync_connection_open(release_session) is True
        lease.release()
    assert release_session.sock.closed is True
    assert _is_sync_connection_open(release_session) is False

    invalidate_session = _BrokenCloseSession()
    invalidate_lease = PydrdaSyncTenantLease(
        FakeSyncConfig(FakeSyncPool(invalidate_session)), PydrdaSyncGlobalVariableStrategy()
    )
    with TenantContext.bind(TenantContextPayload(tenant_id="tenant-sync")):
        invalidate_lease.acquire()
        invalidate_session.corrupt = True
        with pytest.raises(TenantCleanupError):
            invalidate_lease.release()
    assert invalidate_session.sock.closed is True
    assert _is_sync_connection_open(invalidate_session) is False
