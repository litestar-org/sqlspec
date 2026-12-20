"""Unit tests for test_sync_tenant_lease."""

from collections.abc import Awaitable, Callable
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from sqlspec.core.tenant import TenantLeaseState
from sqlspec.driver import AsyncTenantLease, SyncTenantLease
from sqlspec.exceptions import TenantCleanupError, TenantContextError
from sqlspec.utils.tenant import TenantContext, TenantContextPayload


def test_sync_tenant_missing_before_acquisition() -> None:
    calls: list[str] = []
    lease, _ = make_sync_lease(calls)
    token = TenantContext.set(None)
    try:
        with pytest.raises(TenantContextError):
            lease.acquire()
    finally:
        TenantContext.reset(token)
    assert calls == []


@pytest.mark.parametrize("bypass", [False, True])
def test_sync_tenant_captured_scope_and_double_release(bypass: bool) -> None:
    calls: list[str] = []
    lease, connection = make_sync_lease(calls)
    with TenantContext.bypass() if bypass else TenantContext.scope("a"):
        assert lease.acquire() is connection
    with TenantContext.scope("b"):
        lease.release(connection)
        lease.release(connection)
    assert calls == (
        ["acquire", "finish:None", "release"]
        if bypass
        else ["acquire", "checkout:a", "finish:None", "checkin:a", "release"]
    )


@pytest.mark.parametrize("failure", ["finish:None", "checkin:a", "release"])
@pytest.mark.parametrize("body", [False, True])
def test_sync_tenant_cleanup_failure(failure: str, body: bool) -> None:
    calls: list[str] = []
    cause = RuntimeError("cleanup")
    lease, _ = make_sync_lease(calls, {failure: cause})
    with TenantContext.scope("a"):
        lease.acquire()
    body_error = ValueError("body") if body else None
    if body:
        lease.release(exc_val=body_error)
        assert body_error is not None
        assert len(body_error.__notes__) == 1
    else:
        with pytest.raises(TenantCleanupError) as raised:
            lease.release()
        assert raised.value.__cause__ is cause
    expected = ["acquire", "checkout:a", "finish:None"]
    if failure != "finish:None":
        expected.append("checkin:a")
    if failure == "release":
        expected.append("release")
    assert calls == [*expected, "invalidate"]
    lease.release()
    assert calls == [*expected, "invalidate"]


@pytest.mark.parametrize("error", [RuntimeError("setup"), KeyboardInterrupt()])
def test_sync_tenant_checkout_failure_preserves_error(error: BaseException) -> None:
    calls: list[str] = []
    lease, _ = make_sync_lease(calls, {"checkout:a": error, "invalidate": RuntimeError("drop")})
    with TenantContext.scope("a"), pytest.raises(type(error)) as raised:
        lease.acquire()
    assert raised.value is error
    assert "invalidation" in error.__notes__[0]
    assert calls == ["acquire", "checkout:a", "invalidate"]


def test_sync_tenant_invalidation_failure_is_not_released() -> None:
    calls: list[str] = []
    lease, _ = make_sync_lease(calls, {"checkin:a": ValueError("reset"), "invalidate": RuntimeError("drop")})
    with TenantContext.scope("a"):
        lease.acquire()
    with pytest.raises(TenantCleanupError) as raised:
        lease.release()
    assert "invalidation" in raised.value.__notes__[0]
    assert calls[-2:] == ["checkin:a", "invalidate"]


@pytest.mark.parametrize("failure", ["acquire", "finish:None"])
def test_sync_tenant_bypass_failures(failure: str) -> None:
    calls: list[str] = []
    cause = RuntimeError("failure")
    lease, _ = make_sync_lease(calls, {failure: cause})
    with TenantContext.bypass():
        if failure == "acquire":
            with pytest.raises(RuntimeError) as raised:
                lease.acquire()
            assert raised.value is cause
            assert calls == ["acquire"]
        else:
            lease.acquire()
            with pytest.raises(TenantCleanupError):
                lease.release()
            assert calls == ["acquire", "finish:None", "invalidate"]


if TYPE_CHECKING:
    from sqlspec.core.tenant import AsyncTenantStrategy, SyncTenantStrategy


class CallbackSyncLease(SyncTenantLease):
    """Route lease hooks to recording callables."""

    __slots__ = ("_on_acquire", "_on_finish", "_on_invalidate", "_on_release")

    def __init__(
        self,
        strategy: "SyncTenantStrategy",
        *,
        acquire: Callable[[], Any],
        release: Callable[[Any], None],
        invalidate: Callable[[Any], None],
        finish_transaction: Callable[[Any, type[BaseException] | None], None],
    ) -> None:
        super().__init__(strategy)
        self._on_acquire, self._on_release = acquire, release
        self._on_invalidate, self._on_finish = invalidate, finish_transaction

    def _acquire(self) -> Any:
        return self._on_acquire()

    def _release(self, connection: Any) -> None:
        self._on_release(connection)

    def _invalidate(self, connection: Any) -> None:
        self._on_invalidate(connection)

    def _finish_transaction(self, connection: Any, exc_type: type[BaseException] | None) -> None:
        self._on_finish(connection, exc_type)


class CallbackAsyncLease(AsyncTenantLease):
    """Route asynchronous lease hooks to recording callables."""

    __slots__ = ("_on_acquire", "_on_finish", "_on_invalidate", "_on_release")

    def __init__(
        self,
        strategy: "AsyncTenantStrategy",
        *,
        acquire: Callable[[], Awaitable[Any]],
        release: Callable[[Any], Awaitable[None]],
        invalidate: Callable[[Any], Awaitable[None]],
        finish_transaction: Callable[[Any, type[BaseException] | None], Awaitable[None]],
        cleanup_timeout: float = 5.0,
    ) -> None:
        super().__init__(strategy, cleanup_timeout=cleanup_timeout)
        self._on_acquire, self._on_release = acquire, release
        self._on_invalidate, self._on_finish = invalidate, finish_transaction

    async def _acquire(self) -> Any:
        return await self._on_acquire()

    async def _release(self, connection: Any) -> None:
        await self._on_release(connection)

    async def _invalidate(self, connection: Any) -> None:
        await self._on_invalidate(connection)

    async def _finish_transaction(self, connection: Any, exc_type: type[BaseException] | None) -> None:
        await self._on_finish(connection, exc_type)


def make_recording_lease(
    calls: list[str],
    *,
    asynchronous: bool,
    failures: dict[str, BaseException] | None = None,
    hooks: dict[str, Callable[[], Awaitable[None]]] | None = None,
    timeout: float = 1,
) -> tuple[SyncTenantLease | AsyncTenantLease, object]:
    errors, actions = failures or {}, hooks or {}
    connection = object()

    def record(name: str) -> None:
        calls.append(name)
        if name in errors:
            raise errors[name]

    async def async_record(name: str) -> None:
        calls.append(name)
        if name in actions:
            await actions[name]()
        if name in errors:
            raise errors[name]

    def baseline(conn: object) -> dict[str, str]:
        assert conn is connection
        return {"original": "x"}

    def validate_state(conn: object, state: TenantLeaseState) -> None:
        assert conn is connection
        assert state.baseline == {"original": "x"}

    def acquire() -> object:
        record("acquire")
        return connection

    def checkout(conn: object, payload: TenantContextPayload) -> dict[str, str]:
        record(f"checkout:{payload.tenant_id}")
        return baseline(conn)

    def checkin(conn: object, state: TenantLeaseState) -> None:
        validate_state(conn, state)
        record(f"checkin:{state.payload.tenant_id}")

    async def async_acquire() -> object:
        await async_record("acquire")
        return connection

    async def async_checkout(conn: object, payload: TenantContextPayload) -> dict[str, str]:
        await async_record(f"checkout:{payload.tenant_id}")
        return baseline(conn)

    async def async_checkin(conn: object, state: TenantLeaseState) -> None:
        validate_state(conn, state)
        await async_record(f"checkin:{state.payload.tenant_id}")

    def finish_name(exc_type: type[BaseException] | None) -> str:
        return f"finish:{None if exc_type is None else exc_type.__name__}"

    if asynchronous:
        return CallbackAsyncLease(
            cast("AsyncTenantStrategy", SimpleNamespace(checkout=async_checkout, checkin=async_checkin)),
            acquire=async_acquire,
            release=lambda conn: async_record("release"),
            invalidate=lambda conn: async_record("invalidate"),
            finish_transaction=lambda conn, exc_type: async_record(finish_name(exc_type)),
            cleanup_timeout=timeout,
        ), connection
    return CallbackSyncLease(
        cast("SyncTenantStrategy", SimpleNamespace(checkout=checkout, checkin=checkin)),
        acquire=acquire,
        release=lambda conn: record("release"),
        invalidate=lambda conn: record("invalidate"),
        finish_transaction=lambda conn, exc_type: record(finish_name(exc_type)),
    ), connection


def make_sync_lease(
    calls: list[str], failures: dict[str, BaseException] | None = None
) -> tuple[SyncTenantLease, object]:
    lease, connection = make_recording_lease(calls, asynchronous=False, failures=failures)
    return cast("SyncTenantLease", lease), connection


def make_async_lease(
    calls: list[str],
    *,
    failures: dict[str, BaseException] | None = None,
    hooks: dict[str, Callable[[], Awaitable[None]]] | None = None,
    timeout: float = 1,
) -> tuple[AsyncTenantLease, object]:
    lease, connection = make_recording_lease(calls, asynchronous=True, failures=failures, hooks=hooks, timeout=timeout)
    return cast("AsyncTenantLease", lease), connection


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_tenant_lease_double_acquire_keeps_existing_connection(asynchronous: bool) -> None:
    calls: list[str] = []
    lease, _ = make_recording_lease(calls, asynchronous=asynchronous)
    with TenantContext.scope("a"):
        if isinstance(lease, AsyncTenantLease):
            await lease.acquire()
            with pytest.raises(TenantContextError, match="already owns"):
                await lease.acquire()
            await lease.release(exc_type=ValueError)
        else:
            lease.acquire()
            with pytest.raises(TenantContextError, match="already owns"):
                lease.acquire()
            lease.release(exc_type=ValueError)
    assert calls == ["acquire", "checkout:a", "finish:ValueError", "checkin:a", "release"]


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_tenant_lease_normalizes_strategy_state_to_captured_payload(asynchronous: bool) -> None:
    connection = object()
    checked_in: list[TenantLeaseState] = []
    returned = TenantLeaseState(TenantContextPayload("other"), {"key": "original"})

    async def async_value(value: Any) -> Any:
        return value

    async def async_checkin(conn: object, state: TenantLeaseState) -> None:
        checked_in.append(state)

    if asynchronous:
        lease: SyncTenantLease | AsyncTenantLease = CallbackAsyncLease(
            cast(
                "AsyncTenantStrategy",
                SimpleNamespace(checkout=lambda conn, payload: async_value(returned), checkin=async_checkin),
            ),
            acquire=lambda: async_value(connection),
            release=lambda conn: async_value(None),
            invalidate=lambda conn: async_value(None),
            finish_transaction=lambda conn, exc_type: async_value(None),
        )
    else:
        lease = CallbackSyncLease(
            cast(
                "SyncTenantStrategy",
                SimpleNamespace(
                    checkout=lambda conn, payload: returned, checkin=lambda conn, state: checked_in.append(state)
                ),
            ),
            acquire=lambda: connection,
            release=lambda conn: None,
            invalidate=lambda conn: None,
            finish_transaction=lambda conn, exc_type: None,
        )
    with TenantContext.scope("captured"):
        if isinstance(lease, AsyncTenantLease):
            await lease.acquire()
            await lease.release()
        else:
            lease.acquire()
            lease.release()
    assert [(state.payload.tenant_id, dict(state.baseline)) for state in checked_in] == [
        ("captured", {"key": "original"})
    ]
