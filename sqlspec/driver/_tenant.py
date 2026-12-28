"""Fail-closed tenant leases around adapter-owned connection hooks."""

import asyncio
import math
import sys
from collections.abc import Awaitable, Mapping
from typing import Any, Final

from mypy_extensions import mypyc_attr

from sqlspec.core.tenant.base import AsyncTenantStrategy, SyncTenantStrategy, TenantLeaseState
from sqlspec.exceptions import ImproperConfigurationError, TenantCleanupError, TenantContextError
from sqlspec.utils.logging import get_logger
from sqlspec.utils.tenant._context import TenantContext, TenantContextPayload

__all__ = (
    "DEFAULT_TENANT_CLEANUP_TIMEOUT",
    "AsyncTenantLease",
    "SyncTenantLease",
    "await_owned_disposal",
    "await_owned_release",
)

logger: Final = get_logger("sqlspec.driver")
DEFAULT_TENANT_CLEANUP_TIMEOUT: Final = 5.0
_EAGER_TASKS: Final = sys.version_info >= (3, 12)
_TASK_TYPE: Final[Any] = asyncio.Task


@mypyc_attr(allow_interpreted_subclasses=True)
class SyncTenantLease:
    """Capture tenant identity and dispose of connections whose cleanup fails.

    Adapters subclass the lease and implement the four connection hooks.
    """

    __slots__ = ("_connection", "_state", "_strategy", "tenant_key")

    def __init__(self, strategy: SyncTenantStrategy) -> None:
        self._strategy = strategy
        self._connection: Any = None
        self._state: TenantLeaseState | None = None
        self.tenant_key: Any = None

    def acquire(self) -> Any:
        """Acquire and initialize one connection using the caller's tenant snapshot."""
        if self._state is not None:
            msg = "Tenant lease already owns a connection"
            raise TenantContextError(msg)
        payload = TenantContext.require(self.tenant_key)
        connection = self._acquire()
        try:
            state = (
                TenantLeaseState(payload)
                if payload.is_bypass
                else _lease_state(payload, self._strategy.checkout(connection, payload))
            )
        except BaseException as exc:
            try:
                self._invalidate(connection)
            except BaseException as invalidation_error:
                exc.add_note(f"Tenant connection invalidation failed: {invalidation_error!r}")
            raise
        self._connection, self._state = connection, state
        return connection

    def release(self, _conn: Any = None, **kwargs: Any) -> None:
        """Finish the transaction, restore tenant state, and release or invalidate."""
        connection, state = self._connection, self._state
        self._connection, self._state = None, None
        if state is None:
            return
        cause: BaseException | None = None
        try:
            self._finish_transaction(connection, kwargs.get("exc_type"))
            if not state.payload.is_bypass:
                self._strategy.checkin(connection, state)
            self._release(connection)
        except BaseException as exc:
            cause = exc
        if cause is not None:
            invalidation_error: BaseException | None = None
            try:
                self._invalidate(connection)
            except BaseException as exc:
                invalidation_error = exc
            _report_cleanup_failure(cause, kwargs.get("exc_val"), invalidation_error)

    def _acquire(self) -> Any:
        """Return one connection from the adapter pool."""
        raise NotImplementedError

    def _release(self, connection: Any) -> None:
        """Return a verified connection to the adapter pool."""
        raise NotImplementedError

    def _invalidate(self, connection: Any) -> None:
        """Physically dispose of a connection that cannot be reused."""
        raise NotImplementedError

    def _finish_transaction(self, connection: Any, exc_type: type[BaseException] | None) -> None:
        """Finish application work before tenant state is restored."""
        raise NotImplementedError


class _Owned:
    """Owned work and the waiter its caller awaits instead of the work itself.

    Construction starts the work: eagerly on Python 3.12+ when the running loop has no task
    factory, otherwise through ``loop.create_task`` so installed task factories apply. Caller
    cancellation cancels only the waiter, never the work. The work resolves the waiter as it
    finishes, so the caller resumes one event-loop iteration later, as with a plain ``await``.
    """

    __slots__ = ("task", "timed_out", "waiter")

    def __init__(self, operation: Awaitable[Any]) -> None:
        self.waiter: asyncio.Future[None] | None = None
        self.timed_out = False
        if isinstance(operation, asyncio.Future):
            self.task: asyncio.Future[Any] = operation
            operation.add_done_callback(self.wake)
            return
        loop = asyncio.get_running_loop()
        runner = self._run(operation)
        if _EAGER_TASKS and loop.get_task_factory() is None:
            self.task = _TASK_TYPE(runner, loop=loop, eager_start=True)
        else:
            self.task = loop.create_task(runner)

    def wake(self, _task: object = None) -> None:
        waiter = self.waiter
        if waiter is not None and not waiter.done():
            waiter.set_result(None)

    def expire(self) -> None:
        self.timed_out = True
        self.wake()

    def outcome(self) -> BaseException | None:
        """Return the finished work's failure, or None when it succeeded."""
        try:
            self.task.result()
        except BaseException as exc:
            return exc
        return None

    async def join(self, timeout: float | None = None) -> tuple[BaseException | None, asyncio.CancelledError | None]:
        """Wait for the work without letting caller cancellation abandon or interrupt it.

        Caller cancellation is recorded and the wait resumes on a fresh waiter. One timer handle
        bounds the wait without cancelling the work.

        Returns:
            The work's failure (``TimeoutError`` when the deadline passed first) and any observed
            caller cancellation.
        """
        task = self.task
        if task.done():
            return self.outcome(), None
        loop = asyncio.get_running_loop()
        cancellation: asyncio.CancelledError | None = None
        self.timed_out = False
        waiter: asyncio.Future[None] = loop.create_future()
        self.waiter = waiter
        handle = None if timeout is None else loop.call_later(timeout, self.expire)
        try:
            while not task.done() and not self.timed_out:
                try:
                    await waiter
                except asyncio.CancelledError as exc:
                    cancellation = exc
                    if waiter.cancelled():
                        waiter = loop.create_future()
                        self.waiter = waiter
        finally:
            self.waiter = None
            if handle is not None:
                handle.cancel()
        if not task.done():
            return TimeoutError(), cancellation
        return self.outcome(), cancellation

    async def _run(self, operation: Awaitable[Any]) -> Any:
        try:
            return await operation
        finally:
            self.wake()


async def await_owned_release(operation: Awaitable[Any]) -> None:
    """Join adapter-owned release work before reporting its error or the caller's cancellation.

    Cancellation of the caller never abandons the operation. Its own failure
    takes precedence over a cancellation observed while waiting.
    """
    error, cancellation = await _Owned(operation).join()
    if error is not None:
        raise error
    if cancellation is not None:
        raise cancellation


async def await_owned_disposal(operation: Awaitable[Any]) -> BaseException | None:
    """Join adapter-owned disposal on a failure path and return its error.

    Cancellation of the caller never abandons the disposal. The caller raises
    its own pending failure afterwards, so an observed cancellation is not
    re-raised.

    Returns:
        The disposal failure, or None when disposal completed.
    """
    error, _ = await _Owned(operation).join()
    return error


@mypyc_attr(allow_interpreted_subclasses=True)
class AsyncTenantLease:
    """Capture tenant identity and shield adapter-owned disposal from cancellation.

    Adapters subclass the lease and implement the four connection hooks.
    """

    __slots__ = ("_cleanup_timeout", "_connection", "_state", "_strategy", "tenant_key")

    def __init__(
        self, strategy: AsyncTenantStrategy, *, cleanup_timeout: float = DEFAULT_TENANT_CLEANUP_TIMEOUT
    ) -> None:
        if not math.isfinite(cleanup_timeout) or cleanup_timeout <= 0:
            msg = "Tenant cleanup timeout must be finite and positive"
            raise ImproperConfigurationError(msg)
        self._strategy = strategy
        self._cleanup_timeout = cleanup_timeout
        self._connection: Any = None
        self._state: TenantLeaseState | None = None
        self.tenant_key: Any = None

    async def acquire(self) -> Any:
        """Acquire a connection and apply a captured tenant or explicit bypass."""
        if self._state is not None:
            msg = "Tenant lease already owns a connection"
            raise TenantContextError(msg)
        payload = await TenantContext.require_async(self.tenant_key)
        connection = await self._acquire()
        try:
            state = (
                TenantLeaseState(payload)
                if payload.is_bypass
                else _lease_state(payload, await self._strategy.checkout(connection, payload))
            )
        except BaseException as exc:
            checkout_error = exc
        else:
            self._connection, self._state = connection, state
            return connection
        invalidation_error = await await_owned_disposal(self._invalidate(connection))
        if invalidation_error is not None:
            checkout_error.add_note(f"Tenant connection invalidation failed: {invalidation_error!r}")
        raise checkout_error

    async def release(self, _conn: Any = None, **kwargs: Any) -> None:
        """Complete bounded cleanup, waiting for owned tasks even after cancellation."""
        connection, state = self._connection, self._state
        self._connection, self._state = None, None
        if state is None:
            return
        cleanup = _Owned(self._cleanup(connection, state, kwargs.get("exc_type")))
        cause, cancellation = await cleanup.join(self._cleanup_timeout)
        if not cleanup.task.done():
            cleanup.task.cancel()
            _, pending = await cleanup.join()
            cancellation = cancellation or pending
        if cause is not None:
            invalidation_error, pending = await _Owned(self._invalidate(connection)).join()
            cancellation = cancellation or pending
            _report_cleanup_failure(cause, cancellation or kwargs.get("exc_val"), invalidation_error)
        if cancellation is not None:
            raise cancellation

    async def _acquire(self) -> Any:
        """Return one connection from the adapter pool."""
        raise NotImplementedError

    async def _release(self, connection: Any) -> None:
        """Return a verified connection to the adapter pool."""
        raise NotImplementedError

    async def _invalidate(self, connection: Any) -> None:
        """Physically dispose of a connection that cannot be reused."""
        raise NotImplementedError

    async def _finish_transaction(self, connection: Any, exc_type: type[BaseException] | None) -> None:
        """Finish application work before tenant state is restored."""
        raise NotImplementedError

    async def _cleanup(self, connection: Any, state: TenantLeaseState, exc_type: type[BaseException] | None) -> None:
        await self._finish_transaction(connection, exc_type)
        task = asyncio.current_task()
        if task is not None and task.cancelling():
            raise asyncio.CancelledError
        if not state.payload.is_bypass:
            await self._strategy.checkin(connection, state)
        if task is not None and task.cancelling():
            raise asyncio.CancelledError
        await self._release(connection)


def _lease_state(payload: TenantContextPayload, state: TenantLeaseState | Mapping[str, str | None]) -> TenantLeaseState:
    if isinstance(state, TenantLeaseState):
        return state if state.payload is payload else TenantLeaseState(payload, state.baseline)
    return TenantLeaseState(payload, state)


def _report_cleanup_failure(
    cause: BaseException, body_error: BaseException | None, invalidation_error: BaseException | None
) -> None:
    error = body_error if body_error is not None else TenantCleanupError("Tenant lease cleanup failed")
    if body_error is not None:
        error.add_note(f"Tenant lease cleanup failed: {cause!r}")
        logger.warning("Tenant lease cleanup failed while handling an existing exception")
    if invalidation_error is not None:
        error.add_note(f"Tenant connection invalidation failed: {invalidation_error!r}")
    if body_error is None:
        error.__cause__ = cause
        raise error
