"""Utilities for async/sync interoperability in SQLSpec.

This module provides utilities for converting between async and sync functions,
managing concurrency limits, and handling context managers. Used primarily
for adapter implementations that need to support both sync and async patterns.
"""

import asyncio
import atexit
import concurrent.futures
import contextvars
import functools
import inspect
import os
import sys
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, Final, Generic, TypeVar, cast, final, overload

from typing_extensions import ParamSpec

from sqlspec.exceptions import with_cause
from sqlspec.utils.env import get_env
from sqlspec.utils.module_loader import module_available
from sqlspec.utils.portal import get_global_portal

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine
    from types import TracebackType

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

if module_available("uvloop"):
    import uvloop  # pyright: ignore[reportMissingImports]
else:
    uvloop = None  # type: ignore[assignment,unused-ignore]

__all__ = (
    "ASYNC_THREAD_LIMIT_ENV",
    "DEFAULT_ASYNC_THREAD_LIMIT",
    "NO_VALUE",
    "CapacityLimiter",
    "NoValue",
    "async_",
    "await_",
    "enable_default_async_thread_pool",
    "ensure_async_",
    "exit_async_context",
    "get_default_async_executor",
    "get_next",
    "run_",
    "set_default_async_executor",
    "shutdown_default_async_executor",
    "with_ensure_async_",
)

ReturnT = TypeVar("ReturnT")
ParamSpecT = ParamSpec("ParamSpecT")
T = TypeVar("T")

DEFAULT_ASYNC_THREAD_LIMIT = 8
ASYNC_THREAD_LIMIT_ENV = "SQLSPEC_ASYNC_THREAD_LIMIT"
_ASYNC_THREAD_NAME_PREFIX = "sqlspec-async"


class NoValue:
    """Sentinel class for missing values."""


NO_VALUE = NoValue()


class CapacityLimiter:
    """Limits the number of concurrent operations using a semaphore."""

    def __init__(self, total_tokens: int) -> None:
        """Initialize the capacity limiter.

        Args:
            total_tokens: Maximum number of concurrent operations allowed
        """
        self._total_tokens = total_tokens
        self._semaphore_instance: asyncio.Semaphore | None = None
        self._pid: int | None = None

    async def __aenter__(self) -> None:
        """Async context manager entry."""
        await self.acquire()

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        """Async context manager exit."""
        self.release()

    @property
    def _semaphore(self) -> asyncio.Semaphore:
        """Lazy initialization of asyncio.Semaphore with per-process tracking.

        Reinitializes the semaphore if running in a new process (detected via PID).
        This ensures pytest-xdist workers each get their own semaphore bound to
        their event loop, preventing cross-process deadlocks.
        """
        current_pid = os.getpid()
        if self._semaphore_instance is None or self._pid != current_pid:
            self._semaphore_instance = asyncio.Semaphore(self._total_tokens)
            self._pid = current_pid
        return self._semaphore_instance

    @property
    def total_tokens(self) -> int:
        """Get the total number of tokens available."""
        return self._total_tokens

    @total_tokens.setter
    def total_tokens(self, value: int) -> None:
        self._total_tokens = value
        self._semaphore_instance = None
        self._pid = None

    async def acquire(self) -> None:
        """Acquire a token from the semaphore."""
        await self._semaphore.acquire()

    def release(self) -> None:
        """Release a token back to the semaphore."""
        self._semaphore.release()


def set_default_async_executor(executor: "concurrent.futures.ThreadPoolExecutor | None") -> None:
    """Set a caller-owned process-local default thread executor for ``async_``.

    SQLSpec never shuts down caller-provided executors. If a process fork is
    detected later, the stored executor is cleared instead of reused, and
    ``async_`` falls back to SQLSpec's managed default pool.

    Args:
        executor: Caller-owned thread executor to use by default, or ``None``
            to clear it and use SQLSpec's managed pool.
    """
    _executor_manager.set_default(executor)


def enable_default_async_thread_pool(max_workers: int | None = None) -> None:
    """Configure and eagerly create SQLSpec's managed default executor for ``async_``.

    Args:
        max_workers: Optional worker limit. When omitted, ``SQLSPEC_ASYNC_THREAD_LIMIT``
            is read, falling back to ``DEFAULT_ASYNC_THREAD_LIMIT``.
    """
    _executor_manager.enable_managed(max_workers=max_workers)


def get_default_async_executor() -> concurrent.futures.ThreadPoolExecutor:
    """Return the configured or managed default executor for ``async_``.

    Returns:
        Caller-owned default thread executor or SQLSpec-managed executor.
    """
    return _executor_manager.get()


def shutdown_default_async_executor(wait: bool = False) -> None:
    """Clear default async executors and shut down SQLSpec-owned pools.

    The next ``async_`` call recreates SQLSpec's managed default pool.

    Args:
        wait: Whether to wait for SQLSpec-managed executor tasks to finish.
    """
    _executor_manager.shutdown(wait=wait)


def run_(async_function: "Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]") -> "Callable[ParamSpecT, ReturnT]":
    """Convert an async function to a blocking function using asyncio.run().

    Args:
        async_function: The async function to convert.

    Returns:
        A blocking function that runs the async function.
    """

    return _RunWrapper(async_function)


def await_(
    async_function: "Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]", raise_sync_error: bool = False
) -> "Callable[ParamSpecT, ReturnT]":
    """Convert an async function to a blocking one, running in the main async loop.

    When no event loop exists, automatically creates and uses a global portal for
    async-to-sync bridging via background thread. Set raise_sync_error=True to
    disable this behavior and raise errors instead.

    Args:
        async_function: The async function to convert.
        raise_sync_error: If True, raises RuntimeError when no loop exists.
            If False (default), uses portal pattern for automatic bridging.

    Returns:
        A blocking function that runs the async function.
    """

    return _AwaitWrapper(async_function, raise_sync_error)


def async_(
    function: "Callable[ParamSpecT, ReturnT]",
    *,
    limiter: "CapacityLimiter | None" = None,
    executor: "concurrent.futures.ThreadPoolExecutor | None" = None,
) -> "Callable[ParamSpecT, Awaitable[ReturnT]]":
    """Convert a blocking function to an async one using a thread executor.

    Args:
        function: The blocking function to convert.
        limiter: Limit the total number of threads.
        executor: Optional thread executor to use instead of SQLSpec's managed default thread executor.

    Returns:
        An async function that runs the original function in a thread.
    """

    return _AsyncWrapper(function, limiter, executor)


@overload
def ensure_async_(
    function: "Callable[ParamSpecT, Awaitable[ReturnT]]",
) -> "Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]": ...


@overload
def ensure_async_(
    function: "Callable[ParamSpecT, Awaitable[ReturnT] | ReturnT]",
) -> "Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]": ...


def ensure_async_(function: "Callable[ParamSpecT, Any]") -> "Callable[ParamSpecT, Coroutine[Any, Any, Any]]":
    """Convert a function to an async one if it is not already.

    Args:
        function: The function to convert.

    Returns:
        An async function that runs the original function.
    """
    if inspect.iscoroutinefunction(function):
        return function

    return _EnsureAsyncWrapper(function)


def with_ensure_async_(
    obj: "AbstractContextManager[T] | AbstractAsyncContextManager[T]",
) -> "AbstractAsyncContextManager[T]":
    """Convert a context manager to an async one if it is not already.

    Args:
        obj: The context manager to convert.

    Returns:
        An async context manager that runs the original context manager.
    """
    if isinstance(obj, AbstractContextManager):
        return cast("AbstractAsyncContextManager[T]", _ContextManagerWrapper(obj))
    return obj


async def exit_async_context(context: Any, error: "BaseException | None") -> None:
    """Exit an async context manager that was entered by calling ``__aenter__`` directly.

    The caller records any error raised by the managed block, leaves its exception
    handler, and then awaits this function, so the exit never runs while an
    exception is being handled.

    Args:
        context: The entered async context manager.
        error: The error raised by the managed block, or ``None`` when it completed.

    Raises:
        BaseException: ``error``, unless the context manager suppresses it.
    """
    if error is None:
        await context.__aexit__(None, None, None)
        return
    if not await context.__aexit__(type(error), error, error.__traceback__):
        raise error


async def get_next(iterable: Any, default: Any = NO_VALUE, *args: Any) -> Any:  # pragma: no cover
    """Return the next item from an async iterator.

    Args:
        iterable: An async iterable.
        default: An optional default value to return if the iterable is empty.
        *args: The remaining args

    Returns:
        The next value of the iterable.
    """
    if isinstance(default, NoValue):
        return await anext(iterable)
    return await anext(iterable, default)


@final
class _AsyncExecutorManager:
    """Process-local and managed thread-pool executor state with lock-free reads."""

    __slots__ = (
        "_cached",
        "_default_executor",
        "_default_pid",
        "_lock",
        "_managed_executor",
        "_managed_max_workers",
        "_managed_pid",
        "_managed_resolved_max_workers",
    )

    def __init__(self) -> None:
        self._lock = _Lock()
        self._default_executor: concurrent.futures.ThreadPoolExecutor | None = None
        self._default_pid: int | None = None
        self._managed_executor: concurrent.futures.ThreadPoolExecutor | None = None
        self._managed_max_workers: int | None = None
        self._managed_pid: int | None = None
        self._managed_resolved_max_workers: int | None = None
        self._cached: tuple[int, str | None, bool, concurrent.futures.ThreadPoolExecutor] | None = None

    @staticmethod
    def validate_executor(executor: object) -> "concurrent.futures.ThreadPoolExecutor | None":
        if executor is None or isinstance(executor, concurrent.futures.ThreadPoolExecutor):
            return executor
        msg = "async_ executors must be concurrent.futures.ThreadPoolExecutor instances to preserve contextvars"
        raise TypeError(msg)

    def set_default(self, executor: "concurrent.futures.ThreadPoolExecutor | None") -> None:
        validated_executor = self.validate_executor(executor)
        with self._lock:
            self._default_executor = validated_executor
            if validated_executor is not None:
                current_pid = os.getpid()
                self._default_pid = current_pid
                self._cached = (current_pid, None, False, validated_executor)
            else:
                self._default_pid = None
                self._cached = None

    def enable_managed(self, max_workers: int | None = None) -> None:
        current_pid = os.getpid()
        with self._lock:
            self._managed_max_workers = max_workers
            check_env = max_workers is None
            raw_env = os.environ.get(ASYNC_THREAD_LIMIT_ENV) if check_env else None
            managed = self._ensure_managed_locked(current_pid)
            if self._default_executor is not None and self._default_pid == current_pid:
                self._cached = (current_pid, None, False, self._default_executor)
            else:
                self._cached = (current_pid, raw_env, check_env, managed)

    def get(self) -> concurrent.futures.ThreadPoolExecutor:
        current_pid = os.getpid()
        cached = self._cached
        if cached is not None:
            cached_pid, cached_env, check_env, cached_executor = cached
            if cached_pid == current_pid and (not check_env or os.environ.get(ASYNC_THREAD_LIMIT_ENV) == cached_env):
                return cached_executor
        return self._get_slow(current_pid)

    def shutdown(self, wait: bool = False) -> None:
        with self._lock:
            self._cached = None
            if self._managed_executor is not None:
                self._managed_executor.shutdown(wait=wait)
            self._managed_executor = None
            self._managed_max_workers = None
            self._managed_pid = None
            self._managed_resolved_max_workers = None
            self._default_executor = None
            self._default_pid = None

    def _get_slow(self, current_pid: int) -> concurrent.futures.ThreadPoolExecutor:
        with self._lock:
            if self._default_executor is not None:
                if self._default_pid == current_pid:
                    self._cached = (current_pid, None, False, self._default_executor)
                    return self._default_executor
                self._default_executor = None
                self._default_pid = None

            check_env = self._managed_max_workers is None
            raw_env = os.environ.get(ASYNC_THREAD_LIMIT_ENV) if check_env else None
            managed = self._ensure_managed_locked(current_pid)
            self._cached = (current_pid, raw_env, check_env, managed)
            return managed

    def _ensure_managed_locked(self, current_pid: int) -> concurrent.futures.ThreadPoolExecutor:
        max_workers = self._resolve_thread_limit()
        if (
            self._managed_executor is None
            or self._managed_pid != current_pid
            or self._managed_resolved_max_workers != max_workers
        ):
            if self._managed_executor is not None:
                self._managed_executor.shutdown(wait=False)
            self._managed_executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=max_workers, thread_name_prefix=_ASYNC_THREAD_NAME_PREFIX
            )
            self._managed_pid = current_pid
            self._managed_resolved_max_workers = max_workers
        return self._managed_executor

    def _resolve_thread_limit(self) -> int:
        if self._managed_max_workers is None:
            max_workers = get_env(ASYNC_THREAD_LIMIT_ENV, DEFAULT_ASYNC_THREAD_LIMIT)()
        else:
            max_workers = self._managed_max_workers
        return max(1, max_workers)


_executor_manager: Final[_AsyncExecutorManager] = _AsyncExecutorManager()
atexit.register(shutdown_default_async_executor)


class _RunWrapper(Generic[ParamSpecT, ReturnT]):
    __slots__ = ("__dict__", "_function")

    def __init__(self, async_function: "Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]") -> None:
        self._function = async_function
        functools.update_wrapper(self, async_function)

    def __call__(self, *args: "ParamSpecT.args", **kwargs: "ParamSpecT.kwargs") -> "ReturnT":
        partial_f = functools.partial(self._function, *args, **kwargs)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop is not None and loop.is_running():
            ctx = contextvars.copy_context()
            return get_default_async_executor().submit(ctx.run, self._run_in_new_loop, partial_f).result()
        return self._run_in_new_loop(partial_f)

    @staticmethod
    def _run_in_new_loop(partial_f: "Callable[[], Coroutine[Any, Any, ReturnT]]") -> "ReturnT":
        if uvloop and sys.platform != "win32":
            return uvloop.run(partial_f())  # pyright: ignore[reportUnknownMemberType]
        return asyncio.run(partial_f())


class _AwaitWrapper(Generic[ParamSpecT, ReturnT]):
    __slots__ = ("__dict__", "_function", "_raise_sync_error")

    def __init__(
        self, async_function: "Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]", raise_sync_error: bool
    ) -> None:
        self._function = async_function
        self._raise_sync_error = raise_sync_error
        functools.update_wrapper(self, async_function)

    def __call__(self, *args: "ParamSpecT.args", **kwargs: "ParamSpecT.kwargs") -> "ReturnT":
        if self._raise_sync_error:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                msg = "Cannot run async function"
                raise with_cause(RuntimeError(msg), None) from None
            if loop.is_running():
                msg = "await_ cannot be called from within an async task running on the same event loop. Use 'await' instead."
                raise RuntimeError(msg)
            msg = "Cannot run async function"
            raise RuntimeError(msg)
        portal = get_global_portal()
        return portal._call_with_args(self._function, args, kwargs)


class _AsyncWrapper(Generic[ParamSpecT, ReturnT]):
    __slots__ = ("__dict__", "_executor", "_function", "_limiter")

    def __init__(
        self,
        function: "Callable[ParamSpecT, ReturnT]",
        limiter: "CapacityLimiter | None",
        executor: "concurrent.futures.ThreadPoolExecutor | None",
    ) -> None:
        self._executor = _AsyncExecutorManager.validate_executor(executor)
        self._function = function
        self._limiter = limiter
        functools.update_wrapper(self, function)

    async def __call__(self, *args: "ParamSpecT.args", **kwargs: "ParamSpecT.kwargs") -> "ReturnT":
        executor = self._executor if self._executor is not None else get_default_async_executor()
        if self._limiter is not None:
            async with self._limiter:
                return await self._run_sync(executor, *args, **kwargs)
        return await self._run_sync(executor, *args, **kwargs)

    async def _run_sync(
        self, executor: "concurrent.futures.ThreadPoolExecutor", *args: "ParamSpecT.args", **kwargs: "ParamSpecT.kwargs"
    ) -> "ReturnT":
        loop = asyncio.get_running_loop()
        ctx = contextvars.copy_context()
        call = functools.partial(ctx.run, self._function, *args, **kwargs)
        return await asyncio.wrap_future(executor.submit(call), loop=loop)


class _EnsureAsyncWrapper(Generic[ParamSpecT, ReturnT]):
    __slots__ = ("__dict__", "_function")

    def __init__(self, function: "Callable[ParamSpecT, Awaitable[ReturnT] | ReturnT]") -> None:
        self._function = function
        functools.update_wrapper(self, function)

    async def __call__(self, *args: "ParamSpecT.args", **kwargs: "ParamSpecT.kwargs") -> "ReturnT":
        result = self._function(*args, **kwargs)
        if inspect.isawaitable(result):
            return await cast("Awaitable[ReturnT]", result)
        return result


class _ContextManagerWrapper(Generic[T]):
    def __init__(self, cm: AbstractContextManager[T]) -> None:
        self._cm = cm

    async def __aenter__(self) -> T:
        return self._cm.__enter__()

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        return self._cm.__exit__(exc_type, exc_val, exc_tb)
