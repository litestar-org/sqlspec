"""Thread-pool offloading, loop-sharded resources, and sync/async bridging utilities."""

import asyncio
import atexit
import concurrent.futures
import contextvars
import functools
import inspect
import os
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, Final, Generic, TypeVar, cast, final, overload
from weakref import ReferenceType, WeakKeyDictionary
from weakref import ref as weakref_ref

from typing_extensions import ParamSpec

from sqlspec.exceptions import with_cause
from sqlspec.utils.concurrency._loops import run_async
from sqlspec.utils.concurrency._portal import get_global_portal
from sqlspec.utils.env import get_env

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine
    from types import TracebackType

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "ASYNC_THREAD_LIMIT_ENV",
    "DEFAULT_ASYNC_THREAD_LIMIT",
    "NO_VALUE",
    "AsyncLoopShardedResource",
    "CapacityLimiter",
    "NoValue",
    "SyncLoopShardedResource",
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

DEFAULT_ASYNC_THREAD_LIMIT: Final[int] = 8
ASYNC_THREAD_LIMIT_ENV: Final[str] = "SQLSPEC_ASYNC_THREAD_LIMIT"
_ASYNC_THREAD_NAME_PREFIX: Final[str] = "sqlspec-async"
_MISSING: Final = object()
_STDLIB_GETPID: Final = os.getpid
_GET_RUNNING_LOOP: Final = asyncio.get_running_loop


class NoValue:
    """Sentinel class for missing values."""

    __slots__ = ()


NO_VALUE: Final[NoValue] = NoValue()


class SyncLoopShardedResource(Generic[T]):
    """Thread-safe, PID-safe resource sharded per active :class:`asyncio.AbstractEventLoop`.

    Stores one lazily constructed resource per event loop in a
    :class:`weakref.WeakKeyDictionary` so resources are automatically reclaimed
    when their owning loop is garbage-collected. Detects process forks via
    ``os.getpid()`` and discards inherited parent loop entries safely.
    """

    __slots__ = ("_cleanup", "_factory", "_lock", "_pid", "_resources")

    def __init__(self, factory: "Callable[[], T]", *, cleanup: "Callable[[T], None] | None" = None) -> None:
        """Initialize the loop-sharded synchronous resource.

        Args:
            factory: Zero-argument callable constructing one resource per event loop.
            cleanup: Optional callback invoked for each evicted resource during
                :meth:`clear` or :meth:`discard` in the owning process.
        """
        self._factory: Final[Callable[[], T]] = factory
        self._cleanup: Final[Callable[[T], None] | None] = cleanup
        self._lock: Final = _Lock()
        self._pid: int | None = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        self._resources: WeakKeyDictionary[asyncio.AbstractEventLoop, T] = WeakKeyDictionary()

    def get(self, loop: "asyncio.AbstractEventLoop | None" = None) -> T:
        """Return the resource bound to ``loop`` (or the running loop), creating it if absent.

        Args:
            loop: Optional target event loop. Defaults to :func:`asyncio.get_running_loop`.

        Returns:
            The resource instance associated with ``loop``.
        """
        target_loop = asyncio.get_running_loop() if loop is None else loop
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._pid = current_pid
            existing = self._resources.get(target_loop, _MISSING)
            if existing is not _MISSING:
                return cast("T", existing)
            created = self._factory()
            self._resources[target_loop] = created
            return created

    def get_existing(self, loop: "asyncio.AbstractEventLoop | None" = None) -> "T | None":
        """Return an already-created resource for ``loop`` without constructing one."""
        target_loop = asyncio.get_running_loop() if loop is None else loop
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._pid = current_pid
                return None
            return self._resources.get(target_loop)

    def discard(self, loop: "asyncio.AbstractEventLoop | None" = None) -> "T | None":
        """Remove and optionally clean up the resource associated with ``loop``."""
        target_loop = asyncio.get_running_loop() if loop is None else loop
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._pid = current_pid
                return None
            removed = self._resources.pop(target_loop, _MISSING)
        if removed is _MISSING:
            return None
        resource = cast("T", removed)
        if self._cleanup is not None:
            self._cleanup(resource)
        return resource

    def clear(self) -> None:
        """Drop all cached loop entries, invoking ``cleanup`` when in the owning process."""
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            same_pid = self._pid == current_pid
            items = tuple(self._resources.values()) if same_pid else ()
            self._resources.clear()
            self._pid = current_pid
        if self._cleanup is not None:
            for item in items:
                self._cleanup(item)

    def close(self) -> None:
        """Close and clear all cached loop entries."""
        self.clear()

    def __len__(self) -> int:
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._pid = current_pid
                return 0
            return len(self._resources)


class AsyncLoopShardedResource(Generic[T]):
    """Thread-safe, PID-safe async resource sharded per active :class:`asyncio.AbstractEventLoop`.

    Synchronizes concurrent coroutine initialization within each loop using a
    per-loop :class:`asyncio.Lock` while never holding the threading lock across
    ``await`` boundaries.
    """

    __slots__ = ("_aclose", "_factory", "_lock", "_loop_locks", "_pid", "_resources")

    def __init__(
        self, factory: "Callable[[], Awaitable[T]]", *, aclose: "Callable[[T], Awaitable[None]] | None" = None
    ) -> None:
        """Initialize the loop-sharded asynchronous resource.

        Args:
            factory: Zero-argument async callable creating one resource per event loop.
            aclose: Optional async teardown callback invoked during :meth:`aclose`
                or :meth:`discard` in the owning process.
        """
        self._factory: Final[Callable[[], Awaitable[T]]] = factory
        self._aclose: Final[Callable[[T], Awaitable[None]] | None] = aclose
        self._lock: Final = _Lock()
        self._pid: int | None = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        self._resources: WeakKeyDictionary[asyncio.AbstractEventLoop, T] = WeakKeyDictionary()
        self._loop_locks: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = WeakKeyDictionary()

    async def get(self, loop: "asyncio.AbstractEventLoop | None" = None) -> T:
        """Return the resource bound to ``loop`` (or the running loop), awaiting creation if absent.

        Args:
            loop: Optional target event loop. Defaults to :func:`asyncio.get_running_loop`.

        Returns:
            The resource instance associated with ``loop``.
        """
        target_loop = asyncio.get_running_loop() if loop is None else loop
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._loop_locks.clear()
                self._pid = current_pid
            existing = self._resources.get(target_loop, _MISSING)
            if existing is not _MISSING:
                return cast("T", existing)
            loop_lock = self._loop_locks.get(target_loop)
            if loop_lock is None:
                loop_lock = asyncio.Lock()
                self._loop_locks[target_loop] = loop_lock

        async with loop_lock:
            with self._lock:
                if self._pid != current_pid:
                    self._resources.clear()
                    self._loop_locks.clear()
                    self._pid = current_pid
                existing = self._resources.get(target_loop, _MISSING)
                if existing is not _MISSING:
                    return cast("T", existing)

            created = await self._factory()
            with self._lock:
                if self._pid != current_pid:
                    self._resources.clear()
                    self._loop_locks.clear()
                    self._pid = current_pid
                self._resources[target_loop] = created
            return created

    def get_existing(self, loop: "asyncio.AbstractEventLoop | None" = None) -> "T | None":
        """Return an already-created resource for ``loop`` without awaiting construction."""
        target_loop = asyncio.get_running_loop() if loop is None else loop
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._loop_locks.clear()
                self._pid = current_pid
                return None
            return self._resources.get(target_loop)

    async def discard(self, loop: "asyncio.AbstractEventLoop | None" = None) -> "T | None":
        """Remove and optionally close the resource associated with ``loop``."""
        target_loop = asyncio.get_running_loop() if loop is None else loop
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._loop_locks.clear()
                self._pid = current_pid
                return None
            removed = self._resources.pop(target_loop, _MISSING)
        if removed is _MISSING:
            return None
        resource = cast("T", removed)
        if self._aclose is not None:
            await self._aclose(resource)
        return resource

    async def aclose(self, loop: "asyncio.AbstractEventLoop | None" = None) -> None:
        """Close and remove one loop's resource or all cached resources for this process."""
        if loop is not None:
            await self.discard(loop)
            return
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            same_pid = self._pid == current_pid
            items = tuple(self._resources.values()) if same_pid else ()
            self._resources.clear()
            self._loop_locks.clear()
            self._pid = current_pid
        if self._aclose is not None:
            for item in items:
                await self._aclose(item)

    def clear(self) -> None:
        """Drop cached loop entries synchronously without awaiting teardown."""
        with self._lock:
            self._resources.clear()
            self._loop_locks.clear()
            self._pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()

    def __len__(self) -> int:
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        with self._lock:
            if self._pid != current_pid:
                self._resources.clear()
                self._loop_locks.clear()
                self._pid = current_pid
                return 0
            return len(self._resources)


class CapacityLimiter:
    """Limits the number of concurrent operations using per-event-loop semaphores."""

    __slots__ = ("_fallback_pid", "_fallback_semaphore", "_last", "_lock", "_pid", "_semaphores", "_total_tokens")

    def __init__(self, total_tokens: int) -> None:
        """Initialize the capacity limiter.

        Args:
            total_tokens: Maximum number of concurrent operations allowed.

        Raises:
            ValueError: If ``total_tokens`` is a bool or less than 1.
        """
        if isinstance(total_tokens, bool) or total_tokens < 1:
            msg = f"total_tokens must be a positive integer, got {total_tokens!r}"
            raise ValueError(msg)
        self._total_tokens: int = total_tokens
        self._lock: Final = _Lock()
        self._semaphores: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = WeakKeyDictionary()
        self._pid: int | None = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        self._last: _LimiterLoopEntry | None = None
        self._fallback_semaphore: asyncio.Semaphore | None = None
        self._fallback_pid: int | None = None

    async def __aenter__(self) -> None:
        """Async context manager entry."""
        entry = self._last
        if entry is not None and os.getpid is _STDLIB_GETPID and entry.pid == _fork_state.pid:
            try:
                loop: asyncio.AbstractEventLoop | None = _GET_RUNNING_LOOP()
            except RuntimeError:
                loop = None
            if loop is not None and entry.loop_ref() is loop:
                await entry.semaphore.acquire()
                return
        await self._semaphore.acquire()

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        """Async context manager exit."""
        entry = self._last
        if entry is not None and os.getpid is _STDLIB_GETPID and entry.pid == _fork_state.pid:
            try:
                loop: asyncio.AbstractEventLoop | None = _GET_RUNNING_LOOP()
            except RuntimeError:
                loop = None
            if loop is not None and entry.loop_ref() is loop:
                entry.semaphore.release()
                return
        self._semaphore.release()

    @property
    def total_tokens(self) -> int:
        """Get the total number of tokens available."""
        return self._total_tokens

    @total_tokens.setter
    def total_tokens(self, value: int) -> None:
        if isinstance(value, bool) or value < 1:
            msg = f"total_tokens must be a positive integer, got {value!r}"
            raise ValueError(msg)
        with self._lock:
            self._total_tokens = value
            self._semaphores.clear()
            self._last = None
            self._fallback_semaphore = None
            self._fallback_pid = None
            self._pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()

    @property
    def _semaphore(self) -> asyncio.Semaphore:
        """Lazy per-event-loop and per-process ``asyncio.Semaphore`` lookup.

        Shards semaphores by running event loop using a weak-key dictionary and
        caches the most recent ``(pid, weakref(loop), semaphore)`` entry so
        repeated same-loop calls avoid locking while concurrent event loops
        never share a semaphore across loops or processes.
        """
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
        try:
            loop = _GET_RUNNING_LOOP()
        except RuntimeError:
            with self._lock:
                if self._fallback_semaphore is None or self._fallback_pid != current_pid:
                    self._fallback_semaphore = asyncio.Semaphore(self._total_tokens)
                    self._fallback_pid = current_pid
                return self._fallback_semaphore

        entry = self._last
        if entry is not None and entry.pid == current_pid and entry.loop_ref() is loop:
            return entry.semaphore

        with self._lock:
            if self._pid != current_pid:
                self._semaphores.clear()
                self._last = None
                self._fallback_semaphore = None
                self._fallback_pid = None
                self._pid = current_pid
            semaphore = self._semaphores.get(loop)
            if semaphore is None:
                semaphore = asyncio.Semaphore(self._total_tokens)
                self._semaphores[loop] = semaphore
            self._last = _LimiterLoopEntry(current_pid, weakref_ref(loop), semaphore)
            return semaphore

    async def acquire(self) -> None:
        """Acquire a token from the semaphore."""
        entry = self._last
        if entry is not None and os.getpid is _STDLIB_GETPID and entry.pid == _fork_state.pid:
            try:
                loop: asyncio.AbstractEventLoop | None = _GET_RUNNING_LOOP()
            except RuntimeError:
                loop = None
            if loop is not None and entry.loop_ref() is loop:
                await entry.semaphore.acquire()
                return
        await self._semaphore.acquire()

    def release(self) -> None:
        """Release a token back to the semaphore."""
        entry = self._last
        if entry is not None and os.getpid is _STDLIB_GETPID and entry.pid == _fork_state.pid:
            try:
                loop: asyncio.AbstractEventLoop | None = _GET_RUNNING_LOOP()
            except RuntimeError:
                loop = None
            if loop is not None and entry.loop_ref() is loop:
                entry.semaphore.release()
                return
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


def enable_default_async_thread_pool(max_workers: "int | None" = None) -> None:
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
    """Convert an async function to a blocking function using :func:`run_async`.

    Args:
        async_function: The async function to convert.

    Returns:
        A blocking function that runs the async function.
    """
    return _RunWrapper(async_function)


def await_(
    async_function: "Callable[ParamSpecT, Coroutine[Any, Any, ReturnT]]", raise_sync_error: bool = False
) -> "Callable[ParamSpecT, ReturnT]":
    """Convert an async function to a blocking one, running in the portal event loop.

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
        limiter: Limit the total number of concurrent worker invocations.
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
        *args: The remaining args.

    Returns:
        The next value of the iterable.
    """
    if isinstance(default, NoValue):
        return await anext(iterable)
    return await anext(iterable, default)


def _run_in_worker_context(
    ctx: contextvars.Context, function: "Callable[..., ReturnT]", args: "tuple[Any, ...]", kwargs: "dict[str, Any]"
) -> ReturnT:
    """Invoke ``function`` inside ``ctx``, translating ``StopIteration`` to ``RuntimeError``."""
    try:
        return ctx.run(function, *args, **kwargs)
    except StopIteration as exc:
        msg = "StopIteration raised inside worker thread"
        raise with_cause(RuntimeError(msg), exc) from exc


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
        self._lock: Final = _Lock()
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
                current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
                self._default_pid = current_pid
                self._cached = (current_pid, None, False, validated_executor)
            else:
                self._default_pid = None
                self._cached = None

    def enable_managed(self, max_workers: "int | None" = None) -> None:
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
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
        current_pid = _fork_state.pid if os.getpid is _STDLIB_GETPID else os.getpid()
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
        return run_async(partial_f())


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
        return await asyncio.wrap_future(
            executor.submit(_run_in_worker_context, ctx, self._function, args, kwargs), loop=loop
        )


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
    __slots__ = ("_cm",)

    def __init__(self, cm: AbstractContextManager[T]) -> None:
        self._cm = cm

    async def __aenter__(self) -> T:
        return self._cm.__enter__()

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        return self._cm.__exit__(exc_type, exc_val, exc_tb)


@final
class _ForkState:
    """Process-local PID holder refreshed after ``os.fork()`` in child processes."""

    __slots__ = ("pid",)

    def __init__(self) -> None:
        self.pid: int = _STDLIB_GETPID()


@final
class _LimiterLoopEntry:
    """Immutable single-slot cache entry for ``CapacityLimiter`` same-loop hits."""

    __slots__ = ("loop_ref", "pid", "semaphore")

    def __init__(
        self, pid: int, loop_ref: "ReferenceType[asyncio.AbstractEventLoop]", semaphore: asyncio.Semaphore
    ) -> None:
        self.pid: Final[int] = pid
        self.loop_ref: Final[ReferenceType[asyncio.AbstractEventLoop]] = loop_ref
        self.semaphore: Final[asyncio.Semaphore] = semaphore


def _refresh_fork_pid() -> None:
    """Update the cached PID inside a forked child process."""
    _fork_state.pid = _STDLIB_GETPID()


_fork_state: Final[_ForkState] = _ForkState()
_register_at_fork = getattr(os, "register_at_fork", None)
if callable(_register_at_fork):
    _register_at_fork(after_in_child=_refresh_fork_pid)
