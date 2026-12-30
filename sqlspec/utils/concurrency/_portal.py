"""Portal provider for calling async functions from synchronous contexts.

Provides a background thread with an event loop to execute async database operations
from sync frameworks like Flask. Based on the portal pattern from Advanced Alchemy.
"""

import asyncio
import atexit
import concurrent.futures
import contextlib
import contextvars
import math
import os
import threading
from typing import TYPE_CHECKING, Any, ClassVar, Final, Self, TypeVar, cast

from sqlspec.exceptions import ImproperConfigurationError, with_cause
from sqlspec.utils.concurrency._loops import create_event_loop
from sqlspec.utils.deprecation import warn_deprecation
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

from sqlspec.utils._lock import Lock as _Lock

__all__ = ("Portal", "PortalManager", "PortalProvider", "get_global_portal")

logger: Final = get_logger("sqlspec.utils.portal")

_R = TypeVar("_R")

DEFAULT_PORTAL_TIMEOUT: Final[float] = 300.0
_PORTAL_STOP_JOIN_TIMEOUT: Final[float] = 5.0


class PortalProvider:
    """Manages a background thread with event loop for async operations.

    Creates a daemon thread running an event loop to execute async functions
    from synchronous contexts (Flask routes, etc.).
    """

    __slots__ = (
        "_active_tasks",
        "_loop",
        "_loop_thread",
        "_on_task_done_cb",
        "_pending_futures",
        "_pid",
        "_ready_event",
        "_start_error",
        "_start_error_box",
        "_state_lock",
        "_stopping",
        "_task_futures",
    )

    def __init__(self) -> None:
        """Initialize the PortalProvider."""
        self._state_lock: Final = _Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._ready_event: threading.Event = threading.Event()
        self._pid: int | None = None
        self._stopping: bool = False
        self._start_error: BaseException | None = None
        self._start_error_box: list[BaseException] = []
        self._pending_futures: set[concurrent.futures.Future[Any]] = set()
        self._active_tasks: dict[concurrent.futures.Future[Any], asyncio.Task[Any]] = {}
        self._task_futures: dict[asyncio.Task[Any], concurrent.futures.Future[Any]] = {}
        self._on_task_done_cb: Callable[[asyncio.Task[Any]], None] | None = None

    @property
    def portal(self) -> "Portal":
        """The portal instance for calling async functions.

        Returns:
            Portal instance.
        """
        return Portal(self)

    @property
    def is_running(self) -> bool:
        """Check if portal provider is running in the current process.

        Returns:
            True if the portal thread is alive in the current process and not stopping.
        """
        with self._state_lock:
            thread = self._loop_thread
            pid = self._pid
            stopping = self._stopping
        if thread is None or stopping:
            return False
        if pid is not None and pid != os.getpid():
            return False
        return thread.is_alive()

    @property
    def is_ready(self) -> bool:
        """Check if portal provider is ready in the current process.

        Returns:
            True if the loop started without error in the current process.
        """
        with self._state_lock:
            if self._start_error is not None or self._loop is None:
                return False
            if self._pid is not None and self._pid != os.getpid():
                return False
            ready_event = self._ready_event
        return ready_event.is_set()

    @property
    def loop(self) -> "asyncio.AbstractEventLoop":
        """Get the event loop.

        Returns:
            The event loop.

        Raises:
            ImproperConfigurationError: If portal provider not started.
        """
        with self._state_lock:
            loop = self._loop
            pid = self._pid
        if loop is None or (pid is not None and pid != os.getpid()):
            msg = "Portal provider not started. Call start() first."
            raise ImproperConfigurationError(msg)
        return loop

    def start(self) -> None:
        """Start the background thread and event loop.

        Creates a daemon thread running an event loop for async operations.
        Propagates any startup error raised while creating or binding the loop
        instead of hanging indefinitely.
        """
        current_pid = os.getpid()
        should_spawn = False
        thread: threading.Thread | None = None

        with self._state_lock:
            if self._pid is not None and self._pid != current_pid:
                self._reset_state_locked()

            if self._loop_thread is not None and not self._stopping:
                if self._loop_thread.is_alive() or not self._ready_event.is_set():
                    thread = self._loop_thread
                else:
                    self._reset_state_locked()

            if thread is None:
                ready_event = threading.Event()
                error_box: list[BaseException] = []
                self._loop = None
                self._stopping = False
                self._start_error = None
                self._ready_event = ready_event
                self._start_error_box = error_box
                self._pending_futures.clear()
                self._active_tasks.clear()
                self._task_futures.clear()
                self._on_task_done_cb = self._on_task_done
                self._pid = current_pid
                thread = threading.Thread(
                    target=self._run_event_loop, args=(ready_event, error_box), name="sqlspec-portal", daemon=True
                )
                self._loop_thread = thread
                should_spawn = True
            else:
                ready_event = self._ready_event
                error_box = self._start_error_box

        if should_spawn:
            try:
                thread.start()
            except BaseException as exc:
                with self._state_lock:
                    error_box.append(exc)
                    if self._loop_thread is thread:
                        self._start_error = exc
                        self._loop = None
                        self._loop_thread = None
                        self._pid = None
                        self._stopping = True
                        self._ready_event = threading.Event()
                        self._start_error_box = []
                        self._on_task_done_cb = None
                ready_event.set()
                raise
        else:
            logger.debug("Portal provider already started")

        ready_event.wait()

        with self._state_lock:
            start_error = error_box[0] if error_box else (self._start_error if self._loop_thread is thread else None)
            if start_error is not None and self._loop_thread is thread:
                self._loop = None
                self._loop_thread = None
                self._pid = None
                self._ready_event = threading.Event()
                self._start_error_box = []
                self._on_task_done_cb = None

        if start_error is not None:
            if should_spawn:
                thread.join(timeout=_PORTAL_STOP_JOIN_TIMEOUT)
            raise start_error

        if should_spawn:
            logger.debug("Portal provider started")

    def stop(self) -> None:
        """Stop the background thread and event loop.

        Gracefully shuts down the event loop and waits for thread to finish.
        Detects PID changes after fork and resets stale state without touching
        parent event loops or dead thread handles.
        """
        current_pid = os.getpid()
        with self._state_lock:
            loop = self._loop
            thread = self._loop_thread
            pid = self._pid
            if loop is None or thread is None:
                logger.debug("Portal provider not running")
                return
            self._stopping = True
            if pid is not None and pid != current_pid:
                self._reset_state_locked()
                return

        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=_PORTAL_STOP_JOIN_TIMEOUT)

        if thread.is_alive():
            logger.warning("Portal thread did not stop within 5 seconds, skipping loop.close()")
        elif not loop.is_closed():
            loop.close()

        with self._state_lock:
            if self._loop_thread is thread:
                self._loop = None
                self._loop_thread = None
                self._ready_event = threading.Event()
                self._start_error_box = []
                self._pid = None
                self._start_error = None
                self._on_task_done_cb = None
                self._active_tasks.clear()
                self._task_futures.clear()
        logger.debug("Portal provider stopped")

    def call(self, func: "Callable[..., Coroutine[Any, Any, _R]]", *args: Any, **kwargs: Any) -> _R:
        """Call an async function from synchronous context.

        Executes the async function in the background event loop and blocks
        until the result is available or timeout is reached.

        Args:
            func: The async function to call.
            *args: Positional arguments to the function.
            **kwargs: Keyword arguments. Supports 'timeout' (float, default 300.0).

        Returns:
            Result of the async function.

        Raises:
            ValueError: If ``timeout`` is a bool, non-finite, or ``<= 0``.
            ImproperConfigurationError: If portal provider not started, called from
                within the portal event loop thread, or timeout reached.
        """
        timeout = _validate_timeout(kwargs.pop("timeout")) if "timeout" in kwargs else DEFAULT_PORTAL_TIMEOUT
        return self._call_with_args(func, args, kwargs, timeout=timeout)

    def _call_with_args(
        self,
        func: "Callable[..., Coroutine[Any, Any, _R]]",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        timeout: object = DEFAULT_PORTAL_TIMEOUT,
    ) -> _R:
        """Dispatch an async callable with explicit args/kwargs via a single Future."""
        validated_timeout = _validate_timeout(timeout)
        current_pid = os.getpid()
        caller_context = contextvars.copy_context()
        future: concurrent.futures.Future[_R] = concurrent.futures.Future()

        with self._state_lock:
            loop = self._loop
            thread = self._loop_thread
            pid = self._pid
            stopping = self._stopping
            if (
                loop is None
                or thread is None
                or not thread.is_alive()
                or stopping
                or (pid is not None and pid != current_pid)
            ):
                msg = "Portal provider not running. Call start() first."
                raise ImproperConfigurationError(msg)
            if threading.current_thread() is thread:
                msg = "Cannot call PortalProvider.call() from within the portal event loop thread"
                raise ImproperConfigurationError(msg)
            self._pending_futures.add(future)

        try:
            loop.call_soon_threadsafe(self._dispatch_call, future, func, args, kwargs, context=caller_context)
        except RuntimeError:
            with self._state_lock:
                self._pending_futures.discard(future)
            msg = "Portal provider stopped"
            raise with_cause(ImproperConfigurationError(msg), None) from None

        try:
            return future.result(timeout=validated_timeout)
        except concurrent.futures.TimeoutError as exc:
            if future.done() and not future.cancelled() and future.exception() is exc:
                raise
            future.cancel()
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(self._cancel_call, future)
            msg = f"Portal call timed out after {validated_timeout} seconds"
            raise with_cause(ImproperConfigurationError(msg), None) from None
        finally:
            with self._state_lock:
                self._pending_futures.discard(future)

    def _reset_state_locked(self) -> None:
        """Reset all portal runtime state while ``_state_lock`` is held."""
        self._loop = None
        self._loop_thread = None
        self._ready_event = threading.Event()
        self._start_error_box = []
        self._pid = None
        self._stopping = False
        self._start_error = None
        self._on_task_done_cb = None
        self._pending_futures.clear()
        self._active_tasks.clear()
        self._task_futures.clear()

    def _run_event_loop(self, ready_event: threading.Event, error_box: "list[BaseException]") -> None:
        loop: asyncio.AbstractEventLoop | None = None
        try:
            with self._state_lock:
                existing_loop = self._loop
            if existing_loop is None:
                loop = create_event_loop()
                with self._state_lock:
                    self._loop = loop
            else:
                loop = existing_loop
            asyncio.set_event_loop(loop)
        except BaseException as exc:
            with self._state_lock:
                error_box.append(exc)
                if self._ready_event is ready_event:
                    self._start_error = exc
                    self._loop = None
                    self._stopping = True
            if loop is not None and not loop.is_closed():
                with contextlib.suppress(Exception):
                    loop.close()
            ready_event.set()
            return

        ready_event.set()
        try:
            loop.run_forever()
        finally:
            with self._state_lock:
                self._stopping = True
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.close()
            self._active_tasks.clear()
            self._task_futures.clear()
            with self._state_lock:
                remaining_futures = tuple(self._pending_futures)
                self._pending_futures.clear()
            for pending_future in remaining_futures:
                if not pending_future.done():
                    with contextlib.suppress(concurrent.futures.InvalidStateError):
                        pending_future.set_exception(ImproperConfigurationError("Portal provider stopped"))

    def _dispatch_call(
        self,
        future: "concurrent.futures.Future[_R]",
        func: "Callable[..., Coroutine[Any, Any, _R]]",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
    ) -> None:
        """Schedule the target coroutine directly on the portal event loop."""
        with self._state_lock:
            stopping = self._stopping
            loop = self._loop
        if stopping or loop is None:
            if not future.done():
                with contextlib.suppress(concurrent.futures.InvalidStateError):
                    future.set_exception(ImproperConfigurationError("Portal provider stopped"))
            return
        if future.cancelled():
            return

        coro: Coroutine[Any, Any, _R] | None = None
        try:
            coro = func(*args, **kwargs)
            task = loop.create_task(coro)
        except BaseException as exc:
            if coro is not None and hasattr(coro, "cr_frame"):
                coro.close()
            if not future.done():
                with contextlib.suppress(concurrent.futures.InvalidStateError):
                    future.set_exception(exc)
            return

        self._active_tasks[future] = task
        self._task_futures[task] = future
        cb = self._on_task_done_cb
        done_cb = cb if cb is not None else self._on_task_done
        if task.done():
            done_cb(task)
        else:
            task.add_done_callback(done_cb)

    def _cancel_call(self, future: "concurrent.futures.Future[Any]") -> None:
        """Cancel the in-flight task associated with a timed-out future."""
        task = self._active_tasks.pop(future, None)
        if task is not None and not task.done():
            task.cancel()

    def _on_task_done(self, task: "asyncio.Task[Any]") -> None:
        """Resolve the waiting caller future when its portal task finishes."""
        future = self._task_futures.pop(task, None)
        if future is None:
            return
        self._active_tasks.pop(future, None)
        if future.done():
            return
        try:
            if task.cancelled():
                with self._state_lock:
                    stopping = self._stopping
                if stopping:
                    future.set_exception(ImproperConfigurationError("Portal provider stopped"))
                else:
                    future.set_exception(asyncio.CancelledError())
                return
            exc = task.exception()
            if exc is not None:
                future.set_exception(exc)
            else:
                future.set_result(task.result())
        except concurrent.futures.InvalidStateError:
            pass


class Portal:
    """Portal for calling async functions using PortalProvider."""

    __slots__ = ("_provider",)

    def __init__(self, provider: "PortalProvider") -> None:
        """Initialize Portal with provider.

        Args:
            provider: The portal provider instance.
        """
        self._provider = provider

    def call(self, func: "Callable[..., Coroutine[Any, Any, _R]]", *args: Any, **kwargs: Any) -> _R:
        """Call an async function using the portal provider.

        Args:
            func: The async function to call.
            *args: Positional arguments to the function.
            **kwargs: Keyword arguments. Supports 'timeout' (float, default 300.0).

        Returns:
            Result of the async function.
        """
        timeout = _validate_timeout(kwargs.pop("timeout")) if "timeout" in kwargs else DEFAULT_PORTAL_TIMEOUT
        return self._provider._call_with_args(func, args, kwargs, timeout=timeout)

    def _call_with_args(
        self,
        func: "Callable[..., Coroutine[Any, Any, _R]]",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        timeout: object = DEFAULT_PORTAL_TIMEOUT,
    ) -> _R:
        """Delegate direct args/kwargs dispatch to the backing PortalProvider."""
        return self._provider._call_with_args(func, args, kwargs, timeout=timeout)


class PortalManager:
    """Singleton manager for global portal instance.

    Provides a global portal for use by sync_tools and other utilities
    that need to call async functions from synchronous contexts without
    an existing event loop.
    """

    __slots__ = ("_atexit_registered", "_initialized", "_lock", "_pid", "_portal", "_provider")

    _instance: "ClassVar[PortalManager | None]" = None
    _singleton_lock: ClassVar = _Lock()

    def __new__(cls) -> Self:
        """Get the singleton instance of PortalManager."""
        if cls._instance is None:
            with cls._singleton_lock:
                if cls._instance is None:
                    instance = super().__new__(cls)
                    instance._initialized = False
                    cls._instance = instance
        return cast("Self", cls._instance)

    def __init__(self) -> None:
        """Initialize the PortalManager singleton."""
        if self._initialized:
            return
        with self._singleton_lock:
            if self._initialized:
                return
            self._provider: PortalProvider | None = None
            self._portal: Portal | None = None
            self._lock = _Lock()
            self._pid: int | None = None
            self._atexit_registered: bool = False
            self._initialized: bool = True

    @property
    def is_running(self) -> bool:
        """Check if global portal is running.

        Returns:
            True if portal provider exists and is running, False otherwise.
        """
        provider = self._provider
        return provider is not None and provider.is_running

    def get_or_create_portal(self) -> Portal:
        """Get or create the global portal instance.

        Lazily creates and starts the portal provider on first access.
        Thread-safe via locking. Registers an atexit handler for cleanup.

        Returns:
            Global portal instance.
        """
        current_pid = os.getpid()
        portal = self._portal
        provider = self._provider
        pid = self._pid
        if portal is not None and not self._needs_restart(portal, provider, pid, current_pid):
            return portal

        with self._lock:
            portal = self._portal
            provider = self._provider
            pid = self._pid
            if portal is None or self._needs_restart(portal, provider, pid, current_pid):
                if provider is not None:
                    provider.stop()
                provider = PortalProvider()
                provider.start()
                portal = Portal(provider)
                self._pid = current_pid
                self._provider = provider
                self._portal = portal
                self._register_atexit()
                logger.debug("Global portal provider created and started")
            return portal

    def stop(self) -> None:
        """Stop the global portal provider.

        Should typically only be called during application shutdown.
        """
        with self._lock:
            provider = self._provider
            self._provider = None
            self._portal = None
            self._pid = None
            if provider is not None:
                provider.stop()
                logger.debug("Global portal provider stopped")

    @classmethod
    def get_instance(cls) -> "PortalManager":
        """Get the singleton instance.

        .. deprecated:: 0.80.0
            Use ``PortalManager()`` instead. Will be removed in SQLSpec 0.81.0.
        """
        warn_deprecation(
            "0.80.0", "PortalManager.get_instance", "classmethod", removal_in="0.81.0", alternative="PortalManager()"
        )
        return cls()

    def _register_atexit(self) -> None:
        """Register atexit handler for graceful shutdown.

        Only registers once per process to avoid duplicate cleanup.
        """
        if not self._atexit_registered:
            atexit.register(self._atexit_cleanup)
            self._atexit_registered = True
            logger.debug("Portal atexit handler registered")

    def _atexit_cleanup(self) -> None:
        """Cleanup handler called at interpreter shutdown.

        Gracefully stops the portal provider to ensure pending
        async operations complete before the process exits.
        """
        if self.is_running:
            logger.debug("Portal atexit cleanup: stopping provider")
            self.stop()

    @staticmethod
    def _needs_restart(
        portal: "Portal | None", provider: "PortalProvider | None", pid: "int | None", current_pid: int
    ) -> bool:
        return (
            portal is None
            or provider is None
            or portal._provider is not provider
            or not provider.is_running
            or (pid is not None and pid != current_pid)
        )


def get_global_portal() -> Portal:
    """Get the global portal instance for async-to-sync bridging.

    Convenience function that creates and returns the singleton portal.
    Used by sync_tools and other utilities.

    Returns:
        Global portal instance.
    """
    return PortalManager().get_or_create_portal()


def _validate_timeout(timeout: object) -> float:
    """Validate and normalize a portal call timeout in seconds.

    Args:
        timeout: Positive finite timeout value in seconds.

    Returns:
        Normalized finite float timeout strictly greater than zero.

    Raises:
        ValueError: If ``timeout`` is a ``bool``, non-numeric, non-finite, or ``<= 0``.
    """
    if type(timeout) is bool:
        msg = "Portal timeout must be a positive finite number, not bool"
        raise ValueError(msg)
    if isinstance(timeout, (int, float)):
        parsed = float(timeout)
    else:
        try:
            parsed = float(cast("Any", timeout))
        except (TypeError, ValueError) as exc:
            msg = f"Portal timeout must be a positive finite number, got {timeout!r}"
            raise with_cause(ValueError(msg), exc) from exc
    if not math.isfinite(parsed) or parsed <= 0.0:
        msg = f"Portal timeout must be a positive finite number, got {timeout!r}"
        raise ValueError(msg)
    return parsed
