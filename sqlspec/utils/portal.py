"""Portal provider for calling async functions from synchronous contexts.

Provides a background thread with an event loop to execute async database operations
from sync frameworks like Flask. Based on the portal pattern from Advanced Alchemy.
"""

import asyncio
import atexit
import concurrent.futures
import contextlib
import contextvars
import os
import threading
from typing import TYPE_CHECKING, Any, ClassVar, Self, TypeVar, cast

from sqlspec.exceptions import ImproperConfigurationError, with_cause
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("Portal", "PortalManager", "PortalProvider", "get_global_portal")

logger = get_logger("sqlspec.utils.portal")

_R = TypeVar("_R")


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
        "_stopping",
        "_task_futures",
    )

    def __init__(self) -> None:
        """Initialize the PortalProvider."""
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._ready_event: threading.Event = threading.Event()
        self._pid: int | None = None
        self._stopping: bool = False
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
        """Check if portal provider is running.

        Returns:
            True if thread is alive, False otherwise.
        """
        return self._loop_thread is not None and self._loop_thread.is_alive()

    @property
    def is_ready(self) -> bool:
        """Check if portal provider is ready.

        Returns:
            True if ready event is set, False otherwise.
        """
        return self._ready_event.is_set()

    @property
    def loop(self) -> "asyncio.AbstractEventLoop":
        """Get the event loop.

        Returns:
            The event loop.

        Raises:
            ImproperConfigurationError: If portal provider not started.
        """
        if self._loop is None:
            msg = "Portal provider not started. Call start() first."
            raise ImproperConfigurationError(msg)
        return self._loop

    def start(self) -> None:
        """Start the background thread and event loop.

        Creates a daemon thread running an event loop for async operations.
        """
        if self._loop_thread is not None:
            logger.debug("Portal provider already started")
            return

        self._stopping = False
        self._pending_futures.clear()
        self._active_tasks.clear()
        self._task_futures.clear()
        self._on_task_done_cb = self._on_task_done
        self._loop_thread = threading.Thread(target=self._run_event_loop, daemon=True)
        self._loop_thread.start()
        self._ready_event.wait()
        self._pid = os.getpid()
        logger.debug("Portal provider started")

    def stop(self) -> None:
        """Stop the background thread and event loop.

        Gracefully shuts down the event loop and waits for thread to finish.
        Only closes the loop after the thread has terminated to avoid
        undefined behavior from closing a running loop.
        """
        if self._loop is None or self._loop_thread is None:
            logger.debug("Portal provider not running")
            return

        self._stopping = True
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._loop.stop)
        self._loop_thread.join(timeout=5)

        if self._loop_thread.is_alive():
            logger.warning("Portal thread did not stop within 5 seconds, skipping loop.close()")
        elif not self._loop.is_closed():
            self._loop.close()

        self._loop = None
        self._loop_thread = None
        self._ready_event.clear()
        self._pid = None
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
            ImproperConfigurationError: If portal provider not started, called from
                within the portal event loop thread, or timeout reached.
        """
        timeout = float(kwargs.pop("timeout")) if "timeout" in kwargs else 300.0
        return self._call_with_args(func, args, kwargs, timeout=timeout)

    def _call_with_args(
        self,
        func: "Callable[..., Coroutine[Any, Any, _R]]",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        timeout: float = 300.0,
    ) -> _R:
        """Dispatch an async callable with explicit args/kwargs via a single Future."""
        loop = self._loop
        if loop is None or not self.is_running or self._stopping:
            msg = "Portal provider not running. Call start() first."
            raise ImproperConfigurationError(msg)
        if threading.current_thread() is self._loop_thread:
            msg = "Cannot call PortalProvider.call() from within the portal event loop thread"
            raise ImproperConfigurationError(msg)

        future: concurrent.futures.Future[_R] = concurrent.futures.Future()
        caller_context = contextvars.copy_context()

        self._pending_futures.add(future)
        if self._stopping:
            self._pending_futures.discard(future)
            msg = "Portal provider stopped"
            raise ImproperConfigurationError(msg)

        try:
            loop.call_soon_threadsafe(self._dispatch_call, future, func, args, kwargs, context=caller_context)
        except RuntimeError:
            self._pending_futures.discard(future)
            msg = "Portal provider stopped"
            raise with_cause(ImproperConfigurationError(msg), None) from None

        try:
            return future.result(timeout=timeout)
        except concurrent.futures.TimeoutError as exc:
            if future.done() and not future.cancelled() and future.exception() is exc:
                raise
            future.cancel()
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(self._cancel_call, future)
            msg = f"Portal call timed out after {timeout} seconds"
            raise with_cause(ImproperConfigurationError(msg), None) from None
        finally:
            self._pending_futures.discard(future)

    def _run_event_loop(self) -> None:
        if self._loop is None:
            self._loop = asyncio.new_event_loop()

        loop = self._loop
        asyncio.set_event_loop(loop)
        self._ready_event.set()
        try:
            loop.run_forever()
        finally:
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
            while True:
                try:
                    pending_future = self._pending_futures.pop()
                except KeyError:
                    break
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
        loop = self._loop
        if self._stopping or loop is None:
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
        task.add_done_callback(cb if cb is not None else self._on_task_done)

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
                if self._stopping:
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
        timeout = float(kwargs.pop("timeout")) if "timeout" in kwargs else 300.0
        return self._provider._call_with_args(func, args, kwargs, timeout=timeout)

    def _call_with_args(
        self,
        func: "Callable[..., Coroutine[Any, Any, _R]]",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        timeout: float = 300.0,
    ) -> _R:
        """Delegate direct args/kwargs dispatch to the backing PortalProvider."""
        return self._provider._call_with_args(func, args, kwargs, timeout=timeout)


class PortalManager:
    """Singleton manager for global portal instance.

    Provides a global portal for use by sync_tools and other utilities
    that need to call async functions from synchronous contexts without
    an existing event loop.
    """

    _instance: "ClassVar[PortalManager | None]" = None
    _singleton_lock: ClassVar = _Lock()
    _initialized: bool = False

    def __new__(cls) -> Self:
        """Get the singleton instance of PortalManager."""
        if cls._instance is None:
            with cls._singleton_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
        return cast("Self", cls._instance)

    def __init__(self) -> None:
        """Initialize the PortalManager singleton."""
        if hasattr(self, "_initialized") and self._initialized:
            return

        self._provider: PortalProvider | None = None
        self._portal: Portal | None = None
        self._lock = _Lock()
        self._pid: int | None = None
        self._atexit_registered: bool = False
        self._initialized = True

    @property
    def is_running(self) -> bool:
        """Check if global portal is running.

        Returns:
            True if portal provider exists and is running, False otherwise.
        """
        return self._provider is not None and self._provider.is_running

    def get_or_create_portal(self) -> Portal:
        """Get or create the global portal instance.

        Lazily creates and starts the portal provider on first access.
        Thread-safe via locking. Registers an atexit handler for cleanup.

        Returns:
            Global portal instance.
        """
        current_pid = os.getpid()
        if self._needs_restart(current_pid):
            with self._lock:
                if self._needs_restart(current_pid):
                    if self._provider is not None:
                        self._provider.stop()
                    self._provider = PortalProvider()
                    self._provider.start()
                    self._portal = Portal(self._provider)
                    self._pid = current_pid
                    self._register_atexit()
                    logger.debug("Global portal provider created and started")

        return cast("Portal", self._portal)

    def stop(self) -> None:
        """Stop the global portal provider.

        Should typically only be called during application shutdown.
        """
        if self._provider is not None:
            self._provider.stop()
            self._provider = None
            self._portal = None
            self._pid = None
            logger.debug("Global portal provider stopped")

    @classmethod
    def get_instance(cls) -> "PortalManager":
        """Get the singleton instance."""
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
        if self._provider is not None and self._provider.is_running:
            logger.debug("Portal atexit cleanup: stopping provider")
            self.stop()

    def _needs_restart(self, current_pid: int) -> bool:
        provider_missing = self._provider is None or not self._provider.is_running
        portal_missing = self._portal is None
        pid_changed = self._pid is not None and self._pid != current_pid
        return portal_missing or provider_missing or pid_changed


def get_global_portal() -> Portal:
    """Get the global portal instance for async-to-sync bridging.

    Convenience function that creates and returns the singleton portal.
    Used by sync_tools and other utilities.

    Returns:
        Global portal instance.
    """
    return PortalManager().get_or_create_portal()
