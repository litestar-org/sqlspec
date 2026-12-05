"""Thread-local and asyncio-task-keyed connection pool for pg8000."""

import asyncio
import contextlib
import logging
import math
import os
import threading
import time
import weakref
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pg8000._typing import Pg8000Connection, Pg8000InterfaceError, pg8000_dbapi
from sqlspec.exceptions import ConnectionTimeoutError, ImproperConfigurationError
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger, log_with_context
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

__all__ = ("Pg8000ConnectionPool",)

logger = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "pg8000"
_MAX_IDLE_TASK_CONNECTIONS: Final[int] = 8
_POOL_ONLY_KEYS: Final[frozenset[str]] = frozenset({
    "pool_recycle_seconds",
    "health_check_interval",
    "max_size",
    "acquire_timeout",
    "auth_token_provider",
    "connection_creator",
    "autocommit",
})


@mypyc_attr(allow_interpreted_subclasses=False)
class Pg8000ConnectionPool:
    """Thread-local and asyncio-task-keyed connection manager for pg8000.

    Inside a running event loop each asyncio task owns its own connection, and
    connections from finished tasks are parked for reuse. Optional concurrency
    bounds cap active checkouts via a bounded semaphore without blocking nested
    acquires on the same thread or task.
    """

    __slots__ = (
        "_acquire_timeout",
        "_auth_token_provider",
        "_autocommit",
        "_checked_out",
        "_connection_factory",
        "_connection_holders",
        "_connection_initializer",
        "_connection_parameters",
        "_connection_registry",
        "_connection_threads",
        "_detached_holders",
        "_generation",
        "_health_check_interval",
        "_idle_task_connections",
        "_limiter",
        "_max_size",
        "_on_connection_create",
        "_pid",
        "_pool_id",
        "_read_only",
        "_recycle_seconds",
        "_registry_lock",
        "_reset_session_on_release",
        "_task_holders",
        "_thread_local",
    )

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        max_size: int | None = None,
        acquire_timeout: float = 30.0,
        on_connection_create: "Callable[[Pg8000Connection], None] | None" = None,
        connection_factory: "Callable[[], Pg8000Connection] | None" = None,
        auth_token_provider: "Callable[[], str] | None" = None,
        read_only: bool = False,
        reset_session_on_release: bool = False,
        connection_initializer: "Callable[[Pg8000Connection], None] | None" = None,
    ) -> None:
        """Initialize the pg8000 connection manager.

        Args:
            connection_parameters: Normalized pg8000 connection parameters.
            recycle_seconds: Maximum connection age in seconds before recycling (default 24h).
            health_check_interval: Idle seconds before issuing a ``SELECT 1`` liveness check.
            max_size: Optional maximum number of concurrent checkouts across threads and tasks.
            acquire_timeout: Maximum seconds to wait for a checkout permit when ``max_size`` is set.
            on_connection_create: Optional callback executed when a connection is initialized.
            connection_factory: Optional callable producing raw connections instead of ``pg8000.dbapi.connect``.
            auth_token_provider: Optional callable returning a fresh password token before each direct connect.
            read_only: Configure newly created connections with read-only session transaction characteristics.
            reset_session_on_release: Execute ``DISCARD ALL`` and re-initialize on outermost release.
            connection_initializer: Optional callback replacing default read-only and hook initialization.

        Raises:
            ImproperConfigurationError: If ``max_size`` or ``acquire_timeout`` is invalid.
        """
        if max_size is not None and (isinstance(max_size, bool) or not isinstance(max_size, int) or max_size < 1):
            msg = "max_size must be a positive integer or None"
            raise ImproperConfigurationError(msg)

        if isinstance(acquire_timeout, bool) or not isinstance(acquire_timeout, (int, float)):
            msg = "acquire_timeout must be a finite non-negative number"
            raise ImproperConfigurationError(msg)
        acquire_timeout_value = float(acquire_timeout)
        if not math.isfinite(acquire_timeout_value) or acquire_timeout_value < 0.0:
            msg = "acquire_timeout must be a finite non-negative number"
            raise ImproperConfigurationError(msg)

        params = dict(connection_parameters)
        self._connection_parameters: dict[str, Any] = params
        self._autocommit: bool = bool(params.get("autocommit", False))
        self._connection_factory = (
            connection_factory if connection_factory is not None else params.get("connection_creator")
        )
        self._auth_token_provider = (
            auth_token_provider if auth_token_provider is not None else params.get("auth_token_provider")
        )
        self._connection_initializer = connection_initializer
        self._on_connection_create = on_connection_create
        self._read_only = read_only
        self._reset_session_on_release = reset_session_on_release
        self._recycle_seconds = recycle_seconds
        self._health_check_interval = health_check_interval
        self._max_size = max_size
        self._acquire_timeout = acquire_timeout_value
        self._limiter: threading.BoundedSemaphore | None = (
            threading.BoundedSemaphore(max_size) if max_size is not None else None
        )
        self._pid = os.getpid()
        self._thread_local = threading.local()
        self._connection_registry: set[Pg8000Connection] = set()
        self._connection_threads: dict[Pg8000Connection, threading.Thread] = {}
        self._connection_holders: dict[Pg8000Connection, _TaskConnectionHolder] = {}
        self._task_holders: weakref.WeakKeyDictionary[asyncio.Task[Any], _TaskConnectionHolder] = (
            weakref.WeakKeyDictionary()
        )
        self._detached_holders: dict[Pg8000Connection, _TaskConnectionHolder] = {}
        self._idle_task_connections: list[tuple[Pg8000Connection, float, float]] = []
        self._checked_out = 0
        self._generation = 0
        self._registry_lock = threading.Lock()
        self._pool_id = str(uuid4())[:8]

    @property
    def _database_name(self) -> str:
        """Get sanitized database name for structured pool logging."""
        return str(self._connection_parameters.get("database", "unknown"))

    def new_connection(self) -> Pg8000Connection:
        """Open a standalone connection configured like a pooled one.

        The returned connection is owned by the caller, is not bound to a
        thread-local or task holder, and is not tracked for pool shutdown.

        Returns:
            Pg8000Connection: A newly opened, initialized pg8000 connection.
        """
        self._check_fork()
        if self._connection_factory is not None:
            connection = self._connection_factory()
        else:
            connect_params = {
                key: value for key, value in self._connection_parameters.items() if key not in _POOL_ONLY_KEYS
            }
            if self._auth_token_provider is not None:
                connect_params["password"] = str(self._auth_token_provider())
            connection = cast("Pg8000Connection", pg8000_dbapi.connect(**connect_params))

        try:
            if hasattr(connection, "autocommit"):
                connection.autocommit = self._autocommit
            self._initialize_connection(connection)
        except BaseException:
            _safe_close(connection)
            raise

        return connection

    @contextmanager
    def get_connection(self) -> "Generator[Pg8000Connection, None, None]":
        """Yield a managed connection for the active thread or asyncio task.

        Yields:
            Pg8000Connection: A checked-out database connection.
        """
        connection = self.acquire()
        body_failed = False
        try:
            yield connection
        except BaseException:
            body_failed = True
            raise
        finally:
            if body_failed:
                with contextlib.suppress(Exception):
                    self.release(connection)
            else:
                self.release(connection)

    def acquire(self) -> Pg8000Connection:
        """Acquire a connection for the current thread or asyncio task.

        Nested acquires on the same thread or task reuse the held connection
        without acquiring a second concurrency permit.

        Returns:
            Pg8000Connection: An active connection bound to the current holder.

        Raises:
            ConnectionTimeoutError: If ``max_size`` is set and no permit becomes
                available before ``acquire_timeout`` elapses.
        """
        self._check_fork()
        holder = self._current_holder()
        if holder.generation != self._generation:
            stale = holder.connection
            holder.connection = None
            holder.depth = 0
            holder.closed = False
            holder.has_permit = False
            holder.permit_limiter = None
            holder.created_at = 0.0
            holder.last_used = 0.0
            holder.generation = self._generation
            if stale is not None:
                self._retire_connection(stale)

        acquired_permit = False
        if holder.depth == 0:
            limiter = self._limiter
            if limiter is not None:
                if not limiter.acquire(timeout=self._acquire_timeout):
                    msg = (
                        f"Timed out after {self._acquire_timeout}s waiting for a pg8000 pool connection "
                        f"(max_size={self._max_size})"
                    )
                    raise ConnectionTimeoutError(msg)
                holder.has_permit = True
                holder.permit_limiter = limiter
                acquired_permit = True

        try:
            connection = self._get_thread_connection(holder)
        except BaseException:
            if acquired_permit:
                self._release_permit(holder)
            raise

        holder.depth += 1
        with self._registry_lock:
            self._checked_out += 1
        return connection

    def release(self, connection: Pg8000Connection) -> None:
        """Release a checked-out connection back to the pool.

        The release may run in a different task than the acquire; the checkout
        is matched to the holder that acquired it, and a finished task's
        connection is parked or closed once its last checkout is released.
        """
        holder = self._holder_for_connection(connection)
        if holder is None or holder.depth <= 0:
            return
        remaining = holder.depth - 1
        holder.depth = remaining
        outermost = remaining == 0
        try:
            if outermost:
                if holder.closed or _is_connection_closed(connection):
                    self._discard_checkout(connection, holder)
                    return

                if not _is_autocommit_enabled(connection):
                    try:
                        connection.rollback()
                    except BaseException:
                        self._discard_checkout(connection, holder)
                        raise

                if self._reset_session_on_release:
                    try:
                        reset_done = self._reset_connection(connection)
                    except Exception as exc:
                        log_with_context(
                            logger,
                            logging.DEBUG,
                            "pool.connection.reset_failed",
                            adapter=_ADAPTER_NAME,
                            pool_id=self._pool_id,
                            database=self._database_name,
                            error_type=type(exc).__name__,
                        )
                        reset_done = False
                    if not reset_done:
                        self._discard_checkout(connection, holder)
        finally:
            with self._registry_lock:
                self._checked_out = max(0, self._checked_out - 1)
            if outermost:
                self._finish_detached_holder(holder)
                self._release_permit(holder)

    def discard(self, connection: Pg8000Connection) -> None:
        """Detach and close a broken or poisoned connection instead of reusing it.

        Args:
            connection: Connection handle to remove from pool tracking and close.
        """
        holder = self._holder_for_connection(connection)
        if holder is not None:
            depth = holder.depth
            holder.depth = 0
            holder.connection = None
            holder.closed = True
            holder.created_at = 0.0
            holder.last_used = 0.0
            if depth > 0:
                with self._registry_lock:
                    self._checked_out = max(0, self._checked_out - depth)
            self._retire_connection(connection)
            self._release_permit(holder)
            return
        self._retire_connection(connection)

    def close(self) -> None:
        """Close every connection this pool opened, on any thread or task."""
        self._check_fork()
        self._close_thread_connection()
        with self._registry_lock:
            orphaned = list(self._connection_registry)
            holders = list(self._connection_holders.values())
            self._connection_registry.clear()
            self._connection_threads.clear()
            self._connection_holders.clear()
            self._idle_task_connections.clear()
            self._task_holders.clear()
            self._detached_holders.clear()
            self._checked_out = 0
            self._generation += 1
            self._limiter = threading.BoundedSemaphore(self._max_size) if self._max_size is not None else None
        for holder in holders:
            holder.depth = 0
            holder.connection = None
            holder.closed = True
            holder.has_permit = False
            holder.permit_limiter = None
            holder.created_at = 0.0
            holder.last_used = 0.0
        for connection in orphaned:
            _safe_close(connection)

    def size(self) -> int:
        """Report total active connections currently tracked by this pool."""
        self._check_fork()
        self._prune_dead_thread_connections()
        with self._registry_lock:
            return len(self._connection_registry)

    def checked_out(self) -> int:
        """Report the number of active checkouts currently held by callers."""
        self._check_fork()
        with self._registry_lock:
            return self._checked_out

    def _check_fork(self) -> None:
        current_pid = os.getpid()
        if current_pid == self._pid:
            return
        with self._registry_lock:
            if current_pid == self._pid:
                return
            self._pid = current_pid
            self._thread_local = threading.local()
            self._connection_registry.clear()
            self._connection_threads.clear()
            self._connection_holders.clear()
            self._task_holders.clear()
            self._detached_holders.clear()
            self._idle_task_connections.clear()
            self._checked_out = 0
            self._generation += 1
            self._limiter = threading.BoundedSemaphore(self._max_size) if self._max_size is not None else None

    def _initialize_connection(self, connection: Pg8000Connection) -> None:
        if self._connection_initializer is not None:
            self._connection_initializer(connection)
            return
        if self._read_only:
            cursor = connection.cursor()
            try:
                cursor.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            finally:
                with contextlib.suppress(Exception):
                    cursor.close()
            if not _is_autocommit_enabled(connection):
                connection.commit()
        if self._on_connection_create is not None:
            self._on_connection_create(connection)

    def _reset_connection(self, connection: Pg8000Connection) -> bool:
        """Reset server session state via DISCARD ALL and re-initialize the connection."""
        if not hasattr(connection, "autocommit"):
            return False
        original_autocommit = bool(connection.autocommit)
        try:
            connection.autocommit = True
            cursor = connection.cursor()
            try:
                cursor.execute("DISCARD ALL")
            finally:
                with contextlib.suppress(Exception):
                    cursor.close()
        finally:
            with contextlib.suppress(Exception):
                connection.autocommit = original_autocommit
        self._initialize_connection(connection)
        return True

    def _discard_checkout(self, connection: Pg8000Connection, holder: "_TaskConnectionHolder | None") -> None:
        """Close a released connection that cannot be reused, detaching it from its holder."""
        if holder is not None:
            self._close_holder_connection(holder)
        else:
            self._retire_connection(connection)

    def _release_permit(self, holder: "_TaskConnectionHolder") -> None:
        if not holder.has_permit:
            return
        holder.has_permit = False
        limiter = holder.permit_limiter
        holder.permit_limiter = None
        if limiter is not None:
            with contextlib.suppress(ValueError):
                limiter.release()

    def _prune_dead_thread_connections(self) -> None:
        dead_connections: list[Pg8000Connection] = []
        with self._registry_lock:
            for conn, owner_thread in list(self._connection_threads.items()):
                if not owner_thread.is_alive():
                    self._connection_registry.discard(conn)
                    self._connection_threads.pop(conn, None)
                    self._connection_holders.pop(conn, None)
                    self._detached_holders.pop(conn, None)
                    dead_connections.append(conn)
        for conn in dead_connections:
            _safe_close(conn)

    def _create_connection(self, holder: "_TaskConnectionHolder") -> Pg8000Connection:
        self._prune_dead_thread_connections()
        connection = self.new_connection()
        with self._registry_lock:
            self._connection_registry.add(connection)
            self._connection_threads[connection] = threading.current_thread()
            self._connection_holders[connection] = holder
        return connection

    def _is_connection_alive(self, connection: Pg8000Connection) -> bool:
        if _is_connection_closed(connection):
            return False
        try:
            cursor = connection.cursor()
            try:
                cursor.execute("SELECT 1")
            finally:
                with contextlib.suppress(Exception):
                    cursor.close()
            if not _is_autocommit_enabled(connection):
                connection.rollback()
        except Exception:
            return False
        return True

    def _current_holder(self) -> "_TaskConnectionHolder":
        task = _current_async_task()
        if task is None:
            holder = getattr(self._thread_local, "holder", None)
            if holder is None:
                holder = _TaskConnectionHolder(self._generation)
                self._thread_local.holder = holder
            return cast("_TaskConnectionHolder", holder)
        with self._registry_lock:
            holder = self._task_holders.get(task)
            created = holder is None
            if holder is None:
                holder = _TaskConnectionHolder(self._generation)
                self._task_holders[task] = holder
        if created:
            task.add_done_callback(self._retire_task_holder)
        return holder

    def _retire_task_holder(self, task: "asyncio.Task[Any]") -> None:
        """Park or close a finished task's connection, deferring a checked-out one until release."""
        with self._registry_lock:
            holder = self._task_holders.pop(task, None)
        if holder is None or holder.connection is None:
            return
        connection = holder.connection
        if holder.depth > 0 and holder.generation == self._generation:
            with self._registry_lock:
                self._detached_holders[connection] = holder
            return
        holder.connection = None
        self._park_or_retire(connection, holder)

    def _park_or_retire(self, connection: Pg8000Connection, holder: "_TaskConnectionHolder") -> None:
        """Park a finished task's released connection for reuse by a later task, or close it."""
        if (
            holder.depth == 0
            and not holder.closed
            and holder.generation == self._generation
            and not _is_connection_closed(connection)
            and not _is_in_transaction(connection)
        ):
            with self._registry_lock:
                if (
                    holder.generation == self._generation
                    and len(self._idle_task_connections) < _MAX_IDLE_TASK_CONNECTIONS
                ):
                    self._idle_task_connections.append((connection, holder.created_at, holder.last_used))
                    self._connection_threads.pop(connection, None)
                    self._connection_holders.pop(connection, None)
                    return
        self._retire_connection(connection)

    def _holder_for_connection(self, connection: Pg8000Connection) -> "_TaskConnectionHolder | None":
        """Return the holder that owns ``connection``, even when another task releases it."""
        holder = self._current_holder()
        if holder.connection is connection:
            return holder
        with self._registry_lock:
            mapped = self._connection_holders.get(connection)
            if mapped is not None:
                return mapped
            detached = self._detached_holders.get(connection)
            if detached is not None:
                return detached
            for task_holder in self._task_holders.values():
                if task_holder.connection is connection:
                    return task_holder
        return None

    def _finish_detached_holder(self, holder: "_TaskConnectionHolder") -> None:
        """Park or close a finished task's connection once its last checkout is released."""
        connection = holder.connection
        if connection is None or not self._detached_holders:
            return
        with self._registry_lock:
            if self._detached_holders.get(connection) is not holder:
                return
            del self._detached_holders[connection]
        holder.connection = None
        self._park_or_retire(connection, holder)

    def _claim_idle_connection(self, holder: "_TaskConnectionHolder") -> bool:
        with self._registry_lock:
            if not self._idle_task_connections:
                return False
            connection, created_at, last_used = self._idle_task_connections.pop()
            self._connection_threads[connection] = threading.current_thread()
            self._connection_holders[connection] = holder
        holder.connection = connection
        holder.created_at = created_at
        holder.last_used = last_used
        holder.closed = False
        return True

    def _get_thread_connection(self, holder: "_TaskConnectionHolder") -> Pg8000Connection:
        if (
            holder.depth > 0
            and holder.connection is not None
            and not holder.closed
            and not _is_connection_closed(holder.connection)
        ):
            holder.last_used = time.time()
            return holder.connection

        if holder.connection is None and not self._claim_idle_connection(holder):
            holder.connection = self._create_connection(holder)
            now = time.time()
            holder.created_at = now
            holder.last_used = now
            holder.closed = False
            return holder.connection

        connection = cast("Pg8000Connection", holder.connection)
        if holder.closed or _is_connection_closed(connection):
            self._retire_connection(connection)
            holder.connection = self._create_connection(holder)
            now = time.time()
            holder.created_at = now
            holder.last_used = now
            holder.closed = False
            return holder.connection

        now = time.time()
        if self._recycle_seconds > 0 and now - holder.created_at > self._recycle_seconds:
            log_with_context(
                logger,
                logging.DEBUG,
                "pool.connection.recycle",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                database=self._database_name,
                recycle_seconds=self._recycle_seconds,
                reason="exceeded_recycle_time",
            )
            self._retire_connection(connection)
            holder.connection = self._create_connection(holder)
            now = time.time()
            holder.created_at = now
            holder.last_used = now
            holder.closed = False
            return holder.connection

        idle_time = now - holder.last_used
        if idle_time > self._health_check_interval and not self._is_connection_alive(connection):
            log_with_context(
                logger,
                logging.DEBUG,
                "pool.connection.recycle",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                database=self._database_name,
                idle_seconds=round(idle_time, 1),
                reason="failed_health_check",
            )
            self._retire_connection(connection)
            holder.connection = self._create_connection(holder)
            now = time.time()
            holder.created_at = now
            holder.closed = False

        holder.last_used = time.time()
        return cast("Pg8000Connection", holder.connection)

    def _retire_connection(self, connection: Pg8000Connection) -> None:
        """Close a pool-owned connection and drop it from all internal registries."""
        with self._registry_lock:
            self._connection_registry.discard(connection)
            self._connection_holders.pop(connection, None)
            self._detached_holders.pop(connection, None)
            self._connection_threads.pop(connection, None)
            if self._idle_task_connections:
                self._idle_task_connections = [
                    entry for entry in self._idle_task_connections if entry[0] is not connection
                ]
        _safe_close(connection)

    def _close_thread_connection(self) -> None:
        """Close and detach the calling task's or thread's dedicated connection."""
        self._close_holder_connection(self._current_holder())

    def _close_holder_connection(self, holder: "_TaskConnectionHolder") -> None:
        """Close and detach the connection owned by ``holder``."""
        holder.depth = 0
        holder.closed = True
        connection = holder.connection
        if connection is not None:
            holder.connection = None
            self._retire_connection(connection)
            holder.created_at = 0.0
            holder.last_used = 0.0


@mypyc_attr(allow_interpreted_subclasses=False)
class _TaskConnectionHolder:
    """Connection state owned by one asyncio task or, outside a task, one thread."""

    __slots__ = (
        "closed",
        "connection",
        "created_at",
        "depth",
        "generation",
        "has_permit",
        "last_used",
        "permit_limiter",
    )

    def __init__(self, generation: int) -> None:
        self.connection: Pg8000Connection | None = None
        self.created_at = 0.0
        self.depth = 0
        self.generation = generation
        self.last_used = 0.0
        self.closed = False
        self.has_permit = False
        self.permit_limiter: threading.BoundedSemaphore | None = None


def _current_async_task() -> "asyncio.Task[Any] | None":
    """Return the active asyncio Task when running inside an event loop, otherwise None."""
    loop = asyncio._get_running_loop()
    return asyncio.current_task(loop) if loop is not None else None


def _is_autocommit_enabled(connection: Any) -> bool:
    """Return whether autocommit is active on a pg8000 connection or compatible test double."""
    if hasattr(connection, "autocommit"):
        return bool(connection.autocommit)
    get_autocommit = getattr(connection, "get_autocommit", None)
    if callable(get_autocommit):
        return bool(get_autocommit())
    return False


def _is_connection_closed(connection: Any) -> bool:
    """Return whether a pg8000 connection socket or compatible test double is already closed."""
    if hasattr(connection, "_usock") and connection._usock is None:
        return True
    return getattr(connection, "closed", False) is True


def _is_in_transaction(connection: Any) -> bool:
    """Return whether a pg8000 connection currently has an open transaction."""
    return bool(getattr(connection, "_in_transaction", getattr(connection, "in_transaction", False)))


def _safe_close(connection: Any) -> None:
    """Close a connection at most once, suppressing pg8000 double-close InterfaceError."""
    if _is_connection_closed(connection):
        return
    with contextlib.suppress(Pg8000InterfaceError, Exception):
        connection.close()
