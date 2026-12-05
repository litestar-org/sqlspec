"""IBM Db2 DRDA (pydrda) connection pools: sync thread/task-scoped and native async bounded pools."""

import asyncio
import contextlib
import inspect
import logging
import threading
import time
import weakref
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pydrda import _typing as typing_module
from sqlspec.adapters.pydrda._typing import PYDRDA_DRIVER_ERRORS
from sqlspec.adapters.pydrda.core import (
    build_connect_kwargs,
    build_connection_config,
    build_set_schema_sql,
    create_mapped_exception,
)
from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, with_cause
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger, log_with_context
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Generator
    from types import TracebackType

__all__ = ("PydrdaAsyncConnectionPool", "PydrdaAsyncPoolConnectionContext", "PydrdaSyncConnectionPool")

logger = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "pydrda"
_MAX_IDLE_TASK_CONNECTIONS: Final[int] = 8
_MISSING: Final[object] = object()


@mypyc_attr(allow_interpreted_subclasses=False)
class PydrdaSyncConnectionPool:
    """Thread-local and task-scoped synchronous connection pool for IBM Db2 via pyDRDA."""

    __slots__ = (
        "_autocommit",
        "_connect_kwargs",
        "_connection_parameters",
        "_connection_registry",
        "_current_schema",
        "_detached_holders",
        "_generation",
        "_health_check_interval",
        "_idle_task_connections",
        "_on_connection_create",
        "_pool_id",
        "_recycle_seconds",
        "_registry_lock",
        "_task_holders",
        "_thread_local",
    )

    def __init__(
        self,
        connection_parameters: dict[str, Any],
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[Any], None] | None" = None,
    ) -> None:
        """Initialize the synchronous pyDRDA connection pool.

        Normalizes ``connection_parameters`` and computes ``drda.connect`` keyword arguments once
        up front. Connection liveness relies on explicit holder closed state and live socket file
        descriptor inspection rather than ``id(connection)`` caches.

        Args:
            connection_parameters: Raw or normalized pyDRDA connection parameters.
            recycle_seconds: Connection recycle threshold in seconds (default 24h; 0 disables).
            health_check_interval: Idle seconds before running a ``SYSIBM.SYSDUMMY1`` health ping.
            on_connection_create: Optional callback executed after connection setup completes.
        """
        normalized = build_connection_config(connection_parameters)
        self._connection_parameters = normalized
        self._connect_kwargs = build_connect_kwargs(normalized)
        self._autocommit = bool(normalized.get("autocommit", True))
        current_schema = normalized.get("current_schema")
        self._current_schema: str | None = str(current_schema) if current_schema is not None else None
        self._thread_local = threading.local()
        self._connection_registry: set[Any] = set()
        self._task_holders: weakref.WeakKeyDictionary[asyncio.Task[Any], _TaskConnectionHolder] = (
            weakref.WeakKeyDictionary()
        )
        self._detached_holders: dict[Any, _TaskConnectionHolder] = {}
        self._idle_task_connections: list[tuple[Any, float, float]] = []
        self._generation = 0
        self._registry_lock = threading.Lock()
        self._recycle_seconds = recycle_seconds
        self._health_check_interval = health_check_interval
        self._on_connection_create = on_connection_create
        self._pool_id = str(uuid4())[:8]

    @property
    def _database_name(self) -> str:
        """Return sanitized database name for structured pool logging."""
        return str(self._connection_parameters.get("database", "unknown"))

    def new_connection(self) -> Any:
        """Open a standalone synchronous pyDRDA connection configured like a pooled one.

        Applies ``SET CURRENT SCHEMA`` before ``on_connection_create`` when ``current_schema`` is
        configured, committing the setup unit of work when ``autocommit`` is enabled. Closes the
        connection on any setup failure before re-raising.

        Returns:
            Any: Newly opened, configured ``drda.connection.Connection``.

        Raises:
            SQLSpecError: When connection creation or setup raises a pyDRDA or socket error.
        """
        try:
            connection = typing_module.drda.connect(**self._connect_kwargs)
        except PYDRDA_DRIVER_ERRORS as exc:
            raise with_cause(create_mapped_exception(exc), exc) from exc

        try:
            if self._current_schema is not None:
                _set_current_schema(connection, self._current_schema, autocommit=self._autocommit)
            if self._on_connection_create is not None:
                self._on_connection_create(connection)
        except BaseException as exc:
            with contextlib.suppress(BaseException):
                connection.close()
            if isinstance(exc, PYDRDA_DRIVER_ERRORS):
                raise with_cause(create_mapped_exception(exc), exc) from exc
            raise

        return connection

    @contextmanager
    def get_connection(self) -> "Generator[Any, None, None]":
        """Yield a thread-local or task-scoped synchronous pyDRDA connection.

        Yields:
            Any: Checked-out synchronous pyDRDA connection.
        """
        connection = self.acquire()
        body_failed = False
        try:
            yield connection
        except BaseException:
            body_failed = True
            holder = self._holder_for_connection(connection)
            if holder is not None and holder.depth <= 1:
                with contextlib.suppress(Exception):
                    self._close_holder_connection(holder)
            raise
        finally:
            if body_failed:
                with contextlib.suppress(Exception):
                    self.release(connection)
            else:
                self.release(connection)

    def close(self) -> None:
        """Close every synchronous connection opened by this pool across all threads and tasks."""
        self._close_thread_connection()
        with self._registry_lock:
            for task_holder in self._task_holders.values():
                task_holder.closed = True
            for detached_holder in self._detached_holders.values():
                detached_holder.closed = True
            orphaned = list(self._connection_registry)
            self._connection_registry.clear()
            self._idle_task_connections.clear()
            self._task_holders.clear()
            self._detached_holders.clear()
            self._generation += 1
        for connection in orphaned:
            with contextlib.suppress(Exception):
                connection.close()

    def acquire(self) -> Any:
        """Acquire a thread-local or task-scoped synchronous pyDRDA connection.

        Returns:
            Any: Open, validated synchronous pyDRDA connection.

        Raises:
            SQLSpecError: When establishing or configuring a connection raises a driver error.
        """
        try:
            connection = self._get_thread_connection()
        except PYDRDA_DRIVER_ERRORS as exc:
            raise with_cause(create_mapped_exception(exc), exc) from exc
        self._current_holder().depth += 1
        return connection

    def release(self, connection: Any) -> None:
        """Release a checked-out connection, rolling back open work on the outermost checkin.

        On outermost release (``holder.depth == 0``), closed or dead-socket connections are
        detached without attempting rollback. Live connections unconditionally execute
        ``connection.rollback()`` because DRDA runs in manual-commit UOW mode; rollback failures
        retire and close the connection before re-raising.

        Args:
            connection: Previously acquired synchronous connection.
        """
        holder = self._holder_for_connection(connection)
        if holder is not None:
            holder.depth = max(0, holder.depth - 1)
        try:
            self._rollback_on_checkin(connection, holder)
        finally:
            if holder is not None and holder.depth == 0:
                self._finish_detached_holder(holder)

    def size(self) -> int:
        """Return the total number of active connections registered across all threads and tasks."""
        with self._registry_lock:
            return len(self._connection_registry)

    def checked_out(self) -> int:
        """Return whether the calling thread or task currently holds a connection."""
        return 1 if self._current_holder().connection is not None else 0

    def _create_connection(self) -> Any:
        """Open a new connection and register it in the shutdown registry."""
        connection = self.new_connection()
        with self._registry_lock:
            self._connection_registry.add(connection)
        return connection

    def _is_connection_alive(self, connection: Any) -> bool:
        """Ping the physical connection with ``SYSIBM.SYSDUMMY1`` and clear its implicit UOW."""
        if not _is_sync_connection_open(connection):
            return False
        try:
            cursor = connection.cursor()
            try:
                cursor.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1")
                cursor.fetchone()
            finally:
                cursor.close()
            connection.rollback()
        except Exception:
            return False
        return True

    def _current_holder(self) -> "_TaskConnectionHolder":
        """Return the connection holder owned by the active asyncio task or current OS thread."""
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
        """Park or close a finished task's connection, deferring active checkouts until release."""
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

    def _park_or_retire(self, connection: Any, holder: "_TaskConnectionHolder") -> None:
        """Park a finished task's open, released connection for reuse or retire it."""
        if (
            holder.depth == 0
            and holder.generation == self._generation
            and not holder.closed
            and _is_sync_connection_open(connection)
        ):
            with self._registry_lock:
                if (
                    holder.generation == self._generation
                    and len(self._idle_task_connections) < _MAX_IDLE_TASK_CONNECTIONS
                ):
                    self._idle_task_connections.append((connection, holder.created_at, holder.last_used))
                    return
        self._retire_connection(connection)

    def _holder_for_connection(self, connection: Any) -> "_TaskConnectionHolder | None":
        """Locate the holder owning ``connection``, even when another task releases it."""
        holder = self._current_holder()
        if holder.connection is connection:
            return holder
        with self._registry_lock:
            detached = self._detached_holders.get(connection)
            if detached is not None:
                return detached
            for task_holder in self._task_holders.values():
                if task_holder.connection is connection:
                    return task_holder
        return None

    def _finish_detached_holder(self, holder: "_TaskConnectionHolder") -> None:
        """Park or close a finished task's connection once its outermost checkout completes."""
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
        """Claim an open parked task connection if one is available."""
        while True:
            with self._registry_lock:
                if not self._idle_task_connections:
                    return False
                connection, created_at, last_used = self._idle_task_connections.pop()
            if not _is_sync_connection_open(connection):
                self._retire_connection(connection)
                continue
            holder.connection = connection
            holder.created_at = created_at
            holder.last_used = last_used
            holder.closed = False
            return True

    def _get_thread_connection(self) -> Any:
        """Retrieve, validate, recycle, or open the connection assigned to the current holder."""
        holder = self._current_holder()
        if holder.generation != self._generation:
            stale = holder.connection
            holder.connection = None
            holder.depth = 0
            holder.created_at = 0.0
            holder.last_used = 0.0
            holder.closed = False
            holder.generation = self._generation
            if stale is not None:
                self._retire_connection(stale)

        if holder.connection is not None and (holder.closed or not _is_sync_connection_open(holder.connection)):
            dead = holder.connection
            holder.connection = None
            holder.depth = 0
            holder.created_at = 0.0
            holder.last_used = 0.0
            holder.closed = False
            self._retire_connection(dead)

        if holder.connection is None and not self._claim_idle_connection(holder):
            holder.connection = self._create_connection()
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
            stale = holder.connection
            holder.connection = None
            holder.depth = 0
            holder.created_at = 0.0
            holder.last_used = 0.0
            holder.closed = True
            self._retire_connection(stale)
            holder.connection = self._create_connection()
            now = time.time()
            holder.created_at = now
            holder.last_used = now
            holder.closed = False
            return holder.connection

        idle_time = now - holder.last_used
        if idle_time > self._health_check_interval and not self._is_connection_alive(holder.connection):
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
            stale = holder.connection
            holder.connection = None
            holder.depth = 0
            holder.created_at = 0.0
            holder.last_used = 0.0
            holder.closed = True
            self._retire_connection(stale)
            holder.connection = self._create_connection()
            now = time.time()
            holder.created_at = now
            holder.closed = False

        holder.last_used = time.time()
        return holder.connection

    def _retire_connection(self, connection: Any) -> None:
        """Mark the owning holder closed, drop ``connection`` from the registry, and close it."""
        holder = self._holder_for_connection(connection)
        if holder is not None:
            holder.closed = True
        with self._registry_lock:
            self._connection_registry.discard(connection)
            detached = self._detached_holders.pop(connection, None)
            if detached is not None:
                detached.closed = True
        with contextlib.suppress(Exception):
            connection.close()

    def _rollback_on_checkin(self, connection: Any, holder: "_TaskConnectionHolder | None") -> None:
        """Roll back pending UOW on outermost checkin or retire closed/broken connections."""
        if holder is None or holder.depth > 0 or holder.connection is not connection:
            return
        if holder.closed or not _is_sync_connection_open(connection):
            self._close_holder_connection(holder)
            return
        try:
            connection.rollback()
        except BaseException:
            self._close_holder_connection(holder)
            raise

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
class PydrdaAsyncPoolConnectionContext:
    """Async context manager that checks a connection out of a ``PydrdaAsyncConnectionPool``."""

    __slots__ = ("_connection", "_pool")

    def __init__(self, pool: "PydrdaAsyncConnectionPool") -> None:
        """Initialize the context manager.

        Args:
            pool: Pool to acquire from and release to.
        """
        self._pool = pool
        self._connection: Any = None

    async def __aenter__(self) -> Any:
        """Acquire a pooled connection.

        Returns:
            Any: The checked-out async pyDRDA connection.
        """
        self._connection = await self._pool.acquire()
        return self._connection

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        """Release the connection back to the pool."""
        connection = self._connection
        self._connection = None
        if connection is None:
            return
        if exc_type is not None:
            with contextlib.suppress(Exception):
                await self._pool.release(connection)
        else:
            await self._pool.release(connection)


@mypyc_attr(allow_interpreted_subclasses=False)
class PydrdaAsyncConnectionPool:
    """Bounded native asyncio pool of ``drda.aio.AsyncConnection`` objects.

    Connects directly on the event loop via ``drda.aio.connect`` without thread offloading.
    At most ``max_size`` connections are checked out or being opened at once; callers waiting
    longer than ``acquire_timeout`` receive ``ConnectionTimeoutError``. Idle connections are
    reused most-recently-released first (LIFO), verified against closed transports, replaced
    once older than ``recycle_seconds``, and pinged via ``SYSIBM.SYSDUMMY1`` when idle longer
    than ``health_check_interval``.
    """

    __slots__ = (
        "_acquire_timeout",
        "_autocommit",
        "_checked_out",
        "_closed",
        "_connect_kwargs",
        "_connection_parameters",
        "_current_schema",
        "_health_check_interval",
        "_idle",
        "_max_size",
        "_on_connection_create",
        "_pool_id",
        "_recycle_seconds",
        "_semaphore_instance",
    )

    def __init__(
        self,
        connection_parameters: dict[str, Any],
        *,
        max_size: int = 10,
        acquire_timeout: float = 30.0,
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[Any], Awaitable[None] | None] | None" = None,
    ) -> None:
        """Initialize the native async pyDRDA connection pool.

        Args:
            connection_parameters: Raw or normalized pyDRDA connection parameters.
            max_size: Maximum number of connections checked out or being opened at once.
            acquire_timeout: Seconds to wait for capacity before raising ``ConnectionTimeoutError``.
            recycle_seconds: Connection age in seconds after which it is replaced (0 disables).
            health_check_interval: Idle seconds before running a ``SYSIBM.SYSDUMMY1`` health ping.
            on_connection_create: Optional callback executed on each new connection; awaited when
                it returns an awaitable.
        """
        normalized = build_connection_config(connection_parameters)
        self._connection_parameters = normalized
        self._connect_kwargs = build_connect_kwargs(normalized)
        self._autocommit = bool(normalized.get("autocommit", True))
        current_schema = normalized.get("current_schema")
        self._current_schema: str | None = str(current_schema) if current_schema is not None else None
        self._max_size = max_size
        self._acquire_timeout = acquire_timeout
        self._recycle_seconds = recycle_seconds
        self._health_check_interval = health_check_interval
        self._on_connection_create = on_connection_create
        self._idle: list[_PydrdaPooledConnection] = []
        self._checked_out: dict[int, _PydrdaPooledConnection] = {}
        self._closed = False
        self._semaphore_instance: asyncio.Semaphore | None = None
        self._pool_id = str(uuid4())[:8]

    @property
    def _semaphore(self) -> asyncio.Semaphore:
        """Return the capacity semaphore, creating it on first use inside the running loop."""
        if self._semaphore_instance is None:
            self._semaphore_instance = asyncio.Semaphore(self._max_size)
        return self._semaphore_instance

    @property
    def _database_name(self) -> str:
        """Return sanitized database name for structured pool logging."""
        return str(self._connection_parameters.get("database", "unknown"))

    async def new_connection(self) -> Any:
        """Open a standalone native async pyDRDA connection configured like a pooled one.

        Calls ``drda.aio.connect`` directly on the running event loop without thread offloading,
        applies ``SET CURRENT SCHEMA`` before ``on_connection_create`` when configured, and closes
        the connection outside ``except`` blocks on any setup failure before re-raising.

        Returns:
            Any: Newly opened, configured ``drda.aio.AsyncConnection``.

        Raises:
            SQLSpecError: When connection creation or setup raises a pyDRDA or socket error.
        """
        try:
            connection = await typing_module.drda.aio.connect(**self._connect_kwargs)
        except PYDRDA_DRIVER_ERRORS as exc:
            raise with_cause(create_mapped_exception(exc), exc) from exc

        setup_error: BaseException | None = None
        try:
            if self._current_schema is not None:
                await _set_current_schema_async(connection, self._current_schema, autocommit=self._autocommit)
            if self._on_connection_create is not None:
                result = self._on_connection_create(connection)
                if inspect.isawaitable(result):
                    await result
        except BaseException as exc:
            setup_error = exc

        if setup_error is not None:
            with contextlib.suppress(BaseException):
                await connection.close()
            if isinstance(setup_error, PYDRDA_DRIVER_ERRORS):
                raise with_cause(create_mapped_exception(setup_error), setup_error) from setup_error
            raise setup_error

        return connection

    async def acquire(self) -> Any:
        """Check a connection out of the pool.

        Returns:
            Any: A pooled ``drda.aio.AsyncConnection``.

        Raises:
            DatabaseConnectionError: When the pool is closed.
            ConnectionTimeoutError: When no capacity frees up within ``acquire_timeout`` seconds.
            SQLSpecError: When establishing or configuring a connection raises a driver error.
        """
        if self._closed:
            msg = "pyDRDA async connection pool is closed"
            raise DatabaseConnectionError(msg)
        semaphore = self._semaphore
        try:
            await asyncio.wait_for(semaphore.acquire(), self._acquire_timeout)
        except TimeoutError as exc:
            msg = f"Timed out after {self._acquire_timeout}s waiting for a pyDRDA connection"
            error = ConnectionTimeoutError(msg)
            error.__cause__ = exc
            raise error from exc
        if self._closed:
            semaphore.release()
            msg = "pyDRDA async connection pool is closed"
            raise DatabaseConnectionError(msg)
        try:
            record = await self._checkout()
        except BaseException as exc:
            semaphore.release()
            if isinstance(exc, PYDRDA_DRIVER_ERRORS):
                raise with_cause(create_mapped_exception(exc), exc) from exc
            raise
        if self._closed:
            record.closed = True
            try:
                await self._close_connection(record.connection)
            finally:
                semaphore.release()
                if not self._checked_out:
                    self._semaphore_instance = None
            msg = "pyDRDA async connection pool is closed"
            raise DatabaseConnectionError(msg)
        self._checked_out[id(record.connection)] = record
        return record.connection

    async def release(self, connection: Any) -> None:
        """Return a checked-out connection to the pool.

        Connections not tracked by the pool are ignored. When the pool is open, closed or
        broken-transport connections are discarded without attempting rollback, whereas open
        connections unconditionally execute ``await connection.rollback()`` to clear any implicit
        DRDA unit of work before returning to the idle stack. After ``close()``, checked-out
        connections are closed on release.

        Args:
            connection: Connection previously returned by ``acquire()``.
        """
        conn_id = id(connection)
        record = self._checked_out.get(conn_id)
        if record is None or record.connection is not connection:
            log_with_context(
                logger,
                logging.DEBUG,
                "pool.connection.release.unknown",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                database=self._database_name,
            )
            return
        if not self._closed:
            if record.closed or not _is_async_connection_open(connection):
                with contextlib.suppress(Exception):
                    await self.discard(connection)
                return
            rollback_error: BaseException | None = None
            try:
                await connection.rollback()
            except BaseException as exc:
                rollback_error = exc
            if rollback_error is not None:
                with contextlib.suppress(Exception):
                    await self.discard(connection)
                raise rollback_error
        record = self._checked_out.pop(conn_id, None)
        if record is None:
            return
        try:
            if self._closed or record.closed or not _is_async_connection_open(connection):
                record.closed = True
                await self._close_connection(connection)
            else:
                record.last_used = time.monotonic()
                self._idle.append(record)
        finally:
            if self._semaphore_instance is not None:
                self._semaphore_instance.release()
                if self._closed and not self._checked_out:
                    self._semaphore_instance = None

    async def discard(self, connection: Any) -> None:
        """Close a checked-out connection instead of returning it to the pool.

        Marks the tracked record closed and frees the capacity permit even when closing fails,
        preventing both reuse of closed transports and capacity leaks.

        Args:
            connection: Connection previously returned by ``acquire()``.
        """
        conn_id = id(connection)
        record = self._checked_out.get(conn_id)
        if record is not None and record.connection is connection:
            self._checked_out.pop(conn_id, None)
            record.closed = True
        else:
            record = None
        try:
            await connection.close()
        finally:
            if record is not None and self._semaphore_instance is not None:
                self._semaphore_instance.release()
                if self._closed and not self._checked_out:
                    self._semaphore_instance = None

    def get_connection(self) -> "PydrdaAsyncPoolConnectionContext":
        """Return an async context manager that acquires and releases a pooled connection.

        Returns:
            PydrdaAsyncPoolConnectionContext: The connection context manager.
        """
        return PydrdaAsyncPoolConnectionContext(self)

    async def close(self) -> None:
        """Close the pool and every idle connection.

        Checked-out connections are closed when they are subsequently released.
        """
        self._closed = True
        idle = self._idle
        self._idle = []
        for record in idle:
            record.closed = True
            await self._close_connection(record.connection)
        if not self._checked_out:
            self._semaphore_instance = None

    def size(self) -> int:
        """Return the number of open connections owned by the pool."""
        return len(self._idle) + len(self._checked_out)

    def checked_out(self) -> int:
        """Return the number of connections currently checked out."""
        return len(self._checked_out)

    async def _checkout(self) -> "_PydrdaPooledConnection":
        """Pop a reusable idle connection LIFO, or open a new one when none is left."""
        while self._idle:
            record = self._idle.pop()
            reuse_error: BaseException | None = None
            reusable = False
            try:
                reusable = await self._is_reusable(record)
            except BaseException as exc:
                reuse_error = exc
            if reuse_error is not None:
                record.closed = True
                await self._close_connection(record.connection)
                raise reuse_error
            if reusable:
                return record
            record.closed = True
            await self._close_connection(record.connection)
        connection = await self.new_connection()
        now = time.monotonic()
        return _PydrdaPooledConnection(connection, now, now)

    async def _is_reusable(self, record: "_PydrdaPooledConnection") -> bool:
        """Apply liveness, recycle age, and idle health-ping checks to an idle connection."""
        if record.closed or not _is_async_connection_open(record.connection):
            return False
        now = time.monotonic()
        if self._recycle_seconds > 0 and now - record.created_at > self._recycle_seconds:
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
            return False
        idle_time = now - record.last_used
        if idle_time > self._health_check_interval and not await self._is_connection_alive(record.connection):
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
            return False
        return True

    async def _is_connection_alive(self, connection: Any) -> bool:
        """Ping the connection with ``SELECT 1 FROM SYSIBM.SYSDUMMY1`` and roll back its UOW.

        Closes the cursor outside exception handling so MyPyC-compiled coroutine cleanup does not
        retain the failed query exception as its caller's ambient exception.
        """
        if not _is_async_connection_open(connection):
            return False
        cursor: Any = None
        pending_error: BaseException | None = None
        try:
            cursor_or_coro = connection.cursor()
            cursor = await cursor_or_coro if inspect.isawaitable(cursor_or_coro) else cursor_or_coro
            await cursor.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1")
            await cursor.fetchone()
        except BaseException as exc:
            pending_error = exc
        if cursor is not None:
            try:
                close_result = cursor.close()
                if inspect.isawaitable(close_result):
                    await close_result
            except BaseException as exc:
                if pending_error is None or isinstance(pending_error, Exception):
                    pending_error = exc
        if pending_error is None:
            try:
                await connection.rollback()
            except BaseException as exc:
                pending_error = exc
        if pending_error is not None and not isinstance(pending_error, Exception):
            raise pending_error
        return pending_error is None

    async def _close_connection(self, connection: Any) -> None:
        """Close an async connection, suppressing driver errors."""
        with contextlib.suppress(Exception):
            await connection.close()


@mypyc_attr(allow_interpreted_subclasses=False)
class _PydrdaPooledConnection:
    """Idle-stack and checkout record for one pooled async pyDRDA connection."""

    __slots__ = ("closed", "connection", "created_at", "last_used")

    def __init__(self, connection: Any, created_at: float, last_used: float) -> None:
        self.connection = connection
        self.created_at = created_at
        self.last_used = last_used
        self.closed = False


@mypyc_attr(allow_interpreted_subclasses=False)
class _TaskConnectionHolder:
    """Connection state owned by one asyncio task or, outside a task, one OS thread."""

    __slots__ = ("closed", "connection", "created_at", "depth", "generation", "last_used")

    def __init__(self, generation: int) -> None:
        self.connection: Any = None
        self.created_at = 0.0
        self.depth = 0
        self.generation = generation
        self.last_used = 0.0
        self.closed = False


def _is_sync_connection_open(connection: Any) -> bool:
    """Inspect socket file descriptor state and ``is_connect()`` to detect closed pydrda connections.

    ``pydrda==0.6.4`` leaves ``connection.sock`` non-``None`` after ``Connection.close()`` so
    ``connection.is_connect()`` continues returning ``True``. Checking ``sock.fileno() >= 0``
    catches closed sockets without relying on ``is_connect()`` alone or caching object IDs.
    """
    sock = getattr(connection, "sock", _MISSING)
    if sock is None:
        return False
    if sock is not _MISSING:
        fileno = getattr(sock, "fileno", None)
        if callable(fileno):
            try:
                fd = fileno()
                if not isinstance(fd, int) or fd < 0:
                    return False
            except (OSError, ValueError):
                return False
    is_connect = getattr(connection, "is_connect", None)
    return not (callable(is_connect) and not bool(is_connect()))


def _set_current_schema(connection: Any, schema: str, *, autocommit: bool) -> None:
    """Execute ``SET CURRENT SCHEMA`` and commit the setup unit of work when autocommit is enabled."""
    sql = build_set_schema_sql(schema)
    cursor = connection.cursor()
    pending_exception: BaseException | None = None
    try:
        cursor.execute(sql)
    except BaseException as exc:
        pending_exception = exc
    try:
        cursor.close()
    except BaseException as exc:
        if pending_exception is None:
            pending_exception = exc
    if pending_exception is not None:
        raise pending_exception
    if autocommit:
        connection.commit()


def _is_writer_closing(writer: Any) -> bool:
    """Return ``True`` when an asyncio stream writer or its transport reports closing."""
    is_closing = getattr(writer, "is_closing", None)
    if callable(is_closing) and bool(is_closing()):
        return True
    transport = getattr(writer, "transport", None)
    if transport is not None:
        transport_is_closing = getattr(transport, "is_closing", None)
        if callable(transport_is_closing) and bool(transport_is_closing()):
            return True
    return False


def _is_async_connection_open(connection: Any) -> bool:
    """Inspect writer transport state, socket fd, and ``is_connect()`` for async pydrda connections.

    Checks direct ``connection.writer``, nested ``sock.writer`` / ``sock._writer`` transports,
    socket file descriptors, and ``is_connect()`` so closed transports are detected even when
    ``is_connect()`` continues returning ``True``.
    """
    writer = getattr(connection, "writer", None)
    if writer is not None and _is_writer_closing(writer):
        return False
    sock = getattr(connection, "sock", _MISSING)
    if sock is None:
        return False
    if sock is not _MISSING:
        sock_writer = getattr(sock, "writer", _MISSING)
        if sock_writer is None:
            return False
        if sock_writer is not _MISSING and _is_writer_closing(sock_writer):
            return False
        sock_private_writer = getattr(sock, "_writer", _MISSING)
        if sock_private_writer is None:
            return False
        if sock_private_writer is not _MISSING and _is_writer_closing(sock_private_writer):
            return False
        fileno = getattr(sock, "fileno", None)
        if callable(fileno):
            try:
                fd = fileno()
                if not isinstance(fd, int) or fd < 0:
                    return False
            except (OSError, ValueError):
                return False
    is_connect = getattr(connection, "is_connect", None)
    return not (callable(is_connect) and not bool(is_connect()))


async def _set_current_schema_async(connection: Any, schema: str, *, autocommit: bool) -> None:
    """Execute ``SET CURRENT SCHEMA`` asynchronously and commit when autocommit is enabled.

    Supports both synchronous ``connection.cursor()`` (native ``drda.aio``) and awaitable cursor
    factories, closing the cursor outside ``except`` blocks for MyPyC coroutine safety.
    """
    sql = build_set_schema_sql(schema)
    cursor: Any = None
    pending_error: BaseException | None = None
    try:
        cursor_or_coro = connection.cursor()
        cursor = await cursor_or_coro if inspect.isawaitable(cursor_or_coro) else cursor_or_coro
        await cursor.execute(sql)
    except BaseException as exc:
        pending_error = exc
    if cursor is not None:
        try:
            close_result = cursor.close()
            if inspect.isawaitable(close_result):
                await close_result
        except BaseException as exc:
            if pending_error is None:
                pending_error = exc
    if pending_error is not None:
        raise pending_error
    if autocommit:
        await connection.commit()


def _current_async_task() -> "asyncio.Task[Any] | None":
    """Return the active asyncio task when running inside an event loop, otherwise ``None``."""
    loop = asyncio._get_running_loop()
    return asyncio.current_task(loop) if loop is not None else None
