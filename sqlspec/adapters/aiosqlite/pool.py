"""Multi-connection pool for aiosqlite."""

import asyncio
import logging
import time
from contextlib import suppress
from inspect import isawaitable
from threading import Thread
from typing import TYPE_CHECKING, Any, Final, cast
from urllib.parse import parse_qs, unquote, urlsplit

from mypy_extensions import mypyc_attr

from sqlspec.adapters.aiosqlite._typing import aiosqlite_module as aiosqlite
from sqlspec.adapters.aiosqlite._typing import aiosqlite_sqlite_module as sqlite3
from sqlspec.adapters.aiosqlite.core import (
    create_mapped_exception,
    end_transaction,
    is_read_only_sqlite_config,
    run_on_worker_thread,
)
from sqlspec.exceptions import ConnectionTimeoutError, ImproperConfigurationError, SQLSpecError, with_cause
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger, log_with_context
from sqlspec.utils.sync_tools import exit_async_context
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence
    from types import TracebackType

    from sqlspec.adapters.aiosqlite._typing import AiosqliteConnection

try:
    from librt.time import time as _now
except ImportError:
    from time import time as _now

__all__ = (
    "AiosqliteConnectTimeoutError",
    "AiosqliteConnectionPool",
    "AiosqlitePoolClosedError",
    "AiosqlitePoolConnection",
    "AiosqlitePoolConnectionContext",
)

logger: Final = get_logger(POOL_LOGGER_NAME)

_ADAPTER_NAME: Final = "aiosqlite"
SQLITE_BUSY_TIMEOUT: Final = 5000
SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS: Final = False
SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS: Final = True
SQLITE_MEMORY_CACHE_SIZE: Final = -16000
SQLITE_WAL_SWITCH_ATTEMPTS: Final = 50
SQLITE_WAL_SWITCH_DELAY: Final = 0.01
_SESSION_BASELINE_PRAGMAS: Final[tuple[tuple[str, str], ...]] = (
    ("foreign_keys", "OFF"),
    ("query_only", "OFF"),
    ("trusted_schema", "ON"),
    ("cell_size_check", "OFF"),
    ("recursive_triggers", "OFF"),
)
_TEMP_OBJECT_DROP_ORDER: Final[tuple[str, ...]] = ("trigger", "view", "index", "table")


class AiosqlitePoolClosedError(SQLSpecError):
    """Pool has been closed and cannot accept new operations."""


class AiosqliteConnectTimeoutError(ConnectionTimeoutError):
    """Connection could not be established within the specified timeout period."""


@mypyc_attr(allow_interpreted_subclasses=False)
class AiosqlitePoolConnection:
    """Wrapper for database connections in the pool."""

    __slots__ = ("_closed", "_healthy", "connection", "id", "idle_since")

    def __init__(self, connection: "AiosqliteConnection") -> None:
        """Initialize pool connection wrapper.

        Args:
            connection: The raw aiosqlite connection
        """
        self.id = uuid4().hex
        self.connection = connection
        self.idle_since: float | None = None
        self._closed = False
        self._healthy = True

    @property
    def idle_time(self) -> float:
        """Get idle time in seconds.

        Returns:
            Idle time in seconds, 0.0 if connection is in use
        """
        if self.idle_since is None:
            return 0.0
        return _now() - self.idle_since

    @property
    def is_closed(self) -> bool:
        """Check if connection is closed.

        Returns:
            True if connection is closed
        """
        return self._closed

    @property
    def is_healthy(self) -> bool:
        """Check if connection was healthy on last check.

        Returns:
            True if connection is presumed healthy
        """
        return self._healthy and not self._closed

    def mark_as_in_use(self) -> None:
        """Mark connection as in use."""
        self.idle_since = None

    def mark_as_idle(self) -> None:
        """Mark connection as idle."""
        self.idle_since = _now()

    def mark_unhealthy(self) -> None:
        """Mark connection as unhealthy."""
        self._healthy = False

    async def is_alive(self) -> bool:
        """Check if connection is alive and functional.

        Returns:
            True if connection is healthy
        """
        if self._closed:
            self._healthy = False
            return False
        try:
            cursor = await self.connection.execute("SELECT 1")
            if cursor is not None and callable(getattr(cursor, "close", None)):
                with suppress(Exception):
                    await cursor.close()
        except Exception:
            self._healthy = False
            return False
        else:
            self._healthy = True
            return True

    async def reset(self) -> None:
        """Reset connection to clean state."""
        if self._closed:
            return
        with suppress(Exception):
            await end_transaction(self.connection, commit=False)

    async def close(self) -> None:
        """Close the connection."""
        if self._closed:
            return
        try:
            with suppress(Exception):
                await end_transaction(self.connection, commit=False)
            await self.connection.close()
        except Exception:
            log_with_context(
                logger, logging.DEBUG, "pool.connection.close.error", adapter=_ADAPTER_NAME, connection_id=self.id
            )
        finally:
            self._closed = True


@mypyc_attr(allow_interpreted_subclasses=False)
class AiosqlitePoolConnectionContext:
    """Async context manager for pooled aiosqlite connections."""

    __slots__ = ("_connection", "_pool")

    def __init__(self, pool: "AiosqliteConnectionPool") -> None:
        """Initialize the context manager.

        Args:
            pool: Connection pool instance.
        """
        self._pool = pool
        self._connection: AiosqlitePoolConnection | None = None

    async def __aenter__(self) -> "AiosqliteConnection":
        self._connection = await self._pool.acquire()
        return self._connection.connection

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        connection = self._connection
        if connection is None:
            return False
        self._connection = None
        raw_connection = connection.connection
        commit_error: BaseException | None = None
        if exc_type is None and not connection.is_closed:
            try:
                await end_transaction(raw_connection, commit=True)
            except BaseException as exc:
                commit_error = exc
            else:
                await self._pool._release_checked(connection)
                return False
        if commit_error is not None:
            try:
                await end_transaction(raw_connection, commit=False)
            except BaseException:
                connection.mark_unhealthy()
            await self._pool._release_checked(connection)
            raise commit_error
        await self._pool.release(connection)
        return False


@mypyc_attr(allow_interpreted_subclasses=False)
class AiosqliteConnectionPool:
    """Multi-connection pool for aiosqlite."""

    __slots__ = (
        "_abandoned_workers",
        "_anchor_connection",
        "_closed_event",
        "_connect_timeout",
        "_connection_parameters",
        "_connection_registry",
        "_enable_foreign_keys",
        "_enable_optimizations",
        "_health_check_interval",
        "_idle_timeout",
        "_in_flight_creations",
        "_is_read_only",
        "_lock",
        "_min_size",
        "_on_connection_create",
        "_operation_timeout",
        "_pool_id",
        "_pool_size",
        "_queue",
        "_reset_session_on_release",
        "_runtime_setup",
        "_warmed",
    )

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        pool_size: int = 5,
        min_size: int = 0,
        connect_timeout: float = 30.0,
        idle_timeout: float = 24 * 60 * 60,
        operation_timeout: float = 10.0,
        health_check_interval: float = 30.0,
        enable_optimizations: bool = SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS,
        enable_foreign_keys: bool = SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS,
        on_connection_create: "Callable[[AiosqliteConnection], Awaitable[None]] | None" = None,
        runtime_setup: "dict[str, Any] | None" = None,
        is_read_only: bool = False,
        reset_session_on_release: bool = False,
    ) -> None:
        """Initialize connection pool.

        Args:
            connection_parameters: SQLite connection parameters
            pool_size: Maximum number of connections in the pool
            min_size: Minimum connections to pre-create (pool warming)
            connect_timeout: Maximum time to wait for connection acquisition
            idle_timeout: Maximum time a connection can remain idle
            operation_timeout: Maximum time for connection operations
            health_check_interval: Seconds of idle time before running health check
            enable_optimizations: Whether to apply performance PRAGMAs
            enable_foreign_keys: Whether to enable foreign-key enforcement
            on_connection_create: Async callback executed when connection is created
            runtime_setup: Runtime feature setup to apply to new connections
            is_read_only: Enforce read-only queries and omit write PRAGMAs.
            reset_session_on_release: Drop temp objects, detach databases, and restore baseline PRAGMAs when a
                connection is released.
        """
        self._is_read_only = is_read_only or is_read_only_sqlite_config(connection_parameters)
        self._connection_parameters = connection_parameters
        self._pool_size = pool_size
        self._min_size = min(min_size, pool_size)
        self._connect_timeout = connect_timeout
        self._idle_timeout = idle_timeout
        self._operation_timeout = operation_timeout
        self._health_check_interval = health_check_interval
        self._enable_optimizations = enable_optimizations
        self._enable_foreign_keys = enable_foreign_keys
        self._on_connection_create = on_connection_create
        self._runtime_setup = runtime_setup
        self._reset_session_on_release = reset_session_on_release

        self._anchor_connection: sqlite3.Connection | None = None
        self._abandoned_workers: set[Thread] = set()
        self._connection_registry: dict[str, AiosqlitePoolConnection] = {}
        self._in_flight_creations = 0
        self._warmed = False
        self._pool_id = uuid4().hex[:8]

        self._queue: asyncio.Queue[AiosqlitePoolConnection] = asyncio.Queue(maxsize=self._pool_size)
        self._lock: asyncio.Lock = asyncio.Lock()
        self._closed_event: asyncio.Event = asyncio.Event()

    @property
    def is_closed(self) -> bool:
        """Check if pool is closed.

        Returns:
            True if pool is closed
        """
        return self._closed_event.is_set()

    @property
    def _database_name(self) -> str:
        """Get sanitized database name for logging."""
        db = self._connection_parameters.get("database", "unknown")
        return str(db).split("/")[-1] if db else "unknown"

    def size(self) -> int:
        """Get total number of connections in pool.

        Returns:
            Total connection count
        """
        return len(self._connection_registry)

    def checked_out(self) -> int:
        """Get number of checked out connections.

        Returns:
            Number of connections currently in use
        """
        return len(self._connection_registry) - self._queue.qsize()

    async def new_connection(self) -> "AiosqliteConnection":
        """Open a standalone connection configured exactly like a pooled one.

        The result is owned by the caller: the pool neither tracks nor closes it.

        Returns:
            A newly opened, fully configured connection.
        """
        return await _open_configured_connection(
            self._connection_parameters,
            enable_optimizations=self._enable_optimizations,
            enable_foreign_keys=self._enable_foreign_keys,
            on_connection_create=self._on_connection_create,
            runtime_setup=self._runtime_setup,
            is_read_only=self._is_read_only,
            pool_id=self._pool_id,
            detach_worker=self._detach_worker,
            discard_connection=self._discard_connection,
        )

    async def acquire(self) -> AiosqlitePoolConnection:
        """Acquire a connection from the pool.

        Returns:
            Available connection

        Raises:
            AiosqliteConnectTimeoutError: If acquisition times out
        """
        fast_connection = self._try_acquire_idle_connection()
        if fast_connection is not None:
            return fast_connection
        try:
            connection = await asyncio.wait_for(self._get_connection(), timeout=self._connect_timeout)
        except AiosqlitePoolClosedError:
            raise
        except TimeoutError as e:
            msg = f"Connection acquisition timed out after {self._connect_timeout}s"
            error = AiosqliteConnectTimeoutError(msg)
            error.__cause__ = e
            raise error from e

        return connection

    async def release(self, connection: AiosqlitePoolConnection) -> None:
        """Release a connection back to the pool.

        Args:
            connection: Connection to release
        """
        if self._closed_event.is_set():
            await self._retire_connection(connection)
            return

        if connection.id not in self._connection_registry:
            log_with_context(
                logger,
                logging.WARNING,
                "pool.connection.release.unknown",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
            )
            return

        raw_conn = connection.connection
        if not connection.is_healthy or connection.is_closed or getattr(raw_conn, "_connection", True) is None:
            connection.mark_unhealthy()
            await self._retire_connection(connection, reason="unhealthy")
            return

        reset_error: BaseException | None = None
        try:
            await end_transaction(raw_conn, commit=False)
            if self._reset_session_on_release:
                await self._reset_connection(raw_conn)
            connection.idle_since = _now()
            self._queue.put_nowait(connection)
        except BaseException as e:
            reset_error = e
        if reset_error is None:
            return
        if isinstance(reset_error, Exception):
            log_with_context(
                logger,
                logging.WARNING,
                "pool.connection.reset.error",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
                error=str(reset_error),
            )
            connection.mark_unhealthy()
            await self._retire_connection(connection)
            return
        connection.mark_unhealthy()
        await self._retire_connection(connection)
        raise reset_error

    def get_connection(self) -> "AiosqlitePoolConnectionContext":
        """Get a connection with automatic release."""
        return AiosqlitePoolConnectionContext(self)

    async def close(self) -> None:
        """Close the connection pool and join the worker threads it tracks.

        Registered connections are closed concurrently, each close bounded by the operation
        timeout; a close that times out force-stops its worker. The worker threads of those
        connections and of connections whose creation or retirement was interrupted are then
        joined under one shared operation timeout. A worker still alive when that timeout
        elapses is logged and left running. A connection whose creation is still in progress
        is discarded by its creator, which joins its worker and raises
        ``AiosqlitePoolClosedError``.
        """
        if self.is_closed:
            return
        self._closed_event.set()

        while not self._queue.empty():
            self._queue.get_nowait()

        async with self._lock:
            connections = list(self._connection_registry.values())
            self._connection_registry.clear()
            anchor = self._anchor_connection
            self._anchor_connection = None

        if connections:
            for conn in connections:
                with suppress(Exception):
                    raw_conn = getattr(conn.connection, "_conn", None)
                    if raw_conn is not None:
                        raw_conn.interrupt()
            close_tasks = [asyncio.wait_for(conn.close(), timeout=self._operation_timeout) for conn in connections]
            results = await asyncio.gather(*close_tasks, return_exceptions=True)

            for i, result in enumerate(results):
                if isinstance(result, Exception):
                    if isinstance(result, asyncio.TimeoutError):
                        await self._force_stop_connection(connections[i], reason="pool_close_timeout")
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "pool.close.connection.error",
                        adapter=_ADAPTER_NAME,
                        pool_id=self._pool_id,
                        connection_id=connections[i].id,
                        error=str(result),
                    )
            for conn in connections:
                self._detach_worker(conn.connection)
        if anchor is not None:
            with suppress(Exception):
                anchor.close()
        await self._join_abandoned_workers()

    async def _release_checked(self, connection: AiosqlitePoolConnection) -> None:
        """Return a connection whose transaction state was already finalized on the worker thread."""
        if self._closed_event.is_set():
            await self._retire_connection(connection)
            return
        if connection.id not in self._connection_registry:
            log_with_context(
                logger,
                logging.WARNING,
                "pool.connection.release.unknown",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
            )
            return
        if (
            not connection.is_healthy
            or connection.is_closed
            or getattr(connection.connection, "_connection", True) is None
        ):
            connection.mark_unhealthy()
            await self._retire_connection(connection, reason="unhealthy")
            return
        if self._reset_session_on_release:
            reset_error: BaseException | None = None
            try:
                await self._reset_connection(connection.connection)
            except BaseException as e:
                reset_error = e
            if reset_error is not None:
                if isinstance(reset_error, Exception):
                    log_with_context(
                        logger,
                        logging.DEBUG,
                        "pool.connection.reset.error",
                        adapter=_ADAPTER_NAME,
                        pool_id=self._pool_id,
                        connection_id=connection.id,
                        error_type=type(reset_error).__name__,
                    )
                connection.mark_unhealthy()
                await self._retire_connection(connection, reason="reset_failed")
                if not isinstance(reset_error, Exception):
                    raise reset_error
                return
        if (
            self._closed_event.is_set()
            or connection.id not in self._connection_registry
            or connection.is_closed
            or not connection.is_healthy
        ):
            await self._retire_connection(connection)
            return
        connection.idle_since = _now()
        queue_full = False
        try:
            self._queue.put_nowait(connection)
        except asyncio.QueueFull:
            queue_full = True
        if queue_full:
            await self._retire_connection(connection)

    async def _reset_connection(self, raw_connection: "AiosqliteConnection") -> None:
        runtime_pragmas = self._runtime_setup.get("pragmas", ()) if self._runtime_setup is not None else ()
        await _reset_session_state(
            raw_connection,
            query_only=self._is_read_only,
            foreign_keys=self._enable_foreign_keys,
            busy_timeout=self._enable_optimizations,
            runtime_pragmas=runtime_pragmas,
        )

    def _set_connect_proxy_daemon(self, connect_proxy: Any) -> None:
        """Set daemon mode on aiosqlite worker thread before await."""
        _set_connect_proxy_daemon(connect_proxy, pool_id=self._pool_id, database_name=self._database_name)

    def _detach_worker(self, connection: Any) -> None:
        """Make sure a connection's worker thread is stopping and keep it until the pool joins it.

        Requests a stop when the connection has not already queued one, without awaiting the
        result, so the call is safe inside a cancelled task.

        Args:
            connection: An aiosqlite connection or connection proxy.
        """
        worker = _worker_thread(connection)
        if worker is None or not worker.is_alive():
            return
        if getattr(connection, "_running", False):
            with suppress(Exception):
                connection.stop()
        self._abandoned_workers = {thread for thread in self._abandoned_workers if thread.is_alive()}
        self._abandoned_workers.add(worker)

    async def _discard_connection(self, connection: "AiosqliteConnection") -> None:
        """Close a connection that never entered the pool and track its worker thread.

        Args:
            connection: The connection to discard.
        """
        try:
            with suppress(BaseException):
                await connection.close()
        finally:
            self._detach_worker(connection)

    async def _join_abandoned_workers(self) -> None:
        """Wait for tracked worker threads to exit, bounded by the operation timeout."""
        workers = [thread for thread in self._abandoned_workers if thread.is_alive()]
        self._abandoned_workers.clear()
        if not workers:
            return
        await asyncio.to_thread(_join_threads, workers, self._operation_timeout)
        for worker in workers:
            if worker.is_alive():
                log_with_context(
                    logger,
                    logging.WARNING,
                    "pool.close.worker.timeout",
                    adapter=_ADAPTER_NAME,
                    pool_id=self._pool_id,
                    worker=worker.name,
                    timeout_seconds=self._operation_timeout,
                )

    async def _force_stop_connection(self, connection: AiosqlitePoolConnection, *, reason: str) -> None:
        """Force-stop aiosqlite worker thread when graceful close times out."""
        with suppress(Exception):
            raw_conn = getattr(connection.connection, "_conn", None)
            if raw_conn is not None:
                raw_conn.interrupt()
        try:
            stop_method = getattr(connection.connection, "stop", None)
            if stop_method is None:
                log_with_context(
                    logger,
                    logging.DEBUG,
                    "pool.connection.force_stop.unavailable",
                    adapter=_ADAPTER_NAME,
                    pool_id=self._pool_id,
                    connection_id=connection.id,
                    reason=reason,
                )
                return
        except Exception:
            log_with_context(
                logger,
                logging.DEBUG,
                "pool.connection.force_stop.unavailable",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
                reason=reason,
            )
            return

        try:
            stop_result = stop_method()
            if isawaitable(stop_result):
                await asyncio.wait_for(stop_result, timeout=self._operation_timeout)
            log_with_context(
                logger,
                logging.DEBUG,
                "pool.connection.force_stop.success",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
                reason=reason,
            )
        except TimeoutError:
            log_with_context(
                logger,
                logging.WARNING,
                "pool.connection.force_stop.timeout",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
                timeout_seconds=self._operation_timeout,
                reason=reason,
            )
        except Exception as e:
            log_with_context(
                logger,
                logging.WARNING,
                "pool.connection.force_stop.error",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
                reason=reason,
                error=str(e),
            )

    async def _create_connection(self) -> AiosqlitePoolConnection:
        """Create a new pooled connection and register it.

        A connection whose creation finishes after the pool closed is closed and its worker
        thread joined before the error is raised.

        Returns:
            New pool connection instance

        Raises:
            AiosqlitePoolClosedError: The pool closed while the connection was being created.
        """
        connection = await self.new_connection()
        registered = False
        register_error: BaseException | None = None
        pool_connection: AiosqlitePoolConnection | None = None
        try:
            pool_connection = AiosqlitePoolConnection(connection)
            pool_connection.mark_as_idle()

            _, is_shared_memory = _classify_memory_mode(self._connection_parameters)
            raw_conn = getattr(connection, "_conn", None)

            async with self._lock:
                if not self.is_closed:
                    if (
                        is_shared_memory
                        and self._anchor_connection is None
                        and isinstance(raw_conn, sqlite3.Connection)
                    ):
                        with suppress(Exception):
                            sqlite_kwargs = {
                                k: v for k, v in self._connection_parameters.items() if k != "iter_chunk_size"
                            }
                            sqlite_kwargs.setdefault("check_same_thread", False)
                            self._anchor_connection = sqlite3.connect(**sqlite_kwargs)
                    self._connection_registry[pool_connection.id] = pool_connection
                    registered = True
        except BaseException as exc:
            register_error = exc
        if not registered:
            await self._discard_connection(connection)
            if self.is_closed:
                await self._join_abandoned_workers()
        if register_error is not None:
            raise register_error

        if not registered or pool_connection is None:
            msg = "Pool closed during connection creation"
            raise AiosqlitePoolClosedError(msg)
        return pool_connection

    async def _claim_if_healthy(self, connection: AiosqlitePoolConnection) -> bool:
        """Check if connection is healthy and claim it.

        Uses passive health checks: connections idle less than health_check_interval
        are assumed healthy based on their last known state. Active health checks
        (SELECT 1) are only performed on long-idle connections.

        Args:
            connection: Connection to check and claim

        Returns:
            True if connection was claimed
        """
        if connection.idle_time > self._idle_timeout:
            await self._retire_connection(connection, reason="idle_timeout")
            return False

        if not connection.is_healthy:
            await self._retire_connection(connection, reason="unhealthy")
            return False

        if connection.idle_time > self._health_check_interval:
            health_timeout: TimeoutError | None = None
            try:
                is_alive = await asyncio.wait_for(connection.is_alive(), timeout=self._operation_timeout)
                if not is_alive:
                    await self._retire_connection(connection, reason="health_check_failed")
                    return False
            except TimeoutError as exc:
                health_timeout = exc
            if health_timeout is not None:
                await self._retire_connection(connection, reason="health_check_timeout")
                return False

        connection.mark_as_in_use()
        return True

    async def _retire_connection(self, connection: AiosqlitePoolConnection, *, reason: str | None = None) -> None:
        """Retire a connection from the pool.

        Args:
            connection: Connection to retire
            reason: Optional reason for retirement
        """
        if reason:
            log_with_context(
                logger,
                logging.DEBUG,
                "pool.connection.retire",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                connection_id=connection.id,
                reason=reason,
            )
        async with self._lock:
            self._connection_registry.pop(connection.id, None)

        close_timed_out = False
        try:
            try:
                await asyncio.wait_for(connection.close(), timeout=self._operation_timeout)
            except TimeoutError:
                close_timed_out = True
            if close_timed_out:
                log_with_context(
                    logger,
                    logging.WARNING,
                    "pool.connection.close.timeout",
                    adapter=_ADAPTER_NAME,
                    pool_id=self._pool_id,
                    connection_id=connection.id,
                    timeout_seconds=self._operation_timeout,
                )
                await self._force_stop_connection(connection, reason="retire_close_timeout")
        finally:
            self._detach_worker(connection.connection)

    async def _try_provision_new_connection(self) -> "AiosqlitePoolConnection | None":
        """Try to create a new connection if under capacity.

        Returns:
            New connection if successful, None if at capacity
        """
        async with self._lock:
            if len(self._connection_registry) + self._in_flight_creations >= self._pool_size:
                return None
            self._in_flight_creations += 1

        created: AiosqlitePoolConnection | None = None
        create_error: BaseException | None = None
        try:
            created = await self._create_connection()
            created.mark_as_in_use()
        except BaseException as exc:
            create_error = exc
            log_with_context(
                logger,
                logging.WARNING,
                "pool.connection.create.error",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                database=self._database_name,
                pool_size=len(self._connection_registry),
                max_size=self._pool_size,
            )
        async with self._lock:
            self._in_flight_creations -= 1
        if create_error is not None:
            raise create_error
        return created

    async def _wait_for_healthy_connection(self) -> AiosqlitePoolConnection:
        """Wait for a healthy connection to become available.

        Returns:
            Available healthy connection

        Raises:
            AiosqlitePoolClosedError: If pool is closed while waiting
        """
        while True:
            get_connection_task = asyncio.create_task(self._queue.get())
            pool_closed_task = asyncio.create_task(self._closed_event.wait())
            pending: set[asyncio.Task[Any]] = {get_connection_task, pool_closed_task}
            claimed = False
            claimed_connection: AiosqlitePoolConnection | None = None
            wait_error: BaseException | None = None

            try:
                done, pending = await asyncio.wait(
                    {get_connection_task, pool_closed_task}, return_when=asyncio.FIRST_COMPLETED
                )

                if pool_closed_task in done:
                    msg = "Pool closed during connection acquisition"
                    wait_error = AiosqlitePoolClosedError(msg)
                else:
                    connection = get_connection_task.result()
                    if await self._claim_if_healthy(connection):
                        claimed = True
                        claimed_connection = connection

            except BaseException as exc:
                wait_error = exc
            for task in pending:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
            if (
                not claimed
                and get_connection_task.done()
                and not get_connection_task.cancelled()
                and get_connection_task.exception() is None
            ):
                unclaimed = get_connection_task.result()
                if not unclaimed.is_closed and unclaimed.id in self._connection_registry:
                    if self._closed_event.is_set():
                        await self._retire_connection(unclaimed)
                    else:
                        with suppress(asyncio.QueueFull):
                            self._queue.put_nowait(unclaimed)
            if wait_error is not None:
                raise wait_error
            if claimed_connection is not None:
                return claimed_connection

    async def _warm_pool(self) -> None:
        """Pre-create minimum connections for pool warming.

        Creates connections up to min_size to avoid cold-start latency
        on first requests.
        """
        if self._warmed or self._min_size <= 0:
            return

        async with self._lock:
            if self._warmed:
                return
            self._warmed = True
            available_capacity = self._pool_size - (len(self._connection_registry) + self._in_flight_creations)
            connections_needed = min(
                self._min_size - (len(self._connection_registry) + self._in_flight_creations), available_capacity
            )
            if connections_needed <= 0:
                return
            self._in_flight_creations += connections_needed

        warm_error: BaseException | None = None
        try:
            log_with_context(
                logger,
                logging.DEBUG,
                "pool.warmup.start",
                adapter=_ADAPTER_NAME,
                pool_id=self._pool_id,
                database=self._database_name,
                connections_needed=connections_needed,
                min_size=self._min_size,
            )
            tasks = [self._create_connection() for _ in range(connections_needed)]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            for result in results:
                if isinstance(result, AiosqlitePoolConnection):
                    self._queue.put_nowait(result)
                elif isinstance(result, Exception):
                    log_with_context(
                        logger,
                        logging.WARNING,
                        "pool.warmup.connection.error",
                        adapter=_ADAPTER_NAME,
                        pool_id=self._pool_id,
                        error=str(result),
                    )
        except BaseException as exc:
            warm_error = exc
        async with self._lock:
            self._in_flight_creations -= connections_needed
        if warm_error is not None:
            raise warm_error

    def _try_acquire_idle_connection(self) -> "AiosqlitePoolConnection | None":
        """Synchronously claim a warm, recently-idle connection when available."""
        if self._closed_event.is_set() or (not self._warmed and self._min_size > 0) or self._queue.empty():
            return None
        connection = self._queue.get_nowait()
        idle_since = connection.idle_since
        if idle_since is not None and connection.is_healthy:
            idle_time = _now() - idle_since
            if idle_time <= self._health_check_interval and idle_time <= self._idle_timeout:
                connection.idle_since = None
                return connection
        self._queue.put_nowait(connection)
        return None

    async def _get_connection(self) -> AiosqlitePoolConnection:
        """Run the three-phase connection acquisition cycle.

        Returns:
            Available connection

        Raises:
            AiosqlitePoolClosedError: If pool is closed
        """
        if self._closed_event.is_set():
            msg = "Cannot acquire connection from closed pool"
            raise AiosqlitePoolClosedError(msg)

        if not self._warmed and self._min_size > 0:
            await self._warm_pool()

        while not self._queue.empty():
            connection = self._queue.get_nowait()
            if connection.idle_since is not None:
                idle_time = _now() - connection.idle_since
                if (
                    idle_time <= self._health_check_interval
                    and idle_time <= self._idle_timeout
                    and connection.is_healthy
                ):
                    connection.idle_since = None
                    return connection
            claim_error: BaseException | None = None
            try:
                if await self._claim_if_healthy(connection):
                    return connection
            except BaseException as exc:
                claim_error = exc
            if claim_error is not None:
                if not connection.is_closed and connection.id in self._connection_registry:
                    await self._retire_connection(connection)
                raise claim_error

        if len(self._connection_registry) + self._in_flight_creations < self._pool_size:
            new_connection = await self._try_provision_new_connection()
            if new_connection is not None:
                return new_connection

        return await self._wait_for_healthy_connection()


def _set_connect_proxy_daemon(connect_proxy: Any, *, pool_id: "str | None", database_name: str) -> None:
    """Set daemon mode on an aiosqlite worker thread before awaiting connection creation."""
    try:
        worker_thread = _worker_thread(connect_proxy)
        if worker_thread is not None:
            worker_thread.daemon = True
    except Exception:
        log_with_context(
            logger,
            logging.DEBUG,
            "pool.connection.daemon.configure.error",
            adapter=_ADAPTER_NAME,
            pool_id=pool_id,
            database=database_name,
        )


def _stop_detached_worker(connection: Any) -> None:
    """Request worker stop on an untracked connection without awaiting."""
    worker = _worker_thread(connection)
    if worker is None or not worker.is_alive():
        return
    if getattr(connection, "_running", False):
        with suppress(Exception):
            connection.stop()


async def _discard_standalone_connection(connection: "AiosqliteConnection") -> None:
    """Close a failed standalone connection and stop its worker thread if still alive."""
    try:
        with suppress(BaseException):
            await connection.close()
    finally:
        _stop_detached_worker(connection)


async def _open_configured_connection(
    connection_parameters: "dict[str, Any]",
    *,
    enable_optimizations: bool = SQLITE_DEFAULT_ENABLE_OPTIMIZATIONS,
    enable_foreign_keys: bool = SQLITE_DEFAULT_ENABLE_FOREIGN_KEYS,
    on_connection_create: "Callable[[AiosqliteConnection], Awaitable[None]] | None" = None,
    runtime_setup: "dict[str, Any] | None" = None,
    is_read_only: bool = False,
    pool_id: "str | None" = None,
    detach_worker: "Callable[[Any], None] | None" = None,
    discard_connection: "Callable[[AiosqliteConnection], Awaitable[None]] | None" = None,
) -> "AiosqliteConnection":
    """Open an aiosqlite connection and apply PRAGMA, runtime, and callback setup."""
    db = connection_parameters.get("database", "unknown")
    database_name = str(db).split("/")[-1] if db else "unknown"
    connect_proxy = aiosqlite.connect(**connection_parameters)
    _set_connect_proxy_daemon(connect_proxy, pool_id=pool_id, database_name=database_name)
    try:
        connection = await connect_proxy
    except BaseException as exc:
        if detach_worker is not None:
            detach_worker(connect_proxy)
        else:
            _stop_detached_worker(connect_proxy)
        if isinstance(exc, sqlite3.Error) and (getattr(exc, "sqlite_errorcode", None) or 0) & 0xFF in (
            sqlite3.SQLITE_CANTOPEN,
            26,
        ):
            raise with_cause(create_mapped_exception(exc), exc) from exc
        raise

    pragma_lines: list[str] = []
    setup_error: BaseException | None = None

    try:
        is_memory_db, is_shared_cache = _classify_memory_mode(connection_parameters)
        configure_failed = False
        try:
            if enable_optimizations:
                if is_memory_db:
                    pragma_lines.extend([
                        "PRAGMA journal_mode = MEMORY",
                        "PRAGMA synchronous = OFF",
                        "PRAGMA temp_store = MEMORY",
                        f"PRAGMA cache_size = {SQLITE_MEMORY_CACHE_SIZE}",
                    ])
                elif not is_read_only:
                    await _enable_wal(connection)
                    pragma_lines.append("PRAGMA synchronous = NORMAL")

                pragma_lines.append(f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT}")
                if is_shared_cache and is_memory_db:
                    pragma_lines.append("PRAGMA read_uncommitted = ON")

            if is_read_only:
                pragma_lines.append("PRAGMA query_only = ON")

            if enable_foreign_keys:
                pragma_lines.append("PRAGMA foreign_keys = ON")

            if pragma_lines:
                await connection.executescript(";\n".join(pragma_lines) + ";")
                await connection.commit()

        except sqlite3.OperationalError:
            raise
        except Exception:
            configure_failed = True
        if configure_failed:
            log_with_context(
                logger,
                logging.WARNING,
                "pool.connection.configure.error",
                adapter=_ADAPTER_NAME,
                pool_id=pool_id,
                database=database_name,
            )
            for pragma_statement in pragma_lines:
                if pragma_statement == "PRAGMA foreign_keys = ON":
                    continue
                with suppress(Exception):
                    cursor = await connection.execute(pragma_statement)
                    if cursor is not None and callable(getattr(cursor, "close", None)):
                        await cursor.close()
            if enable_foreign_keys:
                cursor = await connection.execute("PRAGMA foreign_keys = ON")
                if cursor is not None and callable(getattr(cursor, "close", None)):
                    with suppress(Exception):
                        await cursor.close()
            await connection.commit()

        if runtime_setup is not None:
            await _apply_runtime_setup(connection, runtime_setup)

        if on_connection_create is not None:
            await on_connection_create(connection)
    except BaseException as exc:
        setup_error = exc
    if setup_error is not None:
        if discard_connection is not None:
            await discard_connection(connection)
        else:
            await _discard_standalone_connection(connection)
        raise setup_error

    return connection


def _worker_thread(connection: Any) -> "Thread | None":
    """Return the worker thread behind an aiosqlite connection or connection proxy."""
    if isinstance(connection, Thread):
        return connection
    worker = getattr(connection, "_thread", None)
    return worker if isinstance(worker, Thread) else None


def _join_threads(threads: "list[Thread]", timeout: float) -> None:
    """Join threads until they exit or the shared timeout elapses."""
    deadline = time.monotonic() + timeout
    for thread in threads:
        thread.join(max(0.0, deadline - time.monotonic()))


async def _reset_session_state(
    connection: "AiosqliteConnection", *, query_only: bool, foreign_keys: bool, busy_timeout: bool, runtime_pragmas: Any
) -> None:
    """Remove session state a previous lease left on a pooled connection.

    Args:
        connection: Connection whose lease just ended.
        query_only: Whether the pool enforces read-only queries.
        foreign_keys: Whether the pool enables foreign-key enforcement.
        busy_timeout: Whether the pool applies its busy-timeout optimization.
        runtime_pragmas: Configured ``(name, value)`` PRAGMA pairs applied after the baseline.
    """
    raw_conn = getattr(connection, "_conn", None)
    conn_dict = getattr(connection, "__dict__", None)
    has_override = isinstance(conn_dict, dict) and ("execute" in conn_dict or "row_factory" in conn_dict)
    if (
        isinstance(raw_conn, sqlite3.Connection)
        and callable(getattr(connection, "_execute", None))
        and not has_override
    ):
        await run_on_worker_thread(
            connection,
            _reset_session_state_on_worker,
            raw_conn,
            query_only=query_only,
            foreign_keys=foreign_keys,
            busy_timeout=busy_timeout,
            runtime_pragmas=runtime_pragmas,
        )
        return
    original_factory = connection.row_factory
    connection.row_factory = None
    try:
        database_cursor = connection.execute("PRAGMA database_list")
        cursor = await database_cursor.__aenter__()
        database_error: BaseException | None = None
        databases: Any = ()
        try:
            databases = await cursor.fetchall()
        except BaseException as caught:
            database_error = caught
        await exit_async_context(database_cursor, database_error)
        for _, name, _file in databases:
            if name not in {"main", "temp"}:
                await _execute(connection, f"DETACH DATABASE {_quote_identifier(name)}")
        temp_cursor = connection.execute(
            "SELECT type, name FROM temp.sqlite_master WHERE name NOT LIKE 'sqlite!_%' ESCAPE '!'"
        )
        cursor = await temp_cursor.__aenter__()
        temp_error: BaseException | None = None
        temp_objects: Any = ()
        try:
            temp_objects = await cursor.fetchall()
        except BaseException as caught:
            temp_error = caught
        await exit_async_context(temp_cursor, temp_error)
        for object_type in _TEMP_OBJECT_DROP_ORDER:
            for found_type, name in temp_objects:
                if found_type == object_type:
                    await _execute(connection, f"DROP {object_type.upper()} IF EXISTS temp.{_quote_identifier(name)}")
        for pragma_name, pragma_value in _SESSION_BASELINE_PRAGMAS:
            await _execute(connection, f"PRAGMA {pragma_name} = {pragma_value}")
        if busy_timeout:
            await _execute(connection, f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT}")
        if query_only:
            await _execute(connection, "PRAGMA query_only = ON")
        if foreign_keys:
            await _execute(connection, "PRAGMA foreign_keys = ON")
        for pragma_name, pragma_value in runtime_pragmas:
            await _execute(connection, f"PRAGMA {pragma_name} = {pragma_value}")
    finally:
        connection.row_factory = original_factory


async def _execute(connection: "AiosqliteConnection", statement: str) -> None:
    cursor = await connection.execute(statement)
    await cursor.close()


def _execute_on_worker(raw_connection: Any, statement: str) -> None:
    cursor = raw_connection.execute(statement)
    if cursor is not None:
        with suppress(Exception):
            cursor.close()


def _reset_session_state_on_worker(
    raw_connection: Any, *, query_only: bool, foreign_keys: bool, busy_timeout: bool, runtime_pragmas: Any
) -> None:
    """Reset session state directly on the worker thread in a single dispatch hop."""
    original_factory = raw_connection.row_factory
    raw_connection.row_factory = None
    try:
        database_cursor = raw_connection.execute("PRAGMA database_list")
        try:
            databases = database_cursor.fetchall()
        finally:
            with suppress(Exception):
                database_cursor.close()
        for _, name, _file in databases:
            if name not in {"main", "temp"}:
                _execute_on_worker(raw_connection, f"DETACH DATABASE {_quote_identifier(name)}")
        temp_cursor = raw_connection.execute(
            "SELECT type, name FROM temp.sqlite_master WHERE name NOT LIKE 'sqlite!_%' ESCAPE '!'"
        )
        try:
            temp_objects = temp_cursor.fetchall()
        finally:
            with suppress(Exception):
                temp_cursor.close()
        for object_type in _TEMP_OBJECT_DROP_ORDER:
            for found_type, name in temp_objects:
                if found_type == object_type:
                    _execute_on_worker(
                        raw_connection, f"DROP {object_type.upper()} IF EXISTS temp.{_quote_identifier(name)}"
                    )
        for pragma_name, pragma_value in _SESSION_BASELINE_PRAGMAS:
            _execute_on_worker(raw_connection, f"PRAGMA {pragma_name} = {pragma_value}")
        if busy_timeout:
            _execute_on_worker(raw_connection, f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT}")
        if query_only:
            _execute_on_worker(raw_connection, "PRAGMA query_only = ON")
        if foreign_keys:
            _execute_on_worker(raw_connection, "PRAGMA foreign_keys = ON")
        for pragma_name, pragma_value in runtime_pragmas:
            _execute_on_worker(raw_connection, f"PRAGMA {pragma_name} = {pragma_value}")
    finally:
        raw_connection.row_factory = original_factory


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


async def _attempt_wal_switch(connection: "AiosqliteConnection", attempt: int) -> bool:
    """Attempt a single WAL mode switch, returning True on success."""
    locked = False
    try:
        cursor = await connection.execute("PRAGMA journal_mode = WAL")
        if cursor is not None and callable(getattr(cursor, "close", None)):
            with suppress(Exception):
                await cursor.close()
    except sqlite3.OperationalError as exc:
        if "locked" not in str(exc) or attempt == SQLITE_WAL_SWITCH_ATTEMPTS - 1:
            raise
        locked = True
    if locked:
        await asyncio.sleep(SQLITE_WAL_SWITCH_DELAY)
        return False
    return True


async def _enable_wal(connection: "AiosqliteConnection") -> None:
    """Retry database and table locks briefly while switching to WAL mode."""
    for attempt in range(SQLITE_WAL_SWITCH_ATTEMPTS):
        if await _attempt_wal_switch(connection, attempt):
            return


def _dict_row_factory(cursor: Any, row: "tuple[Any, ...]") -> "dict[str, Any]":
    return {description[0]: row[index] for index, description in enumerate(cursor.description)}


def _resolve_row_factory(row_factory: Any) -> Any:
    if row_factory == "row":
        return sqlite3.Row
    if row_factory == "dict":
        return _dict_row_factory
    if row_factory == "tuple":
        return None
    return row_factory


def _register_runtime_objects(
    connection: "AiosqliteConnection",
    aggregates: "Sequence[dict[str, Any]]",
    collations: "Sequence[dict[str, Any]]",
    window_functions: "Sequence[dict[str, Any]]" = (),
    *,
    has_row_factory: bool = False,
    row_factory: Any = None,
    has_text_factory: bool = False,
    text_factory: Any = None,
) -> None:
    """Register custom aggregates, collations, window functions, and factories on the worker thread."""
    raw_connection = connection._conn
    for aggregate_config in aggregates:
        raw_connection.create_aggregate(
            aggregate_config["name"], aggregate_config["narg"], aggregate_config["aggregate_class"]
        )
    for collation_config in collations:
        raw_connection.create_collation(collation_config["name"], collation_config["func"])
    create_window_fn = getattr(raw_connection, "create_window_function", None)
    if window_functions and create_window_fn is None:
        msg = "Custom SQLite window functions require Python 3.11 or later"
        raise ImproperConfigurationError(msg)
    if create_window_fn is not None:
        for window_config in window_functions:
            create_window_fn(window_config["name"], window_config["narg"], window_config["window_class"])
    if has_row_factory:
        raw_connection.row_factory = row_factory
    if has_text_factory:
        raw_connection.text_factory = text_factory


async def _apply_runtime_setup(connection: "AiosqliteConnection", runtime_setup: "dict[str, Any]") -> None:
    pragmas = runtime_setup.get("pragmas", ())
    if pragmas:
        pragma_script = "\n".join(f"PRAGMA {pragma_name} = {pragma_value};" for pragma_name, pragma_value in pragmas)
        await connection.executescript(pragma_script)

    extensions = runtime_setup.get("extensions")
    if extensions:
        await connection.enable_load_extension(True)
        load_error: BaseException | None = None
        try:
            for extension_path in extensions:
                await connection.load_extension(extension_path)
        except BaseException as exc:
            load_error = exc
        await connection.enable_load_extension(False)
        if load_error is not None:
            raise load_error

    for function_config in runtime_setup.get("custom_functions", ()):
        await connection.create_function(
            function_config["name"],
            function_config["narg"],
            function_config["func"],
            deterministic=function_config.get("deterministic", False),
        )

    aggregates = runtime_setup.get("custom_aggregates", ())
    collations = runtime_setup.get("custom_collations", ())
    window_functions = runtime_setup.get("custom_window_functions", ())
    has_row_factory = "row_factory" in runtime_setup
    resolved_row_factory = _resolve_row_factory(runtime_setup["row_factory"]) if has_row_factory else None
    has_text_factory = "text_factory" in runtime_setup
    resolved_text_factory = runtime_setup["text_factory"] if has_text_factory else None

    if (
        aggregates
        or collations
        or window_functions
        or (
            (has_row_factory or has_text_factory)
            and isinstance(getattr(connection, "_conn", None), sqlite3.Connection)
            and callable(getattr(connection, "_execute", None))
        )
    ):
        await run_on_worker_thread(
            connection,
            _register_runtime_objects,
            connection,
            aggregates,
            collations,
            window_functions,
            has_row_factory=has_row_factory,
            row_factory=resolved_row_factory,
            has_text_factory=has_text_factory,
            text_factory=resolved_text_factory,
        )
    else:
        if has_row_factory:
            connection.row_factory = resolved_row_factory
        if has_text_factory:
            connection.text_factory = cast("Any", resolved_text_factory)

    authorizer_callback = runtime_setup.get("authorizer_callback")
    if authorizer_callback is not None:
        await connection.set_authorizer(authorizer_callback)

    trace_callback = runtime_setup.get("trace_callback")
    if trace_callback is not None:
        await connection.set_trace_callback(trace_callback)

    progress_handler = runtime_setup.get("progress_handler")
    if progress_handler is not None:
        await connection.set_progress_handler(progress_handler, runtime_setup.get("progress_handler_interval", 1000))


def _classify_memory_mode(connection_parameters: "Mapping[str, Any]") -> "tuple[bool, bool]":
    """Classify whether SQLite connection parameters target a memory and shared-cache database."""
    database = str(connection_parameters.get("database", ":memory:"))
    if database == ":memory:":
        return True, False
    if not connection_parameters.get("uri") or not database.startswith("file:"):
        return False, False
    parts = urlsplit(database)
    query = parse_qs(parts.query)
    is_memory_db = unquote(parts.path) == ":memory:" or "memory" in query.get("mode", [])
    is_shared_memory = is_memory_db and "shared" in query.get("cache", [])
    return is_memory_db, is_shared_memory
