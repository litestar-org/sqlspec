"""Bounded exclusive Databricks connection pooling."""

import asyncio
import contextlib
import math
import os
import threading
import time
import weakref
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.databricks.core import create_mapped_exception, is_databricks_error, normalize_connection_params
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, MissingDependencyError
from sqlspec.typing import import_optional

if TYPE_CHECKING:
    from sqlspec.adapters.databricks._typing import DatabricksConnection
    from sqlspec.observability._runtime import ObservabilityRuntime

__all__ = ("DatabricksConnectionPool",)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DatabricksConnectionPool:
    """Own bounded exclusive sessions and reuse healthy handles between leases."""

    __slots__ = (
        "_checked_out",
        "_closed",
        "_closed_connections",
        "_condition",
        "_connection_parameters",
        "_created_pid",
        "_health_check_interval",
        "_idle",
        "_ignore_transactions",
        "_lease_lock",
        "_max_size",
        "_min_size",
        "_observability_runtime",
        "_recycle_seconds",
        "_standalone",
        "_standalone_slots",
        "_task_leases",
        "_thread_local",
        "_timeout",
        "_total_count",
    )

    def __init__(
        self,
        connection_parameters: Mapping[str, Any],
        *,
        min_size: object = 0,
        max_size: object = 5,
        timeout: object = 30.0,
        recycle_seconds: object = 3600,
        health_check_interval: object = 60.0,
        observability_runtime: "ObservabilityRuntime | None" = None,
    ) -> None:
        """Configure capacity, idle health checks, recycling, and connection observability.

        Args:
            connection_parameters: Databricks connection configuration mapping.
            min_size: Minimum warm idle connections opened during pool initialization.
            max_size: Maximum concurrent pooled connections (and standalone capacity bound).
            timeout: Maximum seconds to wait for an available connection slot.
            recycle_seconds: Maximum lifetime in seconds before a connection is recycled; ``0`` disables recycling.
            health_check_interval: Idle seconds elapsed before executing a ``SELECT 1`` health probe on acquire.
            observability_runtime: Optional runtime emitting connection create and destroy events.

        Raises:
            ImproperConfigurationError: If any pool size, timeout, recycle, or health check option is invalid.
        """
        if (
            isinstance(min_size, bool)
            or not isinstance(min_size, int)
            or min_size < 0
            or isinstance(max_size, bool)
            or not isinstance(max_size, int)
            or max_size < 1
            or min_size > max_size
        ):
            msg = "Databricks pool requires 0 <= min_size <= max_size and max_size >= 1"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            msg = "Databricks pool timeout must be finite and positive"
            raise ImproperConfigurationError(msg)
        if isinstance(recycle_seconds, bool) or not isinstance(recycle_seconds, int) or recycle_seconds < 0:
            msg = "Databricks pool recycle_seconds must be a nonnegative integer"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(health_check_interval, bool)
            or not isinstance(health_check_interval, (int, float))
            or not math.isfinite(health_check_interval)
            or health_check_interval < 0
        ):
            msg = "Databricks pool health_check_interval must be finite and nonnegative"
            raise ImproperConfigurationError(msg)
        self._connection_parameters = dict(connection_parameters)
        self._ignore_transactions = _resolve_ignore_transactions(self._connection_parameters)
        self._min_size, self._max_size = min_size, max_size
        self._timeout, self._recycle_seconds = float(timeout), recycle_seconds
        self._health_check_interval = float(health_check_interval)
        self._observability_runtime = observability_runtime
        self._created_pid = os.getpid()
        self._condition = threading.Condition(threading.Lock())
        self._thread_local = threading.local()
        self._lease_lock = threading.Lock()
        self._task_leases: weakref.WeakKeyDictionary[asyncio.Task[Any], _LeaseState] = weakref.WeakKeyDictionary()
        self._idle: list[_PoolEntry] = []
        self._checked_out: list[_PoolEntry] = []
        self._standalone: list[_PoolEntry] = []
        self._closed_connections: weakref.WeakSet[Any] = weakref.WeakSet()
        self._standalone_slots = threading.BoundedSemaphore(max_size)
        self._total_count = 0
        self._closed = False
        try:
            for _ in range(min_size):
                self._total_count += 1
                connection = self._create_physical_connection()
                now = time.monotonic()
                self._idle.append(_PoolEntry(connection, now, now))
        except BaseException:
            self.close()
            raise

    def check_pid(self) -> None:
        """Refuse use after a process fork before accessing inherited locks.

        Raises:
            DatabaseConnectionError: If the current process ID differs from the creator process ID.
        """
        if os.getpid() != self._created_pid:
            msg = "Databricks connection pool cannot be reused after a process fork"
            raise DatabaseConnectionError(msg)

    def new_connection(self) -> "DatabricksConnection":
        """Open a standalone connection configured like a pooled one.

        Standalone connections hold one of ``max_size`` slots that are separate from pooled
        capacity. Callers wait up to the pool timeout for a free slot and return it through
        :meth:`discard_connection`. Pool shutdown does not close standalone connections.

        Returns:
            A newly opened physical connection.

        Raises:
            DatabaseConnectionError: No standalone slot became free within the pool timeout.
        """
        self.check_pid()
        if not self._standalone_slots.acquire(timeout=min(self._timeout, threading.TIMEOUT_MAX)):
            msg = "Timed out waiting for a standalone Databricks connection"
            raise DatabaseConnectionError(msg)
        try:
            connection = self._open_connection()
            try:
                if self._observability_runtime is not None:
                    self._observability_runtime.emit_connection_create_sync(connection)
            except BaseException:
                self._mark_connection_closed(connection)
                with contextlib.suppress(Exception):
                    connection.close()
                raise
            now = time.monotonic()
            with self._condition:
                self._standalone.append(_PoolEntry(connection, now, now))
        except BaseException:
            self._standalone_slots.release()
            raise
        return connection

    def discard_connection(self, connection: "DatabricksConnection") -> None:
        """Close a standalone connection and free its slot.

        The first discard of a connection opened by :meth:`new_connection` emits the
        connection-destroy event and frees the slot. Every call marks the handle closed
        and invokes ``close()`` on the underlying connection.

        Args:
            connection: Standalone Databricks connection to discard.

        Raises:
            Exception: The destroy event or the connector's ``close()`` failed; the slot is freed regardless.
        """
        self.check_pid()
        with self._condition:
            entry = _pop_entry(self._standalone, connection)
        owned = entry is not None
        self._mark_connection_closed(connection, entry)
        try:
            if owned and self._observability_runtime is not None:
                self._observability_runtime.emit_connection_destroy_sync(connection)
        finally:
            try:
                connection.close()
            finally:
                if owned:
                    self._standalone_slots.release()

    def acquire(self) -> "DatabricksConnection":
        """Acquire one exclusive healthy handle within the configured timeout.

        Returns:
            An exclusive, verified Databricks connection handle.

        Raises:
            DatabaseConnectionError: If the pool is closed, forked, or times out waiting for capacity.
        """
        self.check_pid()
        deadline = time.monotonic() + self._timeout
        while True:
            idle_entry: _PoolEntry | None = None
            waited = False
            with self._condition:
                if self._closed:
                    msg = "Databricks connection pool is closed"
                    raise DatabaseConnectionError(msg)
                if self._idle:
                    idle_entry = self._idle.pop()
                elif self._total_count < self._max_size:
                    self._total_count += 1
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        msg = "Timed out waiting for a Databricks connection"
                        raise DatabaseConnectionError(msg)
                    self._condition.wait(min(remaining, threading.TIMEOUT_MAX))
                    waited = True
            if waited:
                continue
            if idle_entry is None:
                connection = self._create_physical_connection()
                now = time.monotonic()
                entry = _PoolEntry(connection, now, now)
            else:
                entry = idle_entry
                now = time.monotonic()
                expired = self._recycle_seconds > 0 and now - entry.created_at >= self._recycle_seconds
                healthy = not expired and not self._is_connection_closed(entry)
                if healthy and now - entry.released_at >= self._health_check_interval:
                    healthy = self._ping_connection(entry.connection)
                if not healthy:
                    self._mark_connection_closed(entry.connection, entry)
                    try:
                        self._destroy_connection(entry)
                    finally:
                        with self._condition:
                            self._total_count -= 1
                            self._condition.notify_all()
                    continue
            with self._condition:
                if not self._closed:
                    self._checked_out.append(entry)
                    return entry.connection
                self._total_count -= 1
                self._condition.notify_all()
            self._destroy_connection(entry)
            msg = "Databricks connection pool closed during acquisition"
            raise DatabaseConnectionError(msg)

    def release(self, connection: "DatabricksConnection", *, discard: bool = False) -> None:
        """Roll back a completed lease and retain only healthy reusable sessions.

        Args:
            connection: Active pooled Databricks connection to return.
            discard: When ``True``, close and discard the connection instead of reusing it.

        Raises:
            DatabaseConnectionError: If the pool was forked or ``connection`` is not an active lease.
        """
        self.check_pid()
        with self._condition:
            entry = _pop_entry(self._checked_out, connection)
            if entry is None:
                msg = "Connection is not an active lease of this Databricks pool"
                raise DatabaseConnectionError(msg)
        if not discard:
            if self._is_connection_closed(entry):
                discard = True
            else:
                rollback = getattr(connection, "rollback", None)
                if callable(rollback):
                    try:
                        rollback()
                    except Exception as exc:
                        if self._ignore_transactions and _is_not_supported_error(exc):
                            discard = self._is_connection_closed(entry)
                        else:
                            if _is_session_already_closed_error(exc):
                                self._mark_connection_closed(connection, entry)
                            discard = True
                    else:
                        discard = self._is_connection_closed(entry)
        now = time.monotonic()
        expired = self._recycle_seconds > 0 and now - entry.created_at >= self._recycle_seconds
        with self._condition:
            if not (discard or expired or self._closed):
                entry.released_at = now
                self._idle.append(entry)
                self._condition.notify()
                return
            self._total_count -= 1
            self._condition.notify_all()
        self._destroy_connection(entry)

    @contextmanager
    def get_connection(self) -> "Generator[DatabricksConnection, None, None]":
        """Reuse an outer lease when connection contexts are nested in the same task or thread.

        Yields:
            An exclusively leased connection shared by nested contexts of one asyncio task, or of one
            thread outside a task.
        """
        self.check_pid()
        state = self._lease_state()
        connection = state.connection
        if connection is None:
            connection = self.acquire()
            state.connection = connection
            state.depth = 0
            state.discard = False
        state.depth += 1
        try:
            yield connection
        except BaseException:
            state.discard = True
            raise
        finally:
            state.depth -= 1
            if state.depth == 0:
                discard = state.discard
                state.connection = None
                self.release(connection, discard=discard)

    def close(self) -> None:
        """Stop acquisitions and close idle handles, draining active leases on return."""
        self.check_pid()
        with self._condition:
            self._closed = True
            idle, self._idle = self._idle, []
            self._total_count -= len(idle)
            self._condition.notify_all()
        first_error: BaseException | None = None
        for entry in idle:
            try:
                self._destroy_connection(entry)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def size(self) -> int:
        """Return the number of reserved or physically owned connections."""
        self.check_pid()
        with self._condition:
            return self._total_count

    def checked_out(self) -> int:
        """Return the number of active connection leases."""
        self.check_pid()
        with self._condition:
            return len(self._checked_out)

    def _lease_state(self) -> "_LeaseState":
        task = _current_async_task()
        if task is None:
            state = getattr(self._thread_local, "state", None)
            if state is None:
                state = _LeaseState()
                self._thread_local.state = state
            return cast("_LeaseState", state)
        with self._lease_lock:
            state = self._task_leases.get(task)
            if state is None:
                state = _LeaseState()
                self._task_leases[task] = state
        return state

    def _is_connection_closed(self, entry: "_PoolEntry") -> bool:
        if entry.closed:
            return True
        with self._condition, contextlib.suppress(TypeError):
            if entry.connection in self._closed_connections:
                entry.closed = True
                return True
        try:
            is_open = getattr(entry.connection, "open", True)
        except Exception:
            return True
        if is_open is False:
            self._mark_connection_closed(entry.connection, entry)
            return True
        return False

    def _mark_connection_closed(self, connection: "DatabricksConnection", entry: "_PoolEntry | None" = None) -> None:
        if entry is not None:
            entry.closed = True
        with self._condition, contextlib.suppress(TypeError):
            self._closed_connections.add(connection)

    def _ping_connection(self, connection: "DatabricksConnection") -> bool:
        cursor: Any = None
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT 1")
        except Exception:
            return False
        else:
            return True
        finally:
            if cursor is not None:
                with contextlib.suppress(Exception):
                    cursor.close()

    def _open_connection(self) -> "DatabricksConnection":
        connector = import_optional("databricks.sql")
        if connector is None:
            raise MissingDependencyError(package="databricks-sql-connector", install_package="databricks")
        params = normalize_connection_params(self._connection_parameters, require_endpoint=True)
        self._ignore_transactions = bool(params.get("ignore_transactions", True))
        try:
            return cast("DatabricksConnection", connector.connect(**params))
        except Exception as exc:
            if is_databricks_error(exc):
                raise create_mapped_exception(exc) from exc
            raise

    def _create_physical_connection(self) -> "DatabricksConnection":
        connection: DatabricksConnection | None = None
        try:
            connection = self._open_connection()
            if self._observability_runtime is not None:
                self._observability_runtime.emit_connection_create_sync(connection)
        except BaseException:
            try:
                if connection is not None:
                    self._destroy_connection(_PoolEntry(connection, 0.0, 0.0))
            finally:
                with self._condition:
                    self._total_count -= 1
                    self._condition.notify_all()
            raise
        else:
            return connection

    def _destroy_connection(self, entry: "_PoolEntry") -> None:
        self._mark_connection_closed(entry.connection, entry)
        try:
            if self._observability_runtime is not None:
                self._observability_runtime.emit_connection_destroy_sync(entry.connection)
        finally:
            with contextlib.suppress(Exception):
                entry.connection.close()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _PoolEntry:
    """Per-connection pool entry tracking handle lifetime and explicit closed state."""

    __slots__ = ("closed", "connection", "created_at", "released_at")

    def __init__(self, connection: "DatabricksConnection", created_at: float, released_at: float) -> None:
        self.connection = connection
        self.created_at = created_at
        self.released_at = released_at
        self.closed = False


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _LeaseState:
    """Re-entrant lease owned by one asyncio task or, outside a task, one thread."""

    __slots__ = ("connection", "depth", "discard")

    def __init__(self) -> None:
        self.connection: DatabricksConnection | None = None
        self.depth = 0
        self.discard = False


def _pop_entry(entries: "list[_PoolEntry]", connection: "DatabricksConnection") -> "_PoolEntry | None":
    for index, entry in enumerate(entries):
        if entry.connection is connection:
            return entries.pop(index)
    return None


def _resolve_ignore_transactions(connection_parameters: Mapping[str, Any]) -> bool:
    try:
        normalized = normalize_connection_params(connection_parameters, require_endpoint=False)
    except (ImproperConfigurationError, MissingDependencyError):
        raw = connection_parameters.get("ignore_transactions")
        if raw is None:
            extra = connection_parameters.get("extra")
            if type(extra) is dict or isinstance(extra, Mapping):
                raw = extra.get("ignore_transactions")
        return True if raw is None else bool(raw)
    return bool(normalized.get("ignore_transactions", True))


def _is_session_already_closed_error(error: BaseException) -> bool:
    exc_mod = import_optional("databricks.sql.exc")
    closed_type = getattr(exc_mod, "SessionAlreadyClosedError", None)
    if isinstance(closed_type, type) and isinstance(error, closed_type):
        return True
    return any(cls.__name__ == "SessionAlreadyClosedError" for cls in type(error).__mro__)


def _is_not_supported_error(error: BaseException) -> bool:
    exc_mod = import_optional("databricks.sql.exc")
    not_supported_type = getattr(exc_mod, "NotSupportedError", None)
    if isinstance(not_supported_type, type) and isinstance(error, not_supported_type):
        return True
    return any(cls.__name__ == "NotSupportedError" for cls in type(error).__mro__)


def _current_async_task() -> "asyncio.Task[Any] | None":
    """Return the active asyncio Task when running inside an event loop, otherwise None."""
    loop = asyncio._get_running_loop()
    return asyncio.current_task(loop) if loop is not None else None
