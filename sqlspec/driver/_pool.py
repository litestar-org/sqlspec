"""Compiled bounded synchronous, task-scoped, and asynchronous connection pool bases."""

import contextlib
import logging
import math
import os
import sys
import threading
import time
import weakref
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, ImproperConfigurationError
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger, log_with_context
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    import asyncio
    from types import TracebackType

    from sqlspec.observability._runtime import ObservabilityRuntime

try:
    from librt.threading import Lock as _Lock
    from librt.time import time as _time
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]
    from time import time as _time

__all__ = (
    "AsyncBoundedConnectionPool",
    "AsyncPoolConnectionContext",
    "SyncBoundedConnectionPool",
    "SyncTaskConnectionPool",
    "_Lock",
    "_PooledEntry",
    "_TaskConnectionHolder",
    "_time",
    "ping_sync_connection",
)

logger: Final = get_logger(POOL_LOGGER_NAME)
_MAX_IDLE_TASK_CONNECTIONS: Final[int] = 8
_STDLIB_TIME: Final = time.time


def ping_sync_connection(
    connection: Any, query: str = "SELECT 1", *, fetch: bool = True, rollback: bool = False
) -> bool:
    """Execute a lightweight DB-API cursor probe and return whether the connection is alive."""
    cursor: Any = None
    try:
        cursor = connection.cursor()
        cursor.execute(query)
        if fetch:
            cursor.fetchone()
    except Exception:
        return False
    finally:
        if cursor is not None and hasattr(cursor, "close"):
            with contextlib.suppress(Exception):
                cursor.close()
    if rollback:
        try:
            connection.rollback()
        except Exception:
            return False
    return True


@mypyc_attr(allow_interpreted_subclasses=False)
class _PooledEntry:
    """Per-connection record tracking handle lifetime and explicit closed state."""

    __slots__ = ("closed", "connection", "created_at", "released_at")

    def __init__(self, connection: Any, created_at: float, released_at: float) -> None:
        self.connection = connection
        self.created_at = created_at
        self.released_at = released_at
        self.closed = False


@mypyc_attr(allow_interpreted_subclasses=False)
class _LeaseState:
    """Re-entrant lease state owned by one asyncio task or, outside a task, one OS thread."""

    __slots__ = ("connection", "depth", "discard", "generation")

    def __init__(self) -> None:
        self.connection: Any = None
        self.depth = 0
        self.discard = False
        self.generation = -1


@mypyc_attr(allow_interpreted_subclasses=False)
class _TaskConnectionHolder:
    """Connection state owned by one asyncio task or, outside a task, one OS thread."""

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
        self.connection: Any = None
        self.created_at = 0.0
        self.depth = 0
        self.generation = generation
        self.last_used = 0.0
        self.closed = False
        self.has_permit = False
        self.permit_limiter: threading.BoundedSemaphore | None = None

    def reset(self, *, generation: int | None = None, closed: bool = False, clear_permit: bool = False) -> Any:
        """Reset holder fields and return any previously attached connection."""
        stale = self.connection
        self.connection = None
        self.depth = 0
        self.closed = closed
        self.created_at = 0.0
        self.last_used = 0.0
        if generation is not None:
            self.generation = generation
        if clear_permit:
            self.has_permit = False
            self.permit_limiter = None
        return stale


@mypyc_attr(allow_interpreted_subclasses=True, weakrefs=True)
class SyncBoundedConnectionPool:
    """Bounded exclusive synchronous connection pool backed by condition synchronization.

    Subclasses override narrow protected template hooks (``_create_connection``,
    ``_close_connection``, ``_is_connection_alive``, ``_reset_connection``,
    ``_rollback_connection``) to bind a specific DB-API driver while reusing bounded
    capacity enforcement, overflow handling, fork detection, idle recycling, health
    probes, re-entrant task/thread lease contexts, and safe teardown.
    """

    __slots__ = (
        "__weakref__",
        "_checked_out_entries",
        "_closed",
        "_closed_connections",
        "_condition",
        "_enforce_fork_guard",
        "_expire_on_release",
        "_generation",
        "_health_check_interval",
        "_idle",
        "_lease_lock",
        "_lock",
        "_max_overflow",
        "_max_size",
        "_min_size",
        "_nested_error_discards",
        "_observability_runtime",
        "_pid",
        "_pool_id",
        "_pool_label",
        "_recycle_seconds",
        "_retire_nested_on_close",
        "_standalone_entries",
        "_standalone_slots",
        "_task_leases",
        "_thread_local",
        "_timeout",
        "_total_count",
        "_zero_disables_health_check",
    )

    def __init__(
        self,
        *,
        min_size: object = 0,
        max_size: object = 5,
        max_overflow: object = 0,
        timeout: object = 30.0,
        recycle_seconds: object = 3600,
        health_check_interval: object = 60.0,
        observability_runtime: "ObservabilityRuntime | None" = None,
        pool_label: str | None = None,
        eager_warmup: bool = False,
        allow_zero_timeout: bool = True,
        enforce_fork_guard: bool = True,
        expire_on_release: bool = True,
        zero_disables_health_check: bool = False,
        nested_error_discards: bool = True,
        retire_nested_on_close: bool = False,
        validate_bounds: bool = True,
    ) -> None:
        """Configure capacity, timeout, recycle lifetime, health checks, and observability.

        All container attributes are assigned before any optional warmup or subclass
        weak-set registration executes.
        """
        self._pool_label = pool_label
        if validate_bounds:
            min_size_val, max_size_val, max_overflow_val, timeout_val, recycle_val, health_val = (
                self._validate_pool_settings(
                    min_size=min_size,
                    max_size=max_size,
                    max_overflow=max_overflow,
                    timeout=timeout,
                    recycle_seconds=recycle_seconds,
                    health_check_interval=health_check_interval,
                    allow_zero_timeout=allow_zero_timeout,
                )
            )
        else:
            min_size_val = int(cast("int", min_size))
            max_size_val = int(cast("int", max_size))
            max_overflow_val = int(cast("int", max_overflow))
            timeout_val = float(cast("float", timeout))
            recycle_val = int(cast("int", recycle_seconds))
            health_val = float(cast("float", health_check_interval))

        self._min_size = min_size_val
        self._max_size = max_size_val
        self._max_overflow = max_overflow_val
        self._timeout = timeout_val
        self._recycle_seconds = recycle_val
        self._health_check_interval = health_val
        self._observability_runtime = observability_runtime
        self._enforce_fork_guard = enforce_fork_guard
        self._expire_on_release = expire_on_release
        self._zero_disables_health_check = zero_disables_health_check
        self._nested_error_discards = nested_error_discards
        self._retire_nested_on_close = retire_nested_on_close
        self._pid = self._current_pid()
        self._lock = _Lock()
        self._condition = threading.Condition(cast("Any", self._lock))
        self._lease_lock = _Lock()
        self._thread_local = threading.local()
        self._task_leases: weakref.WeakKeyDictionary[asyncio.Task[Any], _LeaseState] = weakref.WeakKeyDictionary()
        self._idle: list[_PooledEntry] = []
        self._checked_out_entries: dict[int, _PooledEntry] = {}
        self._standalone_entries: dict[int, _PooledEntry] = {}
        self._closed_connections: weakref.WeakSet[Any] = weakref.WeakSet()
        self._standalone_slots = threading.BoundedSemaphore(max(1, max_size_val))
        self._total_count = 0
        self._closed = False
        self._generation = 0
        self._pool_id = str(uuid4())[:8]

        if eager_warmup and min_size_val > 0:
            try:
                for _ in range(min_size_val):
                    with self._condition:
                        self._total_count += 1
                    connection = self._create_physical_connection()
                    now = self._monotonic_time()
                    self._idle.append(_PooledEntry(connection, now, now))
            except BaseException:
                self.close()
                raise

    def check_pid(self) -> None:
        """Refuse pool operations after a process fork before acquiring inherited locks."""
        if self._enforce_fork_guard and self._current_pid() != self._pid:
            raise self._build_fork_error()

    def acquire(self) -> Any:
        """Acquire an exclusive healthy connection within the configured timeout."""
        self.check_pid()
        deadline = self._monotonic_time() + self._timeout
        capacity = self._max_size + self._max_overflow
        while True:
            idle_entry: _PooledEntry | None = None
            waited = False
            with self._condition:
                if self._closed:
                    raise self._build_closed_error(during_acquire=False)
                if self._idle:
                    idle_entry = self._idle.pop()
                elif self._total_count < capacity:
                    self._total_count += 1
                else:
                    remaining = deadline - self._monotonic_time()
                    if remaining <= 0:
                        raise self._build_timeout_error()
                    self._condition.wait(min(remaining, threading.TIMEOUT_MAX))
                    waited = True
            if waited:
                continue
            if idle_entry is None:
                connection = self._create_physical_connection()
                now = self._monotonic_time()
                entry = _PooledEntry(connection, now, now)
            else:
                entry = idle_entry
                now = self._monotonic_time()
                expired = self._recycle_seconds > 0 and now - entry.created_at >= self._recycle_seconds
                healthy = not expired and not self._is_connection_closed(entry)
                if (
                    healthy
                    and (not self._zero_disables_health_check or self._health_check_interval > 0)
                    and now - entry.released_at >= self._health_check_interval
                ):
                    try:
                        healthy = self._is_connection_alive(entry.connection)
                    except Exception:
                        healthy = False
                    except BaseException:
                        try:
                            self._destroy_entry(entry)
                        finally:
                            with self._condition:
                                self._total_count -= 1
                                self._condition.notify_all()
                        raise
                if not healthy:
                    self._mark_connection_closed(entry.connection, entry)
                    try:
                        self._destroy_entry(entry)
                    finally:
                        with self._condition:
                            self._total_count -= 1
                            self._condition.notify_all()
                    continue
            with self._condition:
                if not self._closed:
                    self._checked_out_entries[id(entry.connection)] = entry
                    self._on_entry_acquired(entry)
                    return entry.connection
                self._total_count -= 1
                self._condition.notify_all()
            self._destroy_entry(entry)
            raise self._build_closed_error(during_acquire=True)

    def release(self, connection: Any, *, discard: bool = False) -> None:
        """Sanitize a leased connection and return healthy handles to the idle pool."""
        self.check_pid()
        conn_id = id(connection)
        with self._condition:
            entry = self._checked_out_entries.get(conn_id)
            if entry is None or entry.connection is not connection:
                err = self._build_unknown_lease_error()
                if err is not None:
                    raise err
                return
            del self._checked_out_entries[conn_id]
            release_token = self._on_release_popped(entry)
        try:
            if not discard and (self._is_connection_closed(entry) or not self._prepare_for_reuse(entry, release_token)):
                discard = True
        except BaseException:
            try:
                self._destroy_entry(entry)
            finally:
                with self._condition:
                    self._total_count -= 1
                    self._condition.notify_all()
            raise
        now = self._monotonic_time()
        expired = (
            self._expire_on_release and self._recycle_seconds > 0 and now - entry.created_at >= self._recycle_seconds
        )
        with self._condition:
            if not (discard or expired or self._closed or len(self._idle) >= self._max_size):
                entry.released_at = now
                self._idle.append(entry)
                self._condition.notify()
                return
            self._total_count -= 1
            self._condition.notify_all()
        self._destroy_entry(entry)

    def drop(self, connection: Any) -> None:
        """Close and evict a checked-out or idle connection, freeing its pool slot."""
        self.check_pid()
        conn_id = id(connection)
        entry: _PooledEntry | None = None
        with self._condition:
            candidate = self._checked_out_entries.get(conn_id)
            if candidate is not None and candidate.connection is connection:
                del self._checked_out_entries[conn_id]
                self._on_release_popped(candidate)
                entry = candidate
            else:
                for index, idle_entry in enumerate(self._idle):
                    if idle_entry.connection is connection:
                        entry = self._idle.pop(index)
                        break
            if entry is not None:
                self._total_count -= 1
                self._condition.notify_all()
        if entry is not None:
            self._destroy_entry(entry)
            return
        self._mark_connection_closed(connection)
        self._close_connection(connection)

    @contextmanager
    def get_connection(self) -> Generator[Any, None, None]:
        """Yield a re-entrant lease keyed by asyncio task, or by OS thread outside a task."""
        self.check_pid()
        state = self._lease_state()
        connection = state.connection
        if connection is None:
            connection = self.acquire()
            state.connection = connection
            state.depth = 0
            state.discard = False
            state.generation = self._generation
        elif self._retire_nested_on_close and (self._closed or state.generation != self._generation):
            raise self._build_retired_lease_error()
        state.depth += 1
        try:
            yield connection
        except BaseException:
            if self._nested_error_discards or state.depth == 1:
                state.discard = True
            raise
        finally:
            state.depth -= 1
            if state.depth == 0:
                discard = state.discard
                state.connection = None
                state.discard = False
                self.release(connection, discard=discard)

    def close(self) -> Any:
        """Stop new acquisitions and close idle connections while draining active leases."""
        self.check_pid()
        with self._condition:
            self._closed = True
            self._generation += 1
            idle, self._idle = self._idle, []
            self._total_count -= len(idle)
            self._condition.notify_all()
        first_error: BaseException | None = None
        for entry in idle:
            try:
                self._destroy_entry(entry)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error
        return None

    def size(self) -> int:
        """Return the number of reserved or physically open pooled connections."""
        self.check_pid()
        with self._condition:
            return self._total_count

    def checked_out(self) -> int:
        """Return the number of currently checked-out pooled connections."""
        self.check_pid()
        with self._condition:
            return len(self._checked_out_entries)

    def idle(self) -> int:
        """Return the number of idle connections currently parked in the pool."""
        self.check_pid()
        with self._condition:
            return len(self._idle)

    def _validate_pool_settings(
        self,
        *,
        min_size: object,
        max_size: object,
        max_overflow: object,
        timeout: object,
        recycle_seconds: object,
        health_check_interval: object,
        allow_zero_timeout: bool,
    ) -> tuple[int, int, int, float, int, float]:
        if (
            not _is_non_bool_int(min_size)
            or not _is_non_bool_int(max_size)
            or cast("int", min_size) < 0
            or cast("int", max_size) < 1
            or cast("int", min_size) > cast("int", max_size)
        ):
            field = "size"
            raise self._build_config_error(field)
        if not _is_non_bool_int(max_overflow) or cast("int", max_overflow) < 0:
            field = "max_overflow"
            raise self._build_config_error(field)
        if not _is_finite_number(timeout) or (
            cast("float", timeout) < 0 if allow_zero_timeout else cast("float", timeout) <= 0
        ):
            field = "timeout"
            raise self._build_config_error(field)
        if not _is_non_bool_int(recycle_seconds) or cast("int", recycle_seconds) < 0:
            field = "recycle_seconds"
            raise self._build_config_error(field)
        if not _is_finite_number(health_check_interval) or cast("float", health_check_interval) < 0:
            field = "health_check_interval"
            raise self._build_config_error(field)
        return (
            cast("int", min_size),
            cast("int", max_size),
            cast("int", max_overflow),
            float(cast("float", timeout)),
            cast("int", recycle_seconds),
            float(cast("float", health_check_interval)),
        )

    def _current_pid(self) -> int:
        return os.getpid()

    def _monotonic_time(self) -> float:
        return time.monotonic()

    def _acquire_standalone(self) -> Any:
        """Acquire a standalone connection bounded by ``max_size`` separate from pooled capacity."""
        self.check_pid()
        if not self._standalone_slots.acquire(timeout=min(self._timeout, threading.TIMEOUT_MAX)):
            raise self._build_standalone_timeout_error()
        try:
            connection = self._create_connection()
            try:
                if self._observability_runtime is not None:
                    self._observability_runtime.emit_connection_create_sync(connection)
            except BaseException:
                self._mark_connection_closed(connection)
                self._close_connection(connection)
                raise
            now = self._monotonic_time()
            with self._condition:
                self._standalone_entries[id(connection)] = _PooledEntry(connection, now, now)
        except BaseException:
            self._standalone_slots.release()
            raise
        return connection

    def _discard_standalone(self, connection: Any) -> None:
        """Close a standalone connection, emit destroy observability once, and free its slot."""
        self.check_pid()
        conn_id = id(connection)
        with self._condition:
            entry = self._standalone_entries.get(conn_id)
            if entry is not None and entry.connection is connection:
                del self._standalone_entries[conn_id]
            else:
                entry = None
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

    def _lease_state(self) -> _LeaseState:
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

    def _create_physical_connection(self) -> Any:
        connection: Any = None
        try:
            connection = self._create_connection()
            if self._observability_runtime is not None:
                self._observability_runtime.emit_connection_create_sync(connection)
        except BaseException:
            try:
                if connection is not None:
                    self._destroy_entry(_PooledEntry(connection, 0.0, 0.0))
            finally:
                with self._condition:
                    self._total_count -= 1
                    self._condition.notify_all()
            raise
        else:
            return connection

    def _destroy_entry(self, entry: _PooledEntry) -> None:
        self._mark_connection_closed(entry.connection, entry)
        try:
            if self._observability_runtime is not None:
                self._observability_runtime.emit_connection_destroy_sync(entry.connection)
        finally:
            self._close_connection(entry.connection)

    def _mark_connection_closed(self, connection: Any, entry: "_PooledEntry | None" = None) -> None:
        if entry is not None:
            entry.closed = True
        with self._condition, contextlib.suppress(TypeError):
            self._closed_connections.add(connection)

    def _is_connection_closed(self, entry: _PooledEntry) -> bool:
        if entry.closed:
            return True
        with self._condition, contextlib.suppress(TypeError):
            if entry.connection in self._closed_connections:
                entry.closed = True
                return True
        return False

    def _create_connection(self) -> Any:
        msg = "Subclasses must implement _create_connection"
        raise NotImplementedError(msg)

    def _close_connection(self, connection: Any) -> None:
        with contextlib.suppress(Exception):
            connection.close()

    def _is_connection_alive(self, connection: Any) -> bool:
        return True

    def _rollback_connection(self, connection: Any) -> bool:
        return True

    def _reset_connection(self, connection: Any) -> bool:
        return True

    def _prepare_for_reuse(self, entry: _PooledEntry, release_token: Any = None) -> bool:
        try:
            if not self._rollback_connection(entry.connection):
                return False
            if not self._reset_connection(entry.connection):
                return False
        except Exception:
            return False
        return not self._is_connection_closed(entry)

    def _on_entry_acquired(self, entry: _PooledEntry) -> None:
        return None

    def _on_release_popped(self, entry: _PooledEntry) -> Any:
        return None

    def _build_config_error(self, field: str) -> ImproperConfigurationError:
        label = self._pool_label
        if label is not None:
            messages = {
                "size": f"{label} pool requires 0 <= min_size <= max_size and max_size >= 1",
                "timeout": f"{label} pool timeout must be finite and positive",
                "recycle_seconds": f"{label} pool recycle_seconds must be a nonnegative integer",
                "health_check_interval": f"{label} pool health_check_interval must be finite and nonnegative",
            }
            return ImproperConfigurationError(messages.get(field, f"Invalid {label} pool {field}"))
        msg = f"Invalid pool configuration for {field}"
        return ImproperConfigurationError(msg)

    def _build_timeout_error(self) -> Exception:
        if self._pool_label is not None:
            msg = f"Timed out waiting for a {self._pool_label} connection"
            return DatabaseConnectionError(msg)
        msg = f"Timed out after {self._timeout}s waiting for a pooled connection (max_size={self._max_size})"
        return ConnectionTimeoutError(msg)

    def _build_standalone_timeout_error(self) -> Exception:
        label = self._pool_label
        msg = (
            f"Timed out waiting for a standalone {label} connection"
            if label is not None
            else "Timed out waiting for a standalone connection"
        )
        return DatabaseConnectionError(msg)

    def _build_closed_error(self, *, during_acquire: bool = False) -> Exception:
        prefix = f"{self._pool_label} connection pool" if self._pool_label is not None else "Connection pool"
        msg = f"{prefix} closed during acquisition" if during_acquire else f"{prefix} is closed"
        return DatabaseConnectionError(msg)

    def _build_fork_error(self) -> Exception:
        prefix = f"{self._pool_label} connection pool" if self._pool_label is not None else "Connection pool"
        msg = f"{prefix} cannot be reused after a process fork"
        return DatabaseConnectionError(msg)

    def _build_unknown_lease_error(self) -> "Exception | None":
        if self._pool_label is not None:
            msg = f"Connection is not an active lease of this {self._pool_label} pool"
            return DatabaseConnectionError(msg)
        return None

    def _build_retired_lease_error(self) -> Exception:
        msg = "Connection pool lease has been retired"
        return DatabaseConnectionError(msg)


@mypyc_attr(allow_interpreted_subclasses=True, weakrefs=True)
class SyncTaskConnectionPool(SyncBoundedConnectionPool):
    """Thread-local and asyncio-task-keyed synchronous connection pool base.

    Outside an event loop each OS thread owns a dedicated connection; inside a running
    event loop each asyncio task owns its own connection and finished-task connections
    park for LIFO reuse up to ``_MAX_IDLE_TASK_CONNECTIONS``. Optional permit bounds
    cap active checkouts without blocking nested re-entrant acquires on the same holder.
    """

    __slots__ = (
        "_adapter_name",
        "_checked_out",
        "_checked_out_is_holder_presence",
        "_close_on_context_error",
        "_connection_holders",
        "_connection_parameters",
        "_connection_registry",
        "_connection_threads",
        "_detached_holders",
        "_idle_task_connections",
        "_limiter",
        "_on_connection_create",
        "_permit_max_size",
        "_prune_dead_threads",
        "_recycle_inclusive",
        "_reentrant_short_circuit",
        "_registry_lock",
        "_reset_on_fork",
        "_reset_session_on_release",
        "_skip_checks_when_nested",
        "_task_holders",
    )

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        *,
        adapter_name: str,
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        max_size: int | None = None,
        acquire_timeout: float = 30.0,
        on_connection_create: "Callable[[Any], None] | None" = None,
        prune_dead_threads: bool = True,
        checked_out_is_holder_presence: bool = False,
        close_on_context_error: bool = True,
        reset_on_fork: bool = False,
        reset_session_on_release: bool = False,
        skip_checks_when_nested: bool = False,
        reentrant_short_circuit: bool = False,
        zero_disables_health_check: bool = False,
        recycle_inclusive: bool = False,
        use_permit_limiter: bool = False,
        min_size: int = 0,
    ) -> None:
        """Initialize the thread-local and task-keyed connection pool."""
        super().__init__(
            min_size=min_size,
            max_size=max_size if max_size is not None else 0,
            max_overflow=0,
            timeout=acquire_timeout,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            enforce_fork_guard=False,
            zero_disables_health_check=zero_disables_health_check,
            validate_bounds=False,
        )
        self._adapter_name = adapter_name
        self._connection_parameters = connection_parameters
        self._on_connection_create = on_connection_create
        self._prune_dead_threads = prune_dead_threads
        self._checked_out_is_holder_presence = checked_out_is_holder_presence
        self._close_on_context_error = close_on_context_error
        self._reset_on_fork = reset_on_fork
        self._reset_session_on_release = reset_session_on_release
        self._skip_checks_when_nested = skip_checks_when_nested
        self._reentrant_short_circuit = reentrant_short_circuit
        self._recycle_inclusive = recycle_inclusive
        self._permit_max_size = max_size if use_permit_limiter else None
        self._limiter: threading.BoundedSemaphore | None = (
            threading.BoundedSemaphore(max_size) if use_permit_limiter and max_size is not None else None
        )
        self._registry_lock = self._lock
        self._connection_registry: set[Any] = set()
        self._connection_threads: dict[Any, threading.Thread] = {}
        self._connection_holders: dict[Any, _TaskConnectionHolder] = {}
        self._task_holders: weakref.WeakKeyDictionary[asyncio.Task[Any], _TaskConnectionHolder] = (
            weakref.WeakKeyDictionary()
        )
        self._detached_holders: dict[Any, _TaskConnectionHolder] = {}
        self._idle_task_connections: list[tuple[Any, float, float]] = []
        self._checked_out = 0

    @property
    def _database_name(self) -> str:
        """Return sanitized database name for structured pool logging."""
        return str(self._connection_parameters.get("database", "unknown"))

    def new_connection(self) -> Any:
        """Open a standalone connection configured like a pooled one."""
        if self._reset_on_fork:
            self._check_fork()
        connection = self._open_connection()
        try:
            self._initialize_connection(connection)
        except BaseException:
            self._close_task_connection(connection)
            raise
        return connection

    @contextmanager
    def get_connection(self) -> Generator[Any, None, None]:
        """Yield a managed connection for the active OS thread or asyncio task."""
        connection = self.acquire()
        body_failed = False
        try:
            yield connection
        except BaseException:
            body_failed = True
            if self._close_on_context_error:
                holder = self._holder_for_connection(connection)
                if holder is not None and holder.depth <= 1:
                    with contextlib.suppress(Exception):
                        self._close_holder_connection(holder)
                    with self._registry_lock:
                        if self._checked_out > 0:
                            self._checked_out -= 1
                    self._release_permit(holder)
            raise
        finally:
            if body_failed:
                with contextlib.suppress(Exception):
                    self.release(connection)
            else:
                self.release(connection)

    def acquire(self) -> Any:
        """Acquire a connection for the current OS thread or asyncio task."""
        if self._reset_on_fork:
            self._check_fork()
        holder = self._current_holder()
        acquired_permit = False
        deadline = self._monotonic_time() + self._timeout if self._limiter is not None else 0.0
        while True:
            with self._registry_lock:
                generation = self._generation
                limiter = self._limiter
            if holder.generation != generation:
                stale = holder.reset(generation=generation, closed=False, clear_permit=True)
                if stale is not None:
                    self._retire_connection(stale)
            if holder.depth != 0 or limiter is None:
                break
            remaining = max(0.0, deadline - self._monotonic_time())
            if not limiter.acquire(timeout=remaining):
                raise self._build_permit_timeout_error()
            with self._registry_lock:
                current_generation = self._generation
                current_limiter = self._limiter
            if current_generation == generation and current_limiter is limiter:
                holder.has_permit = True
                holder.permit_limiter = limiter
                acquired_permit = True
                break
            with contextlib.suppress(ValueError):
                limiter.release()
            stale = holder.reset(generation=current_generation, closed=False, clear_permit=True)
            if stale is not None:
                self._retire_connection(stale)

        try:
            connection = self._get_thread_connection()
        except BaseException as exc:
            if acquired_permit:
                self._release_permit(holder)
            mapped = self._map_acquire_error(exc)
            if mapped is not None:
                raise mapped from exc
            raise

        holder.depth += 1
        with self._registry_lock:
            self._checked_out += 1
        return connection

    def release(self, connection: Any, *, discard: bool = False) -> None:
        """Release a checked-out connection back to the pool."""
        holder = self._holder_for_connection(connection)
        if holder is None or holder.depth <= 0:
            return
        should_discard = discard
        if not should_discard:
            try:
                should_discard = self._should_discard_on_release(connection, holder)
            except BaseException:
                self.discard(connection)
                raise
        if should_discard:
            self.discard(connection)
            return
        remaining = holder.depth - 1
        holder.depth = remaining
        outermost = remaining == 0
        try:
            if outermost:
                if holder.closed or self._is_task_connection_closed(connection):
                    self._close_holder_connection(holder)
                else:
                    self._rollback_on_checkin(connection, holder)
                    if self._reset_session_on_release and holder.connection is connection:
                        self._run_session_reset_on_release(connection, holder)
        finally:
            with self._registry_lock:
                if self._checked_out > 0:
                    self._checked_out -= 1
            if outermost:
                self._finish_detached_holder(holder)
                self._release_permit(holder)

    def discard(self, connection: Any, *, raise_on_close_error: bool = False) -> None:
        """Detach and close a broken or poisoned connection instead of reusing it."""
        holder = self._holder_for_connection(connection)
        if holder is not None:
            depth = holder.depth
            holder.reset(closed=True)
            if depth > 0:
                with self._registry_lock:
                    self._checked_out = max(0, self._checked_out - depth)
            try:
                self._retire_connection(connection, raise_on_close_error=raise_on_close_error)
            finally:
                self._finish_detached_holder(holder)
                self._release_permit(holder)
            return
        self._retire_connection(connection, raise_on_close_error=raise_on_close_error)

    def drop(self, connection: Any) -> None:
        """Detach and close a connection instead of reusing it."""
        self.discard(connection)

    def close(self) -> None:
        """Close every connection this pool opened across all threads and tasks."""
        if self._reset_on_fork:
            self._check_fork()
        self._close_holder_connection(self._current_holder())
        with self._registry_lock:
            for task_holder in self._task_holders.values():
                task_holder.closed = True
            for detached_holder in self._detached_holders.values():
                detached_holder.closed = True
            orphaned = list(self._connection_registry)
            holders = list(self._connection_holders.values())
            self._clear_task_registries_locked()
        for holder in holders:
            holder.reset(closed=True, clear_permit=True)
        for connection in orphaned:
            self._close_task_connection(connection)

    def size(self) -> int:
        """Report total active connections tracked by this pool."""
        if self._reset_on_fork:
            self._check_fork()
        if self._prune_dead_threads:
            self._prune_dead_thread_connections()
        with self._registry_lock:
            return len(self._connection_registry)

    def checked_out(self) -> int:
        """Report active checkouts currently held by callers."""
        if self._reset_on_fork:
            self._check_fork()
        if self._checked_out_is_holder_presence:
            return 1 if self._current_holder().connection is not None else 0
        with self._registry_lock:
            return self._checked_out

    def idle(self) -> int:
        """Report parked task connections awaiting reuse."""
        if self._reset_on_fork:
            self._check_fork()
        with self._registry_lock:
            return len(self._idle_task_connections)

    def _clear_task_registries_locked(self) -> None:
        self._connection_registry.clear()
        self._connection_threads.clear()
        self._connection_holders.clear()
        self._idle_task_connections.clear()
        self._task_holders.clear()
        self._detached_holders.clear()
        self._checked_out = 0
        self._generation += 1
        if self._permit_max_size is not None:
            self._limiter = threading.BoundedSemaphore(self._permit_max_size)

    def _check_fork(self) -> None:
        current_pid = os.getpid()
        if current_pid == self._pid:
            return
        with self._registry_lock:
            if current_pid == self._pid:
                return
            self._pid = current_pid
            self._thread_local = threading.local()
            self._clear_task_registries_locked()

    def _release_permit(self, holder: _TaskConnectionHolder) -> None:
        if not holder.has_permit:
            return
        holder.has_permit = False
        limiter = holder.permit_limiter
        holder.permit_limiter = None
        if limiter is not None:
            with contextlib.suppress(ValueError):
                limiter.release()

    def _prune_dead_thread_connections(self) -> None:
        dead_connections: list[Any] = []
        with self._registry_lock:
            for conn, owner_thread in list(self._connection_threads.items()):
                if not owner_thread.is_alive():
                    self._connection_registry.discard(conn)
                    self._connection_threads.pop(conn, None)
                    self._connection_holders.pop(conn, None)
                    self._detached_holders.pop(conn, None)
                    dead_connections.append(conn)
        for conn in dead_connections:
            self._close_task_connection(conn)

    def _create_connection(self) -> Any:
        if self._prune_dead_threads:
            self._prune_dead_thread_connections()
        connection = self.new_connection()
        holder = self._current_holder()
        with self._registry_lock:
            self._connection_registry.add(connection)
            if self._prune_dead_threads:
                self._connection_threads[connection] = threading.current_thread()
            self._connection_holders[connection] = holder
        return connection

    def _current_holder(self) -> _TaskConnectionHolder:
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

    def _park_or_retire(self, connection: Any, holder: _TaskConnectionHolder) -> None:
        if (
            holder.depth == 0
            and not holder.closed
            and holder.generation == self._generation
            and not self._is_task_connection_closed(connection)
            and not self._is_connection_in_transaction(connection)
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

    def _holder_for_connection(self, connection: Any) -> "_TaskConnectionHolder | None":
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

    def _finish_detached_holder(self, holder: _TaskConnectionHolder) -> None:
        connection = holder.connection
        if connection is None or not self._detached_holders:
            return
        with self._registry_lock:
            if self._detached_holders.get(connection) is not holder:
                return
            del self._detached_holders[connection]
        holder.connection = None
        self._park_or_retire(connection, holder)

    def _claim_idle_connection(self, holder: _TaskConnectionHolder) -> bool:
        while True:
            with self._registry_lock:
                if not self._idle_task_connections:
                    return False
                connection, created_at, last_used = self._idle_task_connections.pop()
                if self._prune_dead_threads:
                    self._connection_threads[connection] = threading.current_thread()
                self._connection_holders[connection] = holder
            if self._is_task_connection_closed(connection):
                self._retire_connection(connection)
                continue
            holder.connection = connection
            holder.created_at = created_at
            holder.last_used = last_used
            holder.closed = False
            return True

    def _get_thread_connection(self) -> Any:
        holder = self._current_holder()
        if holder.generation != self._generation:
            stale = holder.reset(generation=self._generation, closed=False, clear_permit=True)
            if stale is not None:
                self._retire_connection(stale)

        if self._reentrant_short_circuit and holder.depth > 0 and holder.connection is not None:
            holder.last_used = _wall_time()
            return holder.connection

        if holder.connection is not None and (holder.closed or self._is_task_connection_closed(holder.connection)):
            self._close_holder_connection(holder)
            holder.closed = False

        if holder.connection is None and not self._claim_idle_connection(holder):
            return self._replace_holder_connection(holder)

        connection = holder.connection
        if not self._skip_checks_when_nested or holder.depth == 0:
            now = _wall_time()
            age = now - holder.created_at
            recycle_exceeded = self._recycle_seconds > 0 and (
                age >= self._recycle_seconds if self._recycle_inclusive else age > self._recycle_seconds
            )
            if recycle_exceeded:
                _log_pool_event(
                    self._adapter_name,
                    self._pool_id,
                    self._database_name,
                    "pool.connection.recycle",
                    recycle_seconds=self._recycle_seconds,
                    reason="exceeded_recycle_time",
                )
                return self._replace_holder_connection(holder)

            idle_time = now - holder.last_used
            should_probe = (
                self._health_check_interval > 0
                and (
                    idle_time >= self._health_check_interval
                    if self._recycle_inclusive
                    else idle_time > self._health_check_interval
                )
                if self._zero_disables_health_check
                else idle_time > self._health_check_interval
            )
            if should_probe and not self._is_connection_alive(connection):
                _log_pool_event(
                    self._adapter_name,
                    self._pool_id,
                    self._database_name,
                    "pool.connection.recycle",
                    idle_seconds=round(idle_time, 1),
                    reason="failed_health_check",
                )
                return self._replace_holder_connection(holder)

        holder.last_used = _wall_time()
        return connection

    def _replace_holder_connection(self, holder: _TaskConnectionHolder) -> Any:
        stale = holder.connection
        holder.connection = None
        holder.closed = False
        holder.created_at = 0.0
        holder.last_used = 0.0
        if stale is not None:
            self._retire_connection(stale)
        connection = self._create_connection()
        now = _wall_time()
        holder.connection = connection
        holder.created_at = now
        holder.last_used = now
        holder.closed = False
        return connection

    def _retire_connection(self, connection: Any, *, raise_on_close_error: bool = False) -> None:
        with self._registry_lock:
            mapped = self._connection_holders.pop(connection, None)
            if mapped is not None:
                mapped.closed = True
            detached = self._detached_holders.pop(connection, None)
            if detached is not None:
                detached.closed = True
            self._connection_registry.discard(connection)
            self._connection_threads.pop(connection, None)
            if self._idle_task_connections:
                self._idle_task_connections = [
                    entry for entry in self._idle_task_connections if entry[0] is not connection
                ]
        self._close_task_connection(connection, raise_on_error=raise_on_close_error)

    def _close_thread_connection(self) -> None:
        self._close_holder_connection(self._current_holder())

    def _close_holder_connection(self, holder: _TaskConnectionHolder) -> None:
        connection = holder.reset(closed=True)
        if connection is not None:
            self._retire_connection(connection)

    def _run_session_reset_on_release(self, connection: Any, holder: _TaskConnectionHolder) -> None:
        try:
            reset_done = self._reset_connection(connection)
        except Exception as exc:
            _log_pool_event(
                self._adapter_name,
                self._pool_id,
                self._database_name,
                "pool.connection.reset_failed",
                error_type=type(exc).__name__,
            )
            reset_done = False
        if not reset_done:
            self._close_holder_connection(holder)

    def _rollback_on_checkin(self, connection: Any, holder: _TaskConnectionHolder) -> None:
        if holder.depth > 0 or holder.connection is not connection or not self._should_rollback_on_checkin(connection):
            return
        try:
            connection.rollback()
        except BaseException:
            self._close_holder_connection(holder)
            raise

    def _open_connection(self) -> Any:
        msg = "Subclasses must implement _open_connection or new_connection"
        raise NotImplementedError(msg)

    def _initialize_connection(self, connection: Any) -> None:
        if self._on_connection_create is not None:
            self._on_connection_create(connection)

    def _close_task_connection(self, connection: Any, *, raise_on_error: bool = False) -> None:
        if raise_on_error:
            connection.close()
            return
        with contextlib.suppress(Exception):
            connection.close()

    def _is_task_connection_closed(self, connection: Any) -> bool:
        return False

    def _is_connection_in_transaction(self, connection: Any) -> bool:
        return False

    def _should_discard_on_release(self, connection: Any, holder: _TaskConnectionHolder) -> bool:
        return False

    def _should_rollback_on_checkin(self, connection: Any) -> bool:
        return True

    def _map_acquire_error(self, exc: BaseException) -> "BaseException | None":
        return None

    def _build_permit_timeout_error(self) -> ConnectionTimeoutError:
        msg = (
            f"Timed out after {self._timeout}s waiting for a {self._adapter_name} pool connection "
            f"(max_size={self._permit_max_size})"
        )
        return ConnectionTimeoutError(msg)


@mypyc_attr(allow_interpreted_subclasses=True)
class AsyncPoolConnectionContext:
    """Async context manager that checks a connection out of an ``AsyncBoundedConnectionPool``."""

    __slots__ = ("_connection", "_pool")

    def __init__(self, pool: "AsyncBoundedConnectionPool") -> None:
        self._pool = pool
        self._connection: Any = None

    async def __aenter__(self) -> Any:
        self._connection = await self._pool.acquire()
        return self._connection

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> None:
        connection = self._connection
        self._connection = None
        if connection is None:
            return
        if exc_type is not None:
            with contextlib.suppress(Exception):
                await self._pool.release(connection)
        else:
            await self._pool.release(connection)


@mypyc_attr(allow_interpreted_subclasses=True)
class AsyncBoundedConnectionPool:
    """Bounded asyncio LIFO connection pool backed by a lazy ``asyncio.Semaphore``."""

    __slots__ = (
        "_acquire_timeout",
        "_adapter_name",
        "_checked_out",
        "_closed",
        "_connection_parameters",
        "_health_check_interval",
        "_idle",
        "_in_flight_releases",
        "_max_size",
        "_on_connection_create",
        "_pool_id",
        "_recycle_seconds",
        "_semaphore_instance",
    )

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        *,
        adapter_name: str,
        max_size: int = 10,
        acquire_timeout: float = 30.0,
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[Any], Awaitable[None] | None] | None" = None,
    ) -> None:
        self._connection_parameters = connection_parameters
        self._adapter_name = adapter_name
        self._max_size = max_size
        self._acquire_timeout = acquire_timeout
        self._recycle_seconds = recycle_seconds
        self._health_check_interval = health_check_interval
        self._on_connection_create = on_connection_create
        self._idle: list[_PooledEntry] = []
        self._checked_out: dict[int, _PooledEntry] = {}
        self._closed = False
        self._in_flight_releases = 0
        self._semaphore_instance: asyncio.Semaphore | None = None
        self._pool_id = str(uuid4())[:8]

    @property
    def _semaphore(self) -> "asyncio.Semaphore":
        if self._semaphore_instance is None:
            import asyncio

            self._semaphore_instance = asyncio.Semaphore(self._max_size)
        return self._semaphore_instance

    @property
    def _database_name(self) -> str:
        return str(self._connection_parameters.get("database", "unknown"))

    async def new_connection(self) -> Any:
        msg = "Subclasses must implement new_connection"
        raise NotImplementedError(msg)

    async def acquire(self) -> Any:
        """Check an exclusive healthy connection out of the pool."""
        if self._closed:
            raise DatabaseConnectionError(self._closed_pool_message())
        import asyncio

        semaphore = self._semaphore
        try:
            await asyncio.wait_for(semaphore.acquire(), self._acquire_timeout)
        except TimeoutError as exc:
            error = ConnectionTimeoutError(self._timeout_message())
            error.__cause__ = exc
            raise error from exc
        if self._closed:
            semaphore.release()
            raise DatabaseConnectionError(self._closed_pool_message())
        try:
            record = await self._checkout()
        except BaseException as exc:
            semaphore.release()
            mapped = self._map_acquire_error(exc)
            if mapped is not None:
                raise mapped from exc
            raise
        if self._closed:
            record.closed = True
            try:
                await self._close_connection(record.connection)
            finally:
                semaphore.release()
                if not self._checked_out and self._in_flight_releases == 0:
                    self._semaphore_instance = None
            raise DatabaseConnectionError(self._closed_pool_message())
        self._checked_out[id(record.connection)] = record
        return record.connection

    async def release(self, connection: Any) -> None:
        """Return a checked-out connection to the pool or close it if unhealthy or closing."""
        conn_id = id(connection)
        record = self._checked_out.get(conn_id)
        if record is None or record.connection is not connection:
            _log_pool_event(self._adapter_name, self._pool_id, self._database_name, "pool.connection.release.unknown")
            return
        if not self._closed:
            if record.closed or not self._is_connection_open(connection):
                with contextlib.suppress(Exception):
                    await self.discard(connection)
                return
            if self._should_rollback_on_release(connection):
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
        semaphore = self._semaphore_instance
        self._in_flight_releases += 1
        try:
            if self._closed or record.closed or not self._is_connection_open(connection):
                record.closed = True
                await self._close_connection(connection)
            else:
                record.released_at = self._monotonic_time()
                self._idle.append(record)
        finally:
            self._in_flight_releases -= 1
            if semaphore is not None:
                semaphore.release()
            if self._closed and not self._checked_out and self._in_flight_releases == 0:
                self._semaphore_instance = None

    async def discard(self, connection: Any) -> None:
        """Close a checked-out connection instead of returning it to the pool."""
        conn_id = id(connection)
        record = self._checked_out.get(conn_id)
        if record is not None and record.connection is connection:
            del self._checked_out[conn_id]
            record.closed = True
        else:
            record = None
        semaphore = self._semaphore_instance if record is not None else None
        if record is not None:
            self._in_flight_releases += 1
        try:
            await self._close_connection(connection, suppress_errors=False)
        finally:
            if record is not None:
                self._in_flight_releases -= 1
                if semaphore is not None:
                    semaphore.release()
                if self._closed and not self._checked_out and self._in_flight_releases == 0:
                    self._semaphore_instance = None

    async def close(self) -> None:
        """Close the pool and every idle connection while draining active leases on release."""
        self._closed = True
        idle = self._idle
        self._idle = []
        for record in idle:
            record.closed = True
            await self._close_connection(record.connection)
        if not self._checked_out and self._in_flight_releases == 0:
            self._semaphore_instance = None

    def size(self) -> int:
        """Return the number of open connections owned by the pool."""
        return len(self._idle) + len(self._checked_out)

    def checked_out(self) -> int:
        """Return the number of connections currently checked out."""
        return len(self._checked_out)

    def idle(self) -> int:
        """Return the number of idle connections currently parked in the pool."""
        return len(self._idle)

    async def _checkout(self) -> _PooledEntry:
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
        now = self._monotonic_time()
        return _PooledEntry(connection, now, now)

    async def _is_reusable(self, record: _PooledEntry) -> bool:
        if record.closed or not self._is_connection_open(record.connection):
            return False
        now = self._monotonic_time()
        if self._recycle_seconds > 0 and now - record.created_at > self._recycle_seconds:
            _log_pool_event(
                self._adapter_name,
                self._pool_id,
                self._database_name,
                "pool.connection.recycle",
                recycle_seconds=self._recycle_seconds,
                reason="exceeded_recycle_time",
            )
            return False
        idle_time = now - record.released_at
        if idle_time > self._health_check_interval:
            try:
                alive = await self._is_connection_alive(record.connection)
            except Exception as exc:
                _log_pool_event(
                    self._adapter_name,
                    self._pool_id,
                    self._database_name,
                    "pool.connection.recycle",
                    idle_seconds=round(idle_time, 1),
                    reason="failed_health_check",
                    error_type=type(exc).__name__,
                )
                return False
            if not alive:
                _log_pool_event(
                    self._adapter_name,
                    self._pool_id,
                    self._database_name,
                    "pool.connection.recycle",
                    idle_seconds=round(idle_time, 1),
                    reason="failed_health_check",
                )
                return False
        return True

    def _monotonic_time(self) -> float:
        return time.monotonic()

    def _closed_pool_message(self) -> str:
        return f"{self._adapter_name} async connection pool is closed"

    def _timeout_message(self) -> str:
        return f"Timed out after {self._acquire_timeout}s waiting for a {self._adapter_name} connection"

    def _map_acquire_error(self, exc: BaseException) -> "BaseException | None":
        return None

    def _is_connection_open(self, connection: Any) -> bool:
        return True

    def _should_rollback_on_release(self, connection: Any) -> bool:
        return True

    async def _is_connection_alive(self, connection: Any) -> bool:
        return True

    async def _close_connection(self, connection: Any, *, suppress_errors: bool = True) -> None:
        if suppress_errors:
            with contextlib.suppress(Exception):
                await connection.close()
            return
        await connection.close()


def _wall_time() -> float:
    """Return wall-clock seconds via ``librt.time.time`` unless ``time.time`` was patched."""
    current = time.time
    if current is _STDLIB_TIME:
        return _time()
    return current()


def _current_async_task() -> "asyncio.Task[Any] | None":
    """Return the active asyncio Task when running inside an event loop, otherwise None."""
    asyncio_mod = sys.modules.get("asyncio")
    if asyncio_mod is None:
        return None
    loop = asyncio_mod._get_running_loop()
    return cast("asyncio.Task[Any] | None", asyncio_mod.current_task(loop)) if loop is not None else None


def _is_non_bool_int(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, int)


def _is_finite_number(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)


def _log_pool_event(adapter: str, pool_id: str, database: str, event: str, **fields: Any) -> None:
    log_with_context(logger, logging.DEBUG, event, adapter=adapter, pool_id=pool_id, database=database, **fields)
