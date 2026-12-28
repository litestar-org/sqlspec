"""SAP SQL Anywhere thread-safe connection pool."""

import contextlib
import threading
from typing import TYPE_CHECKING, Any, Final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.sqlanywhere._typing import SQLANYDB_MODULE, SqlanywhereConnection
from sqlspec.driver._pool import SyncTaskConnectionPool, ping_sync_connection
from sqlspec.exceptions import OperationalError
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ("SqlanywhereConnectionPool",)

logger: Final = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "sqlanywhere"


@mypyc_attr(allow_interpreted_subclasses=False)
class SqlanywhereConnectionPool(SyncTaskConnectionPool):
    """Thread-local connection manager for SAP SQL Anywhere over sqlanydb."""

    __slots__ = ()

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        min_size: int = 1,
        max_size: int = 10,
        timeout: float = 30.0,
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[SqlanywhereConnection], None] | None" = None,
    ) -> None:
        super().__init__(
            dict(connection_parameters),
            adapter_name=_ADAPTER_NAME,
            min_size=min_size,
            max_size=max_size,
            acquire_timeout=timeout,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
            prune_dead_threads=True,
            close_on_context_error=True,
            zero_disables_health_check=True,
            recycle_inclusive=True,
            use_permit_limiter=True,
        )

    @property
    def _database_name(self) -> str:
        return str(self._connection_parameters.get("dbn", self._connection_parameters.get("eng", "unknown")))

    def acquire(self) -> SqlanywhereConnection:
        """Reclaim dead-thread permits before acquiring a connection."""
        self._prune_dead_thread_connections()
        return super().acquire()

    def _open_connection(self) -> SqlanywhereConnection:
        return SQLANYDB_MODULE.connect(**self._connection_parameters)

    def _create_connection(self) -> SqlanywhereConnection:
        self._prune_dead_thread_connections()
        with self._registry_lock:
            if self._max_size > 0 and len(self._connection_registry) >= self._max_size:
                msg = f"Connection pool exhausted (max_size={self._max_size})"
                raise OperationalError(msg)
        connection = self.new_connection()
        holder = self._current_holder()
        with self._registry_lock:
            if self._max_size > 0 and len(self._connection_registry) >= self._max_size:
                with contextlib.suppress(Exception):
                    connection.close()
                msg = f"Connection pool exhausted (max_size={self._max_size})"
                raise OperationalError(msg)
            self._connection_registry.add(connection)
            self._connection_threads[connection] = threading.current_thread()
            self._connection_holders[connection] = holder
        return connection

    def _is_connection_alive(self, connection: SqlanywhereConnection) -> bool:
        return ping_sync_connection(connection)

    def _prune_dead_thread_connections(self) -> None:
        """Close dead-thread connections and release their checkout permits."""
        dead_entries: list[tuple[Any, Any]] = []
        with self._registry_lock:
            for conn, owner_thread in list(self._connection_threads.items()):
                if not owner_thread.is_alive():
                    self._connection_registry.discard(conn)
                    self._connection_threads.pop(conn, None)
                    holder = self._connection_holders.pop(conn, None)
                    self._detached_holders.pop(conn, None)
                    if holder is not None and holder.depth > 0:
                        self._checked_out = max(0, self._checked_out - holder.depth)
                    dead_entries.append((conn, holder))
        for conn, holder in dead_entries:
            if holder is not None:
                holder.reset(closed=True)
                self._release_permit(holder)
            self._close_task_connection(conn)
