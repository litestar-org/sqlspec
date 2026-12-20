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
    from contextlib import _GeneratorContextManager

__all__ = ("SqlanywhereConnectionPool",)

logger = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "sqlanywhere"


@mypyc_attr(allow_interpreted_subclasses=False)
class SqlanywhereConnectionPool(SyncTaskConnectionPool):
    """Thread-local connection manager for SAP SQL Anywhere over sqlanydb."""

    __slots__ = ()

    if TYPE_CHECKING:

        def acquire(self) -> SqlanywhereConnection: ...

        def new_connection(self) -> SqlanywhereConnection: ...

        def get_connection(self) -> _GeneratorContextManager[SqlanywhereConnection]: ...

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
        )

    @property
    def _database_name(self) -> str:
        return str(self._connection_parameters.get("dbn", self._connection_parameters.get("eng", "unknown")))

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
