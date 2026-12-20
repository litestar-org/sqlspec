"""pymssql database configuration with thread-local connections."""

from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pymssql._typing import PYMSSQL_MODULE, PymssqlConnection
from sqlspec.driver._pool import SyncTaskConnectionPool, ping_sync_connection
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import _GeneratorContextManager

__all__ = ("PymssqlConnectionPool",)

logger = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "pymssql"
pymssql = PYMSSQL_MODULE


@mypyc_attr(allow_interpreted_subclasses=False)
class PymssqlConnectionPool(SyncTaskConnectionPool):
    """Thread-local and task-scoped connection manager for pymssql."""

    __slots__ = ()

    if TYPE_CHECKING:

        def acquire(self) -> PymssqlConnection: ...

        def new_connection(self) -> PymssqlConnection: ...

        def get_connection(self) -> _GeneratorContextManager[PymssqlConnection]: ...

        def _get_thread_connection(self) -> PymssqlConnection: ...

        def _create_connection(self) -> PymssqlConnection: ...

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[PymssqlConnection], None] | None" = None,
    ) -> None:
        """Initialize the thread-local pymssql connection manager.

        Args:
            connection_parameters: pymssql connection parameters.
            recycle_seconds: Connection recycle time in seconds (default 24h).
            health_check_interval: Seconds of idle time before running health check.
            on_connection_create: Callback executed when a connection is created.
        """
        super().__init__(
            connection_parameters,
            adapter_name=_ADAPTER_NAME,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
            prune_dead_threads=True,
            close_on_context_error=True,
            zero_disables_health_check=True,
        )

    def _open_connection(self) -> PymssqlConnection:
        return cast("PymssqlConnection", pymssql.connect(**self._connection_parameters))

    def _is_connection_alive(self, connection: PymssqlConnection) -> bool:
        return ping_sync_connection(connection)

    def _should_rollback_on_checkin(self, connection: PymssqlConnection) -> bool:
        return not bool(connection.autocommit_state)
