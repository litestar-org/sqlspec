"""PyMySQL database configuration with thread-local connections."""

from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pymysql._typing import PyMysqlConnect, PyMysqlConnection
from sqlspec.driver._pool import SyncTaskConnectionPool, _TaskConnectionHolder
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import _GeneratorContextManager

__all__ = ("PyMysqlConnectionPool",)

logger = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "pymysql"
_pymysql_connect: "PyMysqlConnect" = cast("PyMysqlConnect", PyMysqlConnect)
_SERVER_STATUS_IN_TRANS: Final[int] = 1
_COM_RESET_CONNECTION: Final[int] = 0x1F


@mypyc_attr(allow_interpreted_subclasses=False)
class PyMysqlConnectionPool(SyncTaskConnectionPool):
    """Thread-local and task-scoped connection manager for PyMySQL."""

    __slots__ = ("_connection_factory", "_read_only")

    if TYPE_CHECKING:

        def acquire(self) -> PyMysqlConnection: ...

        def new_connection(self) -> PyMysqlConnection: ...

        def get_connection(self) -> _GeneratorContextManager[PyMysqlConnection]: ...

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[PyMysqlConnection], None] | None" = None,
        connection_factory: "Callable[[], PyMysqlConnection] | None" = None,
        read_only: bool = False,
        reset_session_on_release: bool = False,
    ) -> None:
        """Initialize the thread-local PyMySQL connection manager.

        Args:
            connection_parameters: PyMySQL connection parameters.
            recycle_seconds: Connection recycle time in seconds (default 24h).
            health_check_interval: Seconds of idle time before running health check.
            on_connection_create: Callback executed when a connection is created.
            connection_factory: Optional factory for custom connection creation.
            read_only: Initialize each connection in session read-only mode.
            reset_session_on_release: Send ``COM_RESET_CONNECTION`` and re-initialize on release.
        """
        self._connection_factory = connection_factory
        self._read_only = read_only
        super().__init__(
            connection_parameters,
            adapter_name=_ADAPTER_NAME,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
            prune_dead_threads=True,
            close_on_context_error=False,
            reset_session_on_release=reset_session_on_release,
        )

    def _open_connection(self) -> PyMysqlConnection:
        if self._connection_factory is not None:
            return self._connection_factory()
        return _pymysql_connect(**self._connection_parameters)

    def _initialize_connection(self, connection: PyMysqlConnection) -> None:
        if self._read_only:
            with connection.cursor() as cursor:
                cursor.execute("SET SESSION TRANSACTION READ ONLY")
        if self._on_connection_create is not None:
            self._on_connection_create(connection)

    def _reset_connection(self, connection: PyMysqlConnection) -> bool:
        execute_command = getattr(connection, "_execute_command", None)
        read_ok_packet = getattr(connection, "_read_ok_packet", None)
        if not callable(execute_command) or not callable(read_ok_packet):
            return False
        execute_command(_COM_RESET_CONNECTION, b"")
        read_ok_packet()
        self._initialize_connection(connection)
        return True

    def _is_connection_alive(self, connection: PyMysqlConnection) -> bool:
        try:
            connection.ping(reconnect=False)
        except Exception:
            return False
        return True

    def _should_discard_on_release(self, connection: PyMysqlConnection, holder: _TaskConnectionHolder) -> bool:
        return (
            getattr(getattr(connection, "_result", None), "unbuffered_active", False) is True
            or getattr(connection, "unbuffered_active", False) is True
        )

    def _should_rollback_on_checkin(self, connection: PyMysqlConnection) -> bool:
        return not self._is_autocommit_enabled(connection)

    def _is_connection_in_transaction(self, connection: PyMysqlConnection) -> bool:
        return bool(int(getattr(connection, "server_status", 0) or 0) & _SERVER_STATUS_IN_TRANS)

    @staticmethod
    def _is_autocommit_enabled(connection: PyMysqlConnection) -> bool:
        """Return whether autocommit is active on a PyMySQL connection."""
        get_autocommit = getattr(connection, "get_autocommit", None)
        if callable(get_autocommit):
            return bool(get_autocommit())
        return bool(getattr(connection, "autocommit_mode", False))
