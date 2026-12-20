"""IBM Db2 connection pools: thread-local sync connections and a bounded asyncio pool."""

import contextlib
import inspect
from typing import TYPE_CHECKING, Any, Final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.db2 import _typing as typing_module
from sqlspec.adapters.db2._typing import Db2Error, ibm_db_dbi
from sqlspec.adapters.db2.core import build_dsn_string, create_mapped_exception
from sqlspec.driver._pool import (
    AsyncBoundedConnectionPool,
    AsyncPoolConnectionContext,
    SyncTaskConnectionPool,
    ping_sync_connection,
)
from sqlspec.exceptions import with_cause
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

__all__ = ("Db2AsyncConnectionPool", "Db2AsyncPoolConnectionContext", "Db2SyncConnectionPool")

logger = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "db2"
_IBM_DB_DBI = ibm_db_dbi


def _build_connection_options(base: dict[int, Any], autocommit_mode: int, read_only: bool) -> dict[int, Any]:
    """Prepare fresh native CLI attributes for one physical connection."""
    options = dict(base)
    options[typing_module.ibm_db_dbi.SQL_ATTR_AUTOCOMMIT] = autocommit_mode
    if read_only:
        options.setdefault(
            getattr(typing_module.ibm_db, "SQL_ATTR_ACCESS_MODE", 101),
            getattr(typing_module.ibm_db, "SQL_MODE_READ_ONLY", 1),
        )
    return options


def _set_current_schema(connection: Any, schema: str) -> None:
    """Set the SQL register and SDK catalog schema without CLI keyword quoting."""
    cursor = connection.cursor()
    pending_exception: BaseException | None = None
    try:
        cursor.execute("SET CURRENT SCHEMA = ?", (schema,))
    except BaseException as exc:
        pending_exception = exc
    try:
        cursor.close()
    except BaseException as exc:
        if pending_exception is None:
            pending_exception = exc
    if pending_exception is not None:
        raise pending_exception
    connection.set_current_schema(schema)


async def _set_current_schema_async(connection: Any, schema: str) -> None:
    """Set both schema states, closing the cursor outside the query's exception handler."""
    cursor = await connection.cursor()
    pending_exception: BaseException | None = None
    try:
        await cursor.execute("SET CURRENT SCHEMA = ?", (schema,))
    except BaseException as exc:
        pending_exception = exc
    try:
        await cursor.close()
    except BaseException as exc:
        if pending_exception is None:
            pending_exception = exc
    if pending_exception is not None:
        raise pending_exception
    await connection.set_current_schema(schema)


@mypyc_attr(allow_interpreted_subclasses=False)
class Db2SyncConnectionPool(SyncTaskConnectionPool):
    """Thread-local connection manager for IBM Db2."""

    __slots__ = ("_autocommit", "_conn_options", "_dsn", "_read_only")

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[Any], None] | None" = None,
        *,
        conn_options: "dict[int, Any] | None" = None,
        read_only: bool | None = None,
    ) -> None:
        """Initialize the thread-local IBM Db2 connection manager.

        Args:
            connection_parameters: Normalized Db2 connection parameters.
            recycle_seconds: Connection recycle time in seconds (default 24h).
            health_check_interval: Seconds of idle time before running health check.
            on_connection_create: Callback executed when connection is created.
            conn_options: Native CLI attributes copied for each physical connection.
            read_only: Override configured native read-only access mode.
        """
        native_parameters = dict(connection_parameters)
        native_parameters.pop("current_schema", None)
        self._dsn = build_dsn_string(native_parameters)
        self._autocommit = bool(connection_parameters.get("autocommit", True))
        self._conn_options = dict(conn_options or {})
        self._read_only = bool(connection_parameters.get("read_only", False)) if read_only is None else read_only
        super().__init__(
            connection_parameters,
            adapter_name=_ADAPTER_NAME,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
            prune_dead_threads=False,
            checked_out_is_holder_presence=True,
            close_on_context_error=True,
        )

    def new_connection(self) -> Any:
        """Open a standalone connection configured like a pooled one."""
        autocommit_mode = (
            typing_module.ibm_db_dbi.SQL_AUTOCOMMIT_ON
            if self._autocommit
            else typing_module.ibm_db_dbi.SQL_AUTOCOMMIT_OFF
        )
        options = _build_connection_options(self._conn_options, autocommit_mode, self._read_only)
        try:
            connection = typing_module.ibm_db_dbi.connect(self._dsn, "", "", "", "", options)
        except Db2Error as exc:
            raise with_cause(create_mapped_exception(exc), exc) from exc

        try:
            schema = self._connection_parameters.get("current_schema")
            if schema is not None:
                _set_current_schema(connection, schema)
            if self._on_connection_create is not None:
                self._on_connection_create(connection)
        except BaseException as exc:
            with contextlib.suppress(BaseException):
                connection.close()
            if isinstance(exc, Db2Error):
                raise with_cause(create_mapped_exception(exc), exc) from exc
            raise

        return connection

    def _map_acquire_error(self, exc: BaseException) -> "BaseException | None":
        if isinstance(exc, Db2Error):
            return with_cause(create_mapped_exception(exc), exc)
        return None

    def _is_task_connection_closed(self, connection: Any) -> bool:
        return getattr(connection, "conn_handler", object()) is None

    def _should_rollback_on_checkin(self, connection: Any) -> bool:
        return not self._autocommit

    def _is_connection_alive(self, connection: Any) -> bool:
        """Ping the physical connection using ``SYSIBM.SYSDUMMY1``."""
        return ping_sync_connection(connection, "SELECT 1 FROM SYSIBM.SYSDUMMY1")


@mypyc_attr(allow_interpreted_subclasses=False)
class Db2AsyncPoolConnectionContext(AsyncPoolConnectionContext):
    """Async context manager that checks a connection out of a ``Db2AsyncConnectionPool``."""

    __slots__ = ()


@mypyc_attr(allow_interpreted_subclasses=False)
class Db2AsyncConnectionPool(AsyncBoundedConnectionPool):
    """Bounded asyncio pool of ``ibm_db_dbi.AsyncConnection`` objects."""

    __slots__ = ("_autocommit", "_conn_options", "_dsn", "_read_only")

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        *,
        max_size: int = 10,
        acquire_timeout: float = 30.0,
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[Any], Awaitable[None] | None] | None" = None,
        conn_options: "dict[int, Any] | None" = None,
        read_only: bool | None = None,
    ) -> None:
        native_parameters = dict(connection_parameters)
        native_parameters.pop("current_schema", None)
        self._dsn = build_dsn_string(native_parameters)
        self._autocommit = bool(connection_parameters.get("autocommit", True))
        self._conn_options = dict(conn_options or {})
        self._read_only = bool(connection_parameters.get("read_only", False)) if read_only is None else read_only
        super().__init__(
            connection_parameters,
            adapter_name=_ADAPTER_NAME,
            max_size=max_size,
            acquire_timeout=acquire_timeout,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
        )

    async def new_connection(self) -> Any:
        """Open a standalone async Db2 connection configured like a pooled one."""
        autocommit_mode = (
            typing_module.ibm_db_dbi.SQL_AUTOCOMMIT_ON
            if self._autocommit
            else typing_module.ibm_db_dbi.SQL_AUTOCOMMIT_OFF
        )
        options = _build_connection_options(self._conn_options, autocommit_mode, self._read_only)
        try:
            connection = await typing_module.ibm_db_dbi.AsyncConnection.connect(self._dsn, "", "", "", "", options)
        except Db2Error as exc:
            raise with_cause(create_mapped_exception(exc), exc) from exc
        setup_error: BaseException | None = None
        try:
            schema = self._connection_parameters.get("current_schema")
            if schema is not None:
                await _set_current_schema_async(connection, schema)
            if self._on_connection_create is not None:
                result = self._on_connection_create(connection)
                if inspect.isawaitable(result):
                    await result
        except BaseException as exc:
            setup_error = exc
        if setup_error is not None:
            with contextlib.suppress(BaseException):
                await connection.close()
            if isinstance(setup_error, Db2Error):
                raise with_cause(create_mapped_exception(setup_error), setup_error) from setup_error
            raise setup_error
        return connection

    def get_connection(self) -> "Db2AsyncPoolConnectionContext":
        """Return an async context manager that acquires and releases a pooled connection."""
        return Db2AsyncPoolConnectionContext(self)

    def _closed_pool_message(self) -> str:
        return "Db2 async connection pool is closed"

    def _timeout_message(self) -> str:
        return f"Timed out after {self._acquire_timeout}s waiting for a Db2 connection"

    def _map_acquire_error(self, exc: BaseException) -> "BaseException | None":
        if isinstance(exc, Db2Error):
            return with_cause(create_mapped_exception(exc), exc)
        return None

    def _is_connection_open(self, connection: Any) -> bool:
        return getattr(connection, "conn_handler", object()) is not None

    def _should_rollback_on_release(self, connection: Any) -> bool:
        return not self._autocommit

    async def _is_connection_alive(self, connection: Any) -> bool:
        """Ping the connection with ``SELECT 1 FROM SYSIBM.SYSDUMMY1``."""
        cursor: Any = None
        pending_error: BaseException | None = None
        try:
            cursor = await connection.cursor()
            await cursor.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1")
            await cursor.fetchone()
        except BaseException as exc:
            pending_error = exc
        if cursor is not None:
            try:
                await cursor.close()
            except BaseException as exc:
                if pending_error is None or isinstance(pending_error, Exception):
                    pending_error = exc
        if pending_error is not None and not isinstance(pending_error, Exception):
            raise pending_error
        return pending_error is None
