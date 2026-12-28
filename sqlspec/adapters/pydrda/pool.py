"""IBM Db2 DRDA (pydrda) connection pools: sync thread/task-scoped and native async bounded pools."""

import contextlib
import inspect
import time
from typing import TYPE_CHECKING, Any, Final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pydrda import _typing as typing_module
from sqlspec.adapters.pydrda._typing import PYDRDA_DRIVER_ERRORS
from sqlspec.adapters.pydrda.core import (
    build_connect_kwargs,
    build_connection_config,
    build_set_schema_sql,
    create_mapped_exception,
    force_close_async_connection,
    force_close_sync_connection,
    validate_async_pool_options,
)
from sqlspec.driver._pool import (
    AsyncBoundedConnectionPool,
    AsyncPoolConnectionContext,
    SyncTaskConnectionPool,
    ping_sync_connection,
)
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

__all__ = ("PydrdaAsyncConnectionPool", "PydrdaAsyncPoolConnectionContext", "PydrdaSyncConnectionPool")

logger: Final = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "pydrda"
_MISSING: Final[object] = object()


@mypyc_attr(allow_interpreted_subclasses=False)
class PydrdaSyncConnectionPool(SyncTaskConnectionPool):
    """Thread-local and task-scoped synchronous connection pool for IBM Db2 via pyDRDA."""

    __slots__ = ("_autocommit", "_connect_kwargs", "_current_schema")

    def __init__(
        self,
        connection_parameters: dict[str, Any],
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[Any], None] | None" = None,
    ) -> None:
        """Initialize the synchronous pyDRDA connection pool.

        Args:
            connection_parameters: Raw or normalized pyDRDA connection parameters.
            recycle_seconds: Connection recycle threshold in seconds (default 24h; 0 disables).
            health_check_interval: Idle seconds before running a ``SYSIBM.SYSDUMMY1`` health ping.
            on_connection_create: Optional callback executed after connection setup completes.
        """
        normalized = build_connection_config(connection_parameters)
        self._connect_kwargs = build_connect_kwargs(normalized)
        self._autocommit = bool(normalized.get("autocommit", True))
        current_schema = normalized.get("current_schema")
        self._current_schema: str | None = str(current_schema) if current_schema is not None else None
        super().__init__(
            normalized,
            adapter_name=_ADAPTER_NAME,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
            prune_dead_threads=False,
            checked_out_is_holder_presence=True,
            close_on_context_error=True,
            skip_checks_when_nested=True,
            reentrant_short_circuit=False,
        )

    def new_connection(self) -> Any:
        """Open a standalone synchronous pyDRDA connection configured like a pooled one."""
        try:
            connection = typing_module.drda.connect(**self._connect_kwargs)
        except PYDRDA_DRIVER_ERRORS as exc:
            raise create_mapped_exception(exc) from exc

        try:
            if self._current_schema is not None:
                _set_current_schema(connection, self._current_schema, autocommit=self._autocommit)
            if self._on_connection_create is not None:
                self._on_connection_create(connection)
        except BaseException as exc:
            with contextlib.suppress(BaseException):
                force_close_sync_connection(connection)
            if isinstance(exc, PYDRDA_DRIVER_ERRORS):
                raise create_mapped_exception(exc) from exc
            raise

        return connection

    def _map_acquire_error(self, exc: BaseException) -> "BaseException | None":
        if isinstance(exc, PYDRDA_DRIVER_ERRORS):
            return create_mapped_exception(exc)
        return None

    def _is_task_connection_closed(self, connection: Any) -> bool:
        return not _is_sync_connection_open(connection)

    def _close_task_connection(self, connection: Any, *, raise_on_error: bool = False) -> None:
        force_close_sync_connection(connection)

    def _is_connection_alive(self, connection: Any) -> bool:
        """Ping the physical connection with ``SYSIBM.SYSDUMMY1`` and clear its implicit UOW."""
        if not _is_sync_connection_open(connection):
            return False
        return ping_sync_connection(connection, "SELECT 1 FROM SYSIBM.SYSDUMMY1", rollback=True)


@mypyc_attr(allow_interpreted_subclasses=False)
class PydrdaAsyncPoolConnectionContext(AsyncPoolConnectionContext):
    """Async context manager that checks a connection out of a ``PydrdaAsyncConnectionPool``."""

    __slots__ = ()


@mypyc_attr(allow_interpreted_subclasses=False)
class PydrdaAsyncConnectionPool(AsyncBoundedConnectionPool):
    """Bounded native asyncio pool of ``drda.aio.AsyncConnection`` objects."""

    __slots__ = ("_autocommit", "_connect_kwargs", "_current_schema")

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
        validated_max_size, validated_acquire_timeout = validate_async_pool_options(max_size, acquire_timeout)
        normalized = build_connection_config(connection_parameters)
        self._connect_kwargs = build_connect_kwargs(normalized)
        self._autocommit = bool(normalized.get("autocommit", True))
        current_schema = normalized.get("current_schema")
        self._current_schema: str | None = str(current_schema) if current_schema is not None else None
        super().__init__(
            normalized,
            adapter_name=_ADAPTER_NAME,
            max_size=validated_max_size,
            acquire_timeout=validated_acquire_timeout,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
        )

    async def new_connection(self) -> Any:
        """Open a standalone native async pyDRDA connection configured like a pooled one."""
        try:
            connection = await typing_module.drda.aio.connect(**self._connect_kwargs)
        except PYDRDA_DRIVER_ERRORS as exc:
            raise create_mapped_exception(exc) from exc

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
                await force_close_async_connection(connection)
            if isinstance(setup_error, PYDRDA_DRIVER_ERRORS):
                raise create_mapped_exception(setup_error) from setup_error
            raise setup_error

        return connection

    def get_connection(self) -> "PydrdaAsyncPoolConnectionContext":
        """Return an async context manager that acquires and releases a pooled connection."""
        return PydrdaAsyncPoolConnectionContext(self)

    def _monotonic_time(self) -> float:
        return time.monotonic()

    def _closed_pool_message(self) -> str:
        return "pyDRDA async connection pool is closed"

    def _timeout_message(self) -> str:
        return f"Timed out after {self._acquire_timeout}s waiting for a pyDRDA connection"

    def _map_acquire_error(self, exc: BaseException) -> "BaseException | None":
        if isinstance(exc, PYDRDA_DRIVER_ERRORS):
            return create_mapped_exception(exc)
        return None

    def _is_connection_open(self, connection: Any) -> bool:
        return _is_async_connection_open(connection)

    async def _close_connection(self, connection: Any, *, suppress_errors: bool = True) -> None:
        await force_close_async_connection(connection, suppress_errors=suppress_errors)

    async def _is_connection_alive(self, connection: Any) -> bool:
        """Ping the connection with ``SELECT 1 FROM SYSIBM.SYSDUMMY1`` and roll back its UOW."""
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


def _is_sync_connection_open(connection: Any) -> bool:
    """Inspect socket file descriptor state and ``is_connect()`` to detect closed pydrda connections."""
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
    """Inspect writer transport state, socket fd, and ``is_connect()`` for async pydrda connections."""
    writer = getattr(connection, "writer", None)
    if writer is not None and _is_writer_closing(writer):
        return False
    sock = getattr(connection, "sock", _MISSING)
    if sock is not None and sock is not _MISSING:
        for attr in ("writer", "_writer"):
            sock_writer = getattr(sock, attr, _MISSING)
            if sock_writer is None:
                return False
            if sock_writer is not _MISSING and _is_writer_closing(sock_writer):
                return False
    return _is_sync_connection_open(connection)


async def _set_current_schema_async(connection: Any, schema: str, *, autocommit: bool) -> None:
    """Execute ``SET CURRENT SCHEMA`` asynchronously and commit when autocommit is enabled."""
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
