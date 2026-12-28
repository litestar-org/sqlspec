"""IBM Db2 DRDA (pydrda) adapter type definitions and context managers."""

import contextlib
import importlib
import inspect
from typing import TYPE_CHECKING, Any, Final, cast

import drda
import drda.aio  # noqa: F401
from drda import DisconnectByPeer as PydrdaDisconnectByPeer
from drda import Error as PydrdaError
from drda.aio.connection import AsyncConnection as PydrdaAsyncConnection
from drda.aio.cursor import AsyncCursor as PydrdaAsyncRawCursor
from drda.connection import Connection as PydrdaSyncConnection
from drda.cursor import Cursor as PydrdaRawCursor

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

    from sqlspec.core import StatementConfig

__all__ = (
    "PYDRDA_DRIVER_ERRORS",
    "PydrdaAsyncConnection",
    "PydrdaAsyncCursor",
    "PydrdaAsyncRawCursor",
    "PydrdaAsyncSessionContext",
    "PydrdaDisconnectByPeer",
    "PydrdaError",
    "PydrdaRawCursor",
    "PydrdaSyncConnection",
    "PydrdaSyncCursor",
    "PydrdaSyncSessionContext",
    "drda",
)

PYDRDA_DRIVER_ERRORS: Final[tuple[type[BaseException], ...]] = (PydrdaError, PydrdaDisconnectByPeer, OSError)


class PydrdaSyncCursor:
    """Context manager for synchronous ``drda.cursor.Cursor`` operations."""

    __slots__ = ("connection", "cursor")

    def __init__(self, connection: Any) -> None:
        """Initialize the cursor context manager.

        Args:
            connection: Physical synchronous pydrda connection instance.
        """
        self.connection = connection
        self.cursor: Any = None

    def __enter__(self) -> Any:
        """Acquire a cursor from the connection.

        Returns:
            Any: Cursor object ready for statement execution.
        """
        self.cursor = self.connection.cursor()
        return self.cursor

    def __exit__(self, *_: Any) -> None:
        """Close cursor and suppress errors on cleanup."""
        if self.cursor is not None:
            with contextlib.suppress(Exception):
                self.cursor.close()


class PydrdaSyncSessionContext:
    """Synchronous context manager for pydrda sessions.

    On exit, open streams are closed and pending work is rolled back before the connection is
    returned to the pool, and the driver is always detached via ``_mark_closed()``.
    """

    __slots__ = (
        "_acquire_connection",
        "_autocommit_baseline",
        "_begin_transaction",
        "_connection",
        "_driver",
        "_driver_features",
        "_driver_type",
        "_prepare_driver",
        "_release_connection",
        "_statement_config",
    )

    def __init__(
        self,
        acquire_connection: "Callable[[], Any]",
        release_connection: "Callable[..., Any]",
        statement_config: "StatementConfig",
        driver_features: dict[str, Any],
        prepare_driver: "Callable[[Any], Any]",
        *,
        driver_type: "Callable[..., Any] | None" = None,
        autocommit_baseline: bool = True,
        begin_transaction: bool = False,
    ) -> None:
        """Initialize the session context manager.

        Args:
            acquire_connection: Factory callable to check out a connection from the pool.
            release_connection: Callback to return the connection to the pool.
            statement_config: SQL compilation configuration.
            driver_features: Feature flags and hooks for the driver instance.
            prepare_driver: Hook to customize or decorate the driver before yielding.
            driver_type: Optional driver class/factory override.
            autocommit_baseline: Autocommit mode the pool opens connections in.
            begin_transaction: Begin a transaction before yielding the driver.
        """
        self._acquire_connection = acquire_connection
        self._release_connection = release_connection
        self._statement_config = statement_config
        self._driver_features = driver_features
        self._prepare_driver = prepare_driver
        self._driver_type = driver_type
        self._autocommit_baseline = autocommit_baseline
        self._begin_transaction = begin_transaction
        self._connection: Any = None
        self._driver: Any = None

    def __enter__(self) -> Any:
        """Check out a connection and build the initialized driver adapter.

        Returns:
            Any: Initialized driver adapter.
        """
        driver_factory = self._driver_type or _resolve_sync_driver_type()
        self._connection = self._acquire_connection()
        try:
            self._driver = driver_factory(
                connection=self._connection,
                statement_config=self._statement_config,
                driver_features=self._driver_features,
                autocommit=self._autocommit_baseline,
            )
            if self._begin_transaction and self._driver is not None:
                self._driver.begin()
            return self._prepare_driver(self._driver)
        except BaseException as exc:
            self.__exit__(type(exc), exc, exc.__traceback__)
            raise

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        """Close open streams, roll back pending work, release the connection, and detach the driver."""
        driver = self._driver
        if self._connection is None:
            self._driver = None
            if driver is not None:
                driver._mark_closed()
            return None
        try:
            if driver is not None:
                driver._close_open_streams(error=exc_type is not None)
                driver._release_open_work(autocommit_baseline=self._autocommit_baseline)
        except BaseException as cleanup_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(cleanup_exc), cleanup_exc, cleanup_exc.__traceback__
                raise
            if not isinstance(cleanup_exc, Exception):
                raise
        finally:
            try:
                self._release_connection(self._connection, exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
            finally:
                self._connection = None
                self._driver = None
                if driver is not None:
                    driver._mark_closed()
        return None


class PydrdaAsyncCursor:
    """Async context manager for ``drda.aio.cursor.AsyncCursor`` operations.

    ``drda.aio.connection.AsyncConnection.cursor()`` returns an ``AsyncCursor`` synchronously, while
    test doubles or future driver versions may return an awaitable. Both ``cursor()`` and
    ``close()`` results are awaited only when awaitable.
    """

    __slots__ = ("connection", "cursor")

    def __init__(self, connection: Any) -> None:
        """Initialize the cursor context manager.

        Args:
            connection: ``drda.aio.connection.AsyncConnection`` instance.
        """
        self.connection = connection
        self.cursor: Any = None

    async def __aenter__(self) -> Any:
        """Open a cursor on the connection, awaiting only when awaitable.

        Returns:
            Any: Async cursor ready for statement execution.
        """
        cursor = self.connection.cursor()
        if inspect.isawaitable(cursor):
            cursor = await cursor
        self.cursor = cursor
        return self.cursor

    async def __aexit__(self, *_: Any) -> None:
        """Close the cursor, awaiting when awaitable and suppressing cleanup errors."""
        if self.cursor is not None:
            with contextlib.suppress(Exception):
                close_result = self.cursor.close()
                if inspect.isawaitable(close_result):
                    await close_result


class PydrdaAsyncSessionContext:
    """Asynchronous context manager for pydrda sessions.

    On exit, open streams are closed and pending work is rolled back before the connection is
    returned to the pool, and the driver is always detached via ``_mark_closed()``.
    """

    __slots__ = (
        "_acquire_connection",
        "_autocommit_baseline",
        "_begin_transaction",
        "_connection",
        "_driver",
        "_driver_features",
        "_driver_type",
        "_prepare_driver",
        "_release_connection",
        "_statement_config",
    )

    def __init__(
        self,
        acquire_connection: "Callable[[], Any]",
        release_connection: "Callable[..., Any]",
        statement_config: "StatementConfig",
        driver_features: dict[str, Any],
        prepare_driver: "Callable[[Any], Any]",
        *,
        driver_type: "Callable[..., Any] | None" = None,
        autocommit_baseline: bool = True,
        begin_transaction: bool = False,
    ) -> None:
        """Initialize the session context manager.

        Args:
            acquire_connection: Coroutine function that checks a connection out of the pool.
            release_connection: Coroutine function that returns the connection to the pool.
            statement_config: SQL compilation configuration.
            driver_features: Feature flags and hooks for the driver instance.
            prepare_driver: Hook to customize or decorate the driver before yielding.
            driver_type: Optional driver class/factory override.
            autocommit_baseline: Autocommit mode the pool opens connections in.
            begin_transaction: Begin a transaction before yielding the driver.
        """
        self._acquire_connection = acquire_connection
        self._release_connection = release_connection
        self._statement_config = statement_config
        self._driver_features = driver_features
        self._prepare_driver = prepare_driver
        self._driver_type = driver_type
        self._autocommit_baseline = autocommit_baseline
        self._begin_transaction = begin_transaction
        self._connection: Any = None
        self._driver: Any = None

    async def __aenter__(self) -> Any:
        """Check a connection out and build the initialized driver adapter.

        Returns:
            Any: Initialized driver adapter.
        """
        driver_factory = self._driver_type or _resolve_async_driver_type()
        self._connection = await self._acquire_connection()
        try:
            self._driver = driver_factory(
                connection=self._connection,
                statement_config=self._statement_config,
                driver_features=self._driver_features,
                autocommit=self._autocommit_baseline,
            )
            if self._begin_transaction and self._driver is not None:
                await self._driver.begin()
            return self._prepare_driver(self._driver)
        except BaseException as exc:
            await self.__aexit__(type(exc), exc, exc.__traceback__)
            raise

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> bool | None:
        """Close open streams, roll back pending work, release the connection, and detach the driver."""
        driver = self._driver
        if self._connection is None:
            self._driver = None
            if driver is not None:
                driver._mark_closed()
            return None
        try:
            if driver is not None:
                await driver._close_open_streams(error=exc_type is not None)
                await driver._release_open_work(autocommit_baseline=self._autocommit_baseline)
        except BaseException as cleanup_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(cleanup_exc), cleanup_exc, cleanup_exc.__traceback__
                raise
            if not isinstance(cleanup_exc, Exception):
                raise
        finally:
            try:
                await self._release_connection(self._connection, exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
            finally:
                self._connection = None
                self._driver = None
                if driver is not None:
                    driver._mark_closed()
        return None


_SYNC_DRIVER_CLS: "Callable[..., Any] | None" = None
_ASYNC_DRIVER_CLS: "Callable[..., Any] | None" = None


def _resolve_sync_driver_type() -> "Callable[..., Any]":
    """Resolve PydrdaSyncDriver without a function-scoped import."""
    global _SYNC_DRIVER_CLS
    if _SYNC_DRIVER_CLS is None:
        _SYNC_DRIVER_CLS = cast(
            "Callable[..., Any]", importlib.import_module("sqlspec.adapters.pydrda.driver").PydrdaSyncDriver
        )
    if _SYNC_DRIVER_CLS is None:
        msg = "Failed to resolve PydrdaSyncDriver"
        raise RuntimeError(msg)
    return _SYNC_DRIVER_CLS


def _resolve_async_driver_type() -> "Callable[..., Any]":
    """Resolve PydrdaAsyncDriver without a function-scoped import."""
    global _ASYNC_DRIVER_CLS
    if _ASYNC_DRIVER_CLS is None:
        _ASYNC_DRIVER_CLS = cast(
            "Callable[..., Any]", importlib.import_module("sqlspec.adapters.pydrda.driver").PydrdaAsyncDriver
        )
    if _ASYNC_DRIVER_CLS is None:
        msg = "Failed to resolve PydrdaAsyncDriver"
        raise RuntimeError(msg)
    return _ASYNC_DRIVER_CLS
