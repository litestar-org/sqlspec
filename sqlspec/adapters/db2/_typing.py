"""IBM Db2 adapter type definitions and context managers."""

import contextlib
import importlib
from typing import TYPE_CHECKING, Any, cast

import ibm_db
import ibm_db_dbi
from ibm_db_dbi import AsyncConnection as Db2AsyncConnection
from ibm_db_dbi import AsyncCursor as Db2AsyncRawCursor
from ibm_db_dbi import Connection as Db2SyncConnection
from ibm_db_dbi import Cursor as Db2RawCursor
from ibm_db_dbi import Error as Db2Error

from sqlspec.exceptions import MissingDependencyError

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

    from sqlspec.adapters.db2.driver import Db2AsyncDriver, Db2SyncDriver
    from sqlspec.core import StatementConfig

__all__ = (
    "Db2AsyncConnection",
    "Db2AsyncCursor",
    "Db2AsyncRawCursor",
    "Db2AsyncSessionContext",
    "Db2Error",
    "Db2RawCursor",
    "Db2SyncConnection",
    "Db2SyncCursor",
    "Db2SyncSessionContext",
    "connection_autocommit_enabled",
    "ibm_db",
    "ibm_db_dbi",
)


def connection_autocommit_enabled(connection: Any) -> bool:
    """Return whether a Db2 connection is currently in autocommit mode.

    ``ibm_db_dbi.Connection`` has no autocommit getter, so the mode is read from the underlying
    ``ibm_db`` handle.

    Args:
        connection: ``ibm_db_dbi`` connection exposing ``conn_handler``.

    Returns:
        bool: True when autocommit is on.

    Raises:
        MissingDependencyError: When ibm_db is not installed.
    """
    if ibm_db is None:
        raise MissingDependencyError(package="ibm_db", install_package="db2")
    return bool(ibm_db.autocommit(connection.conn_handler))


class Db2SyncCursor:
    """Context manager for Db2 cursor operations."""

    __slots__ = ("connection", "cursor")

    def __init__(self, connection: Any) -> None:
        """Initialize the cursor context manager.

        Args:
            connection: Physical Db2 connection instance.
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


class Db2SyncSessionContext:
    """Synchronous context manager for Db2 sessions.

    On exit, work left open by the session is rolled back before the connection is released: an
    active transaction always, and any pending unit of work when the connection's autocommit
    baseline is off.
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
            acquire_connection: Factory callable to checkout connection from pool.
            release_connection: Callback to return connection to pool.
            statement_config: SQL compilation configuration.
            driver_features: Feature flags and hooks for driver instance.
            prepare_driver: Hook to customize or decorate driver before yielding.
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
        self._driver: Db2SyncDriver | None = None

    def __enter__(self) -> Any:
        """Checkout connection and build initialized driver adapter.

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
        """Roll back open work, return the connection to the pool, and detach the driver."""
        driver = self._driver
        if self._connection is None:
            self._driver = None
            if driver is not None:
                driver._mark_closed()
            return None
        try:
            if driver is not None:
                driver._close_open_streams(error=exc_type is not None)
            if self._driver is not None:
                self._driver._release_open_work(autocommit_baseline=self._autocommit_baseline)
        except BaseException as cleanup_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(cleanup_exc), cleanup_exc, cleanup_exc.__traceback__
            raise
        finally:
            try:
                self._release_connection(self._connection, exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
                self._connection = None
            finally:
                self._driver = None
                if driver is not None:
                    driver._mark_closed()
        return None


class Db2AsyncCursor:
    """Async context manager for ``ibm_db_dbi.AsyncCursor`` operations."""

    __slots__ = ("connection", "cursor")

    def __init__(self, connection: Any) -> None:
        """Initialize the cursor context manager.

        Args:
            connection: ``ibm_db_dbi.AsyncConnection`` instance.
        """
        self.connection = connection
        self.cursor: Any = None

    async def __aenter__(self) -> Any:
        """Open a cursor on the connection.

        Returns:
            Any: Async cursor ready for statement execution.
        """
        self.cursor = await self.connection.cursor()
        return self.cursor

    async def __aexit__(self, *_: Any) -> None:
        """Close the cursor, suppressing cleanup errors."""
        if self.cursor is not None:
            with contextlib.suppress(Exception):
                await self.cursor.close()


class Db2AsyncSessionContext:
    """Asynchronous context manager for Db2 sessions.

    On exit, work left open by the session is rolled back before the connection is released: an
    active transaction always, and any pending unit of work when the connection's autocommit
    baseline is off.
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
            driver_features: Feature flags and hooks for driver instance.
            prepare_driver: Hook to customize or decorate driver before yielding.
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
        self._driver: Db2AsyncDriver | None = None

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
        """Roll back open work, return the connection to the pool, and detach the driver."""
        driver = self._driver
        if self._connection is None:
            self._driver = None
            if driver is not None:
                driver._mark_closed()
            return None
        try:
            if driver is not None:
                await driver._close_open_streams(error=exc_type is not None)
            if self._driver is not None:
                await self._driver._release_open_work(autocommit_baseline=self._autocommit_baseline)
        except BaseException as cleanup_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(cleanup_exc), cleanup_exc, cleanup_exc.__traceback__
            raise
        finally:
            try:
                await self._release_connection(self._connection, exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
                self._connection = None
            finally:
                self._driver = None
                if driver is not None:
                    driver._mark_closed()
        return None


_SYNC_DRIVER_CLS: "Callable[..., Any] | None" = None
_ASYNC_DRIVER_CLS: "Callable[..., Any] | None" = None


def _resolve_sync_driver_type() -> "Callable[..., Any]":
    """Resolve Db2SyncDriver without a function-scoped import."""
    global _SYNC_DRIVER_CLS
    if _SYNC_DRIVER_CLS is None:
        _SYNC_DRIVER_CLS = cast(
            "Callable[..., Any]", importlib.import_module("sqlspec.adapters.db2.driver").Db2SyncDriver
        )
    if _SYNC_DRIVER_CLS is None:
        msg = "Failed to resolve Db2SyncDriver"
        raise RuntimeError(msg)
    return _SYNC_DRIVER_CLS


def _resolve_async_driver_type() -> "Callable[..., Any]":
    """Resolve Db2AsyncDriver without a function-scoped import."""
    global _ASYNC_DRIVER_CLS
    if _ASYNC_DRIVER_CLS is None:
        _ASYNC_DRIVER_CLS = cast(
            "Callable[..., Any]", importlib.import_module("sqlspec.adapters.db2.driver").Db2AsyncDriver
        )
    if _ASYNC_DRIVER_CLS is None:
        msg = "Failed to resolve Db2AsyncDriver"
        raise RuntimeError(msg)
    return _ASYNC_DRIVER_CLS
