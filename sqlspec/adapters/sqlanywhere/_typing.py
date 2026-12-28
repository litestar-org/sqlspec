"""SAP SQL Anywhere adapter type definitions.

This module contains type aliases and classes that are excluded from mypyc
compilation to avoid ABI boundary issues.
"""

import contextlib
import importlib
from typing import TYPE_CHECKING, Any

import sqlanydb as SQLANYDB_MODULE  # noqa: N812
from mypy_extensions import mypyc_attr
from sqlanydb import Connection, Cursor
from sqlanydb import Error as SqlanywhereError

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType
    from typing import TypeAlias

    from sqlspec.adapters.sqlanywhere.driver import SqlanywhereDriver
    from sqlspec.core import StatementConfig

    SqlanywhereConnection: TypeAlias = Connection
    SqlanywhereRawCursor: TypeAlias = Cursor
    SqlanywhereQueryParams: TypeAlias = Any
else:
    SqlanywhereConnection = Connection
    SqlanywhereRawCursor = Cursor
    SqlanywhereQueryParams = Any

__all__ = (
    "SQLANYDB_MODULE",
    "SqlanywhereConnection",
    "SqlanywhereCursor",
    "SqlanywhereError",
    "SqlanywhereQueryParams",
    "SqlanywhereRawCursor",
    "SqlanywhereSessionContext",
)


class SqlanywhereCursor:
    """Context manager for SQL Anywhere sqlanydb cursor operations."""

    __slots__ = ("connection", "cursor")

    def __init__(self, connection: "SqlanywhereConnection") -> None:
        self.connection = connection
        self.cursor: SqlanywhereRawCursor | None = None

    def __enter__(self) -> "SqlanywhereRawCursor":
        self.cursor = self.connection.cursor()
        if self.cursor is None:
            msg = "Failed to create SQL Anywhere cursor"
            raise RuntimeError(msg)
        return self.cursor

    def __exit__(self, *_: Any) -> None:
        if self.cursor is not None and hasattr(self.cursor, "close"):
            with contextlib.suppress(Exception):
                self.cursor.close()


_DRIVER_CLS: "type[SqlanywhereDriver] | None" = None


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class SqlanywhereSessionContext:
    """Sync context manager for SAP SQL Anywhere sessions."""

    __slots__ = (
        "_acquire_connection",
        "_connection",
        "_driver",
        "_driver_features",
        "_prepare_driver",
        "_release_connection",
        "_statement_config",
    )

    def __init__(
        self,
        acquire_connection: "Callable[[], Any]",
        release_connection: "Callable[..., Any]",
        statement_config: "StatementConfig",
        driver_features: "dict[str, Any]",
        prepare_driver: "Callable[[SqlanywhereDriver], SqlanywhereDriver]",
    ) -> None:
        self._acquire_connection = acquire_connection
        self._release_connection = release_connection
        self._statement_config = statement_config
        self._driver_features = driver_features
        self._prepare_driver = prepare_driver
        self._connection: Any = None
        self._driver: SqlanywhereDriver | None = None

    def __enter__(self) -> "SqlanywhereDriver":
        global _DRIVER_CLS
        if _DRIVER_CLS is None:
            module = importlib.import_module("sqlspec.adapters.sqlanywhere.driver")
            _DRIVER_CLS = module.SqlanywhereDriver
        if _DRIVER_CLS is None:
            msg = "Failed to resolve SqlanywhereDriver"
            raise RuntimeError(msg)
        self._connection = self._acquire_connection()
        try:
            driver = _DRIVER_CLS(
                connection=self._connection,
                statement_config=self._statement_config,
                driver_features=self._driver_features,
            )
            self._driver = driver
            return self._prepare_driver(driver)
        except BaseException as exc:
            with contextlib.suppress(Exception):
                self.__exit__(type(exc), exc, exc.__traceback__)
            raise

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        driver = self._driver
        try:
            try:
                if driver is not None:
                    driver._close_open_streams(error=exc_type is not None)
                if self._driver is not None:
                    self._driver._release_open_work()
            except BaseException as cleanup_exc:
                if exc_type is None:
                    exc_type, exc_val, exc_tb = type(cleanup_exc), cleanup_exc, cleanup_exc.__traceback__
                raise
            finally:
                if self._connection is not None:
                    conn = self._connection
                    self._connection = None
                    self._release_connection(conn, exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
        finally:
            self._driver = None
            if driver is not None:
                driver._mark_closed()
        return None
