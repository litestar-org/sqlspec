"""Sybase ASE adapter type definitions.

This module contains type aliases and classes that are excluded from mypyc
compilation to avoid ABI boundary issues.
"""

import contextlib
import importlib
from typing import TYPE_CHECKING, Any

import pymssql as PYMSSQL_MODULE  # noqa: N812
from mypy_extensions import mypyc_attr
from pymssql import Connection, Cursor
from pymssql import Error as SybaseError

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType
    from typing import TypeAlias

    from pymssql._pymssql import QueryParams as SybaseQueryParams

    from sqlspec.adapters.sybase.driver import SybaseDriver
    from sqlspec.core import StatementConfig

    SybaseConnection: TypeAlias = Connection
    SybaseRawCursor: TypeAlias = Cursor
else:
    SybaseQueryParams = Any
    SybaseConnection = Connection
    SybaseRawCursor = Cursor

__all__ = (
    "PYMSSQL_MODULE",
    "SybaseConnection",
    "SybaseCursor",
    "SybaseError",
    "SybaseQueryParams",
    "SybaseRawCursor",
    "SybaseSessionContext",
)


class SybaseCursor:
    """Context manager for Sybase pymssql cursor operations."""

    __slots__ = ("_as_dict", "connection", "cursor")

    def __init__(self, connection: "SybaseConnection", *, as_dict: bool | None = None) -> None:
        self.connection = connection
        self.cursor: SybaseRawCursor | None = None
        self._as_dict = as_dict

    def __enter__(self) -> "SybaseRawCursor":
        if self._as_dict is None:
            self.cursor = self.connection.cursor()
        else:
            try:
                raw_cursor: Any = (
                    self.connection.cursor(as_dict=True) if self._as_dict else self.connection.cursor(as_dict=False)
                )
                self.cursor = raw_cursor
            except TypeError:
                self.cursor = self.connection.cursor()
        if self.cursor is None:
            msg = "Failed to create Sybase cursor"
            raise RuntimeError(msg)
        return self.cursor

    def __exit__(self, *_: Any) -> None:
        if self.cursor is not None:
            with contextlib.suppress(Exception):
                self.cursor.close()


_DRIVER_CLS: "type[SybaseDriver] | None" = None


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class SybaseSessionContext:
    """Sync context manager for Sybase ASE sessions."""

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
        prepare_driver: "Callable[[SybaseDriver], SybaseDriver]",
    ) -> None:
        self._acquire_connection = acquire_connection
        self._release_connection = release_connection
        self._statement_config = statement_config
        self._driver_features = driver_features
        self._prepare_driver = prepare_driver
        self._connection: Any = None
        self._driver: SybaseDriver | None = None

    def __enter__(self) -> "SybaseDriver":
        global _DRIVER_CLS
        if _DRIVER_CLS is None:
            module = importlib.import_module("sqlspec.adapters.sybase.driver")
            _DRIVER_CLS = module.SybaseDriver
        if _DRIVER_CLS is None:
            msg = "Failed to resolve SybaseDriver"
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
            if driver is not None:
                driver._close_open_streams(error=exc_type is not None)
            if self._driver is not None and (exc_type is not None or self._driver._connection_in_transaction()):
                with contextlib.suppress(Exception):
                    self._driver.rollback()
        except BaseException as close_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(close_exc), close_exc, close_exc.__traceback__
            raise
        finally:
            try:
                if self._connection is not None:
                    self._release_connection(self._connection, exc_type=exc_type, exc_val=exc_val, exc_tb=exc_tb)
                    self._connection = None
            finally:
                self._driver = None
                if driver is not None:
                    driver._mark_closed()
        return None
