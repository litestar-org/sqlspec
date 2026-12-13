"""DuckDB adapter type definitions.

This module contains type aliases and classes that are excluded from mypyc
compilation to avoid ABI boundary issues.
"""

import sys
from contextlib import suppress
from typing import TYPE_CHECKING, Any

import duckdb as duckdb_module
from duckdb import BinderException as DuckDBBinderException
from duckdb import CatalogException as DuckDBCatalogException
from duckdb import ConnectionException as DuckDBConnectionException
from duckdb import ConstraintException as DuckDBConstraintException
from duckdb import ConversionException as DuckDBConversionException
from duckdb import DataError as DuckDBDataError
from duckdb import DuckDBPyConnection as DuckDBConnection
from duckdb import InternalException as DuckDBInternalException
from duckdb import InterruptException as DuckDBInterruptException
from duckdb import InvalidInputException as DuckDBInvalidInputException
from duckdb import InvalidTypeException as DuckDBInvalidTypeException
from duckdb import IOException as DuckDBIOException
from duckdb import NotImplementedException as DuckDBNotImplementedException
from duckdb import OperationalError as DuckDBOperationalError
from duckdb import OutOfMemoryException as DuckDBOutOfMemoryException
from duckdb import OutOfRangeException as DuckDBOutOfRangeException
from duckdb import ParserException as DuckDBParserException
from duckdb import PermissionException as DuckDBPermissionException
from duckdb import SerializationException as DuckDBSerializationException
from duckdb import SyntaxException as DuckDBSyntaxException
from duckdb import TransactionException as DuckDBTransactionException
from duckdb import TypeMismatchException as DuckDBTypeMismatchException

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

    from sqlspec.adapters.duckdb.driver import DuckDBDriver
    from sqlspec.core import StatementConfig


__all__ = (
    "DuckDBBinderException",
    "DuckDBCatalogException",
    "DuckDBConnection",
    "DuckDBConnectionException",
    "DuckDBConstraintException",
    "DuckDBConversionException",
    "DuckDBCursor",
    "DuckDBDataError",
    "DuckDBIOException",
    "DuckDBInternalException",
    "DuckDBInterruptException",
    "DuckDBInvalidInputException",
    "DuckDBInvalidTypeException",
    "DuckDBNotImplementedException",
    "DuckDBOperationalError",
    "DuckDBOutOfMemoryException",
    "DuckDBOutOfRangeException",
    "DuckDBParserException",
    "DuckDBPermissionException",
    "DuckDBSerializationException",
    "DuckDBSessionContext",
    "DuckDBSyntaxException",
    "DuckDBTransactionException",
    "DuckDBTypeMismatchException",
    "detach_connection_methods",
    "duckdb_module",
)


def detach_connection_methods() -> None:
    """Break the DuckDB 2.x nanobind type/module cycle at exit without removing user overrides."""
    relation = sys.modules.get("duckdb._relation")
    methods = getattr(relation, "CONNECTION_METHODS", None)
    if isinstance(methods, dict):
        for name, method in methods.items():
            if vars(DuckDBConnection).get(name) is method:
                with suppress(AttributeError, TypeError):
                    delattr(DuckDBConnection, name)


class DuckDBCursor:
    """Context manager for DuckDB connection-as-cursor.

    DuckDB connections implement the cursor interface and preserve
    variable state. Using connection directly avoids cursor overhead
    and fixes SET VARIABLE persistence.

    See: https://github.com/litestar-org/sqlspec/issues/341
    """

    __slots__ = ("connection",)

    def __init__(self, connection: "DuckDBConnection") -> None:
        self.connection = connection

    def __enter__(self) -> "DuckDBConnection":
        return self.connection

    def __exit__(self, *_: Any) -> None:
        """Connection lifecycle managed by pool/session."""


class DuckDBSessionContext:
    """Sync context manager for DuckDB sessions.

    This class is intentionally excluded from mypyc compilation to avoid ABI
    boundary issues. It receives callables from uncompiled config classes and
    instantiates compiled Driver objects, acting as a bridge between compiled
    and uncompiled code.

    Uses callable-based connection management to decouple from config implementation.
    """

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
        acquire_connection: "Callable[[], DuckDBConnection]",
        release_connection: "Callable[..., Any]",
        statement_config: "StatementConfig",
        driver_features: "dict[str, Any]",
        prepare_driver: "Callable[[DuckDBDriver], DuckDBDriver]",
    ) -> None:
        self._acquire_connection = acquire_connection
        self._release_connection = release_connection
        self._statement_config = statement_config
        self._driver_features = driver_features
        self._prepare_driver = prepare_driver
        self._connection: DuckDBConnection | None = None
        self._driver: DuckDBDriver | None = None

    def __enter__(self) -> "DuckDBDriver":
        from sqlspec.adapters.duckdb.driver import DuckDBDriver

        self._connection = self._acquire_connection()
        self._driver = DuckDBDriver(
            connection=self._connection, statement_config=self._statement_config, driver_features=self._driver_features
        )
        return self._prepare_driver(self._driver)

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        driver = self._driver
        rollback_exc: BaseException | None = None
        try:
            if driver is not None:
                driver._close_open_streams(error=exc_type is not None)
            if self._driver is not None and self._driver._connection_in_transaction():
                try:
                    self._driver.rollback()
                except BaseException as exc:
                    rollback_exc = exc
                    if exc_type is None:
                        raise
        except BaseException as exc:
            if rollback_exc is None:
                rollback_exc = exc
            raise
        finally:
            try:
                if self._driver is not None:
                    self._driver.close()
                    self._driver = None
                if self._connection is not None:
                    release_type = exc_type if exc_type is not None else (type(rollback_exc) if rollback_exc else None)
                    release_val = exc_val if exc_val is not None else rollback_exc
                    release_tb = (
                        exc_tb if exc_tb is not None else (rollback_exc.__traceback__ if rollback_exc else None)
                    )
                    self._release_connection(
                        self._connection, exc_type=release_type, exc_val=release_val, exc_tb=release_tb
                    )
                    self._connection = None
            finally:
                self._driver = None
                if driver is not None:
                    driver._mark_closed()
        return None
