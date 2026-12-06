"""Pure-Python PostgreSQL pg8000 adapter type definitions."""

import contextlib
import importlib
from typing import TYPE_CHECKING, Any, Final, cast

import pg8000.dbapi as pg8000_dbapi
from pg8000.dbapi import Connection as Pg8000Connection
from pg8000.dbapi import Cursor as Pg8000RawCursor
from pg8000.dbapi import DatabaseError as Pg8000DatabaseError
from pg8000.dbapi import DataError as Pg8000DataError
from pg8000.dbapi import Error as Pg8000Error
from pg8000.dbapi import IntegrityError as Pg8000IntegrityError
from pg8000.dbapi import InterfaceError as Pg8000InterfaceError
from pg8000.dbapi import InternalError as Pg8000InternalError
from pg8000.dbapi import NotSupportedError as Pg8000NotSupportedError
from pg8000.dbapi import OperationalError as Pg8000OperationalError
from pg8000.dbapi import ProgrammingError as Pg8000ProgrammingError

from sqlspec.driver._session import SyncDriverSessionContext
from sqlspec.typing import import_optional_attr

if TYPE_CHECKING:
    from collections.abc import Callable

    from google.cloud.sql.connector import Connector as Pg8000CloudSqlConnector

    Pg8000Connect: Callable[..., Pg8000Connection]
else:
    Pg8000Connect = pg8000_dbapi.connect

    def _pg8000_cloud_sql_connector(*args: Any, **kwargs: Any) -> Any:
        connector_cls = import_optional_attr("google.cloud.sql.connector", "Connector")
        if connector_cls is None:
            msg = "Cannot import 'Connector' from 'google.cloud.sql.connector'"
            raise ImportError(msg)
        return connector_cls(*args, **kwargs)

    Pg8000CloudSqlConnector = _pg8000_cloud_sql_connector


__all__ = (
    "PG8000_DRIVER_ERRORS",
    "Pg8000CloudSqlConnector",
    "Pg8000Connect",
    "Pg8000Connection",
    "Pg8000Cursor",
    "Pg8000DataError",
    "Pg8000DatabaseError",
    "Pg8000Error",
    "Pg8000IntegrityError",
    "Pg8000InterfaceError",
    "Pg8000InternalError",
    "Pg8000NotSupportedError",
    "Pg8000OperationalError",
    "Pg8000ProgrammingError",
    "Pg8000RawCursor",
    "Pg8000SessionContext",
    "pg8000_dbapi",
)

PG8000_DRIVER_ERRORS: Final[tuple[type[BaseException], ...]] = (Pg8000Error, TimeoutError, OSError)


class Pg8000Cursor:
    """Context manager for pg8000 cursor operations."""

    __slots__ = ("connection", "cursor")

    def __init__(self, connection: "Pg8000Connection") -> None:
        self.connection = connection
        self.cursor: Pg8000RawCursor | None = None

    def __enter__(self) -> "Pg8000RawCursor":
        self.cursor = self.connection.cursor()
        return self.cursor

    def __exit__(self, *_: object) -> None:
        if self.cursor is not None:
            with contextlib.suppress(Exception):
                self.cursor.close()


class Pg8000SessionContext(SyncDriverSessionContext):
    """Sync context manager for pg8000 sessions."""

    __slots__ = ()

    def _resolve_driver_class(self) -> "type[Any]":
        return cast("type[Any]", importlib.import_module("sqlspec.adapters.pg8000.driver").Pg8000Driver)
