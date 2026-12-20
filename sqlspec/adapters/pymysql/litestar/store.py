"""PyMySQL session store for Litestar integration."""

import contextlib
from typing import TYPE_CHECKING, Any, NotRequired

from sqlspec.adapters.pymysql._typing import PyMysqlDictCursor, PyMysqlMySQLError
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import MySQLSyncStoreBase

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from sqlspec.adapters.pymysql.config import PyMysqlConfig

__all__ = ("PyMysqlLitestarConfig", "PyMysqlStore")


class PyMysqlLitestarConfig(LitestarConfig):
    """PyMysql-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    table_options: NotRequired[str]
    """Table DDL options."""

    index_options: NotRequired[str]
    """Index DDL options."""


class PyMysqlStore(MySQLSyncStoreBase["PyMysqlConfig"]):
    """MySQL/MariaDB session store using PyMySQL sync driver."""

    __slots__ = ()

    def __init__(self, config: "PyMysqlConfig") -> None:
        super().__init__(config)

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        return contextlib.closing(conn.cursor(PyMysqlDictCursor) if dict_cursor else conn.cursor())

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, PyMysqlMySQLError) and self._is_mysql_table_missing(exc)
