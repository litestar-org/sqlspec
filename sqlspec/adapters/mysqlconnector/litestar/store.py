"""MysqlConnector session store for Litestar integration."""

import contextlib
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, ClassVar, NotRequired

from sqlspec.adapters.mysqlconnector._typing import MysqlConnectorError
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import MySQLAsyncStoreBase, MySQLSyncStoreBase

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from contextlib import AbstractContextManager

    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorAsyncConfig, MysqlConnectorSyncConfig

__all__ = ("MysqlConnectorAsyncStore", "MysqlConnectorLitestarConfig", "MysqlConnectorSyncStore")


class MysqlConnectorLitestarConfig(LitestarConfig):
    """MysqlConnector-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    table_options: NotRequired[str]
    """Table DDL options."""

    index_options: NotRequired[str]
    """Index DDL options."""


class MysqlConnectorAsyncStore(MySQLAsyncStoreBase["MysqlConnectorAsyncConfig"]):
    """MySQL/MariaDB session store using mysql-connector async driver."""

    __slots__ = ()

    def __init__(self, config: "MysqlConnectorAsyncConfig") -> None:
        super().__init__(config)

    @asynccontextmanager
    async def _open_cursor_async(self, conn: Any, *, dict_cursor: bool = False) -> "AsyncGenerator[Any, None]":
        _ = dict_cursor
        cursor = await conn.cursor()
        try:
            yield cursor
        finally:
            await cursor.close()

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, MysqlConnectorError) and self._is_mysql_table_missing(exc)


class MysqlConnectorSyncStore(MySQLSyncStoreBase["MysqlConnectorSyncConfig"]):
    """MySQL/MariaDB session store using mysql-connector sync driver."""

    __slots__ = ()
    _create_table_commits: ClassVar[bool] = False

    def __init__(self, config: "MysqlConnectorSyncConfig") -> None:
        super().__init__(config)

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        _ = dict_cursor
        return contextlib.closing(conn.cursor())

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, MysqlConnectorError) and self._is_mysql_table_missing(exc)
