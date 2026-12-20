"""aiomysql session store for Litestar integration."""

from typing import TYPE_CHECKING, Any, NotRequired

from sqlspec.adapters.aiomysql._typing import AiomysqlCursor, AiomysqlProgrammingError, AiomysqlRawCursor
from sqlspec.adapters.aiomysql.core import resolve_rowcount
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import MySQLAsyncStoreBase

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager

    from sqlspec.adapters.aiomysql.config import AiomysqlConfig

__all__ = ("AiomysqlLitestarConfig", "AiomysqlStore")


class AiomysqlLitestarConfig(LitestarConfig):
    """Aiomysql-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    table_options: NotRequired[str]
    """Table DDL options."""

    index_options: NotRequired[str]
    """Index DDL options."""


class AiomysqlStore(MySQLAsyncStoreBase["AiomysqlConfig"]):
    """MySQL/MariaDB session store using aiomysql driver."""

    __slots__ = ()

    def __init__(self, config: "AiomysqlConfig") -> None:
        super().__init__(config)

    def _open_cursor_async(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractAsyncContextManager[Any]":
        _ = dict_cursor
        return AiomysqlCursor(conn, cursor_class=AiomysqlRawCursor)

    def _resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, AiomysqlProgrammingError) and self._is_mysql_table_missing(exc)
