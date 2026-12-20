"""AsyncMy session store for Litestar integration."""

from typing import TYPE_CHECKING, Any, NotRequired

from sqlspec.adapters.asyncmy._typing import AsyncmyCursor, AsyncmyProgrammingError, AsyncmyRawCursor
from sqlspec.adapters.asyncmy.core import resolve_rowcount
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import MySQLAsyncStoreBase

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager

    from sqlspec.adapters.asyncmy.config import AsyncmyConfig

__all__ = ("AsyncmyLitestarConfig", "AsyncmyStore")


class AsyncmyLitestarConfig(LitestarConfig):
    """Asyncmy-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    table_options: NotRequired[str]
    """Table DDL options."""

    index_options: NotRequired[str]
    """Index DDL options."""


class AsyncmyStore(MySQLAsyncStoreBase["AsyncmyConfig"]):
    """MySQL/MariaDB session store using AsyncMy driver."""

    __slots__ = ()

    def __init__(self, config: "AsyncmyConfig") -> None:
        super().__init__(config)

    def _open_cursor_async(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractAsyncContextManager[Any]":
        _ = dict_cursor
        return AsyncmyCursor(conn, cursor_class=AsyncmyRawCursor)

    def _resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return isinstance(exc, AsyncmyProgrammingError) and self._is_mysql_table_missing(exc)
