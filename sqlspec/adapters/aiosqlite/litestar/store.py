"""AioSQLite session store for Litestar integration."""

import contextlib
import inspect
import weakref
from typing import TYPE_CHECKING, Any, NotRequired

from sqlspec.adapters.aiosqlite.core import (
    JULIAN_EPOCH,
    SECONDS_PER_DAY,
    apply_extension_pragmas,
    datetime_to_julian,
    end_transaction,
    extension_pragma_statements,
    julian_to_datetime,
)
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import SqliteAsyncStoreBase

if TYPE_CHECKING:
    from datetime import datetime

    from sqlspec.adapters.aiosqlite.config import AiosqliteConfig

__all__ = ("JULIAN_EPOCH", "SECONDS_PER_DAY", "AiosqliteLitestarConfig", "AiosqliteStore")


class AiosqliteLitestarConfig(LitestarConfig):
    """Aiosqlite-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    pragma_profile: NotRequired[bool]
    """Apply the extension-store PRAGMA profile. Default: False."""

    pragma_overrides: NotRequired[dict[str, str | int | bool]]
    """Validated PRAGMA overrides applied during schema preparation."""


class AiosqliteStore(SqliteAsyncStoreBase["AiosqliteConfig"]):
    """SQLite session store using AioSQLite driver."""

    __slots__ = ("_configured_connections", "_pragma_statements")

    def __init__(self, config: "AiosqliteConfig") -> None:
        super().__init__(config)
        self._pragma_statements = extension_pragma_statements(config, "litestar")
        self._configured_connections: weakref.WeakSet[Any] = weakref.WeakSet()

    async def prepare_schema_async(self, driver: Any) -> None:
        """Apply configured SQLite PRAGMAs before migration DDL generation."""
        await apply_extension_pragmas(driver.connection, self._pragma_statements)
        self._configured_connections.add(driver.connection)

    async def _ensure_pragmas(self, connection: Any) -> None:
        if self._pragma_statements and connection not in self._configured_connections:
            await apply_extension_pragmas(connection, self._pragma_statements)
            self._configured_connections.add(connection)

    async def _prepare_connection_async(self, conn: Any) -> None:
        await self._ensure_pragmas(conn)

    def _encode_expires_at(self, expires_at: "datetime | None") -> "float | None":
        return datetime_to_julian(expires_at)

    def _decode_expires_at(self, raw: Any) -> "datetime | None":
        return julian_to_datetime(raw)

    async def _fetch_one_async(
        self, conn: Any, sql: Any, params: tuple[Any, ...] = (), *, dict_cursor: bool = False
    ) -> Any:
        _ = dict_cursor
        async with conn.execute(sql, params) as cursor:
            return await cursor.fetchone()

    async def _execute_async(self, conn: Any, sql: Any, params: tuple[Any, ...] | None = None, *, owned: bool) -> None:
        cursor = await conn.execute(sql, params) if params is not None else await conn.execute(sql)
        await _close_cursor(cursor)
        if owned:
            await end_transaction(conn, commit=True)

    async def _delete_expired_async(self, conn: Any, sql: Any, *, owned: bool) -> int:
        cursor = await conn.execute(sql)
        try:
            if owned:
                await end_transaction(conn, commit=True)
            return self._resolve_rowcount(cursor)
        finally:
            await _close_cursor(cursor)


async def _close_cursor(cursor: Any) -> None:
    if cursor is not None:
        with contextlib.suppress(Exception):
            close_result = cursor.close()
            if inspect.isawaitable(close_result):
                await close_result
