"""SQLite sync session store for Litestar integration."""

import weakref
from typing import TYPE_CHECKING, Any, NotRequired

from sqlspec.adapters.sqlite.core import (
    JULIAN_EPOCH,
    SECONDS_PER_DAY,
    apply_extension_pragmas,
    datetime_to_julian,
    end_transaction,
    extension_pragma_statements,
    julian_to_datetime,
)
from sqlspec.adapters.sqlite.pool import SqliteConnectionPool
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import SqliteSyncStoreBase

if TYPE_CHECKING:
    from datetime import datetime

    from sqlspec.adapters.sqlite.config import SqliteConfig

__all__ = ("JULIAN_EPOCH", "SECONDS_PER_DAY", "SqliteLitestarConfig", "SqliteStore")


class SqliteLitestarConfig(LitestarConfig):
    """Sqlite-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    pragma_profile: NotRequired[bool]
    """Apply the extension-store PRAGMA profile. Default: False."""

    pragma_overrides: NotRequired[dict[str, str | int | bool]]
    """Validated PRAGMA overrides applied during schema preparation."""


class SqliteStore(SqliteSyncStoreBase["SqliteConfig"]):
    """SQLite session store using synchronous SQLite driver."""

    __slots__ = ("_configured_connections", "_pragma_statements")

    def __init__(self, config: "SqliteConfig") -> None:
        super().__init__(config)
        self._pragma_statements = extension_pragma_statements(config, "litestar")
        self._configured_connections: weakref.WeakSet[Any] = weakref.WeakSet()

    def prepare_schema_sync(self, driver: Any) -> None:
        """Apply configured SQLite PRAGMAs before migration DDL generation."""
        apply_extension_pragmas(driver.connection, self._pragma_statements)
        self._record_configured_connection(driver.connection)

    def _record_configured_connection(self, connection: Any) -> None:
        token = SqliteConnectionPool.resolve_connection_identity(connection, self._config)
        if token is not None:
            self._configured_connections.add(token)

    def _ensure_pragmas(self, connection: Any) -> None:
        if not self._pragma_statements:
            return
        token = SqliteConnectionPool.resolve_connection_identity(connection, self._config)
        if token is not None and token in self._configured_connections:
            return
        apply_extension_pragmas(connection, self._pragma_statements)
        if token is not None:
            self._configured_connections.add(token)

    def _prepare_connection_sync(self, conn: Any) -> None:
        self._ensure_pragmas(conn)

    def _encode_expires_at(self, expires_at: "datetime | None") -> "float | None":
        return datetime_to_julian(expires_at)

    def _decode_expires_at(self, raw: Any) -> "datetime | None":
        return julian_to_datetime(raw)

    def _commit_if_owned_sync(self, conn: Any, owned: bool) -> None:
        if owned:
            end_transaction(conn, commit=True)

    def _create_table(self) -> None:
        sql = self._table_ddl()
        with self._config.provide_session() as driver:
            apply_extension_pragmas(driver.connection, self._pragma_statements)
            self._record_configured_connection(driver.connection)
            driver.execute_script(sql)
            end_transaction(driver.connection, commit=True)
        self._log_table_created()
