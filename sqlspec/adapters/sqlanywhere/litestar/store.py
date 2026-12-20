"""SAP SQL Anywhere Litestar Store implementation."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.sqlanywhere._typing import SqlanywhereCursor
from sqlspec.adapters.sqlanywhere.core import quote_double_identifier, resolve_rowcount, split_schema_and_table
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import SyncCursorSQLSpecStore

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from sqlspec.adapters.sqlanywhere.config import SqlanywhereConfig

__all__ = ("SqlanywhereLitestarConfig", "SqlanywhereStore")


class SqlanywhereLitestarConfig(LitestarConfig):
    """Configuration for SAP SQL Anywhere Litestar session store."""


class SqlanywhereStore(SyncCursorSQLSpecStore["SqlanywhereConfig"]):
    """SAP SQL Anywhere-backed session store using sqlanydb sync sessions."""

    __slots__ = ()

    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT UTC TIMESTAMP)"
    )
    _renew_sql_template: ClassVar[str] = (
        "UPDATE {table} SET expires_at = ?, updated_at = CURRENT UTC TIMESTAMP WHERE session_id = ?"
    )
    _upsert_sql_template: ClassVar[str] = (
        "INSERT INTO {table} (session_id, data, expires_at, updated_at) "
        "ON EXISTING UPDATE VALUES (?, ?, ?, CURRENT UTC TIMESTAMP)"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = ?"
    _delete_all_sql_template: ClassVar[str] = "TRUNCATE TABLE {table}"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT UTC TIMESTAMP)"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = ?"
    _delete_expired_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE expires_at <= CURRENT UTC TIMESTAMP"

    def __init__(self, config: "SqlanywhereConfig") -> None:
        super().__init__(config)

    def _table_ref(self) -> str:
        schema_name, bare_table_name = split_schema_and_table(self._table_name)
        return f"{quote_double_identifier(schema_name)}.{quote_double_identifier(bare_table_name)}"

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        _ = dict_cursor
        return SqlanywhereCursor(conn)

    def _resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)

    def _table_ddl(self) -> str:
        """Get SQL Anywhere CREATE TABLE IF NOT EXISTS DDL."""
        _, table_name = split_schema_and_table(self._table_name)
        table_ref = self._table_ref()
        index_name = quote_double_identifier(f"IX_{table_name}_expires_at")
        return (
            f"CREATE TABLE IF NOT EXISTS {table_ref} ("
            "session_id VARCHAR(255) NOT NULL PRIMARY KEY, "
            "data LONG BINARY NOT NULL, "
            "expires_at TIMESTAMP NULL, "
            "created_at TIMESTAMP DEFAULT CURRENT UTC TIMESTAMP NOT NULL, "
            "updated_at TIMESTAMP DEFAULT CURRENT UTC TIMESTAMP NOT NULL"
            ");\n"
            f"CREATE INDEX IF NOT EXISTS {index_name} ON {table_ref}(expires_at);"
        )

    def _drop_table_sql(self) -> "list[str]":
        """Get SQL Anywhere DROP TABLE IF EXISTS statements."""
        return [f"DROP TABLE IF EXISTS {self._table_ref()};"]
