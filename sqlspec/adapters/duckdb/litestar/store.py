"""DuckDB sync session store for Litestar integration."""

from typing import TYPE_CHECKING, ClassVar

from sqlspec.extensions.litestar.store import SyncCursorSQLSpecStore

if TYPE_CHECKING:
    from datetime import datetime

    from sqlspec.adapters.duckdb.config import DuckDBConfig

__all__ = ("DuckDBStore",)


class DuckDBStore(SyncCursorSQLSpecStore["DuckDBConfig"]):
    """DuckDB session store using synchronous DuckDB driver."""

    __slots__ = ()

    _create_table_commits: ClassVar[bool] = False
    _direct_execute_connection: ClassVar[bool] = True
    _delete_expired_uses_fetchall: ClassVar[bool] = True
    _parse_iso_expires_at: ClassVar[bool] = True
    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)"
    )
    _renew_sql_template: ClassVar[str] = "UPDATE {table} SET expires_at = ?, updated_at = NOW() WHERE session_id = ?"
    _upsert_sql_template: ClassVar[str] = (
        "INSERT INTO {table} (session_id, data, expires_at) VALUES (?, ?, ?) "
        "ON CONFLICT (session_id) DO UPDATE SET data = EXCLUDED.data, expires_at = EXCLUDED.expires_at, updated_at = NOW()"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = ?"
    _delete_all_sql_template: ClassVar[str] = "DELETE FROM {table}"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = ?"
    _delete_expired_sql_template: ClassVar[str] = (
        "DELETE FROM {table} WHERE expires_at <= CURRENT_TIMESTAMP RETURNING 1"
    )

    def __init__(self, config: "DuckDBConfig") -> None:
        super().__init__(config)

    def _encode_expires_at(self, expires_at: "datetime | None") -> "str | None":
        return expires_at.isoformat() if expires_at is not None else None

    def _timestamp_to_datetime(self, ts: "str | datetime | None") -> "datetime | None":
        """Convert TIMESTAMP string back to UTC-aware datetime."""
        return self._normalize_utc(ts, parse_iso=True)

    def _table_ddl(self) -> str:
        return f"""
        CREATE TABLE IF NOT EXISTS {self._table_name} (
            session_id VARCHAR PRIMARY KEY,
            data BLOB NOT NULL,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_{self._table_name}_expires_at
        ON {self._table_name}(expires_at);
        """

    def _drop_table_sql(self) -> "list[str]":
        return [f"DROP INDEX IF EXISTS idx_{self._table_name}_expires_at", f"DROP TABLE IF EXISTS {self._table_name}"]
