"""Databricks server-side session persistence for Litestar."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.extensions.litestar.store import BaseSQLSpecStore, CompanionIndex, SyncSessionSQLSpecStore

if TYPE_CHECKING:
    import datetime as dt

__all__ = ("DatabricksStore",)


class DatabricksStore(SyncSessionSQLSpecStore[DatabricksConfig]):
    """Persist session bytes in Databricks Delta Lake BINARY columns."""

    __slots__ = ()
    adapter_name: ClassVar[str | None] = "databricks"
    _dialect: ClassVar[str] = "databricks"
    _create_table_commits: ClassVar[bool] = False
    _encode_hex_data: ClassVar[bool] = True
    _decode_hex_str_data: ClassVar[bool] = True
    _parse_iso_expires_at: ClassVar[bool] = True

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the empty index collection for Delta Lake tables."""
        return []

    def _table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS {self._table_name} ("
            "session_id STRING NOT NULL PRIMARY KEY, data BINARY NOT NULL, expires_at TIMESTAMP)"
        )

    def _drop_table_sql(self) -> list[str]:
        return [f"DROP TABLE IF EXISTS {self._table_name}"]

    @staticmethod
    def _decode_binary(raw: Any) -> bytes | None:
        if raw is None:
            return None
        return BaseSQLSpecStore._coerce_bytes(raw, decode_hex_str=True)

    @staticmethod
    def _timestamp_to_datetime(value: "str | dt.datetime | None") -> "dt.datetime | None":
        return BaseSQLSpecStore._normalize_utc(value, parse_iso=True)

    def _select_sql(self) -> str:
        return (
            f"SELECT data AS `data`, expires_at AS `expires_at` FROM {self._table_name} WHERE session_id = ? "
            "AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP())"
        )

    def _renew_sql(self) -> str:
        return f"UPDATE {self._table_name} SET expires_at = ? WHERE session_id = ?"

    def _upsert_sql(self) -> str:
        return (
            f"MERGE INTO {self._table_name} t "
            "USING (SELECT ? AS session_id, UNHEX(?) AS data, ? AS expires_at) s "
            "ON t.session_id = s.session_id "
            "WHEN MATCHED THEN UPDATE SET data = s.data, expires_at = s.expires_at "
            "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at) VALUES (s.session_id, s.data, s.expires_at)"
        )

    def _delete_sql(self) -> str:
        return f"DELETE FROM {self._table_name} WHERE session_id = ?"

    def _delete_all_sql(self) -> str:
        return f"DELETE FROM {self._table_name}"

    def _exists_sql(self) -> str:
        return (
            f"SELECT 1 AS found FROM {self._table_name} WHERE session_id = ? "
            "AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP()) LIMIT 1"
        )

    def _expires_in_sql(self) -> str:
        return f"SELECT expires_at AS `expires_at` FROM {self._table_name} WHERE session_id = ?"

    def _delete_expired_sql(self) -> str:
        return f"DELETE FROM {self._table_name} WHERE expires_at <= CURRENT_TIMESTAMP()"
