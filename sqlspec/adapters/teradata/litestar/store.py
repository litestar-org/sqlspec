"""Teradata Vantage Litestar Store implementation."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.teradata._typing import TeradataCursor
from sqlspec.adapters.teradata.core import TABLE_EXISTS_SQL, format_table_ref, resolve_rowcount, split_schema_and_table
from sqlspec.adapters.teradata.migrations import build_guarded_drop_table
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import BaseSQLSpecStore, CompanionIndex, SyncCursorSQLSpecStore
from sqlspec.migrations.schema import DropStatement, SchemaTarget

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from sqlspec.adapters.teradata.config import TeradataConfig

__all__ = ("TeradataLitestarConfig", "TeradataStore")


class TeradataLitestarConfig(LitestarConfig):
    """Configuration for Teradata Vantage Litestar session store."""


class TeradataStore(SyncCursorSQLSpecStore["TeradataConfig"]):
    """Teradata Vantage-backed session store using teradatasql sync sessions."""

    __slots__ = ()

    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP(6))"
    )
    _renew_sql_template: ClassVar[str] = "UPDATE {table} SET expires_at = ? WHERE session_id = ?"
    _upsert_sql_template: ClassVar[str] = (
        "MERGE INTO {table} AS tgt "
        "USING (SELECT CAST(? AS VARCHAR(255)) AS session_id, "
        "CAST(? AS BLOB) AS data, "
        "CAST(? AS TIMESTAMP(6) WITH TIME ZONE) AS expires_at) AS src "
        "ON tgt.session_id = src.session_id "
        "WHEN MATCHED THEN UPDATE SET data = src.data, expires_at = src.expires_at "
        "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at) "
        "VALUES (src.session_id, src.data, src.expires_at)"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = ?"
    _delete_all_sql_template: ClassVar[str] = "DELETE FROM {table} ALL"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP(6))"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = ?"
    _delete_expired_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE expires_at <= CURRENT_TIMESTAMP(6)"

    def __init__(self, config: "TeradataConfig") -> None:
        super().__init__(config)

    def _table_ref(self) -> str:
        return format_table_ref(self._table_name)

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        _ = dict_cursor
        return TeradataCursor(conn)

    def _resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)

    def _commit_if_owned_sync(self, conn: Any, owned: bool) -> None:
        if owned and getattr(conn, "autocommit", True) is False:
            conn.commit()

    def get_companion_indexes(self) -> list[CompanionIndex]:
        schema, table = split_schema_and_table(self._table_name)
        name = f"idx_{table}_expires_at"
        return [
            CompanionIndex(
                name=name,
                table=table,
                schema=schema,
                ddl=f"CREATE INDEX {name} (expires_at) ON {format_table_ref(self._table_name)}",
            )
        ]

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the catalog-probed drop for the session table."""
        return [build_guarded_drop_table(self._table_name)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        schema, table = split_schema_and_table(table_name)
        if schema is not None:
            BaseSQLSpecStore._ensure_table_name(schema)
        BaseSQLSpecStore._ensure_table_name(table)

    def _table_ddl(self) -> str:
        return (
            f"CREATE MULTISET TABLE {format_table_ref(self._table_name)} ("
            "session_id VARCHAR(255) NOT NULL PRIMARY KEY, data BLOB NOT NULL, "
            "expires_at TIMESTAMP(6) WITH TIME ZONE)"
        )

    def _schema_target(self) -> SchemaTarget:
        schema, table = split_schema_and_table(self._table_name)
        return SchemaTarget.from_ddl(table, self._table_ddl(), schema=schema, dialect="vantage")

    def _drop_table_sql(self) -> list[str]:
        return [f"DROP TABLE {format_table_ref(self._table_name)}"]

    def _create_table(self) -> None:
        schema, table = split_schema_and_table(self._table_name)
        with self._config.provide_session() as driver:
            if driver.select_one_or_none(TABLE_EXISTS_SQL, (schema, table)) is None:
                driver.execute(self._table_ddl())
                driver.commit()
            self.reconcile_companion_objects_sync(driver)
            driver.commit()
        self._log_table_created()
