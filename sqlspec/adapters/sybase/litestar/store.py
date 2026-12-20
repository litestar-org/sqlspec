"""Sybase ASE Litestar Store implementation."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.sybase._typing import SybaseCursor
from sqlspec.adapters.sybase.core import (
    create_mapped_exception,
    escape_sql_literal,
    quote_bracket_identifier,
    resolve_rowcount,
    split_schema_and_table,
)
from sqlspec.extensions.litestar.store import CompanionIndex, SyncCursorSQLSpecStore
from sqlspec.migrations.schema import SchemaTarget

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from sqlspec.adapters.sybase.config import SybaseConfig

__all__ = ("SybaseStore",)


class SybaseStore(SyncCursorSQLSpecStore["SybaseConfig"]):
    """Sybase ASE-backed session store using pymssql sync sessions."""

    __slots__ = ()

    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = %s AND (expires_at IS NULL OR expires_at > GETUTCDATE())"
    )
    _renew_sql_template: ClassVar[str] = (
        "UPDATE {table} SET expires_at = %s, updated_at = GETUTCDATE() WHERE session_id = %s"
    )
    _upsert_sql_template: ClassVar[str] = (
        "IF EXISTS (SELECT 1 FROM {table} HOLDLOCK WHERE session_id = %s) "
        "UPDATE {table} SET data = %s, expires_at = %s, updated_at = GETUTCDATE() WHERE session_id = %s "
        "ELSE INSERT INTO {table} (session_id, data, expires_at) VALUES (%s, %s, %s)"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = %s"
    _delete_all_sql_template: ClassVar[str] = "TRUNCATE TABLE {table}"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = %s AND (expires_at IS NULL OR expires_at > GETUTCDATE())"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = %s"
    _delete_expired_sql_template: ClassVar[str] = (
        "DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= GETUTCDATE()"
    )

    def __init__(self, config: "SybaseConfig") -> None:
        super().__init__(config)

    def _table_ref(self) -> str:
        return _table_ref(self._table_name)

    def _upsert_params(self, key: str, data: bytes, expires_at: Any) -> tuple[Any, ...]:
        return (key, data, expires_at, key, key, data, expires_at)

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> "AbstractContextManager[Any]":
        _ = dict_cursor
        return SybaseCursor(conn)

    def _resolve_rowcount(self, cursor: Any) -> int:
        return resolve_rowcount(cursor)

    def _map_error(self, exc: Exception) -> Exception:
        return create_mapped_exception(exc)

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the Sybase ASE session expiry companion index and guarded DDL."""
        schema_name, bare_table = split_schema_and_table(self._table_name)
        return [
            CompanionIndex(
                name=f"IX_{bare_table}_expires_at",
                table=bare_table,
                schema=schema_name,
                ddl=_session_index_guard_sql(self._table_name),
            )
        ]

    def _schema_target(self) -> SchemaTarget:
        """Build the Sybase ASE session SchemaTarget from unwrapped DDL."""
        schema_name, bare_table = split_schema_and_table(self._table_name)
        parsed = SchemaTarget.from_ddl(
            bare_table, _session_create_table_sql(self._table_name), schema=schema_name, dialect="sybase"
        )
        return SchemaTarget(
            parsed.table_name,
            parsed.create_table,
            schema=parsed.schema,
            create_statement=self._table_ddl(),
            constraint_columns=parsed.constraint_columns,
            unsafe_add_columns=parsed.unsafe_add_columns,
        )

    def _table_ddl(self) -> str:
        """Get Sybase ASE CREATE TABLE SQL with OBJECT_ID existence guards."""
        table_ref = _table_ref(self._table_name)
        escaped_table_ref = escape_sql_literal(table_ref)
        create_table_sql = escape_sql_literal(_session_create_table_sql(self._table_name))
        return (
            f"IF OBJECT_ID('{escaped_table_ref}') IS NULL EXECUTE('{create_table_sql}');\n"
            f"{_session_index_guard_sql(self._table_name)}"
        )

    def _drop_table_sql(self) -> "list[str]":
        """Get Sybase ASE DROP TABLE statements."""
        table_ref = _table_ref(self._table_name)
        escaped = escape_sql_literal(table_ref)
        return [f"IF OBJECT_ID('{escaped}') IS NOT NULL EXECUTE('DROP TABLE {escaped}');"]


def _session_create_table_sql(table: str) -> str:
    """Return the unwrapped Sybase ASE CREATE TABLE statement for session storage."""
    table_ref = _table_ref(table)
    return (
        f"CREATE TABLE {table_ref} ("
        "session_id VARCHAR(255) NOT NULL PRIMARY KEY, "
        "data IMAGE NOT NULL, "
        "expires_at BIGDATETIME NULL, "
        "created_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL, "
        "updated_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL"
        ")"
    )


def _session_index_guard_sql(table: str) -> str:
    """Return the guarded Sybase ASE companion index DDL for session expiration."""
    _, table_name = split_schema_and_table(table)
    table_ref = _table_ref(table)
    escaped_table_ref = escape_sql_literal(table_ref)
    index_bare = f"IX_{table_name}_expires_at"
    escaped_index_bare = escape_sql_literal(index_bare)
    index_name = quote_bracket_identifier(index_bare)
    create_index_sql = escape_sql_literal(f"CREATE INDEX {index_name} ON {table_ref}(expires_at)")
    return (
        f"IF NOT EXISTS (SELECT 1 FROM dbo.sysindexes WHERE name = '{escaped_index_bare}' "
        f"AND id = OBJECT_ID('{escaped_table_ref}')) EXECUTE('{create_index_sql}');"
    )


def _table_ref(table_name: str) -> str:
    schema_name, bare_table_name = split_schema_and_table(table_name)
    return f"{quote_bracket_identifier(schema_name)}.{quote_bracket_identifier(bare_table_name)}"
