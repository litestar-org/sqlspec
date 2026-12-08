"""mssql-python Litestar Store implementation."""

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final

from sqlspec.adapters.mssql_python._typing import MssqlPythonCursor
from sqlspec.adapters.mssql_python.core import (
    escape_sql_literal,
    quote_bracket_identifier,
    resolve_rowcount,
    split_schema_and_table,
)
from sqlspec.extensions.litestar.store import (
    MAX_TABLE_NAME_LENGTH,
    VALID_TABLE_NAME_PATTERN,
    BaseSQLSpecStore,
    CompanionIndex,
)
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.text import split_qualified_identifier

if TYPE_CHECKING:
    from sqlspec.adapters.mssql_python.config import MssqlPythonConfig

__all__ = ("MssqlPythonStore",)

_MAX_TABLE_NAME_PARTS: Final = 2
_MIN_QUOTED_SEGMENT_LENGTH: Final = 2


class MssqlPythonStore(BaseSQLSpecStore["MssqlPythonConfig"]):
    """SQL Server-backed session store using mssql-python sync sessions."""

    __slots__ = ()

    def __init__(self, config: "MssqlPythonConfig") -> None:
        super().__init__(config)

    async def create_table(self) -> None:
        """Create the session table if it doesn't exist."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        await self._run_sync(self._create_table)
        await self.reconcile_schema(assume_existing=True)

    async def get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        """Get a session value by key."""
        return await self._run_sync(self._get, key, renew_for)

    async def set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        """Store a session value."""
        await self._run_sync(self._set, key, value, expires_in)

    async def delete(self, key: str) -> None:
        """Delete a session by key."""
        await self._run_sync(self._delete, key)

    async def delete_all(self) -> None:
        """Delete all sessions from the store."""
        await self._run_sync(self._delete_all)

    async def exists(self, key: str) -> bool:
        """Check if a session key exists and is not expired."""
        return await self._run_sync(self._exists, key)

    async def expires_in(self, key: str) -> "int | None":
        """Get the time in seconds until the session expires."""
        return await self._run_sync(self._expires_in, key)

    async def delete_expired(self) -> int:
        """Delete all expired sessions."""
        return await self._run_sync(self._delete_expired)

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the filtered SQL Server session expiry index metadata and guarded DDL."""
        schema_name, bare_table = split_schema_and_table(self._table_name)
        table_ref = _table_ref(self._table_name)
        raw_index_name = f"IX_{bare_table}_expires_at"
        quoted_index_name = quote_bracket_identifier(raw_index_name)
        ddl = f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.indexes
            WHERE name = N'{escape_sql_literal(raw_index_name)}'
              AND object_id = OBJECT_ID(N'{escape_sql_literal(table_ref)}')
        )
        BEGIN
            CREATE INDEX {quoted_index_name}
                ON {table_ref}(expires_at)
                WHERE expires_at IS NOT NULL;
        END;
        """
        return [CompanionIndex(name=raw_index_name, table=bare_table, schema=schema_name, ddl=ddl)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        """Validate 1- or 2-part T-SQL session table name."""
        _validate_session_table_name(table_name)

    def _schema_target(self) -> SchemaTarget:
        """Build the SQL Server session SchemaTarget scoped to dbo or explicit schema."""
        schema_name, bare_table = split_schema_and_table(self._table_name)
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="tsql")

    def _table_ddl(self) -> str:
        """Get SQL Server CREATE TABLE SQL with idempotent guards."""
        schema_name, table_name = split_schema_and_table(self._table_name)
        table_ref = _table_ref(self._table_name)
        index_name = quote_bracket_identifier(f"IX_{table_name}_expires_at")
        return f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.tables
            WHERE name = N'{escape_sql_literal(table_name)}'
              AND schema_id = SCHEMA_ID(N'{escape_sql_literal(schema_name)}')
        )
        BEGIN
            CREATE TABLE {table_ref} (
                session_id NVARCHAR(255) PRIMARY KEY,
                data VARBINARY(MAX) NOT NULL,
                expires_at DATETIME2(6) NULL,
                created_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME(),
                updated_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME()
            );

            CREATE INDEX {index_name}
                ON {table_ref}(expires_at)
                WHERE expires_at IS NOT NULL;
        END;
        """

    def _drop_table_sql(self) -> "list[str]":
        """Get SQL Server DROP TABLE statements."""
        table_ref = _table_ref(self._table_name)
        return [f"IF OBJECT_ID(N'{escape_sql_literal(table_ref)}', N'U') IS NOT NULL DROP TABLE {table_ref};"]

    def _create_table(self) -> None:
        with self._config.provide_session() as driver:
            driver.execute_script(self._table_ddl())
            driver.commit()
        self._log_table_created()

    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        table_ref = _table_ref(self._table_name)
        sql = f"""
        SELECT data, expires_at FROM {table_ref}
        WHERE session_id = ?
          AND (expires_at IS NULL OR expires_at > SYSUTCDATETIME())
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with MssqlPythonCursor(conn) as cursor:
                cursor.execute(sql, (key,))
                row = cursor.fetchone()

            if row is None:
                return None

            expires_at = _normalize_utc(_row_value(row, "expires_at", 1))
            if self._is_renewal_requested(renew_for) and expires_at is not None:
                new_expires_at = self._calculate_expires_at(renew_for)
                if new_expires_at is not None:
                    with MssqlPythonCursor(conn) as update_cursor:
                        update_cursor.execute(
                            f"""
                            UPDATE {table_ref}
                            SET expires_at = ?, updated_at = SYSUTCDATETIME()
                            WHERE session_id = ?
                            """,
                            (new_expires_at, key),
                        )
                    if store_connection.owned:
                        conn.commit()

            return _coerce_bytes(_row_value(row, "data", 0))

    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = self._value_to_bytes(value)
        expires_at = self._calculate_expires_at(expires_in)
        table_ref = _table_ref(self._table_name)
        sql = f"""
        MERGE INTO {table_ref} WITH (HOLDLOCK) AS target
        USING (SELECT ? AS session_id, CONVERT(VARBINARY(MAX), ?) AS data, ? AS expires_at) AS src
           ON target.session_id = src.session_id
        WHEN MATCHED THEN
            UPDATE SET
                data = src.data,
                expires_at = src.expires_at,
                updated_at = SYSUTCDATETIME()
        WHEN NOT MATCHED THEN
            INSERT (session_id, data, expires_at)
            VALUES (src.session_id, src.data, src.expires_at);
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with MssqlPythonCursor(conn) as cursor:
                cursor.execute(sql, (key, data, expires_at))
                if store_connection.owned:
                    conn.commit()

    def _delete(self, key: str) -> None:
        table_ref = _table_ref(self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with MssqlPythonCursor(conn) as cursor:
                cursor.execute(f"DELETE FROM {table_ref} WHERE session_id = ?", (key,))
                if store_connection.owned:
                    conn.commit()

    def _delete_all(self) -> None:
        table_ref = _table_ref(self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with MssqlPythonCursor(conn) as cursor:
                cursor.execute(f"TRUNCATE TABLE {table_ref}")
                if store_connection.owned:
                    conn.commit()
        self._log_delete_all()

    def _exists(self, key: str) -> bool:
        table_ref = _table_ref(self._table_name)
        sql = f"""
        SELECT 1
        FROM {table_ref}
        WHERE session_id = ?
          AND (expires_at IS NULL OR expires_at > SYSUTCDATETIME())
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with MssqlPythonCursor(conn) as cursor:
                cursor.execute(sql, (key,))
                return cursor.fetchone() is not None

    def _expires_in(self, key: str) -> "int | None":
        table_ref = _table_ref(self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with MssqlPythonCursor(conn) as cursor:
                cursor.execute(f"SELECT expires_at FROM {table_ref} WHERE session_id = ?", (key,))
                row = cursor.fetchone()

        if row is None:
            return None
        expires_at = _normalize_utc(_row_value(row, "expires_at", 0))
        if expires_at is None:
            return None
        remaining = expires_at - datetime.now(UTC)
        return max(0, int(remaining.total_seconds()))

    def _delete_expired(self) -> int:
        table_ref = _table_ref(self._table_name)
        sql = f"""
        DELETE FROM {table_ref}
        WHERE expires_at IS NOT NULL
          AND expires_at <= SYSUTCDATETIME()
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with MssqlPythonCursor(conn) as cursor:
                cursor.execute(sql)
                count = resolve_rowcount(cursor)
                if store_connection.owned:
                    conn.commit()
        if count > 0:
            self._log_delete_expired(count)
        return count


def _unwrap_tsql_segment(segment: str) -> str | None:
    if not segment or segment != segment.strip():
        return None
    if segment.startswith("["):
        if len(segment) < _MIN_QUOTED_SEGMENT_LENGTH or not segment.endswith("]"):
            return None
        inner = segment[1:-1]
        if "[" in inner or "]" in inner.replace("]]", ""):
            return None
        return inner.replace("]]", "]")
    if segment.startswith('"'):
        if len(segment) < _MIN_QUOTED_SEGMENT_LENGTH or not segment.endswith('"'):
            return None
        inner = segment[1:-1]
        if '"' in inner.replace('""', ""):
            return None
        return inner.replace('""', '"')
    return segment


def _validate_session_table_name(table_name: str) -> None:
    """Raise ValueError unless table_name is a valid 1- or 2-part T-SQL table name."""
    if not table_name or not table_name.strip():
        msg = "Table name must not be empty"
        raise ValueError(msg)
    if table_name != table_name.strip():
        msg = f"Invalid table name: {table_name!r}"
        raise ValueError(msg)
    raw_segments = table_name.split(".")
    if len(raw_segments) > _MAX_TABLE_NAME_PARTS:
        msg = f"Invalid table name: {table_name!r}"
        raise ValueError(msg)
    unwrapped: list[str] = []
    for raw_segment in raw_segments:
        segment = _unwrap_tsql_segment(raw_segment)
        if segment is None or len(segment) > MAX_TABLE_NAME_LENGTH or not VALID_TABLE_NAME_PATTERN.fullmatch(segment):
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        unwrapped.append(segment)
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=True)
    if parts != tuple(unwrapped):
        msg = f"Invalid table name: {table_name!r}"
        raise ValueError(msg)


def _table_ref(table_name: str) -> str:
    schema_name, bare_table_name = split_schema_and_table(table_name)
    return f"{quote_bracket_identifier(schema_name)}.{quote_bracket_identifier(bare_table_name)}"


def _row_value(row: object, key: str, index: int) -> Any:
    """Return a value from dict-like or sequence-like driver rows."""
    if isinstance(row, dict):
        if key in row:
            return row[key]
        upper_key = key.upper()
        if upper_key in row:
            return row[upper_key]
        return None
    if isinstance(row, (list, tuple)) and len(row) > index:
        return row[index]
    return getattr(row, key, None)


def _normalize_utc(value: Any) -> "datetime | None":
    if value is None:
        return None
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _coerce_bytes(value: Any) -> bytes:
    if value is None:
        return b""
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, memoryview):
        return value.tobytes()
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)
