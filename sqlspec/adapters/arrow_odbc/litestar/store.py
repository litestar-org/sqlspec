"""arrow-odbc Litestar Store implementation."""

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final

from sqlspec.adapters.arrow_odbc.core import (
    DB2_INDEX_EXISTS_SQL,
    DB2_TABLE_EXISTS_SQL,
    db2_timestamp_text,
    split_db2_name,
)
from sqlspec.adapters.arrow_odbc.core import atomic_store_write as _atomic_write
from sqlspec.adapters.arrow_odbc.core import strip_bracket_quotes as _strip_tsql_quotes
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar.store import BaseSQLSpecStore, BaseSyncSQLSpecStore, CompanionIndex
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.text import split_qualified_identifier

if TYPE_CHECKING:
    from sqlspec.adapters.arrow_odbc.config import ArrowOdbcConfig

try:
    from librt.base64 import b64decode as _b64decode
    from librt.base64 import b64encode as _b64encode
except ImportError:
    from base64 import b64decode as _b64decode
    from base64 import b64encode as _b64encode

__all__ = ("ArrowOdbcStore",)

_MAX_INLINE_DATA_LENGTH: Final = 3500
_QUALIFIED_PARTS_MIN: Final = 2


class ArrowOdbcStore(BaseSyncSQLSpecStore["ArrowOdbcConfig"]):
    """Session store using arrow-odbc sessions.

    SQL Server statements are used by default; a config whose dialect resolves
    to ``db2`` uses Db2 statements with bound UTC times and catalog-probed DDL.
    """

    __slots__ = ("_sql",)

    def __init__(self, config: "ArrowOdbcConfig") -> None:
        super().__init__(config)
        dialect_attr = getattr(config.statement_config, "dialect", None)
        dialect = str(dialect_attr).lower() if isinstance(dialect_attr, str) else "mssql"
        if dialect == "db2":
            self._sql: _TsqlSessionSql | _Db2SessionSql = _Db2SessionSql(self._table_name)
        elif dialect in {"mssql", "tsql"}:
            self._sql = _TsqlSessionSql(self._table_name)
        else:
            msg = f"ArrowOdbcStore requires dialect 'mssql' or 'db2' (received {dialect!r})."
            raise ImproperConfigurationError(msg)

    @property
    def _chunk_table_name(self) -> str:
        return _build_chunk_table_name(self._table_name)

    def get_schema_targets(self) -> list[SchemaTarget]:
        """Return primary session table and overflow chunk table SchemaTargets in FK order."""
        return self._sql.schema_targets()

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the companion session expiry index definition."""
        return self._sql.companion_indexes()

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        """Validate 1- or 2-part ODBC session table name."""
        BaseSQLSpecStore._validate_tsql_table_name(table_name)

    def _create_table(self) -> None:
        with self._config.provide_session() as driver:
            self._sql.create_table(driver)
            driver.commit()
        self._log_table_created()

    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        with self._store_session_sync() as store_session:
            driver = store_session.session
            row = driver.select_one_or_none(
                f"SELECT data, expires_at FROM {self._table_name} WHERE session_id = ?", (key,)
            )
            if row is None:
                return None

            expires_at = _normalize_utc(self._row_value(row, "expires_at", 1))
            if expires_at is not None and expires_at <= datetime.now(UTC):
                driver.execute(f"DELETE FROM {self._table_name} WHERE session_id = ?", (key,))
                if store_session.owned:
                    driver.commit()
                return None

            if self._is_renewal_requested(renew_for) and expires_at is not None:
                new_expires_at = self._calculate_expires_at(renew_for)
                if new_expires_at is not None:
                    driver.execute(*self._sql.renew(key, new_expires_at))
                    if store_session.owned:
                        driver.commit()

            data = self._row_value(row, "data", 0)
            if data is None:
                data = self._get_chunked_data(driver, key)
            return _decode_bytes(data)

    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = _encode_bytes(self._value_to_bytes(value))
        expires_at = self._calculate_expires_at(expires_in)
        with self._store_session_sync() as store_session:
            driver = store_session.session
            with _atomic_write(driver):
                inline_data = data if len(data) <= _MAX_INLINE_DATA_LENGTH else None
                existing = driver.select_one_or_none(
                    f"SELECT session_id FROM {self._table_name} WHERE session_id = ?", (key,)
                )
                if existing is None:
                    driver.execute(*self._sql.insert(key, inline_data, expires_at))
                else:
                    driver.execute(*self._sql.update(key, inline_data, expires_at))
                driver.execute(f"DELETE FROM {self._chunk_table_name} WHERE session_id = ?", (key,))
                if inline_data is None:
                    for index, chunk in enumerate(_chunk_text(data, _MAX_INLINE_DATA_LENGTH)):
                        driver.execute(
                            f"INSERT INTO {self._chunk_table_name} (session_id, chunk_index, data) VALUES (?, ?, ?)",
                            (key, index, chunk),
                        )

    def _delete(self, key: str) -> None:
        with self._store_session_sync() as store_session:
            driver = store_session.session
            driver.execute(f"DELETE FROM {self._table_name} WHERE session_id = ?", (key,))
            if store_session.owned:
                driver.commit()

    def _delete_all(self) -> None:
        with self._store_session_sync() as store_session:
            driver = store_session.session
            driver.execute(f"DELETE FROM {self._table_name}")
            if store_session.owned:
                driver.commit()
        self._log_delete_all()

    def _exists(self, key: str) -> bool:
        with self._store_session_sync() as store_session:
            return store_session.session.select_one_or_none(*self._sql.exists(key)) is not None

    def _expires_in(self, key: str) -> "int | None":
        with self._store_session_sync() as store_session:
            row = store_session.session.select_one_or_none(
                f"SELECT expires_at FROM {self._table_name} WHERE session_id = ?", (key,)
            )
            if row is None:
                return None
            return self._seconds_until_expiry(_normalize_utc(self._row_value(row, "expires_at", 0)))

    def _delete_expired(self) -> int:
        with self._store_session_sync() as store_session:
            driver = store_session.session
            with _atomic_write(driver):
                count_sql, count_parameters = self._sql.count_expired()
                count = int(driver.select_value(count_sql, *count_parameters) or 0)
                delete_sql, delete_parameters = self._sql.delete_expired()
                driver.execute(delete_sql, *delete_parameters)
        if count > 0:
            self._log_delete_expired(count)
        return count

    def _get_chunked_data(self, driver: Any, key: str) -> str:
        rows = driver.select(
            f"SELECT data FROM {self._chunk_table_name} WHERE session_id = ? ORDER BY chunk_index", (key,)
        )
        return "".join(str(self._row_value(row, "data", 0) or "") for row in rows)

    def _table_ddl(self) -> str:
        return self._sql.table_ddl()

    def _drop_table_sql(self) -> "list[str]":
        return self._sql.drop_statements()


class _TsqlSessionSql:
    """SQL Server statements for the session store."""

    __slots__ = ("_bare_chunk_table", "_bare_table", "_chunk_table_name", "_schema", "_table_name")

    def __init__(self, table_name: str) -> None:
        self._table_name = table_name
        self._chunk_table_name = _build_chunk_table_name(table_name)
        self._schema, self._bare_table = _split_tsql_table_name(table_name)
        self._bare_chunk_table = f"{self._bare_table}_chunks"

    def create_table(self, driver: Any) -> None:
        driver.execute_script(self.table_ddl())

    def renew(self, key: str, expires_at: "datetime") -> "tuple[str, tuple[Any, ...]]":
        return (
            f"UPDATE {self._table_name} SET expires_at = ?, updated_at = SYSUTCDATETIME() WHERE session_id = ?",
            (_format_datetime(expires_at), key),
        )

    def insert(self, key: str, data: "str | None", expires_at: "datetime | None") -> "tuple[str, tuple[Any, ...]]":
        return (
            f"INSERT INTO {self._table_name} (session_id, data, expires_at) VALUES (?, ?, ?)",
            (key, data, _format_datetime(expires_at)),
        )

    def update(self, key: str, data: "str | None", expires_at: "datetime | None") -> "tuple[str, tuple[Any, ...]]":
        return (
            f"UPDATE {self._table_name} SET data = ?, expires_at = ?, updated_at = SYSUTCDATETIME() WHERE session_id = ?",
            (data, _format_datetime(expires_at), key),
        )

    def exists(self, key: str) -> "tuple[str, tuple[Any, ...]]":
        return (
            (
                f"SELECT 1 AS exists_flag FROM {self._table_name} "
                "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > SYSUTCDATETIME())"
            ),
            (key,),
        )

    def count_expired(self) -> "tuple[str, tuple[Any, ...]]":
        return (
            (
                f"SELECT COUNT(*) AS expired_count FROM {self._table_name} "
                "WHERE expires_at IS NOT NULL AND expires_at <= SYSUTCDATETIME()"
            ),
            (),
        )

    def delete_expired(self) -> "tuple[str, tuple[Any, ...]]":
        return (f"DELETE FROM {self._table_name} WHERE expires_at IS NOT NULL AND expires_at <= SYSUTCDATETIME()", ())

    def table_ddl(self) -> str:
        return f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.tables
            WHERE name = N'{self._bare_table}'
              AND schema_id = SCHEMA_ID(N'{self._schema}')
        )
        BEGIN
            CREATE TABLE {self._table_name} (
                session_id NVARCHAR(255) PRIMARY KEY,
                data NVARCHAR(MAX) NULL,
                expires_at DATETIME2(6) NULL,
                created_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME(),
                updated_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME()
            );

            CREATE INDEX IX_{self._bare_table}_expires_at
                ON {self._table_name}(expires_at)
                WHERE expires_at IS NOT NULL;
        END;
{self._chunk_table_ddl()}"""

    def schema_targets(self) -> list[SchemaTarget]:
        return [
            SchemaTarget.from_ddl(self._bare_table, self._session_table_ddl(), schema=self._schema, dialect="tsql"),
            SchemaTarget.from_ddl(self._bare_chunk_table, self._chunk_table_ddl(), schema=self._schema, dialect="tsql"),
        ]

    def companion_indexes(self) -> list[CompanionIndex]:
        index_name = f"IX_{self._bare_table}_expires_at"
        ddl = f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.indexes
            WHERE name = N'{index_name}'
              AND object_id = OBJECT_ID(N'{self._schema}.{self._bare_table}')
        )
        BEGIN
            CREATE INDEX {index_name}
                ON {self._table_name}(expires_at)
                WHERE expires_at IS NOT NULL;
        END;
        """
        return [CompanionIndex(name=index_name, table=self._bare_table, schema=self._schema, ddl=ddl)]

    def drop_statements(self) -> "list[str]":
        chunk_target = f"{self._schema}.{self._bare_chunk_table}"
        table_target = f"{self._schema}.{self._bare_table}"
        return [
            f"IF OBJECT_ID(N'{chunk_target}', N'U') IS NOT NULL DROP TABLE {chunk_target};",
            f"IF OBJECT_ID(N'{table_target}', N'U') IS NOT NULL DROP TABLE {table_target};",
        ]

    def _session_table_ddl(self) -> str:
        return f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.tables
            WHERE name = N'{self._bare_table}'
              AND schema_id = SCHEMA_ID(N'{self._schema}')
        )
        BEGIN
            CREATE TABLE {self._table_name} (
                session_id NVARCHAR(255) PRIMARY KEY,
                data NVARCHAR(MAX) NULL,
                expires_at DATETIME2(6) NULL,
                created_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME(),
                updated_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME()
            );
        END;
        """

    def _chunk_table_ddl(self) -> str:
        return f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.tables
            WHERE name = N'{self._bare_chunk_table}'
              AND schema_id = SCHEMA_ID(N'{self._schema}')
        )
        BEGIN
            CREATE TABLE {self._chunk_table_name} (
                session_id NVARCHAR(255) NOT NULL,
                chunk_index INT NOT NULL,
                data NVARCHAR(3500) NOT NULL,
                CONSTRAINT PK_{self._bare_chunk_table} PRIMARY KEY (session_id, chunk_index),
                CONSTRAINT FK_{self._bare_chunk_table}_session FOREIGN KEY (session_id)
                    REFERENCES {self._table_name}(session_id) ON DELETE CASCADE
            );
        END;
        """


class _Db2SessionSql:
    """Db2 statements for the session store: bound UTC times and catalog-probed DDL."""

    __slots__ = ("_catalog_chunk_table", "_catalog_table", "_chunk_table_name", "_schema", "_table_name")

    def __init__(self, table_name: str) -> None:
        self._table_name = table_name
        self._chunk_table_name = _build_chunk_table_name(table_name)
        self._schema, self._catalog_table = split_db2_name(table_name)
        _, self._catalog_chunk_table = split_db2_name(self._chunk_table_name)

    def table_ddl(self) -> str:
        return f"{self._session_table_ddl()};\n{self._index_ddl()};\n{self._chunk_table_ddl()}"

    def schema_targets(self) -> list[SchemaTarget]:
        schema_name = self._schema or None
        return [
            SchemaTarget.from_ddl(self._catalog_table, self._session_table_ddl(), schema=schema_name, dialect="db2"),
            SchemaTarget.from_ddl(
                self._catalog_chunk_table, self._chunk_table_ddl(), schema=schema_name, dialect="db2"
            ),
        ]

    def companion_indexes(self) -> list[CompanionIndex]:
        return [
            CompanionIndex(
                name=self._index_name(), table=self._catalog_table, schema=self._schema or None, ddl=self._index_ddl()
            )
        ]

    def drop_statements(self) -> "list[str]":
        return [f"DROP TABLE {self._chunk_table_name}", f"DROP TABLE {self._table_name}"]

    def create_table(self, driver: Any) -> None:
        probes = (
            (DB2_TABLE_EXISTS_SQL, self._catalog_table, self._session_table_ddl()),
            (DB2_INDEX_EXISTS_SQL, self._index_name(), self._index_ddl()),
            (DB2_TABLE_EXISTS_SQL, self._catalog_chunk_table, self._chunk_table_ddl()),
        )
        for probe_sql, catalog_name, ddl in probes:
            if driver.select_one_or_none(probe_sql, (self._schema, catalog_name)) is None:
                driver.execute(ddl)

    def renew(self, key: str, expires_at: "datetime") -> "tuple[str, tuple[Any, ...]]":
        return (
            f"UPDATE {self._table_name} SET expires_at = ?, updated_at = ? WHERE session_id = ?",
            (db2_timestamp_text(expires_at), _db2_now(), key),
        )

    def insert(self, key: str, data: "str | None", expires_at: "datetime | None") -> "tuple[str, tuple[Any, ...]]":
        now = _db2_now()
        return (
            (
                f"INSERT INTO {self._table_name} (session_id, data, expires_at, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?)"
            ),
            (key, data, db2_timestamp_text(expires_at), now, now),
        )

    def update(self, key: str, data: "str | None", expires_at: "datetime | None") -> "tuple[str, tuple[Any, ...]]":
        return (
            f"UPDATE {self._table_name} SET data = ?, expires_at = ?, updated_at = ? WHERE session_id = ?",
            (data, db2_timestamp_text(expires_at), _db2_now(), key),
        )

    def exists(self, key: str) -> "tuple[str, tuple[Any, ...]]":
        return (
            (
                f"SELECT 1 AS exists_flag FROM {self._table_name} "
                "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)"
            ),
            (key, _db2_now()),
        )

    def count_expired(self) -> "tuple[str, tuple[Any, ...]]":
        return (
            f"SELECT COUNT(*) AS expired_count FROM {self._table_name} WHERE expires_at IS NOT NULL AND expires_at <= ?",
            (_db2_now(),),
        )

    def delete_expired(self) -> "tuple[str, tuple[Any, ...]]":
        return (f"DELETE FROM {self._table_name} WHERE expires_at IS NOT NULL AND expires_at <= ?", (_db2_now(),))

    def _index_name(self) -> str:
        return f"IX_{self._catalog_table.upper()}_EXP"

    def _session_table_ddl(self) -> str:
        return (
            f"CREATE TABLE {self._table_name} ("
            "session_id VARCHAR(255) NOT NULL PRIMARY KEY, "
            f"data VARCHAR({_MAX_INLINE_DATA_LENGTH}), "
            "expires_at TIMESTAMP, "
            "created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
            "updated_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP)"
        )

    def _index_ddl(self) -> str:
        raw_schema, dot, _ = self._table_name.partition(".")
        index_ref = f"{raw_schema}.{self._index_name()}" if dot else self._index_name()
        return f"CREATE INDEX {index_ref} ON {self._table_name}(expires_at)"

    def _chunk_table_ddl(self) -> str:
        upper_base = self._catalog_table.upper()
        return (
            f"CREATE TABLE {self._chunk_table_name} ("
            "session_id VARCHAR(255) NOT NULL, "
            "chunk_index INTEGER NOT NULL, "
            f"data VARCHAR({_MAX_INLINE_DATA_LENGTH}) NOT NULL, "
            f"CONSTRAINT PK_{upper_base}_CHUNKS PRIMARY KEY (session_id, chunk_index), "
            f"CONSTRAINT FK_{upper_base}_CHUNKS FOREIGN KEY (session_id) "
            f"REFERENCES {self._table_name}(session_id) ON DELETE CASCADE)"
        )


def _build_chunk_table_name(table_name: str) -> str:
    """Append _chunks inside trailing bracket or double-quote delimiters, preserving any schema prefix."""
    if table_name.endswith("]"):
        return f"{table_name[:-1]}_chunks]"
    if table_name.endswith('"'):
        return f'{table_name[:-1]}_chunks"'
    return f"{table_name}_chunks"


def _split_tsql_table_name(table_name: str) -> "tuple[str, str]":
    parts = [_strip_tsql_quotes(part) for part in split_qualified_identifier(table_name, quote_chars='"')]
    if len(parts) < _QUALIFIED_PARTS_MIN:
        return "dbo", parts[0] if parts else table_name
    return parts[-2] or "dbo", parts[-1]


def _db2_now() -> "str | None":
    return db2_timestamp_text(datetime.now(UTC))


def _normalize_utc(value: Any) -> "datetime | None":
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        value = bytes(value).decode("utf-8")
    if isinstance(value, str):
        normalized = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
        try:
            value = datetime.fromisoformat(normalized)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _format_datetime(value: "datetime | None") -> "str | None":
    if value is None:
        return None
    normalized = _normalize_utc(value)
    if normalized is None:
        return None
    return normalized.replace(tzinfo=None).isoformat(timespec="microseconds")


def _encode_bytes(value: bytes) -> str:
    raw = value if type(value) is bytes else bytes(value)
    return _b64encode(raw).decode("ascii")


def _decode_bytes(value: Any) -> bytes:
    if value is None:
        return b""
    if isinstance(value, bytes):
        value = value.decode("ascii")
    if isinstance(value, bytearray):
        value = bytes(value).decode("ascii")
    if not isinstance(value, str):
        value = str(value)
    return _b64decode(value.encode("ascii"))


def _chunk_text(value: str, size: int) -> "list[str]":
    return [value[index : index + size] for index in range(0, len(value), size)]
