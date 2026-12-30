"""Oracle session store for Litestar integration."""

import contextlib
from datetime import UTC, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Final, NotRequired, TypedDict, TypeVar, cast

from sqlspec.adapters.oracledb._storage import oracle_table_feature_report, validate_oracle_identifier
from sqlspec.adapters.oracledb.core import DB_TYPE_BLOB, read_oracle_lob_async, read_oracle_lob_sync, resolve_rowcount
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import (
    MAX_TABLE_NAME_LENGTH,
    BaseSQLSpecStore,
    BaseSyncSQLSpecStore,
    CompanionIndex,
)
from sqlspec.migrations.schema import SchemaTarget

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from datetime import datetime

    from sqlspec.adapters.oracledb.config import OracleAsyncConfig, OracleSyncConfig

__all__ = (
    "OracleAsyncStore",
    "OracleLitestarCompressionConfig",
    "OracleLitestarConfig",
    "OracleLitestarPartitionConfig",
    "OracleSyncStore",
)


ORACLE_SMALL_BLOB_LIMIT: Final = 32000
_MAX_ORACLE_TABLE_PARTS: Final = 2
_ORACLE_LEGACY_IDENTIFIER_MAX_LENGTH: Final = 30
_T = TypeVar("_T")


class OracleLitestarCompressionConfig(TypedDict):
    """Oracle session table compression settings."""

    enabled: NotRequired[bool]
    """Enable table compression."""

    algorithm: NotRequired[str]
    """Oracle compression algorithm key."""


class OracleLitestarPartitionConfig(TypedDict):
    """Oracle session table partition settings."""

    strategy: NotRequired[str]
    """Partition strategy: hash or range."""

    partition_count: NotRequired[int]
    """Hash partition count."""

    partitions: NotRequired[int]
    """Alternative name for partition_count."""

    interval: NotRequired[str]
    """Range partition interval key."""

    initial_less_than: NotRequired[str]
    """Initial range partition upper bound expression."""

    partition_key: NotRequired[str]
    """Partition key column."""

    session_partition_key: NotRequired[str]
    """Session-specific partition key override."""


class OracleLitestarConfig(LitestarConfig):
    """Oracle-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    in_memory: NotRequired[bool]
    """Enable Oracle INMEMORY table storage."""

    compression: NotRequired[OracleLitestarCompressionConfig]
    """Session table compression settings."""

    partitioning: NotRequired[OracleLitestarPartitionConfig]
    """Session table partition settings."""

    table_options: NotRequired[str]
    """Additional session table DDL options."""


_SESSION_SELECT_SQL_TEMPLATE: Final = (
    "SELECT data, expires_at FROM {table} WHERE session_id = :1 AND (expires_at IS NULL OR expires_at > SYSTIMESTAMP)"
)
_SESSION_EXISTS_SQL_TEMPLATE: Final = (
    "SELECT 1 FROM {table} WHERE session_id = :1 AND (expires_at IS NULL OR expires_at > SYSTIMESTAMP)"
)
_SESSION_EXPIRES_IN_SQL_TEMPLATE: Final = "SELECT expires_at, SYSTIMESTAMP FROM {table} WHERE session_id = :1"
_SESSION_DELETE_SQL_TEMPLATE: Final = "DELETE FROM {table} WHERE session_id = :1"
_SESSION_DELETE_ALL_SQL_TEMPLATE: Final = "DELETE FROM {table}"
_SESSION_DELETE_EXPIRED_SQL_TEMPLATE: Final = "DELETE FROM {table} WHERE expires_at <= SYSTIMESTAMP"
_SESSION_RENEWAL_SQL_TEMPLATE: Final = """
                        UPDATE {table}
                        SET expires_at = CASE
                                WHEN :1 IS NULL THEN NULL
                                ELSE SYSTIMESTAMP + NUMTODSINTERVAL(:1, 'SECOND')
                            END,
                            updated_at = SYSTIMESTAMP
                        WHERE session_id = :2
                        """
_SESSION_MERGE_SQL_TEMPLATE: Final = """
        MERGE INTO {table} t
        USING (SELECT :session_id AS session_id FROM DUAL) s
        ON (t.session_id = s.session_id)
        WHEN MATCHED THEN
            UPDATE SET
                data = :data,
                expires_at = CASE
                    WHEN :expires_in_seconds IS NULL THEN NULL
                    ELSE SYSTIMESTAMP + NUMTODSINTERVAL(:expires_in_seconds, 'SECOND')
                END,
                updated_at = SYSTIMESTAMP
        WHEN NOT MATCHED THEN
            INSERT (session_id, data, expires_at, created_at, updated_at)
            VALUES (
                :session_id,
                :data,
                CASE
                    WHEN :expires_in_seconds IS NULL THEN NULL
                    ELSE SYSTIMESTAMP + NUMTODSINTERVAL(:expires_in_seconds, 'SECOND')
                END,
                SYSTIMESTAMP,
                SYSTIMESTAMP
            )
        """


class _OracleLitestarStoreMixin:
    """Shared Oracle DDL, validation, companion index, and option helpers."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = BaseSQLSpecStore.extension_config_options | frozenset({
        "compression",
        "in_memory",
        "partitioning",
        "table_options",
    })

    if TYPE_CHECKING:
        _config: Any
        _in_memory: bool
        _table_name: str

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the Oracle session expiry companion index definition."""
        return [_build_session_companion_index(self._table_name)]

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        """Validate 1- or 2-part Oracle session table name."""
        _split_and_validate_oracle_table_name(table_name)

    def _table_ddl(self) -> str:
        """Get Oracle CREATE TABLE SQL with optimized schema."""
        return _build_session_table_ddl(self._table_name, self._config, self._in_memory)

    def _schema_target(self) -> SchemaTarget:
        """Build the Oracle session table SchemaTarget."""
        schema_name, bare_table = _split_and_validate_oracle_table_name(self._table_name)
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="oracle")

    def _drop_table_sql(self) -> "list[str]":
        """Get Oracle DROP TABLE SQL with PL/SQL error handling."""
        return _build_drop_session_table_sql(self._table_name)


class OracleAsyncStore(_OracleLitestarStoreMixin, BaseSQLSpecStore["OracleAsyncConfig"]):
    """Oracle session store using async OracleDB driver."""

    __slots__ = ("_in_memory",)

    def __init__(self, config: "OracleAsyncConfig") -> None:
        super().__init__(config)
        self._in_memory = bool(config.extension_config.get("litestar", {}).get("in_memory", False))

    async def create_table(self) -> None:
        """Create the session table if it doesn't exist."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        async with self._config.provide_session() as driver:
            await driver.execute_script(self._table_ddl())
        self._log_table_created()
        await self.reconcile_schema(assume_existing=True)

    async def get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        sql = _SESSION_SELECT_SQL_TEMPLATE.format(table=self._table_name)
        async with self._store_connection() as store_connection:
            conn = store_connection.connection
            with conn.cursor() as cursor:
                await cursor.execute(sql, (key,))
                row = await cursor.fetchone()
                if row is None:
                    return None
                data_blob, expires_at = row
                payload = _coerce_bytes_payload(await read_oracle_lob_async(data_blob))
                if self._is_renewal_requested(renew_for) and expires_at is not None:
                    expires_in_seconds = _oracle_expiry_seconds(renew_for)
                    if expires_in_seconds is not None:
                        update_sql = _SESSION_RENEWAL_SQL_TEMPLATE.format(table=self._table_name)
                        await _run_owned_write_async(
                            conn,
                            store_connection.owned,
                            lambda: cursor.execute(update_sql, (expires_in_seconds, expires_in_seconds, key)),
                        )
                return payload

    async def set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = self._value_to_bytes(value)
        expires_in_seconds = _oracle_expiry_seconds(expires_in)
        sql = _SESSION_MERGE_SQL_TEMPLATE.format(table=self._table_name)
        async with self._store_connection() as store_connection:
            conn = store_connection.connection

            async def _write() -> None:
                bind_data: Any = (
                    await conn.createlob(DB_TYPE_BLOB, data) if len(data) > ORACLE_SMALL_BLOB_LIMIT else data
                )
                with conn.cursor() as cursor:
                    await cursor.execute(
                        sql, {"session_id": key, "data": bind_data, "expires_in_seconds": expires_in_seconds}
                    )

            await _run_owned_write_async(conn, store_connection.owned, _write)

    async def delete(self, key: str) -> None:
        sql = _SESSION_DELETE_SQL_TEMPLATE.format(table=self._table_name)
        async with self._store_connection() as store_connection:
            conn = store_connection.connection

            async def _write() -> None:
                with conn.cursor() as cursor:
                    await cursor.execute(sql, (key,))

            await _run_owned_write_async(conn, store_connection.owned, _write)

    async def delete_all(self) -> None:
        sql = _SESSION_DELETE_ALL_SQL_TEMPLATE.format(table=self._table_name)
        async with self._store_connection() as store_connection:
            conn = store_connection.connection

            async def _write() -> None:
                with conn.cursor() as cursor:
                    await cursor.execute(sql)

            await _run_owned_write_async(conn, store_connection.owned, _write)
        self._log_delete_all()

    async def exists(self, key: str) -> bool:
        sql = _SESSION_EXISTS_SQL_TEMPLATE.format(table=self._table_name)
        async with self._store_connection() as store_connection:
            with store_connection.connection.cursor() as cursor:
                await cursor.execute(sql, (key,))
                return (await cursor.fetchone()) is not None

    async def expires_in(self, key: str) -> "int | None":
        sql = _SESSION_EXPIRES_IN_SQL_TEMPLATE.format(table=self._table_name)
        async with self._store_connection() as store_connection:
            with store_connection.connection.cursor() as cursor:
                await cursor.execute(sql, (key,))
                row = await cursor.fetchone()
                if row is None or row[0] is None:
                    return None
                return _seconds_until(row[0], row[1])

    async def delete_expired(self) -> int:
        sql = _SESSION_DELETE_EXPIRED_SQL_TEMPLATE.format(table=self._table_name)
        async with self._store_connection() as store_connection:
            conn = store_connection.connection

            async def _write() -> int:
                with conn.cursor() as cursor:
                    await cursor.execute(sql)
                    return resolve_rowcount(cursor)

            count = await _run_owned_write_async(conn, store_connection.owned, _write)
            if count > 0:
                self._log_delete_expired(count)
            return count


class OracleSyncStore(_OracleLitestarStoreMixin, BaseSyncSQLSpecStore["OracleSyncConfig"]):
    """Oracle session store using sync OracleDB driver."""

    __slots__ = ("_in_memory",)
    _create_table_commits: ClassVar[bool] = False

    def __init__(self, config: "OracleSyncConfig") -> None:
        super().__init__(config)
        self._in_memory = bool(config.extension_config.get("litestar", {}).get("in_memory", False))

    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        sql = _SESSION_SELECT_SQL_TEMPLATE.format(table=self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            with conn.cursor() as cursor:
                cursor.execute(sql, (key,))
                row = cursor.fetchone()
                if row is None:
                    return None
                data_blob, expires_at = row
                payload = _coerce_bytes_payload(read_oracle_lob_sync(data_blob))
                if self._is_renewal_requested(renew_for) and expires_at is not None:
                    expires_in_seconds = _oracle_expiry_seconds(renew_for)
                    if expires_in_seconds is not None:
                        update_sql = _SESSION_RENEWAL_SQL_TEMPLATE.format(table=self._table_name)
                        _run_owned_write_sync(
                            conn,
                            store_connection.owned,
                            lambda: cursor.execute(update_sql, (expires_in_seconds, expires_in_seconds, key)),
                        )
                return payload

    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = self._value_to_bytes(value)
        expires_in_seconds = _oracle_expiry_seconds(expires_in)
        sql = _SESSION_MERGE_SQL_TEMPLATE.format(table=self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection

            def _write() -> None:
                bind_data: Any = conn.createlob(DB_TYPE_BLOB, data) if len(data) > ORACLE_SMALL_BLOB_LIMIT else data
                with conn.cursor() as cursor:
                    cursor.execute(
                        sql, {"session_id": key, "data": bind_data, "expires_in_seconds": expires_in_seconds}
                    )

            _run_owned_write_sync(conn, store_connection.owned, _write)

    def _delete(self, key: str) -> None:
        sql = _SESSION_DELETE_SQL_TEMPLATE.format(table=self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection

            def _write() -> None:
                with conn.cursor() as cursor:
                    cursor.execute(sql, (key,))

            _run_owned_write_sync(conn, store_connection.owned, _write)

    def _delete_all(self) -> None:
        sql = _SESSION_DELETE_ALL_SQL_TEMPLATE.format(table=self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection

            def _write() -> None:
                with conn.cursor() as cursor:
                    cursor.execute(sql)

            _run_owned_write_sync(conn, store_connection.owned, _write)
        self._log_delete_all()

    def _exists(self, key: str) -> bool:
        sql = _SESSION_EXISTS_SQL_TEMPLATE.format(table=self._table_name)
        with self._store_connection_sync() as store_connection, store_connection.connection.cursor() as cursor:
            cursor.execute(sql, (key,))
            return cursor.fetchone() is not None

    def _expires_in(self, key: str) -> "int | None":
        sql = _SESSION_EXPIRES_IN_SQL_TEMPLATE.format(table=self._table_name)
        with self._store_connection_sync() as store_connection, store_connection.connection.cursor() as cursor:
            cursor.execute(sql, (key,))
            row = cursor.fetchone()
            if row is None or row[0] is None:
                return None
            return _seconds_until(row[0], row[1])

    def _delete_expired(self) -> int:
        sql = _SESSION_DELETE_EXPIRED_SQL_TEMPLATE.format(table=self._table_name)
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection

            def _write() -> int:
                with conn.cursor() as cursor:
                    cursor.execute(sql)
                    return resolve_rowcount(cursor)

            count = _run_owned_write_sync(conn, store_connection.owned, _write)
            if count > 0:
                self._log_delete_expired(count)
            return count


def _run_owned_write_sync(conn: Any, owned: bool, action: "Callable[[], _T]") -> _T:
    try:
        result = action()
        if owned:
            conn.commit()
    except BaseException:
        with contextlib.suppress(Exception):
            if owned:
                conn.rollback()
        raise
    return result


async def _run_owned_write_async(conn: Any, owned: bool, action: "Callable[[], Awaitable[_T]]") -> _T:
    try:
        result = await action()
        if owned:
            await conn.commit()
    except BaseException:
        with contextlib.suppress(Exception):
            if owned:
                await conn.rollback()
        raise
    return result


def _split_and_validate_oracle_table_name(table_name: str) -> tuple[str | None, str]:
    """Validate a 1- or 2-part Oracle table name and return (schema_name, bare_table)."""
    if not table_name or not table_name.strip():
        msg = "Table name cannot be empty"
        raise ValueError(msg)
    if table_name != table_name.strip():
        msg = f"Invalid Oracle table name: {table_name!r}"
        raise ValueError(msg)
    parts = table_name.split(".")
    if len(parts) > _MAX_ORACLE_TABLE_PARTS:
        msg = f"Invalid Oracle table name: {table_name!r}"
        raise ValueError(msg)
    for part in parts:
        if len(part) > MAX_TABLE_NAME_LENGTH:
            msg = f"Table name too long: {len(part)} chars (max {MAX_TABLE_NAME_LENGTH})"
            raise ValueError(msg)
        validate_oracle_identifier(part, "table name")
    return (parts[0], parts[1]) if len(parts) == _MAX_ORACLE_TABLE_PARTS else (None, parts[0])


def _oracle_expiry_seconds(expires_in: "int | timedelta | None") -> "float | None":
    """Convert a session TTL value to seconds for Oracle interval binds."""
    if expires_in is None:
        return None
    expires_in_seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else float(expires_in)
    if expires_in_seconds <= 0:
        return -0.000001
    return expires_in_seconds


def _seconds_until(expires_at: "datetime", db_now: "datetime") -> int:
    """Return whole seconds from the database clock to the expiry, treating naive values as UTC."""
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    if db_now.tzinfo is None:
        db_now = db_now.replace(tzinfo=UTC)
    if expires_at <= db_now:
        return 0
    return int((expires_at - db_now).total_seconds())


def _coerce_bytes_payload(value: object) -> bytes:
    """Coerce a payload into bytes for session storage."""
    if value is None:
        return b""
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    return str(value).encode("utf-8")


def _build_session_table_ddl(table_name: str, config: Any, in_memory: bool) -> str:
    """Build Oracle CREATE TABLE and INDEX SQL for the session store."""
    extension_config = cast("dict[str, Any]", config.extension_config)
    settings = cast("dict[str, Any]", extension_config.get("litestar", {}))
    report = oracle_table_feature_report(
        config,
        "litestar",
        settings,
        "session",
        in_memory=in_memory,
        hash_partition_key="session_id",
        range_partition_key="expires_at",
        table_options_key="table_options",
    )
    table_clause = report["plsql_clause"]
    index_name = f"idx_{table_name.replace('.', '_')}_expires_at"[:30]
    return f"""
    BEGIN
        EXECUTE IMMEDIATE 'CREATE TABLE {table_name} (
            session_id VARCHAR2(255) PRIMARY KEY,
            data BLOB NOT NULL,
            expires_at TIMESTAMP WITH TIME ZONE,
            created_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
            updated_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
        ){table_clause}';
    EXCEPTION
        WHEN OTHERS THEN
            IF SQLCODE != -955 THEN
                RAISE;
            END IF;
    END;

    BEGIN
        EXECUTE IMMEDIATE 'CREATE INDEX {index_name}
            ON {table_name}(expires_at)';
    EXCEPTION
        WHEN OTHERS THEN
            IF SQLCODE != -955 THEN
                RAISE;
            END IF;
    END;
    """


def _build_session_companion_index(table_name: str) -> CompanionIndex:
    """Build CompanionIndex metadata and PL/SQL-guarded DDL for Oracle session expiry."""
    schema_name, bare_table = _split_and_validate_oracle_table_name(table_name)
    index_name = f"idx_{table_name.replace('.', '_')}_expires_at"[:_ORACLE_LEGACY_IDENTIFIER_MAX_LENGTH]
    ddl = f"""
    BEGIN
        EXECUTE IMMEDIATE 'CREATE INDEX {index_name}
            ON {table_name}(expires_at)';
    EXCEPTION
        WHEN OTHERS THEN
            IF SQLCODE NOT IN (-955, -1408) THEN
                RAISE;
            END IF;
    END;
    """
    return CompanionIndex(name=index_name, table=bare_table, schema=schema_name, ddl=ddl)


def _build_drop_session_table_sql(table_name: str) -> "list[str]":
    """Build Oracle DROP TABLE and DROP INDEX statements for the session store."""
    index_name = f"idx_{table_name.replace('.', '_')}_expires_at"[:30]
    return [
        f"""
        BEGIN
            EXECUTE IMMEDIATE 'DROP INDEX {index_name}';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE != -1418 THEN
                    RAISE;
                END IF;
        END;
        """,
        f"""
        BEGIN
            EXECUTE IMMEDIATE 'DROP TABLE {table_name}';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE != -942 THEN
                    RAISE;
                END IF;
        END;
        """,
    ]
