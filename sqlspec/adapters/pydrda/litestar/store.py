"""IBM Db2 pyDRDA Litestar Store implementation."""

import contextlib
from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.pydrda.core import INDEX_EXISTS_SQL, TABLE_EXISTS_SQL, split_db2_table_name
from sqlspec.adapters.pydrda.migrations import build_guarded_drop_table
from sqlspec.adapters.pydrda.type_converter import to_db_timestamp, utc_now
from sqlspec.extensions.litestar.store import AsyncSessionSQLSpecStore, CompanionIndex, SyncSessionSQLSpecStore
from sqlspec.utils.text import quote_identifier

if TYPE_CHECKING:
    import datetime as dt

    from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
    from sqlspec.migrations.schema import DropStatement

__all__ = ("PydrdaAsyncStore", "PydrdaSyncStore")


def session_index_name(table: str) -> str:
    """Return the catalog name of the session expiry index."""
    return f"IX_{split_db2_table_name(table)[1]}_EXP".upper()


def session_table_ddl(table: str) -> str:
    """Return the CREATE TABLE statement for the session table."""
    return f"""
    CREATE TABLE {table} (
        session_id VARCHAR(255) NOT NULL PRIMARY KEY,
        data BLOB(10M) NOT NULL,
        expires_at TIMESTAMP,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP
    )
    """


def session_index_ddl(table: str) -> str:
    """Return the CREATE INDEX statement for the session expiry index."""
    schema, _ = split_db2_table_name(table)
    idx_name = session_index_name(table)
    if schema is not None:
        return f"CREATE INDEX {quote_identifier(schema)}.{quote_identifier(idx_name)} ON {table}(expires_at)"
    return f"CREATE INDEX {idx_name} ON {table}(expires_at)"


def select_session_sql(table: str) -> str:
    """Return the query reading an unexpired session with inline VARBINARY projection for pyDRDA."""
    return (
        f"SELECT CAST(data AS VARBINARY(32672)) AS data, expires_at "
        f"FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)"
    )


def renew_session_sql(table: str) -> str:
    """Return the statement extending a session's expiry."""
    return f"UPDATE {table} SET expires_at = ?, updated_at = ? WHERE session_id = ?"


def upsert_session_sql(table: str) -> str:
    """Return the MERGE statement inserting or replacing a session."""
    return f"""
    MERGE INTO {table} AS target
    USING (
        SELECT
            CAST(? AS VARCHAR(255)) AS session_id,
            CAST(? AS BLOB(10M)) AS data,
            CAST(? AS TIMESTAMP) AS expires_at,
            CAST(? AS TIMESTAMP) AS now_utc
        FROM SYSIBM.SYSDUMMY1
    ) AS src
       ON target.session_id = src.session_id
    WHEN MATCHED THEN
        UPDATE SET
            data = src.data,
            expires_at = src.expires_at,
            updated_at = src.now_utc
    WHEN NOT MATCHED THEN
        INSERT (session_id, data, expires_at, created_at, updated_at)
        VALUES (src.session_id, src.data, src.expires_at, src.now_utc, src.now_utc)
    """


def delete_session_sql(table: str) -> str:
    """Return the statement deleting one session."""
    return f"DELETE FROM {table} WHERE session_id = ?"


def delete_all_sql(table: str) -> str:
    """Return the statement deleting every session."""
    return f"DELETE FROM {table}"


def exists_session_sql(table: str) -> str:
    """Return the query checking that an unexpired session exists."""
    return f"SELECT 1 AS present FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)"


def expires_at_sql(table: str) -> str:
    """Return the query reading a session's expiry."""
    return f"SELECT expires_at FROM {table} WHERE session_id = ?"


def count_expired_sql(table: str) -> str:
    """Return the query counting expired sessions prior to cleanup."""
    return f"SELECT COUNT(*) AS expired_count FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?"


def delete_expired_sql(table: str) -> str:
    """Return the statement deleting expired sessions."""
    return f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?"


def drop_session_table_sql(table: str) -> str:
    """Return the statement dropping the session table."""
    return f"DROP TABLE {table}"


class _PydrdaLitestarStoreMixin:
    """Shared Db2 DDL, SQL template, and table-name validation hooks for pyDRDA Litestar stores."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"
    _expires_in_uses_select_value: ClassVar[bool] = True

    if TYPE_CHECKING:
        _table_name: str

        @staticmethod
        def _ensure_table_name(table_name: str) -> None: ...

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the catalog-probed Db2 session expiry companion index."""
        return [_session_companion_index(self._table_name)]

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the catalog-probed drop for the session table."""
        return [build_guarded_drop_table(self._table_name, drop_session_table_sql(self._table_name))]

    def _table_ddl(self) -> str:
        return session_table_ddl(self._table_name)

    def _validate_table_name(self, table_name: str) -> None:
        """Validate an unqualified or schema-qualified Db2 session table name."""
        schema, sep, table = table_name.partition(".")
        if not sep or "." in table:
            self._ensure_table_name(table_name)
            return
        self._ensure_table_name(schema)
        self._ensure_table_name(table)

    def _drop_table_sql(self) -> list[str]:
        return [drop_session_table_sql(self._table_name)]

    def _select_sql(self) -> str:
        return select_session_sql(self._table_name)

    def _renew_sql(self) -> str:
        return renew_session_sql(self._table_name)

    def _upsert_sql(self) -> str:
        return upsert_session_sql(self._table_name)

    def _delete_sql(self) -> str:
        return delete_session_sql(self._table_name)

    def _delete_all_sql(self) -> str:
        return delete_all_sql(self._table_name)

    def _exists_sql(self) -> str:
        return exists_session_sql(self._table_name)

    def _expires_in_sql(self) -> str:
        return expires_at_sql(self._table_name)

    def _delete_expired_sql(self) -> str:
        return delete_expired_sql(self._table_name)

    def _encode_session_expires_at(self, expires_at: "dt.datetime | None") -> "dt.datetime | None":
        return to_db_timestamp(expires_at)

    def _select_params(self, key: str) -> tuple[Any, ...]:
        return (key, utc_now())

    def _renew_params(self, new_expires_at: Any, key: str) -> tuple[Any, ...]:
        return (new_expires_at, utc_now(), key)

    def _upsert_params(self, key: str, data: bytes, expires_at: Any) -> tuple[Any, ...]:
        return (key, data, expires_at, utc_now())

    def _exists_params(self, key: str) -> tuple[Any, ...]:
        return (key, utc_now())


class PydrdaSyncStore(_PydrdaLitestarStoreMixin, SyncSessionSQLSpecStore["PydrdaSyncConfig"]):
    """IBM Db2-backed session store using synchronous pyDRDA sessions."""

    __slots__ = ()

    def __init__(self, config: "PydrdaSyncConfig") -> None:
        super().__init__(config)

    def _create_table(self) -> None:
        """Create the table and its expiry index when the catalog does not list them."""
        schema, table = split_db2_table_name(self._table_name)
        with self._config.provide_session() as driver:
            if driver.select_one_or_none(TABLE_EXISTS_SQL, (schema, table)) is None:
                driver.execute(session_table_ddl(self._table_name))
            if driver.select_one_or_none(INDEX_EXISTS_SQL, (schema, session_index_name(self._table_name))) is None:
                driver.execute(session_index_ddl(self._table_name))
            driver.commit()
        self._log_table_created()

    def _delete_expired(self) -> int:
        """Remove expired sessions and return the deleted row count."""
        with self._store_session_sync() as store_session:
            driver = store_session.session
            cutoff = utc_now()
            if store_session.owned:
                driver.begin()
            try:
                counted = int(driver.select_value(count_expired_sql(self._table_name), (cutoff,)) or 0)
                result = driver.execute(delete_expired_sql(self._table_name), (cutoff,))
                if store_session.owned:
                    driver.commit()
            except Exception:
                if store_session.owned:
                    with contextlib.suppress(Exception):
                        driver.rollback()
                raise
        count = int(result.rows_affected) if result.rows_affected >= 0 else counted
        if count > 0:
            self._log_delete_expired(count)
        return count


class PydrdaAsyncStore(_PydrdaLitestarStoreMixin, AsyncSessionSQLSpecStore["PydrdaAsyncConfig"]):
    """IBM Db2-backed session store using asynchronous pyDRDA sessions."""

    __slots__ = ()

    def __init__(self, config: "PydrdaAsyncConfig") -> None:
        super().__init__(config)

    async def _create_table(self) -> None:
        """Create the table and its expiry index when the catalog does not list them."""
        schema, table = split_db2_table_name(self._table_name)
        async with self._config.provide_session() as driver:
            if await driver.select_one_or_none(TABLE_EXISTS_SQL, (schema, table)) is None:
                await driver.execute(session_table_ddl(self._table_name))
            if (
                await driver.select_one_or_none(INDEX_EXISTS_SQL, (schema, session_index_name(self._table_name)))
                is None
            ):
                await driver.execute(session_index_ddl(self._table_name))
            await driver.commit()
        self._log_table_created()

    async def delete_expired(self) -> int:
        """Remove expired sessions and return the deleted row count."""
        async with self._store_session() as store_session:
            driver = store_session.session
            cutoff = utc_now()
            if store_session.owned:
                await driver.begin()
            try:
                counted = int(await driver.select_value(count_expired_sql(self._table_name), (cutoff,)) or 0)
                result = await driver.execute(delete_expired_sql(self._table_name), (cutoff,))
                if store_session.owned:
                    await driver.commit()
            except Exception:
                if store_session.owned:
                    with contextlib.suppress(Exception):
                        await driver.rollback()
                raise
        count = int(result.rows_affected) if result.rows_affected >= 0 else counted
        if count > 0:
            self._log_delete_expired(count)
        return count


def _session_companion_index(table_name: str) -> CompanionIndex:
    """Build the catalog-probed Db2 session expiry index definition."""
    schema, table = split_db2_table_name(table_name)
    return CompanionIndex(
        name=session_index_name(table_name), table=table, schema=schema, ddl=session_index_ddl(table_name)
    )
