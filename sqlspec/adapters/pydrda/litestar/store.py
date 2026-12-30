"""IBM Db2 pyDRDA Litestar Store implementation."""

import contextlib
from typing import TYPE_CHECKING, ClassVar

from sqlspec.adapters.pydrda.core import INDEX_EXISTS_SQL, TABLE_EXISTS_SQL, split_db2_table_name
from sqlspec.adapters.pydrda.migrations import build_guarded_drop_table
from sqlspec.adapters.pydrda.type_converter import to_db_timestamp, utc_now
from sqlspec.extensions.litestar.store import (
    CompanionIndex,
    Db2AsyncStoreBase,
    Db2SyncStoreBase,
    _db2_count_expired_sql,
    _db2_delete_all_sql,
    _db2_delete_expired_sql,
    _db2_delete_session_sql,
    _db2_drop_session_table_sql,
    _db2_exists_session_sql,
    _db2_expires_at_sql,
    _db2_renew_session_sql,
    _db2_select_session_sql,
    _db2_session_companion_index,
    _db2_session_index_ddl,
    _db2_session_index_name,
    _db2_session_table_ddl,
    _db2_upsert_session_sql,
)

if TYPE_CHECKING:
    import datetime as dt

    from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
    from sqlspec.migrations.schema import DropStatement

__all__ = ("PydrdaAsyncStore", "PydrdaSyncStore")


def session_index_name(table: str) -> str:
    """Return the catalog name of the session expiry index."""
    return _db2_session_index_name(table, split_db2_table_name)


def session_table_ddl(table: str) -> str:
    """Return the CREATE TABLE statement for the session table."""
    return _db2_session_table_ddl(table)


def session_index_ddl(table: str) -> str:
    """Return the CREATE INDEX statement for the session expiry index."""
    return _db2_session_index_ddl(table, split_db2_table_name)


def select_session_sql(table: str) -> str:
    """Return the query reading an unexpired session with inline VARBINARY projection for pyDRDA."""
    return _db2_select_session_sql(table, data_expr="CAST(data AS VARBINARY(32672)) AS data")


def renew_session_sql(table: str) -> str:
    """Return the statement extending a session's expiry."""
    return _db2_renew_session_sql(table)


def upsert_session_sql(table: str) -> str:
    """Return the MERGE statement inserting or replacing a session."""
    return _db2_upsert_session_sql(table)


def delete_session_sql(table: str) -> str:
    """Return the statement deleting one session."""
    return _db2_delete_session_sql(table)


def delete_all_sql(table: str) -> str:
    """Return the statement deleting every session."""
    return _db2_delete_all_sql(table)


def exists_session_sql(table: str) -> str:
    """Return the query checking that an unexpired session exists."""
    return _db2_exists_session_sql(table)


def expires_at_sql(table: str) -> str:
    """Return the query reading a session's expiry."""
    return _db2_expires_at_sql(table)


def count_expired_sql(table: str) -> str:
    """Return the query counting expired sessions prior to cleanup."""
    return _db2_count_expired_sql(table)


def delete_expired_sql(table: str) -> str:
    """Return the statement deleting expired sessions."""
    return _db2_delete_expired_sql(table)


def drop_session_table_sql(table: str) -> str:
    """Return the statement dropping the session table."""
    return _db2_drop_session_table_sql(table)


class _PydrdaLitestarStoreMixin:
    """pyDRDA dialect hook bindings and table-name validation for Db2 Litestar stores."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"
    _select_data_expr: ClassVar[str] = "CAST(data AS VARBINARY(32672)) AS data"
    _table_exists_sql: ClassVar[str] = TABLE_EXISTS_SQL
    _index_exists_sql: ClassVar[str] = INDEX_EXISTS_SQL

    if TYPE_CHECKING:

        @staticmethod
        def _ensure_table_name(table_name: str) -> None: ...

    def _split_table_name(self, table_name: str) -> "tuple[str | None, str]":
        return split_db2_table_name(table_name)

    def _build_guarded_drop_table(self, table_name: str, drop_sql: str) -> "DropStatement":
        return build_guarded_drop_table(table_name, drop_sql)

    def _to_db_timestamp(self, expires_at: "dt.datetime | None") -> "dt.datetime | None":
        return to_db_timestamp(expires_at)

    def _utc_now(self) -> "dt.datetime":
        return utc_now()

    def _validate_table_name(self, table_name: str) -> None:
        """Validate an unqualified or schema-qualified Db2 session table name."""
        schema, sep, table = table_name.partition(".")
        if not sep or "." in table:
            self._ensure_table_name(table_name)
            return
        self._ensure_table_name(schema)
        self._ensure_table_name(table)


class PydrdaSyncStore(_PydrdaLitestarStoreMixin, Db2SyncStoreBase["PydrdaSyncConfig"]):
    """IBM Db2-backed session store using synchronous pyDRDA sessions."""

    __slots__ = ()

    def __init__(self, config: "PydrdaSyncConfig") -> None:
        super().__init__(config)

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


class PydrdaAsyncStore(_PydrdaLitestarStoreMixin, Db2AsyncStoreBase["PydrdaAsyncConfig"]):
    """IBM Db2-backed session store using asynchronous pyDRDA sessions."""

    __slots__ = ()

    def __init__(self, config: "PydrdaAsyncConfig") -> None:
        super().__init__(config)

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
    return _db2_session_companion_index(table_name, split_db2_table_name)
