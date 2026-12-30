"""IBM Db2 Litestar Store implementation."""

from typing import TYPE_CHECKING, Any, ClassVar

from sqlspec.adapters.db2.core import INDEX_EXISTS_SQL, TABLE_EXISTS_SQL, split_db2_table_name, to_db_timestamp, utc_now
from sqlspec.adapters.db2.migrations import build_guarded_drop_table
from sqlspec.extensions.litestar.store import (
    CompanionIndex,
    Db2AsyncStoreBase,
    Db2SyncStoreBase,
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
    from datetime import datetime

    from sqlspec.adapters.db2.config import Db2AsyncConfig, Db2SyncConfig
    from sqlspec.migrations.schema import DropStatement

__all__ = ("Db2AsyncStore", "Db2SyncStore")


def session_catalog_names(table: str) -> "tuple[str | None, str]":
    """Return the catalog schema and table name for a session table name."""
    return split_db2_table_name(table)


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
    """Return the query reading an unexpired session."""
    return _db2_select_session_sql(table)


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


def delete_expired_sql(table: str) -> str:
    """Return the statement deleting expired sessions."""
    return _db2_delete_expired_sql(table)


def drop_session_table_sql(table: str) -> str:
    """Return the statement dropping the session table."""
    return _db2_drop_session_table_sql(table)


class _Db2LitestarStoreMixin:
    """IBM Db2 dialect hook bindings shared by sync and async Db2 Litestar stores."""

    __slots__ = ()

    _table_exists_sql: ClassVar[str] = TABLE_EXISTS_SQL
    _index_exists_sql: ClassVar[str] = INDEX_EXISTS_SQL

    def _split_table_name(self, table_name: str) -> "tuple[str | None, str]":
        return split_db2_table_name(table_name)

    def _build_guarded_drop_table(self, table_name: str, drop_sql: str) -> "DropStatement":
        return build_guarded_drop_table(table_name, drop_sql)

    def _to_db_timestamp(self, expires_at: "datetime | None") -> "datetime | None":
        return to_db_timestamp(expires_at)

    def _utc_now(self) -> "datetime":
        return utc_now()

    def _delete_expired_params(self) -> tuple[Any, ...]:
        return (utc_now(),)

    def _extract_affected_count(self, result: Any) -> int:
        return int(max(result.rows_affected, 0))


class Db2SyncStore(_Db2LitestarStoreMixin, Db2SyncStoreBase["Db2SyncConfig"]):
    """IBM Db2-backed session store using synchronous Db2 sessions."""

    __slots__ = ()

    def __init__(self, config: "Db2SyncConfig") -> None:
        super().__init__(config)


class Db2AsyncStore(_Db2LitestarStoreMixin, Db2AsyncStoreBase["Db2AsyncConfig"]):
    """IBM Db2-backed session store using asynchronous Db2 sessions."""

    __slots__ = ()

    def __init__(self, config: "Db2AsyncConfig") -> None:
        super().__init__(config)


def _session_companion_index(table_name: str) -> CompanionIndex:
    """Build the catalog-probed Db2 session expiry index definition."""
    return _db2_session_companion_index(table_name, split_db2_table_name)
