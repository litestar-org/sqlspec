"""Pg8000 session store for Litestar integration."""

import contextlib
import datetime as dt
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, NotRequired

from sqlspec.adapters.pg8000._typing import Pg8000Error
from sqlspec.adapters.pg8000.core import build_postgres_storage_params_sql
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar.store import BaseSQLSpecStore

if TYPE_CHECKING:
    from collections.abc import Iterator

    from sqlspec.adapters.pg8000.config import Pg8000Config

__all__ = ("Pg8000LitestarConfig", "Pg8000Store")

_UNDEFINED_TABLE_SQLSTATE: Final[str] = "42P01"
_LITESTAR_SAVEPOINT_NAME: Final[str] = "sqlspec_litestar_store"


class Pg8000LitestarConfig(LitestarConfig):
    """Pg8000-specific Litestar settings.

    Use inside ``extension_config["litestar"]`` with this adapter's session store.
    """

    fillfactor: NotRequired[int]
    """Table fillfactor. Default: 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Table autovacuum analyze scale factor."""


class Pg8000Store(BaseSQLSpecStore["Pg8000Config"]):
    """PostgreSQL session store using the synchronous pg8000 driver.

    Implements server-side session storage for Litestar using PostgreSQL via the
    pure-Python ``pg8000`` DB-API driver, offloading blocking operations through
    the base store sync runner to satisfy Litestar's asynchronous ``Store``
    protocol.

    Args:
        config: Pg8000Config instance.
    """

    __slots__ = ()
    adapter_name: ClassVar[str | None] = "pg8000"
    extension_config_options: ClassVar[frozenset[str]] = BaseSQLSpecStore.extension_config_options | frozenset({
        "autovacuum_analyze_scale_factor",
        "autovacuum_vacuum_scale_factor",
        "fillfactor",
    })

    def __init__(self, config: "Pg8000Config") -> None:
        """Initialize pg8000 session store.

        Args:
            config: Pg8000Config instance.
        """
        super().__init__(config)

    async def create_table(self) -> None:
        """Create the session table if it doesn't exist."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        await self._run_sync(self._create_table)
        await self.reconcile_schema(assume_existing=True)

    async def get(self, key: str, renew_for: "int | dt.timedelta | None" = None) -> "bytes | None":
        """Get a session value by key.

        Args:
            key: Session ID to retrieve.
            renew_for: If given, renew the expiry time for this duration.

        Returns:
            Session data as bytes if found and not expired, None otherwise.
        """
        return await self._run_sync(self._get, key, renew_for)

    async def set(self, key: str, value: "str | bytes", expires_in: "int | dt.timedelta | None" = None) -> None:
        """Store a session value.

        Args:
            key: Session ID.
            value: Session data.
            expires_in: Time until expiration.
        """
        await self._run_sync(self._set, key, value, expires_in)

    async def delete(self, key: str) -> None:
        """Delete a session by key.

        Args:
            key: Session ID to delete.
        """
        await self._run_sync(self._delete, key)

    async def delete_all(self) -> None:
        """Delete all sessions from the store."""
        await self._run_sync(self._delete_all)

    async def exists(self, key: str) -> bool:
        """Check if a session key exists and is not expired.

        Args:
            key: Session ID to check.

        Returns:
            True if the session exists and is not expired.
        """
        return await self._run_sync(self._exists, key)

    async def expires_in(self, key: str) -> "int | None":
        """Get the time in seconds until the session expires.

        Args:
            key: Session ID to check.

        Returns:
            Seconds until expiration, or None if no expiry or key doesn't exist.
        """
        return await self._run_sync(self._expires_in, key)

    async def delete_expired(self) -> int:
        """Delete all expired sessions.

        Returns:
            Number of sessions deleted.
        """
        return await self._run_sync(self._delete_expired)

    def _table_ddl(self) -> str:
        """Get PostgreSQL CREATE TABLE SQL with optimized schema.

        Returns:
            SQL statement to create the sessions table with proper indexes.
        """
        tuning_clause = build_postgres_storage_params_sql(
            self._config.extension_config.get("litestar", {}),
            default_fillfactor=80,
            default_vacuum_scale=0.05,
            default_analyze_scale=0.02,
            include_autovacuum=True,
            section="litestar",
        )
        return f"""
        CREATE TABLE IF NOT EXISTS {self._table_name} (
            session_id TEXT PRIMARY KEY,
            data BYTEA NOT NULL,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        ){tuning_clause};

        CREATE INDEX IF NOT EXISTS idx_{self._table_name}_expires_at
        ON {self._table_name}(expires_at) WHERE expires_at IS NOT NULL;
        """

    def _drop_table_sql(self) -> "list[str]":
        """Get PostgreSQL DROP TABLE SQL statements.

        Returns:
            List of SQL statements to drop indexes and table.
        """
        return [f"DROP INDEX IF EXISTS idx_{self._table_name}_expires_at", f"DROP TABLE IF EXISTS {self._table_name}"]

    def _create_table(self) -> None:
        """Synchronous implementation of create_table."""
        sql = self._table_ddl()
        with self._config.provide_session() as driver:
            driver.execute_script(sql)
            driver.commit()
        self._log_table_created()

    def _get(self, key: str, renew_for: "int | dt.timedelta | None" = None) -> "bytes | None":
        """Synchronous implementation of get."""
        sql = f"""
        SELECT data, expires_at FROM {self._table_name}
        WHERE session_id = %s
        AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            cur = conn.cursor()
            try:
                with _undefined_table_savepoint(cur, conn, owned=store_connection.owned):
                    cur.execute(sql, (key,))
                    row = cur.fetchone()
                    if row is None:
                        return None

                    data, expires_at = row[0], row[1]
                    if self._is_renewal_requested(renew_for) and expires_at is not None:
                        new_expires_at = self._calculate_expires_at(renew_for)
                        if new_expires_at is not None:
                            update_sql = f"""
                            UPDATE {self._table_name}
                            SET expires_at = %s, updated_at = CURRENT_TIMESTAMP
                            WHERE session_id = %s
                            """
                            cur.execute(update_sql, (new_expires_at, key))
                            if store_connection.owned and not getattr(conn, "autocommit", False):
                                conn.commit()
                    return bytes(data)
            except Pg8000Error as exc:
                if _is_undefined_table_error(exc):
                    return None
                raise
            finally:
                cur.close()

    def _set(self, key: str, value: "str | bytes", expires_in: "int | dt.timedelta | None" = None) -> None:
        """Synchronous implementation of set."""
        data = self._value_to_bytes(value)
        expires_at = self._calculate_expires_at(expires_in)

        sql = f"""
        INSERT INTO {self._table_name} (session_id, data, expires_at)
        VALUES (%s, %s, %s)
        ON CONFLICT (session_id)
        DO UPDATE SET
            data = EXCLUDED.data,
            expires_at = EXCLUDED.expires_at,
            updated_at = CURRENT_TIMESTAMP
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            cur = conn.cursor()
            try:
                cur.execute(sql, (key, data, expires_at))
                if store_connection.owned and not getattr(conn, "autocommit", False):
                    conn.commit()
            finally:
                cur.close()

    def _delete(self, key: str) -> None:
        """Synchronous implementation of delete."""
        sql = f"DELETE FROM {self._table_name} WHERE session_id = %s"
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            cur = conn.cursor()
            try:
                with _undefined_table_savepoint(cur, conn, owned=store_connection.owned):
                    cur.execute(sql, (key,))
                    if store_connection.owned and not getattr(conn, "autocommit", False):
                        conn.commit()
            except Pg8000Error as exc:
                if _is_undefined_table_error(exc):
                    return
                raise
            finally:
                cur.close()

    def _delete_all(self) -> None:
        """Synchronous implementation of delete_all."""
        sql = f"DELETE FROM {self._table_name}"
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            cur = conn.cursor()
            try:
                with _undefined_table_savepoint(cur, conn, owned=store_connection.owned):
                    cur.execute(sql)
                    if store_connection.owned and not getattr(conn, "autocommit", False):
                        conn.commit()
            except Pg8000Error as exc:
                if _is_undefined_table_error(exc):
                    return
                raise
            finally:
                cur.close()
        self._log_delete_all()

    def _exists(self, key: str) -> bool:
        """Synchronous implementation of exists."""
        sql = f"""
        SELECT 1 FROM {self._table_name}
        WHERE session_id = %s
        AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            cur = conn.cursor()
            try:
                with _undefined_table_savepoint(cur, conn, owned=store_connection.owned):
                    cur.execute(sql, (key,))
                    return cur.fetchone() is not None
            except Pg8000Error as exc:
                if _is_undefined_table_error(exc):
                    return False
                raise
            finally:
                cur.close()

    def _expires_in(self, key: str) -> "int | None":
        """Synchronous implementation of expires_in."""
        sql = f"""
        SELECT expires_at FROM {self._table_name}
        WHERE session_id = %s
        """
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            cur = conn.cursor()
            try:
                with _undefined_table_savepoint(cur, conn, owned=store_connection.owned):
                    cur.execute(sql, (key,))
                    row = cur.fetchone()
            except Pg8000Error as exc:
                if _is_undefined_table_error(exc):
                    return None
                raise
            finally:
                cur.close()

        if row is None or row[0] is None:
            return None

        expires_at: dt.datetime = row[0]
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=dt.UTC)
        now = dt.datetime.now(dt.UTC)
        if expires_at <= now:
            return 0

        delta = expires_at - now
        return int(delta.total_seconds())

    def _delete_expired(self) -> int:
        """Synchronous implementation of delete_expired."""
        sql = f"DELETE FROM {self._table_name} WHERE expires_at <= CURRENT_TIMESTAMP"
        with self._store_connection_sync() as store_connection:
            conn = store_connection.connection
            cur = conn.cursor()
            try:
                with _undefined_table_savepoint(cur, conn, owned=store_connection.owned):
                    cur.execute(sql)
                    count = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
                    if store_connection.owned and not getattr(conn, "autocommit", False):
                        conn.commit()
            except Pg8000Error as exc:
                if _is_undefined_table_error(exc):
                    return 0
                raise
            finally:
                cur.close()
        if count > 0:
            self._log_delete_expired(count)
        return count


def _is_undefined_table_error(exc: BaseException) -> bool:
    """Return whether an exception represents PostgreSQL SQLSTATE 42P01 (undefined_table)."""
    args = getattr(exc, "args", ())
    if args and isinstance(args[0], Mapping) and args[0].get("C") == _UNDEFINED_TABLE_SQLSTATE:
        return True
    if getattr(exc, "sqlstate", None) == _UNDEFINED_TABLE_SQLSTATE:
        return True
    message = str(exc)
    lowered = message.lower()
    return _UNDEFINED_TABLE_SQLSTATE in message and "relation " in lowered and "does not exist" in lowered


def _rollback_if_owned(conn: Any, owned: bool) -> None:
    """Roll back a failed owned transaction when autocommit is disabled."""
    if owned and not getattr(conn, "autocommit", False):
        conn.rollback()


@contextlib.contextmanager
def _undefined_table_savepoint(cur: Any, conn: Any, *, owned: bool) -> "Iterator[None]":
    """Guard 42P01-handled statements with a savepoint on borrowed active transactions.

    Args:
        cur: Active pg8000 cursor instance.
        conn: Active pg8000 connection instance.
        owned: Whether the store owns the connection lifecycle.

    Yields:
        Control to the 42P01-guarded database operation.
    """
    use_savepoint = (
        not owned and not getattr(conn, "autocommit", False) and bool(getattr(conn, "_in_transaction", False))
    )
    if use_savepoint:
        cur.execute(f"SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
    try:
        yield
    except Pg8000Error as exc:
        if _is_undefined_table_error(exc):
            if use_savepoint:
                cur.execute(f"ROLLBACK TO SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
                cur.execute(f"RELEASE SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
            else:
                _rollback_if_owned(conn, owned)
        raise
    else:
        if use_savepoint:
            cur.execute(f"RELEASE SAVEPOINT {_LITESTAR_SAVEPOINT_NAME}")
