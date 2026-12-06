"""Pg8000 ADK store for Google Agent Development Kit session and event storage."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn, cast

from sqlspec.adapters.pg8000.adk._memory import Pg8000ADKMemoryStore
from sqlspec.adapters.pg8000.adk._sql import (
    Pg8000ADKConfig,
    adk_config_from,
    app_states_table_ddl,
    atomic_write,
    decode_json_state,
    decode_postgres_vector,
    encode_jsonb,
    events_query,
    events_table_ddl,
    format_ddl_identifier,
    format_dml_identifier,
    is_undefined_table_error,
    metadata_table_ddl,
    postgres_event_index_statements,
    postgres_session_index_statements,
    rollback_if_needed,
    scoped_state_queries,
    session_list_query,
    sessions_table_ddl,
    user_states_table_ddl,
)
from sqlspec.extensions.adk import BaseSyncADKStore, StoredEvent, StoredSession, normalize_session_list_options
from sqlspec.extensions.adk.converters import merge_scoped_state
from sqlspec.extensions.adk.store import adk_primary_read_scope
from sqlspec.utils.text import quote_identifier

if TYPE_CHECKING:
    import datetime as dt

    from sqlspec.adapters.pg8000.config import Pg8000Config
    from sqlspec.extensions.adk import SessionOrderBy

__all__ = ("Pg8000ADKConfig", "Pg8000ADKMemoryStore", "Pg8000ADKStore", "decode_postgres_vector")


class Pg8000ADKStore(BaseSyncADKStore["Pg8000Config"]):
    """PostgreSQL synchronous ADK session and event store backed by pg8000.

    Implements session state persistence, full-fidelity JSONB event storage,
    atomic scoped-state merges, retention deletes, and schema reconciliation
    for PostgreSQL via the synchronous ``pg8000`` driver.
    """

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pg8000"
    _max_table_name_parts: ClassVar[int] = 2

    def __init__(self, config: "Pg8000Config", *, read_config: "Pg8000Config | None" = None) -> None:
        """Initialize the pg8000 ADK session store.

        Args:
            config: Pg8000 database configuration.
            read_config: Optional compatible configuration for pure reads.
        """
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create ADK session, event, scoped-state, and metadata tables if they do not exist."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return

        with self._config.provide_session() as driver:
            driver.execute_script(self._sessions_table_ddl())
            driver.execute_script(self._events_table_ddl())
            driver.execute_script(self._app_states_table_ddl())
            driver.execute_script(self._user_states_table_ddl())
            driver.execute_script(self._metadata_table_ddl())
            driver.commit()

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Ensure session and event companion indexes exist on the migration driver without committing.

        Args:
            driver: Active synchronous pg8000 migration driver.
        """
        adk_config = adk_config_from(self._config)
        for statement in (
            *postgres_session_index_statements(self._session_table),
            *postgres_event_index_statements(adk_config, self._events_table),
        ):
            driver.execute_script(statement)

    def create_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: "dict[str, Any]",
        owner_id: "Any | None" = None,
        *,
        app_state_delta: "dict[str, Any] | None" = None,
        user_state_delta: "dict[str, Any] | None" = None,
    ) -> StoredSession:
        """Create a new session and atomically apply optional scoped state deltas.

        Args:
            session_id: Unique session identifier.
            app_name: Application namespace.
            user_id: User identifier.
            state: Initial session-scoped state dictionary.
            owner_id: Optional owner identifier when ``owner_id_column`` is configured.
            app_state_delta: Optional app-scoped state updates to merge atomically.
            user_state_delta: Optional user-scoped state updates to merge atomically.

        Returns:
            Persisted ``StoredSession`` record with merged scoped state.

        Raises:
            RuntimeError: If the fallback primary read cannot locate the created session.
        """
        table_sql = format_dml_identifier(self._session_table)
        params: tuple[Any, ...]
        if self._owner_id_column_name:
            owner_col_sql = quote_identifier(self._owner_id_column_name)
            query = f"""
            INSERT INTO {table_sql} (id, app_name, user_id, {owner_col_sql}, state, create_time, update_time)
            VALUES (%s, %s, %s, %s, %s::jsonb, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            RETURNING id, app_name, user_id, state, create_time, update_time
            """
            params = (session_id, app_name, user_id, owner_id, encode_jsonb(state))
        else:
            query = f"""
            INSERT INTO {table_sql} (id, app_name, user_id, state, create_time, update_time)
            VALUES (%s, %s, %s, %s::jsonb, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            RETURNING id, app_name, user_id, state, create_time, update_time
            """
            params = (session_id, app_name, user_id, encode_jsonb(state))

        row: Any = None
        resolved_app: dict[str, Any] | None = None
        resolved_user: dict[str, Any] | None = None
        with self._config.provide_connection() as conn, atomic_write(conn):
            cur = conn.cursor()
            try:
                row, resolved_app, resolved_user = self._execute_create_session(
                    cur, query, params, app_name, user_id, app_state_delta, user_state_delta
                )
            finally:
                cur.close()

        if row is not None:
            session = _decode_session_row(row)
            session["state"] = merge_scoped_state(session["state"], resolved_app, resolved_user)
            return session

        with adk_primary_read_scope():
            result = self.get_session(app_name, user_id, session_id)
        if result is None:
            msg = "Failed to fetch created session"
            raise RuntimeError(msg)
        result["state"] = merge_scoped_state(decode_json_state(result["state"]), resolved_app, resolved_user)
        return result

    def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: "int | dt.timedelta | None" = None
    ) -> "StoredSession | None":
        """Fetch a session by identity, optionally touching ``update_time``.

        Args:
            app_name: Application namespace.
            user_id: User identifier.
            session_id: Session identifier.
            renew_for: Positive duration requesting an ``update_time`` renewal on primary.

        Returns:
            Matching ``StoredSession`` record, or ``None`` if absent or the table does not exist.
        """
        table_sql = format_dml_identifier(self._session_table)
        should_touch = self._is_renewal_requested(renew_for)
        if should_touch:
            query = f"""
            UPDATE {table_sql}
            SET update_time = CURRENT_TIMESTAMP
            WHERE app_name = %s AND user_id = %s AND id = %s
            RETURNING id, app_name, user_id, state, create_time, update_time
            """
        else:
            query = f"""
            SELECT id, app_name, user_id, state, create_time, update_time
            FROM {table_sql}
            WHERE app_name = %s AND user_id = %s AND id = %s
            """
        params = (app_name, user_id, session_id)

        with self._provide_replica_connection(primary=renew_for is not None) as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, params)
                row = cur.fetchone()
                if should_touch and not getattr(conn, "autocommit", False):
                    conn.commit()
            except Exception as exc:
                rollback_if_needed(conn)
                if is_undefined_table_error(exc):
                    return None
                raise
            finally:
                cur.close()

        if row is None:
            return None

        return _decode_session_row(row)

    def update_session_state(self, app_name: str, user_id: str, session_id: str, state: "dict[str, Any]") -> None:
        """Replace session state and refresh ``update_time``.

        Args:
            app_name: Application namespace.
            user_id: User identifier.
            session_id: Session identifier.
            state: New session-scoped state dictionary.
        """
        table_sql = format_dml_identifier(self._session_table)
        query = f"""
        UPDATE {table_sql}
        SET state = %s::jsonb, update_time = CURRENT_TIMESTAMP
        WHERE app_name = %s AND user_id = %s AND id = %s
        """

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (encode_jsonb(state), app_name, user_id, session_id))
                if not getattr(conn, "autocommit", False):
                    conn.commit()
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()

    def list_sessions(
        self,
        app_name: str,
        user_id: "str | None" = None,
        *,
        order_by: "SessionOrderBy" = "update_time",
        descending: bool = True,
        limit: "int | None" = None,
        offset: "int | None" = None,
    ) -> "list[StoredSession]":
        """List sessions for an application, optionally filtered by user and paginated.

        Args:
            app_name: Application namespace.
            user_id: Optional user identifier filter.
            order_by: Timestamp column to sort on.
            descending: Sort direction applied to the timestamp column and ``id`` tie-break.
            limit: Maximum number of sessions to return (``0`` short-circuits).
            offset: Number of leading rows to skip.

        Returns:
            Matching ``StoredSession`` records, or an empty list when the table does not exist.
        """
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return []

        query, params = session_list_query(
            self._session_table, app_name, user_id, column, direction, page_limit, page_offset
        )

        with self._provide_replica_connection(primary=False) as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, params)
                rows = cur.fetchall()
            except Exception as exc:
                rollback_if_needed(conn)
                if is_undefined_table_error(exc):
                    return []
                raise
            finally:
                cur.close()

        return [_decode_session_row(row) for row in rows]

    def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete a session and cascade-delete its events.

        Args:
            app_name: Application namespace.
            user_id: User identifier.
            session_id: Session identifier.
        """
        table_sql = format_dml_identifier(self._session_table)
        query = f"DELETE FROM {table_sql} WHERE app_name = %s AND user_id = %s AND id = %s"

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (app_name, user_id, session_id))
                if not getattr(conn, "autocommit", False):
                    conn.commit()
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()

    def append_event(self, event_record: StoredEvent) -> None:
        """Append an event to an existing session.

        Args:
            event_record: Event payload to store.

        Raises:
            ValueError: If the target session does not exist.
        """
        session_id = event_record["session_id"]
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        events_sql = format_dml_identifier(self._events_table)
        session_sql = format_dml_identifier(self._session_table)
        query = f"""
        INSERT INTO {events_sql} (
            id, app_name, user_id, session_id, invocation_id, timestamp, event_data
        )
        SELECT %s, %s, %s, %s, %s, %s, %s::jsonb
        WHERE EXISTS (
            SELECT 1 FROM {session_sql}
            WHERE id = %s AND app_name = %s AND user_id = %s
        )
        """
        params = (
            event_record["id"],
            app_name,
            user_id,
            session_id,
            event_record["invocation_id"],
            event_record["timestamp"],
            encode_jsonb(event_record["event_data"]),
            session_id,
            app_name,
            user_id,
        )

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, params)
                if not cur.rowcount or cur.rowcount <= 0:
                    _raise_session_not_found(session_id, app_name, user_id)
                if not getattr(conn, "autocommit", False):
                    conn.commit()
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()

    def append_event_and_update_state(
        self,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        *,
        app_state_delta: "dict[str, Any] | None" = None,
        user_state_delta: "dict[str, Any] | None" = None,
    ) -> StoredSession:
        """Atomically append an event and update session plus optional scoped deltas.

        Args:
            event_record: Event payload to persist.
            app_name: Target application namespace.
            user_id: Target user identifier.
            session_id: Target session identifier.
            state: Updated session state dictionary.
            app_state_delta: Optional app-scoped state updates to merge atomically.
            user_state_delta: Optional user-scoped state updates to merge atomically.

        Returns:
            Updated ``StoredSession`` record with merged scoped state.

        Raises:
            ValueError: If ``event_record`` scope mismatches or the target session is missing.
        """
        if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
            app_name,
            user_id,
            session_id,
        ):
            msg = "event_record scope does not match target session arguments."
            raise ValueError(msg)

        events_sql = format_dml_identifier(self._events_table)
        session_sql = format_dml_identifier(self._session_table)
        insert_query = f"""
        INSERT INTO {events_sql} (
            id, app_name, user_id, session_id, invocation_id, timestamp, event_data
        ) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
        """
        update_query = f"""
        UPDATE {session_sql}
        SET state = %s::jsonb, update_time = CURRENT_TIMESTAMP
        WHERE app_name = %s AND user_id = %s AND id = %s
        RETURNING id, app_name, user_id, state, create_time, update_time
        """
        event_data_json = encode_jsonb(event_record["event_data"])

        with self._config.provide_connection() as conn, atomic_write(conn):
            cur = conn.cursor()
            try:
                row, merged_app, merged_user = self._execute_append_event_and_update_state(
                    cur,
                    update_query,
                    insert_query,
                    event_record,
                    app_name,
                    user_id,
                    session_id,
                    state,
                    event_data_json,
                    app_state_delta,
                    user_state_delta,
                )
            finally:
                cur.close()

        session = _decode_session_row(row)
        session["state"] = merge_scoped_state(session["state"], merged_app, merged_user)
        return session

    def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: "dt.datetime | None" = None,
        limit: "int | None" = None,
    ) -> "list[StoredEvent]":
        """Get events for a session ordered chronologically.

        Args:
            app_name: Application namespace.
            user_id: User identifier.
            session_id: Session identifier.
            after_timestamp: Optional lower bound on event timestamp.
            limit: Optional maximum number of most recent events to return.

        Returns:
            Chronologically ordered ``StoredEvent`` records, or an empty list if the table does not exist.
        """
        if limit == 0:
            return []

        query, params = events_query(
            self._events_table, self._session_table, app_name, user_id, session_id, after_timestamp, limit
        )

        with self._provide_replica_connection(primary=False) as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, params)
                rows = cur.fetchall()
            except Exception as exc:
                rollback_if_needed(conn)
                if is_undefined_table_error(exc):
                    return []
                raise
            finally:
                cur.close()

        if limit is not None:
            rows = list(reversed(rows))

        return [_decode_event_row(row) for row in rows]

    def delete_expired_events(self, before: "dt.datetime", app_name: "str | None" = None) -> int:
        """Delete events older than ``before``, optionally scoped to one application."""
        return self._delete_before(self._events_table, "timestamp", before, app_name)

    def delete_idle_sessions(self, updated_before: "dt.datetime", app_name: "str | None" = None) -> int:
        """Delete sessions whose ``update_time`` predates ``updated_before``."""
        return self._delete_before(self._session_table, "update_time", updated_before, app_name)

    def delete_idle_user_states(self, updated_before: "dt.datetime", app_name: "str | None" = None) -> int:
        """Delete user-scoped state rows whose ``update_time`` predates ``updated_before``."""
        return self._delete_before(self._user_state_table, "update_time", updated_before, app_name)

    def get_app_state(self, app_name: str) -> "dict[str, Any] | None":
        """Return app-scoped state for an application, or ``None`` if absent."""
        table_sql = format_dml_identifier(self._app_state_table)
        query = f"SELECT state FROM {table_sql} WHERE app_name = %s"

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (app_name,))
                row = cur.fetchone()
            except Exception as exc:
                rollback_if_needed(conn)
                if is_undefined_table_error(exc):
                    return None
                raise
            finally:
                cur.close()

        return decode_json_state(_extract_single_column(row, "state")) if row is not None else None

    def get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any] | None":
        """Return user-scoped state for an application user, or ``None`` if absent."""
        table_sql = format_dml_identifier(self._user_state_table)
        query = f"SELECT state FROM {table_sql} WHERE app_name = %s AND user_id = %s"

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (app_name, user_id))
                row = cur.fetchone()
            except Exception as exc:
                rollback_if_needed(conn)
                if is_undefined_table_error(exc):
                    return None
                raise
            finally:
                cur.close()

        return decode_json_state(_extract_single_column(row, "state")) if row is not None else None

    def upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        """Insert or replace app-scoped state for an application."""
        table_sql = format_dml_identifier(self._app_state_table)
        query = f"""
        INSERT INTO {table_sql} (app_name, state, update_time)
        VALUES (%s, %s::jsonb, CURRENT_TIMESTAMP)
        ON CONFLICT (app_name) DO UPDATE SET
            state = EXCLUDED.state,
            update_time = CURRENT_TIMESTAMP
        """

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (app_name, encode_jsonb(state)))
                if not getattr(conn, "autocommit", False):
                    conn.commit()
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()

    def upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        """Insert or replace user-scoped state for an application user."""
        table_sql = format_dml_identifier(self._user_state_table)
        query = f"""
        INSERT INTO {table_sql} (app_name, user_id, state, update_time)
        VALUES (%s, %s, %s::jsonb, CURRENT_TIMESTAMP)
        ON CONFLICT (app_name, user_id) DO UPDATE SET
            state = EXCLUDED.state,
            update_time = CURRENT_TIMESTAMP
        """

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (app_name, user_id, encode_jsonb(state)))
                if not getattr(conn, "autocommit", False):
                    conn.commit()
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()

    def get_metadata(self, key: str) -> "str | None":
        """Return a value from the ADK internal metadata table, or ``None`` if absent."""
        table_sql = format_dml_identifier(self._metadata_table)
        query = f"SELECT value FROM {table_sql} WHERE key = %s"

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (key,))
                row = cur.fetchone()
            except Exception as exc:
                rollback_if_needed(conn)
                if is_undefined_table_error(exc):
                    return None
                raise
            finally:
                cur.close()

        return cast("str | None", _extract_single_column(row, "value")) if row is not None else None

    def set_metadata(self, key: str, value: str) -> None:
        """Insert or update a value in the ADK internal metadata table."""
        table_sql = format_dml_identifier(self._metadata_table)
        query = f"""
        INSERT INTO {table_sql} (key, value)
        VALUES (%s, %s)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, (key, value))
                if not getattr(conn, "autocommit", False):
                    conn.commit()
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()

    def _delete_before(self, table: str, column: str, cutoff: "dt.datetime", app_name: "str | None") -> int:
        table_sql = format_dml_identifier(table)
        column_sql = "timestamp" if column == "timestamp" else "update_time"
        if app_name is not None:
            query = f"DELETE FROM {table_sql} WHERE {column_sql} < %s AND app_name = %s"
            params: tuple[Any, ...] = (cutoff, app_name)
        else:
            query = f"DELETE FROM {table_sql} WHERE {column_sql} < %s"
            params = (cutoff,)

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(query, params)
                if not getattr(conn, "autocommit", False):
                    conn.commit()
                deleted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            except Exception as exc:
                rollback_if_needed(conn)
                if is_undefined_table_error(exc):
                    return 0
                raise
            finally:
                cur.close()
        return deleted

    def _execute_create_session(
        self,
        cur: Any,
        insert_query: str,
        insert_params: "tuple[Any, ...]",
        app_name: str,
        user_id: str,
        app_state_delta: "dict[str, Any] | None",
        user_state_delta: "dict[str, Any] | None",
    ) -> "tuple[Any, dict[str, Any] | None, dict[str, Any] | None]":
        cur.execute(insert_query, insert_params)
        row = cur.fetchone() if hasattr(cur, "fetchone") else None
        resolved_app = (
            self._apply_app_state_delta(cur, app_name, app_state_delta)
            if app_state_delta
            else self._select_state(cur, table=self._app_state_table, key_columns=("app_name",), key_values=(app_name,))
        )
        resolved_user = (
            self._apply_user_state_delta(cur, app_name, user_id, user_state_delta)
            if user_state_delta
            else self._select_state(
                cur, table=self._user_state_table, key_columns=("app_name", "user_id"), key_values=(app_name, user_id)
            )
        )
        return row, resolved_app, resolved_user

    def _execute_append_event_and_update_state(
        self,
        cur: Any,
        update_query: str,
        insert_query: str,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        event_data_json: "str | None",
        app_state_delta: "dict[str, Any] | None",
        user_state_delta: "dict[str, Any] | None",
    ) -> "tuple[Any, dict[str, Any] | None, dict[str, Any] | None]":
        cur.execute(update_query, (encode_jsonb(state), app_name, user_id, session_id))
        row = cur.fetchone()
        if row is None:
            _raise_missing_session(session_id)
        cur.execute(
            insert_query,
            (
                event_record["id"],
                event_record["app_name"],
                event_record["user_id"],
                event_record["session_id"],
                event_record["invocation_id"],
                event_record["timestamp"],
                event_data_json,
            ),
        )
        merged_app = self._apply_app_state_delta(cur, app_name, app_state_delta) if app_state_delta else None
        merged_user = (
            self._apply_user_state_delta(cur, app_name, user_id, user_state_delta) if user_state_delta else None
        )
        return row, merged_app, merged_user

    def _select_state(
        self, cur: Any, *, table: str, key_columns: "tuple[str, ...]", key_values: "tuple[Any, ...]"
    ) -> "dict[str, Any] | None":
        select_query, _, _, _ = scoped_state_queries(table, key_columns)
        cur.execute(select_query, key_values)
        row = cur.fetchone() if hasattr(cur, "fetchone") else None
        if row is None:
            return None
        return decode_json_state(_extract_single_column(row, "state"))

    def _apply_app_state_delta(self, cur: Any, app_name: str, delta: "dict[str, Any]") -> "dict[str, Any]":
        return self._apply_state_delta(
            cur, table=self._app_state_table, key_columns=("app_name",), key_values=(app_name,), delta=delta
        )

    def _apply_user_state_delta(
        self, cur: Any, app_name: str, user_id: str, delta: "dict[str, Any]"
    ) -> "dict[str, Any]":
        return self._apply_state_delta(
            cur,
            table=self._user_state_table,
            key_columns=("app_name", "user_id"),
            key_values=(app_name, user_id),
            delta=delta,
        )

    def _apply_state_delta(
        self,
        cur: Any,
        *,
        table: str,
        key_columns: "tuple[str, ...]",
        key_values: "tuple[Any, ...]",
        delta: "dict[str, Any]",
    ) -> "dict[str, Any]":
        _, ensure_query, lock_query, update_query = scoped_state_queries(table, key_columns)
        cur.execute(ensure_query, (*key_values, encode_jsonb({})))
        cur.execute(lock_query, key_values)
        row = cur.fetchone() if hasattr(cur, "fetchone") else None
        existing = decode_json_state(_extract_single_column(row, "state")) if row is not None else {}
        merged = dict(existing)
        merged.update(delta)
        cur.execute(update_query, (encode_jsonb(merged), *key_values))
        return merged

    def _sessions_table_ddl(self) -> str:
        return sessions_table_ddl(self._session_table, self._owner_id_column_ddl, adk_config_from(self._config))

    def _events_table_ddl(self) -> str:
        return events_table_ddl(self._events_table, self._session_table, adk_config_from(self._config))

    def _app_states_table_ddl(self) -> str:
        return app_states_table_ddl(self._app_state_table, adk_config_from(self._config))

    def _user_states_table_ddl(self) -> str:
        return user_states_table_ddl(self._user_state_table, adk_config_from(self._config))

    def _metadata_table_ddl(self) -> str:
        return metadata_table_ddl(self._metadata_table)

    def _drop_app_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {format_ddl_identifier(self._app_state_table)}"

    def _drop_user_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {format_ddl_identifier(self._user_state_table)}"

    def _drop_metadata_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {format_ddl_identifier(self._metadata_table)}"

    def _drop_tables_sql(self) -> "list[str]":
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            f"DROP TABLE IF EXISTS {format_ddl_identifier(self._events_table)}",
            f"DROP TABLE IF EXISTS {format_ddl_identifier(self._session_table)}",
        ]


def _decode_session_row(row: Any) -> StoredSession:
    if isinstance(row, Mapping):
        return StoredSession(
            id=row["id"],
            app_name=row["app_name"],
            user_id=row["user_id"],
            state=decode_json_state(row["state"]),
            create_time=row["create_time"],
            update_time=row["update_time"],
        )
    return StoredSession(
        id=row[0],
        app_name=row[1],
        user_id=row[2],
        state=decode_json_state(row[3]),
        create_time=row[4],
        update_time=row[5],
    )


def _decode_event_row(row: Any) -> StoredEvent:
    if isinstance(row, Mapping):
        raw_event_data = row["event_data"]
        event_data = decode_json_state(raw_event_data) if isinstance(raw_event_data, str) else raw_event_data
        return StoredEvent(
            id=row["id"],
            session_id=row["session_id"],
            invocation_id=row["invocation_id"],
            timestamp=row["timestamp"],
            event_data=event_data,
            app_name=row["app_name"],
            user_id=row["user_id"],
        )
    raw_event_data = row[4]
    event_data = decode_json_state(raw_event_data) if isinstance(raw_event_data, str) else raw_event_data
    return StoredEvent(
        id=row[0],
        session_id=row[1],
        invocation_id=row[2],
        timestamp=row[3],
        event_data=event_data,
        app_name=row[5],
        user_id=row[6],
    )


def _extract_single_column(row: Any, key: str) -> Any:
    if isinstance(row, Mapping):
        return row[key]
    return row[0]


def _raise_session_not_found(session_id: str, app_name: str, user_id: str) -> NoReturn:
    msg = f"Session {session_id} not found for app={app_name!r}, user={user_id!r}"
    raise ValueError(msg)


def _raise_missing_session(session_id: str) -> NoReturn:
    msg = f"Session {session_id} not found during append_event_and_update_state."
    raise ValueError(msg)
