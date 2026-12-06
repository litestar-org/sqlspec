"""Psycopg ADK store for Google Agent Development Kit session/event storage."""

import re
import struct
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, NoReturn, NotRequired, cast

from sqlspec.adapters.psycopg._typing import PsycopgJsonb as Jsonb
from sqlspec.adapters.psycopg._typing import psycopg_dict_row as dict_row
from sqlspec.adapters.psycopg._typing import psycopg_errors as errors
from sqlspec.adapters.psycopg._typing import psycopg_sql as pg_sql
from sqlspec.adapters.psycopg.core import build_postgres_storage_params_sql
from sqlspec.adapters.psycopg.type_converter import register_pgvector_async, register_pgvector_sync
from sqlspec.config import ADKConfig
from sqlspec.core.config_runtime import is_postgres_extension_active, resolve_postgres_extension_state
from sqlspec.core.statement import StatementConfig
from sqlspec.exceptions import ImproperConfigurationError, MigrationError, SQLSpecError
from sqlspec.extensions.adk import (
    BaseAsyncADKStore,
    BaseSyncADKStore,
    StoredEvent,
    StoredSession,
    normalize_session_list_options,
)
from sqlspec.extensions.adk.converters import merge_scoped_state
from sqlspec.extensions.adk.memory.store import BaseAsyncADKMemoryStore, BaseSyncADKMemoryStore
from sqlspec.extensions.adk.store import adk_primary_read_scope
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers import from_json
from sqlspec.utils.text import quote_identifier, split_qualified_identifier

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime, timedelta

    from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig
    from sqlspec.extensions.adk import SessionOrderBy, StoredMemory


__all__ = (
    "PsycopgADKConfig",
    "PsycopgAsyncADKMemoryStore",
    "PsycopgAsyncADKStore",
    "PsycopgSyncADKMemoryStore",
    "PsycopgSyncADKStore",
    "decode_postgres_vector",
)

logger = get_logger("sqlspec.adapters.psycopg.adk.store")
_SIMPLE_LOWER_IDENTIFIER: Final[re.Pattern[str]] = re.compile(r"\A[a-z_][a-z0-9_]*\Z")


_ADK_SESSIONS_TABLE_DDL_TEMPLATE = ",\n            {0}"

_ADK_SESSIONS_TABLE_DDL_TEMPLATE_2 = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            id VARCHAR(128) PRIMARY KEY,\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL{1},\n"
    "            state JSONB NOT NULL DEFAULT '{{}}'::jsonb,\n"
    "            create_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
    "        ){2};\n"
    "\n"
    "        {3}\n"
    "        "
)

_ADK_EVENTS_TABLE_DDL_TEMPLATE = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            id VARCHAR(128) PRIMARY KEY,\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL,\n"
    "            session_id VARCHAR(128) NOT NULL,\n"
    "            invocation_id VARCHAR(256),\n"
    "            timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            event_data JSONB NOT NULL{1},\n"
    "            FOREIGN KEY (session_id) REFERENCES {2}(id) ON DELETE CASCADE\n"
    "        ){3};\n"
    "\n"
    "        {4}\n"
    "        "
)

_ADK_APP_STATES_TABLE_DDL_TEMPLATE = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            app_name VARCHAR(128) PRIMARY KEY,\n"
    "            state JSONB NOT NULL DEFAULT '{{}}'::jsonb,\n"
    "            update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
    "        ){1};\n"
    "        "
)

_ADK_USER_STATES_TABLE_DDL_TEMPLATE = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL,\n"
    "            state JSONB NOT NULL DEFAULT '{{}}'::jsonb,\n"
    "            update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            PRIMARY KEY (app_name, user_id)\n"
    "        ){1};\n"
    "        "
)

_ADK_METADATA_TABLE_DDL_TEMPLATE = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            key VARCHAR(128) PRIMARY KEY,\n"
    "            value VARCHAR(512) NOT NULL\n"
    "        );\n"
    "        "
)


_ADK_MEMORY_TABLE_DDL_TEMPLATE_2 = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            id VARCHAR(128) PRIMARY KEY,\n"
    "            session_id VARCHAR(128) NOT NULL,\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL,\n"
    "            scope VARCHAR(16) NOT NULL DEFAULT 'user',\n"
    "            event_id VARCHAR(128) NOT NULL,\n"
    "            author VARCHAR(256){1},\n"
    "            timestamp TIMESTAMPTZ NOT NULL,\n"
    "            embedding VECTOR({2}),\n"
    "            content_json JSONB NOT NULL,\n"
    "            content_text TEXT NOT NULL,\n"
    "            metadata_json JSONB,\n"
    "            inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            UNIQUE (app_name, user_id, event_id)\n"
    "        );\n"
    "\n"
    "        {3}\n"
    "        "
)


class PsycopgADKConfig(ADKConfig):
    """Psycopg-specific ADK extension settings.

    Use these keys inside ``extension_config["adk"]`` with the psycopg ADK stores.
    """

    enable_event_generated_columns: NotRequired[bool]
    """Create PostgreSQL generated columns and indexes for common ADK event JSON paths."""

    enable_covering_indexes: NotRequired[bool]
    """Add PostgreSQL INCLUDE columns to ADK event replay indexes."""

    fillfactor: NotRequired[int]
    """Table fillfactor. Defaults to 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Optional event-table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Optional event-table autovacuum analyze scale factor."""

    vector_index_type: NotRequired[Literal["hnsw", "ivfflat", "scann"]]
    """Vector index algorithm for memory embeddings ('hnsw', 'ivfflat', 'scann'). Default: 'hnsw'."""

    vector_dimensions: NotRequired[int]
    """Dimensionality of embedding vectors (e.g. 768 for gemini-embedding-001 with MRL). Default: 768."""

    enable_bm25: NotRequired[bool]
    """Enable native BM25 full-text indexing. Requires the pg_textsearch extension. Default: False."""

    scann_num_leaves: NotRequired[int]
    """Number of partition leaves (clusters) for ScaNN tree quantization. Default: 100."""

    scann_quantizer: NotRequired[str]
    """Quantization method for ScaNN index ('SQ8', 'FP32'). Default: 'SQ8'."""


class PsycopgAsyncADKStore(BaseAsyncADKStore["PsycopgAsyncConfig"]):
    """PostgreSQL ADK store using Psycopg3 async driver.

    Implements session and event storage for Google Agent Development Kit
    using PostgreSQL via psycopg3 with native async/await support.
    Events are stored as a single JSONB blob (``event_data``) alongside
    indexed scalar columns for efficient querying.

    Provides:
        - Session state management with JSONB storage
        - Full-fidelity event storage via ``event_data`` JSONB column
        - Atomic ``append_event_and_update_state`` for durable session mutations
        - Microsecond-precision timestamps with TIMESTAMPTZ
        - Foreign key constraints with cascade delete
        - GIN indexes for JSONB queries
        - HOT updates with FILLFACTOR 80

    Args:
        config: PsycopgAsyncConfig with extension_config["adk"] settings.
    """

    __slots__ = ()

    _max_table_name_parts = 2

    def __init__(self, config: "PsycopgAsyncConfig", *, read_config: "PsycopgAsyncConfig | None" = None) -> None:
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return

        async with self._config.provide_session() as driver:
            await driver.execute_script(await self._sessions_table_ddl())
            await driver.execute_script(await self._events_table_ddl())
            await driver.execute_script(await self._app_states_table_ddl())
            await driver.execute_script(await self._user_states_table_ddl())
            await driver.execute_script(await self._metadata_table_ddl())
            await driver.commit()

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Ensure session and event companion indexes exist on the migration driver."""
        adk_config = _adk_config(self._config)
        for statement in (
            *_postgres_session_index_statements(self._session_table),
            *_postgres_event_index_statements(adk_config, self._events_table),
        ):
            await driver.execute_script(statement)

    async def create_session(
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
        """Create a new session and atomically apply optional scoped state deltas."""
        params: tuple[Any, ...]
        if self._owner_id_column_name:
            query = pg_sql.SQL("""
            INSERT INTO {table} (id, app_name, user_id, {owner_id_col}, state, create_time, update_time)
            VALUES (%s, %s, %s, %s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            RETURNING id, app_name, user_id, state, create_time, update_time
            """).format(
                table=_build_table_identifier(self._session_table),
                owner_id_col=pg_sql.Identifier(self._owner_id_column_name),
            )
            params = (session_id, app_name, user_id, owner_id, Jsonb(state))
        else:
            query = pg_sql.SQL("""
            INSERT INTO {table} (id, app_name, user_id, state, create_time, update_time)
            VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            RETURNING id, app_name, user_id, state, create_time, update_time
            """).format(table=_build_table_identifier(self._session_table))
            params = (session_id, app_name, user_id, Jsonb(state))

        row: dict[str, Any] | None = None
        resolved_app: dict[str, Any] | None = None
        resolved_user: dict[str, Any] | None = None
        async with self._config.provide_connection() as conn:
            tx_factory = getattr(conn, "transaction", None)
            if callable(tx_factory) and getattr(conn, "autocommit", False):
                tx_ctx: Any = tx_factory()
                async with tx_ctx, conn.cursor(row_factory=dict_row) as cur:
                    row, resolved_app, resolved_user = await self._execute_create_session(
                        cur, query, params, app_name, user_id, app_state_delta, user_state_delta
                    )
            else:
                async with conn.cursor(row_factory=dict_row) as cur:
                    try:
                        row, resolved_app, resolved_user = await self._execute_create_session(
                            cur, query, params, app_name, user_id, app_state_delta, user_state_delta
                        )
                    except Exception:
                        rollback: Any = getattr(conn, "rollback", None)
                        if rollback is not None:
                            await rollback()
                        raise
                    await conn.commit()

        if row is not None:
            persisted_state = _decode_json_state(row["state"])
            merged_state = merge_scoped_state(persisted_state, resolved_app, resolved_user)
            return StoredSession(
                id=row["id"],
                app_name=row["app_name"],
                user_id=row["user_id"],
                state=merged_state,
                create_time=row["create_time"],
                update_time=row["update_time"],
            )

        with adk_primary_read_scope():
            result = await self.get_session(app_name, user_id, session_id)
        if result is None:
            msg = "Failed to fetch created session"
            raise RuntimeError(msg)
        result["state"] = merge_scoped_state(_decode_json_state(result["state"]), resolved_app, resolved_user)
        return result

    async def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: "int | timedelta | None" = None
    ) -> "StoredSession | None":
        should_touch = self._is_renewal_requested(renew_for)
        if should_touch:
            query = pg_sql.SQL("""
            UPDATE {table}
            SET update_time = CURRENT_TIMESTAMP
            WHERE app_name = %s AND user_id = %s AND id = %s
            RETURNING id, app_name, user_id, state, create_time, update_time
            """).format(table=_build_table_identifier(self._session_table))
            params = (app_name, user_id, session_id)
        else:
            query = pg_sql.SQL("""
            SELECT id, app_name, user_id, state, create_time, update_time
            FROM {table}
            WHERE app_name = %s AND user_id = %s AND id = %s
            """).format(table=_build_table_identifier(self._session_table))
            params = (app_name, user_id, session_id)

        try:
            async with (
                self._provide_replica_connection(primary=renew_for is not None) as conn,
                conn.cursor(row_factory=dict_row) as cur,
            ):
                await cur.execute(query, params)
                row = await cur.fetchone()
                if should_touch:
                    await conn.commit()

                if row is None:
                    return None

                return StoredSession(
                    id=row["id"],
                    app_name=row["app_name"],
                    user_id=row["user_id"],
                    state=row["state"],
                    create_time=row["create_time"],
                    update_time=row["update_time"],
                )
        except errors.UndefinedTable:
            return None

    async def update_session_state(self, app_name: str, user_id: str, session_id: str, state: "dict[str, Any]") -> None:
        query = pg_sql.SQL("""
        UPDATE {table}
        SET state = %s, update_time = CURRENT_TIMESTAMP
        WHERE app_name = %s AND user_id = %s AND id = %s
        """).format(table=_build_table_identifier(self._session_table))

        async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, (Jsonb(state), app_name, user_id, session_id))
            await conn.commit()

    async def list_sessions(
        self,
        app_name: str,
        user_id: "str | None" = None,
        *,
        order_by: "SessionOrderBy" = "update_time",
        descending: bool = True,
        limit: "int | None" = None,
        offset: "int | None" = None,
    ) -> "list[StoredSession]":
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return []

        query, params = _session_list_query(
            self._session_table, app_name, user_id, column, direction, page_limit, page_offset
        )

        try:
            async with (
                self._provide_replica_connection(primary=False) as conn,
                conn.cursor(row_factory=dict_row) as cur,
            ):
                await cur.execute(query, params)
                rows = await cur.fetchall()

                return [
                    StoredSession(
                        id=row["id"],
                        app_name=row["app_name"],
                        user_id=row["user_id"],
                        state=row["state"],
                        create_time=row["create_time"],
                        update_time=row["update_time"],
                    )
                    for row in rows
                ]
        except errors.UndefinedTable:
            return []

    async def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        query = pg_sql.SQL("DELETE FROM {table} WHERE app_name = %s AND user_id = %s AND id = %s").format(
            table=_build_table_identifier(self._session_table)
        )

        async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, (app_name, user_id, session_id))
            await conn.commit()

    async def append_event(self, event_record: StoredEvent) -> None:
        session_id = event_record["session_id"]
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        query = pg_sql.SQL("""
        INSERT INTO {events_table} (
            id, app_name, user_id, session_id, invocation_id, timestamp, event_data
        )
        SELECT %s, %s, %s, %s, %s, %s, %s
        WHERE EXISTS (
            SELECT 1 FROM {session_table}
            WHERE id = %s AND app_name = %s AND user_id = %s
        )
        """).format(
            events_table=_build_table_identifier(self._events_table),
            session_table=_build_table_identifier(self._session_table),
        )

        event_data_value = event_record["event_data"]
        jsonb_value = Jsonb(event_data_value) if isinstance(event_data_value, dict) else event_data_value

        async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                query,
                (
                    event_record["id"],
                    app_name,
                    user_id,
                    session_id,
                    event_record["invocation_id"],
                    event_record["timestamp"],
                    jsonb_value,
                    session_id,
                    app_name,
                    user_id,
                ),
            )
            if not cur.rowcount or cur.rowcount <= 0:
                rollback: Any = getattr(conn, "rollback", None)
                if rollback is not None:
                    await rollback()
                msg = f"Session {session_id} not found for app={app_name!r}, user={user_id!r}"
                raise ValueError(msg)
            await conn.commit()

    async def append_event_and_update_state(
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
        """Atomically append an event and update session plus optional scoped deltas."""
        if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
            app_name,
            user_id,
            session_id,
        ):
            msg = "event_record scope does not match target session arguments."
            raise ValueError(msg)

        insert_query = pg_sql.SQL("""
        INSERT INTO {table} (
            id, app_name, user_id, session_id, invocation_id, timestamp, event_data
        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
        """).format(table=_build_table_identifier(self._events_table))

        update_query = pg_sql.SQL("""
        UPDATE {table}
        SET state = %s, update_time = CURRENT_TIMESTAMP
        WHERE app_name = %s AND user_id = %s AND id = %s
        RETURNING id, app_name, user_id, state, create_time, update_time
        """).format(table=_build_table_identifier(self._session_table))

        event_data_value = event_record["event_data"]
        jsonb_value = Jsonb(event_data_value) if isinstance(event_data_value, dict) else event_data_value

        async with self._config.provide_connection() as conn:
            tx_factory = getattr(conn, "transaction", None)
            if callable(tx_factory) and getattr(conn, "autocommit", False):
                tx_ctx: Any = tx_factory()
                async with tx_ctx, conn.cursor(row_factory=dict_row) as cur:
                    row, merged_app, merged_user = await self._execute_append_event_and_update_state(
                        cur,
                        update_query,
                        insert_query,
                        event_record,
                        app_name,
                        user_id,
                        session_id,
                        state,
                        jsonb_value,
                        app_state_delta,
                        user_state_delta,
                    )
            else:
                async with conn.cursor(row_factory=dict_row) as cur:
                    try:
                        row, merged_app, merged_user = await self._execute_append_event_and_update_state(
                            cur,
                            update_query,
                            insert_query,
                            event_record,
                            app_name,
                            user_id,
                            session_id,
                            state,
                            jsonb_value,
                            app_state_delta,
                            user_state_delta,
                        )
                    except Exception:
                        rollback: Any = getattr(conn, "rollback", None)
                        if rollback is not None:
                            await rollback()
                        raise
                    await conn.commit()

        persisted_state = _decode_json_state(row["state"])
        merged_state = merge_scoped_state(persisted_state, merged_app, merged_user)
        return StoredSession(
            id=row["id"],
            app_name=row["app_name"],
            user_id=row["user_id"],
            state=merged_state,
            create_time=row["create_time"],
            update_time=row["update_time"],
        )

    async def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: "datetime | None" = None,
        limit: "int | None" = None,
    ) -> "list[StoredEvent]":
        if limit == 0:
            return []

        where_clauses = [pg_sql.SQL("s.app_name = %s"), pg_sql.SQL("s.user_id = %s"), pg_sql.SQL("s.id = %s")]
        params: list[Any] = [app_name, user_id, session_id]

        if after_timestamp is not None:
            where_clauses.append(pg_sql.SQL("e.timestamp > %s"))
            params.append(after_timestamp)

        where_clause = pg_sql.SQL(" AND ").join(where_clauses)
        if limit is not None:
            order_clause = pg_sql.SQL("ORDER BY e.timestamp DESC, e.id DESC LIMIT %s")
            params.append(limit)
        else:
            order_clause = pg_sql.SQL("ORDER BY e.timestamp ASC, e.id ASC")

        query = pg_sql.SQL(
            """
        SELECT e.id, e.session_id, e.invocation_id, e.timestamp, e.event_data, s.app_name, s.user_id
        FROM {events_table} e
        JOIN {session_table} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id
        WHERE {where_clause}
        {order_clause}
        """
        ).format(
            events_table=_build_table_identifier(self._events_table),
            session_table=_build_table_identifier(self._session_table),
            where_clause=where_clause,
            order_clause=order_clause,
        )

        try:
            async with (
                self._provide_replica_connection(primary=False) as conn,
                conn.cursor(row_factory=dict_row) as cur,
            ):
                await cur.execute(query, tuple(params))
                rows = await cur.fetchall()

                if limit is not None:
                    rows = list(reversed(rows))

                return [
                    StoredEvent(
                        id=row["id"],
                        session_id=row["session_id"],
                        invocation_id=row["invocation_id"],
                        timestamp=row["timestamp"],
                        event_data=row["event_data"],
                        app_name=row["app_name"],
                        user_id=row["user_id"],
                    )
                    for row in rows
                ]
        except errors.UndefinedTable:
            return []

    async def delete_expired_events(self, before: "datetime", app_name: "str | None" = None) -> int:
        if app_name is not None:
            query = pg_sql.SQL("DELETE FROM {table} WHERE timestamp < %s AND app_name = %s").format(
                table=_build_table_identifier(self._events_table)
            )
            params: tuple[Any, ...] = (before, app_name)
        else:
            query = pg_sql.SQL("DELETE FROM {table} WHERE timestamp < %s").format(
                table=_build_table_identifier(self._events_table)
            )
            params = (before,)

        try:
            async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(query, params)
                await conn.commit()
                return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        except errors.UndefinedTable:
            return 0

    async def delete_idle_sessions(self, updated_before: "datetime", app_name: "str | None" = None) -> int:
        if app_name is not None:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s AND app_name = %s").format(
                table=_build_table_identifier(self._session_table)
            )
            params: tuple[Any, ...] = (updated_before, app_name)
        else:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s").format(
                table=_build_table_identifier(self._session_table)
            )
            params = (updated_before,)

        try:
            async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(query, params)
                await conn.commit()
                return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        except errors.UndefinedTable:
            return 0

    async def delete_idle_user_states(self, updated_before: "datetime", app_name: "str | None" = None) -> int:
        if app_name is not None:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s AND app_name = %s").format(
                table=_build_table_identifier(self._user_state_table)
            )
            params: tuple[Any, ...] = (updated_before, app_name)
        else:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s").format(
                table=_build_table_identifier(self._user_state_table)
            )
            params = (updated_before,)

        try:
            async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(query, params)
                await conn.commit()
                return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        except errors.UndefinedTable:
            return 0

    async def get_app_state(self, app_name: str) -> "dict[str, Any] | None":
        query = pg_sql.SQL("SELECT state FROM {table} WHERE app_name = %s").format(
            table=_build_table_identifier(self._app_state_table)
        )

        try:
            async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(query, (app_name,))
                row = await cur.fetchone()
                return row["state"] if row is not None else None
        except errors.UndefinedTable:
            return None

    async def get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any] | None":
        query = pg_sql.SQL("SELECT state FROM {table} WHERE app_name = %s AND user_id = %s").format(
            table=_build_table_identifier(self._user_state_table)
        )

        try:
            async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(query, (app_name, user_id))
                row = await cur.fetchone()
                return row["state"] if row is not None else None
        except errors.UndefinedTable:
            return None

    async def upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        query = pg_sql.SQL("""
        INSERT INTO {table} (app_name, state, update_time)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (app_name) DO UPDATE SET
            state = EXCLUDED.state,
            update_time = CURRENT_TIMESTAMP
        """).format(table=_build_table_identifier(self._app_state_table))

        async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, (app_name, Jsonb(state)))
            await conn.commit()

    async def upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        query = pg_sql.SQL("""
        INSERT INTO {table} (app_name, user_id, state, update_time)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (app_name, user_id) DO UPDATE SET
            state = EXCLUDED.state,
            update_time = CURRENT_TIMESTAMP
        """).format(table=_build_table_identifier(self._user_state_table))

        async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, (app_name, user_id, Jsonb(state)))
            await conn.commit()

    async def get_metadata(self, key: str) -> "str | None":
        query = pg_sql.SQL("SELECT value FROM {table} WHERE key = %s").format(
            table=_build_table_identifier(self._metadata_table)
        )

        try:
            async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(query, (key,))
                row = await cur.fetchone()
                return row["value"] if row is not None else None
        except errors.UndefinedTable:
            return None

    async def set_metadata(self, key: str, value: str) -> None:
        query = pg_sql.SQL("""
        INSERT INTO {table} (key, value)
        VALUES (%s, %s)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """).format(table=_build_table_identifier(self._metadata_table))

        async with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, (key, value))
            await conn.commit()

    async def _execute_create_session(
        self,
        cur: Any,
        insert_query: pg_sql.Composed,
        insert_params: "tuple[Any, ...]",
        app_name: str,
        user_id: str,
        app_state_delta: "dict[str, Any] | None",
        user_state_delta: "dict[str, Any] | None",
    ) -> "tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, Any] | None]":
        await cur.execute(insert_query, insert_params)
        row = await cur.fetchone() if hasattr(cur, "fetchone") else None
        resolved_app = (
            await self._apply_app_state_delta(cur, app_name, app_state_delta)
            if app_state_delta
            else await self._select_app_state(cur, app_name)
        )
        resolved_user = (
            await self._apply_user_state_delta(cur, app_name, user_id, user_state_delta)
            if user_state_delta
            else await self._select_user_state(cur, app_name, user_id)
        )
        return row, resolved_app, resolved_user

    async def _execute_append_event_and_update_state(
        self,
        cur: Any,
        update_query: pg_sql.Composed,
        insert_query: pg_sql.Composed,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        jsonb_value: Any,
        app_state_delta: "dict[str, Any] | None",
        user_state_delta: "dict[str, Any] | None",
    ) -> "tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]":
        await cur.execute(update_query, (Jsonb(state), app_name, user_id, session_id))
        row = await cur.fetchone()
        if row is None:
            _raise_missing_session(session_id)
        await cur.execute(
            insert_query,
            (
                event_record["id"],
                event_record["app_name"],
                event_record["user_id"],
                event_record["session_id"],
                event_record["invocation_id"],
                event_record["timestamp"],
                jsonb_value,
            ),
        )
        merged_app = await self._apply_app_state_delta(cur, app_name, app_state_delta) if app_state_delta else None
        merged_user = (
            await self._apply_user_state_delta(cur, app_name, user_id, user_state_delta) if user_state_delta else None
        )
        return row, merged_app, merged_user

    async def _select_app_state(self, cur: Any, app_name: str) -> "dict[str, Any] | None":
        return await self._select_state(
            cur, table=self._app_state_table, key_columns=("app_name",), key_values=(app_name,)
        )

    async def _select_user_state(self, cur: Any, app_name: str, user_id: str) -> "dict[str, Any] | None":
        return await self._select_state(
            cur, table=self._user_state_table, key_columns=("app_name", "user_id"), key_values=(app_name, user_id)
        )

    async def _select_state(
        self, cur: Any, *, table: str, key_columns: "tuple[str, ...]", key_values: "tuple[Any, ...]"
    ) -> "dict[str, Any] | None":
        select_query, _, _, _ = _psycopg_scoped_state_queries(table, key_columns)
        await cur.execute(select_query, key_values)
        row = await cur.fetchone() if hasattr(cur, "fetchone") else None
        if row is None:
            return None
        return _decode_json_state(row["state"])

    async def _apply_app_state_delta(self, cur: Any, app_name: str, delta: "dict[str, Any]") -> "dict[str, Any]":
        return await self._apply_state_delta(
            cur, table=self._app_state_table, key_columns=("app_name",), key_values=(app_name,), delta=delta
        )

    async def _apply_user_state_delta(
        self, cur: Any, app_name: str, user_id: str, delta: "dict[str, Any]"
    ) -> "dict[str, Any]":
        return await self._apply_state_delta(
            cur,
            table=self._user_state_table,
            key_columns=("app_name", "user_id"),
            key_values=(app_name, user_id),
            delta=delta,
        )

    async def _apply_state_delta(
        self,
        cur: Any,
        *,
        table: str,
        key_columns: "tuple[str, ...]",
        key_values: "tuple[Any, ...]",
        delta: "dict[str, Any]",
    ) -> "dict[str, Any]":
        _, ensure_query, lock_query, update_query = _psycopg_scoped_state_queries(table, key_columns)
        await cur.execute(ensure_query, (*key_values, Jsonb({})))
        await cur.execute(lock_query, key_values)
        row = await cur.fetchone() if hasattr(cur, "fetchone") else None
        existing = _decode_json_state(row["state"]) if row is not None else {}
        merged = dict(existing)
        merged.update(delta)
        await cur.execute(update_query, (Jsonb(merged), *key_values))
        return merged

    async def _sessions_table_ddl(self) -> str:
        owner_id_line = ""
        if self._owner_id_column_ddl:
            owner_id_line = _ADK_SESSIONS_TABLE_DDL_TEMPLATE.format(self._owner_id_column_ddl)

        indexes_sql = "\n        ".join(_postgres_session_index_statements(self._session_table))
        return _ADK_SESSIONS_TABLE_DDL_TEMPLATE_2.format(
            _format_ddl_identifier(self._session_table),
            owner_id_line,
            build_postgres_storage_params_sql(_adk_config(self._config), default_fillfactor=80, section="adk"),
            indexes_sql,
        )

    async def _events_table_ddl(self) -> str:
        adk_config = _adk_config(self._config)
        generated_columns, _ = _postgres_event_ddl_options(adk_config)
        indexes_sql = "\n        ".join(_postgres_event_index_statements(adk_config, self._events_table))

        return _ADK_EVENTS_TABLE_DDL_TEMPLATE.format(
            _format_ddl_identifier(self._events_table),
            generated_columns,
            _format_ddl_identifier(self._session_table),
            build_postgres_storage_params_sql(
                adk_config, include_autovacuum=True, default_fillfactor=80, section="adk"
            ),
            indexes_sql,
        )

    async def _app_states_table_ddl(self) -> str:
        return _ADK_APP_STATES_TABLE_DDL_TEMPLATE.format(
            _format_ddl_identifier(self._app_state_table),
            build_postgres_storage_params_sql(_adk_config(self._config), default_fillfactor=80, section="adk"),
        )

    async def _user_states_table_ddl(self) -> str:
        return _ADK_USER_STATES_TABLE_DDL_TEMPLATE.format(
            _format_ddl_identifier(self._user_state_table),
            build_postgres_storage_params_sql(_adk_config(self._config), default_fillfactor=80, section="adk"),
        )

    async def _metadata_table_ddl(self) -> str:
        return _ADK_METADATA_TABLE_DDL_TEMPLATE.format(_format_ddl_identifier(self._metadata_table))

    def _drop_app_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._app_state_table)}"

    def _drop_user_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._user_state_table)}"

    def _drop_metadata_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._metadata_table)}"

    def _drop_tables_sql(self) -> "list[str]":
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._events_table)}",
            f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._session_table)}",
        ]


class PsycopgSyncADKStore(BaseSyncADKStore["PsycopgSyncConfig"]):
    """PostgreSQL synchronous ADK store using Psycopg3 driver."""

    __slots__ = ()

    _max_table_name_parts = 2

    def __init__(self, config: "PsycopgSyncConfig", *, read_config: "PsycopgSyncConfig | None" = None) -> None:
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create tables if they don't exist."""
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
        """Ensure session and event companion indexes exist on the migration driver."""
        adk_config = _adk_config(self._config)
        for statement in (
            *_postgres_session_index_statements(self._session_table),
            *_postgres_event_index_statements(adk_config, self._events_table),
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
        """Create a new session and atomically apply optional scoped state deltas."""
        params: tuple[Any, ...]
        if self._owner_id_column_name:
            query = pg_sql.SQL("""
            INSERT INTO {table} (id, app_name, user_id, {owner_id_col}, state, create_time, update_time)
            VALUES (%s, %s, %s, %s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            RETURNING id, app_name, user_id, state, create_time, update_time
            """).format(
                table=_build_table_identifier(self._session_table),
                owner_id_col=pg_sql.Identifier(self._owner_id_column_name),
            )
            params = (session_id, app_name, user_id, owner_id, Jsonb(state))
        else:
            query = pg_sql.SQL("""
            INSERT INTO {table} (id, app_name, user_id, state, create_time, update_time)
            VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            RETURNING id, app_name, user_id, state, create_time, update_time
            """).format(table=_build_table_identifier(self._session_table))
            params = (session_id, app_name, user_id, Jsonb(state))

        row: dict[str, Any] | None = None
        resolved_app: dict[str, Any] | None = None
        resolved_user: dict[str, Any] | None = None
        with self._config.provide_connection() as conn:
            tx_factory = getattr(conn, "transaction", None)
            if callable(tx_factory) and getattr(conn, "autocommit", False):
                tx_ctx: Any = tx_factory()
                with tx_ctx, conn.cursor(row_factory=dict_row) as cur:
                    row, resolved_app, resolved_user = self._execute_create_session(
                        cur, query, params, app_name, user_id, app_state_delta, user_state_delta
                    )
            else:
                with conn.cursor(row_factory=dict_row) as cur:
                    try:
                        row, resolved_app, resolved_user = self._execute_create_session(
                            cur, query, params, app_name, user_id, app_state_delta, user_state_delta
                        )
                    except Exception:
                        rollback = getattr(conn, "rollback", None)
                        if callable(rollback):
                            rollback()
                        raise
                    conn.commit()

        if row is not None:
            persisted_state = _decode_json_state(row["state"])
            merged_state = merge_scoped_state(persisted_state, resolved_app, resolved_user)
            return StoredSession(
                id=row["id"],
                app_name=row["app_name"],
                user_id=row["user_id"],
                state=merged_state,
                create_time=row["create_time"],
                update_time=row["update_time"],
            )

        with adk_primary_read_scope():
            result = self.get_session(app_name, user_id, session_id)
        if result is None:
            msg = "Failed to fetch created session"
            raise RuntimeError(msg)
        result["state"] = merge_scoped_state(_decode_json_state(result["state"]), resolved_app, resolved_user)
        return result

    def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: "int | timedelta | None" = None
    ) -> "StoredSession | None":
        """Get session by ID."""
        should_touch = self._is_renewal_requested(renew_for)
        if should_touch:
            query = pg_sql.SQL("""
            UPDATE {table}
            SET update_time = CURRENT_TIMESTAMP
            WHERE app_name = %s AND user_id = %s AND id = %s
            RETURNING id, app_name, user_id, state, create_time, update_time
            """).format(table=_build_table_identifier(self._session_table))
            params = (app_name, user_id, session_id)
        else:
            query = pg_sql.SQL("""
            SELECT id, app_name, user_id, state, create_time, update_time
            FROM {table}
            WHERE app_name = %s AND user_id = %s AND id = %s
            """).format(table=_build_table_identifier(self._session_table))
            params = (app_name, user_id, session_id)

        try:
            with (
                self._provide_replica_connection(primary=renew_for is not None) as conn,
                conn.cursor(row_factory=dict_row) as cur,
            ):
                cur.execute(query, params)
                row = cur.fetchone()
                if should_touch:
                    conn.commit()

                if row is None:
                    return None

                return StoredSession(
                    id=row["id"],
                    app_name=row["app_name"],
                    user_id=row["user_id"],
                    state=row["state"],
                    create_time=row["create_time"],
                    update_time=row["update_time"],
                )
        except errors.UndefinedTable:
            return None

    def update_session_state(self, app_name: str, user_id: str, session_id: str, state: "dict[str, Any]") -> None:
        """Update session state."""
        query = pg_sql.SQL("""
        UPDATE {table}
        SET state = %s, update_time = CURRENT_TIMESTAMP
        WHERE app_name = %s AND user_id = %s AND id = %s
        """).format(table=_build_table_identifier(self._session_table))

        with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, (Jsonb(state), app_name, user_id, session_id))
            conn.commit()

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
        """List sessions for an app."""
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return []

        query, params = _session_list_query(
            self._session_table, app_name, user_id, column, direction, page_limit, page_offset
        )

        try:
            with self._provide_replica_connection(primary=False) as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, params)
                rows = cur.fetchall()

                return [
                    StoredSession(
                        id=row["id"],
                        app_name=row["app_name"],
                        user_id=row["user_id"],
                        state=row["state"],
                        create_time=row["create_time"],
                        update_time=row["update_time"],
                    )
                    for row in rows
                ]
        except errors.UndefinedTable:
            return []

    def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete session and associated events."""
        query = pg_sql.SQL("DELETE FROM {table} WHERE app_name = %s AND user_id = %s AND id = %s").format(
            table=_build_table_identifier(self._session_table)
        )

        with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, (app_name, user_id, session_id))
            conn.commit()

    def append_event(self, event_record: StoredEvent) -> None:
        """Append an event to a session."""
        self._insert_event(event_record)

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
        """Atomically append an event and update session plus optional scoped deltas."""
        if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
            app_name,
            user_id,
            session_id,
        ):
            msg = "event_record scope does not match target session arguments."
            raise ValueError(msg)

        insert_query = pg_sql.SQL("""
        INSERT INTO {table} (
            id, app_name, user_id, session_id, invocation_id, timestamp, event_data
        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
        """).format(table=_build_table_identifier(self._events_table))

        update_query = pg_sql.SQL("""
        UPDATE {table}
        SET state = %s, update_time = CURRENT_TIMESTAMP
        WHERE app_name = %s AND user_id = %s AND id = %s
        RETURNING id, app_name, user_id, state, create_time, update_time
        """).format(table=_build_table_identifier(self._session_table))

        event_data_value = event_record["event_data"]
        jsonb_value = Jsonb(event_data_value) if isinstance(event_data_value, dict) else event_data_value

        with self._config.provide_connection() as conn:
            tx_factory = getattr(conn, "transaction", None)
            if callable(tx_factory) and getattr(conn, "autocommit", False):
                tx_ctx: Any = tx_factory()
                with tx_ctx, conn.cursor(row_factory=dict_row) as cur:
                    row, merged_app, merged_user = self._execute_append_event_and_update_state(
                        cur,
                        update_query,
                        insert_query,
                        event_record,
                        app_name,
                        user_id,
                        session_id,
                        state,
                        jsonb_value,
                        app_state_delta,
                        user_state_delta,
                    )
            else:
                with conn.cursor(row_factory=dict_row) as cur:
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
                            jsonb_value,
                            app_state_delta,
                            user_state_delta,
                        )
                    except Exception:
                        rollback = getattr(conn, "rollback", None)
                        if callable(rollback):
                            rollback()
                        raise
                    conn.commit()

        persisted_state = _decode_json_state(row["state"])
        merged_state = merge_scoped_state(persisted_state, merged_app, merged_user)
        return StoredSession(
            id=row["id"],
            app_name=row["app_name"],
            user_id=row["user_id"],
            state=merged_state,
            create_time=row["create_time"],
            update_time=row["update_time"],
        )

    def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: "datetime | None" = None,
        limit: "int | None" = None,
    ) -> "list[StoredEvent]":
        """Get events for a session."""
        if limit == 0:
            return []

        where_clauses = [pg_sql.SQL("s.app_name = %s"), pg_sql.SQL("s.user_id = %s"), pg_sql.SQL("s.id = %s")]
        params: list[Any] = [app_name, user_id, session_id]

        if after_timestamp is not None:
            where_clauses.append(pg_sql.SQL("e.timestamp > %s"))
            params.append(after_timestamp)

        where_clause = pg_sql.SQL(" AND ").join(where_clauses)
        if limit is not None:
            order_clause = pg_sql.SQL("ORDER BY e.timestamp DESC, e.id DESC LIMIT %s")
            params.append(limit)
        else:
            order_clause = pg_sql.SQL("ORDER BY e.timestamp ASC, e.id ASC")

        query = pg_sql.SQL(
            """
        SELECT e.id, e.session_id, e.invocation_id, e.timestamp, e.event_data, s.app_name, s.user_id
        FROM {events_table} e
        JOIN {session_table} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id
        WHERE {where_clause}
        {order_clause}
        """
        ).format(
            events_table=_build_table_identifier(self._events_table),
            session_table=_build_table_identifier(self._session_table),
            where_clause=where_clause,
            order_clause=order_clause,
        )

        try:
            with self._provide_replica_connection(primary=False) as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, tuple(params))
                rows = cur.fetchall()

                if limit is not None:
                    rows = list(reversed(rows))

                return [
                    StoredEvent(
                        id=row["id"],
                        session_id=row["session_id"],
                        invocation_id=row["invocation_id"],
                        timestamp=row["timestamp"],
                        event_data=row["event_data"],
                        app_name=row["app_name"],
                        user_id=row["user_id"],
                    )
                    for row in rows
                ]
        except errors.UndefinedTable:
            return []

    def delete_expired_events(self, before: "datetime", app_name: "str | None" = None) -> int:
        """Delete events older than the given timestamp."""
        if app_name is not None:
            query = pg_sql.SQL("DELETE FROM {table} WHERE timestamp < %s AND app_name = %s").format(
                table=_build_table_identifier(self._events_table)
            )
            params: tuple[Any, ...] = (before, app_name)
        else:
            query = pg_sql.SQL("DELETE FROM {table} WHERE timestamp < %s").format(
                table=_build_table_identifier(self._events_table)
            )
            params = (before,)

        try:
            with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, params)
                conn.commit()
                return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        except errors.UndefinedTable:
            return 0

    def delete_idle_sessions(self, updated_before: "datetime", app_name: "str | None" = None) -> int:
        """Delete sessions whose update_time predates the given threshold."""
        if app_name is not None:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s AND app_name = %s").format(
                table=_build_table_identifier(self._session_table)
            )
            params: tuple[Any, ...] = (updated_before, app_name)
        else:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s").format(
                table=_build_table_identifier(self._session_table)
            )
            params = (updated_before,)

        try:
            with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, params)
                conn.commit()
                return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        except errors.UndefinedTable:
            return 0

    def delete_idle_user_states(self, updated_before: "datetime", app_name: "str | None" = None) -> int:
        """Delete user-scoped state rows whose update_time predates the given threshold."""
        if app_name is not None:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s AND app_name = %s").format(
                table=_build_table_identifier(self._user_state_table)
            )
            params: tuple[Any, ...] = (updated_before, app_name)
        else:
            query = pg_sql.SQL("DELETE FROM {table} WHERE update_time < %s").format(
                table=_build_table_identifier(self._user_state_table)
            )
            params = (updated_before,)

        try:
            with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, params)
                conn.commit()
                return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        except errors.UndefinedTable:
            return 0

    def get_app_state(self, app_name: str) -> "dict[str, Any] | None":
        """Return app-scoped state for an application."""
        query = pg_sql.SQL("SELECT state FROM {table} WHERE app_name = %s").format(
            table=_build_table_identifier(self._app_state_table)
        )

        try:
            with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, (app_name,))
                row = cur.fetchone()
                return row["state"] if row is not None else None
        except errors.UndefinedTable:
            return None

    def get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any] | None":
        """Return user-scoped state for an application user."""
        query = pg_sql.SQL("SELECT state FROM {table} WHERE app_name = %s AND user_id = %s").format(
            table=_build_table_identifier(self._user_state_table)
        )

        try:
            with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, (app_name, user_id))
                row = cur.fetchone()
                return row["state"] if row is not None else None
        except errors.UndefinedTable:
            return None

    def upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        """Insert or replace app-scoped state for an application."""
        query = pg_sql.SQL("""
        INSERT INTO {table} (app_name, state, update_time)
        VALUES (%s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (app_name) DO UPDATE SET
            state = EXCLUDED.state,
            update_time = CURRENT_TIMESTAMP
        """).format(table=_build_table_identifier(self._app_state_table))

        with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, (app_name, Jsonb(state)))
            conn.commit()

    def upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        """Insert or replace user-scoped state for an application user."""
        query = pg_sql.SQL("""
        INSERT INTO {table} (app_name, user_id, state, update_time)
        VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
        ON CONFLICT (app_name, user_id) DO UPDATE SET
            state = EXCLUDED.state,
            update_time = CURRENT_TIMESTAMP
        """).format(table=_build_table_identifier(self._user_state_table))

        with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, (app_name, user_id, Jsonb(state)))
            conn.commit()

    def get_metadata(self, key: str) -> "str | None":
        """Return a value from the ADK internal metadata table."""
        query = pg_sql.SQL("SELECT value FROM {table} WHERE key = %s").format(
            table=_build_table_identifier(self._metadata_table)
        )

        try:
            with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
                cur.execute(query, (key,))
                row = cur.fetchone()
                return row["value"] if row is not None else None
        except errors.UndefinedTable:
            return None

    def set_metadata(self, key: str, value: str) -> None:
        """Set a value in the ADK internal metadata table."""
        query = pg_sql.SQL("""
        INSERT INTO {table} (key, value)
        VALUES (%s, %s)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """).format(table=_build_table_identifier(self._metadata_table))

        with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(query, (key, value))
            conn.commit()

    def _execute_create_session(
        self,
        cur: Any,
        insert_query: pg_sql.Composed,
        insert_params: "tuple[Any, ...]",
        app_name: str,
        user_id: str,
        app_state_delta: "dict[str, Any] | None",
        user_state_delta: "dict[str, Any] | None",
    ) -> "tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, Any] | None]":
        cur.execute(insert_query, insert_params)
        row = cur.fetchone() if hasattr(cur, "fetchone") else None
        resolved_app = (
            self._apply_app_state_delta(cur, app_name, app_state_delta)
            if app_state_delta
            else self._select_app_state(cur, app_name)
        )
        resolved_user = (
            self._apply_user_state_delta(cur, app_name, user_id, user_state_delta)
            if user_state_delta
            else self._select_user_state(cur, app_name, user_id)
        )
        return row, resolved_app, resolved_user

    def _execute_append_event_and_update_state(
        self,
        cur: Any,
        update_query: pg_sql.Composed,
        insert_query: pg_sql.Composed,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        jsonb_value: Any,
        app_state_delta: "dict[str, Any] | None",
        user_state_delta: "dict[str, Any] | None",
    ) -> "tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]":
        cur.execute(update_query, (Jsonb(state), app_name, user_id, session_id))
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
                jsonb_value,
            ),
        )
        merged_app = self._apply_app_state_delta(cur, app_name, app_state_delta) if app_state_delta else None
        merged_user = (
            self._apply_user_state_delta(cur, app_name, user_id, user_state_delta) if user_state_delta else None
        )
        return row, merged_app, merged_user

    def _select_app_state(self, cur: Any, app_name: str) -> "dict[str, Any] | None":
        return self._select_state(cur, table=self._app_state_table, key_columns=("app_name",), key_values=(app_name,))

    def _select_user_state(self, cur: Any, app_name: str, user_id: str) -> "dict[str, Any] | None":
        return self._select_state(
            cur, table=self._user_state_table, key_columns=("app_name", "user_id"), key_values=(app_name, user_id)
        )

    def _select_state(
        self, cur: Any, *, table: str, key_columns: "tuple[str, ...]", key_values: "tuple[Any, ...]"
    ) -> "dict[str, Any] | None":
        select_query, _, _, _ = _psycopg_scoped_state_queries(table, key_columns)
        cur.execute(select_query, key_values)
        row = cur.fetchone() if hasattr(cur, "fetchone") else None
        if row is None:
            return None
        return _decode_json_state(row["state"])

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
        _, ensure_query, lock_query, update_query = _psycopg_scoped_state_queries(table, key_columns)
        cur.execute(ensure_query, (*key_values, Jsonb({})))
        cur.execute(lock_query, key_values)
        row = cur.fetchone() if hasattr(cur, "fetchone") else None
        existing = _decode_json_state(row["state"]) if row is not None else {}
        merged = dict(existing)
        merged.update(delta)
        cur.execute(update_query, (Jsonb(merged), *key_values))
        return merged

    def _sessions_table_ddl(self) -> str:
        owner_id_line = ""
        if self._owner_id_column_ddl:
            owner_id_line = _ADK_SESSIONS_TABLE_DDL_TEMPLATE.format(self._owner_id_column_ddl)

        indexes_sql = "\n        ".join(_postgres_session_index_statements(self._session_table))
        return _ADK_SESSIONS_TABLE_DDL_TEMPLATE_2.format(
            _format_ddl_identifier(self._session_table),
            owner_id_line,
            build_postgres_storage_params_sql(_adk_config(self._config), default_fillfactor=80, section="adk"),
            indexes_sql,
        )

    def _events_table_ddl(self) -> str:
        adk_config = _adk_config(self._config)
        generated_columns, _ = _postgres_event_ddl_options(adk_config)
        indexes_sql = "\n        ".join(_postgres_event_index_statements(adk_config, self._events_table))

        return _ADK_EVENTS_TABLE_DDL_TEMPLATE.format(
            _format_ddl_identifier(self._events_table),
            generated_columns,
            _format_ddl_identifier(self._session_table),
            build_postgres_storage_params_sql(
                adk_config, include_autovacuum=True, default_fillfactor=80, section="adk"
            ),
            indexes_sql,
        )

    def _app_states_table_ddl(self) -> str:
        return _ADK_APP_STATES_TABLE_DDL_TEMPLATE.format(
            _format_ddl_identifier(self._app_state_table),
            build_postgres_storage_params_sql(_adk_config(self._config), default_fillfactor=80, section="adk"),
        )

    def _user_states_table_ddl(self) -> str:
        return _ADK_USER_STATES_TABLE_DDL_TEMPLATE.format(
            _format_ddl_identifier(self._user_state_table),
            build_postgres_storage_params_sql(_adk_config(self._config), default_fillfactor=80, section="adk"),
        )

    def _metadata_table_ddl(self) -> str:
        return _ADK_METADATA_TABLE_DDL_TEMPLATE.format(_format_ddl_identifier(self._metadata_table))

    def _drop_app_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._app_state_table)}"

    def _drop_user_states_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._user_state_table)}"

    def _drop_metadata_table_sql(self) -> str:
        return f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._metadata_table)}"

    def _drop_tables_sql(self) -> "list[str]":
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._events_table)}",
            f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._session_table)}",
        ]

    def _insert_event(self, event_record: StoredEvent) -> None:
        session_id = event_record["session_id"]
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        insert_query = pg_sql.SQL("""
        INSERT INTO {events_table} (
            id, app_name, user_id, session_id, invocation_id, timestamp, event_data
        )
        SELECT %s, %s, %s, %s, %s, %s, %s
        WHERE EXISTS (
            SELECT 1 FROM {session_table}
            WHERE id = %s AND app_name = %s AND user_id = %s
        )
        """).format(
            events_table=_build_table_identifier(self._events_table),
            session_table=_build_table_identifier(self._session_table),
        )

        event_data_value = event_record["event_data"]
        jsonb_value = Jsonb(event_data_value) if isinstance(event_data_value, dict) else event_data_value

        with self._config.provide_connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                insert_query,
                (
                    event_record["id"],
                    app_name,
                    user_id,
                    session_id,
                    event_record["invocation_id"],
                    event_record["timestamp"],
                    jsonb_value,
                    session_id,
                    app_name,
                    user_id,
                ),
            )
            if not cur.rowcount or cur.rowcount <= 0:
                rollback = getattr(conn, "rollback", None)
                if callable(rollback):
                    rollback()
                msg = f"Session {session_id} not found for app={app_name!r}, user={user_id!r}"
                raise ValueError(msg)
            conn.commit()


class PsycopgAsyncADKMemoryStore(BaseAsyncADKMemoryStore["PsycopgAsyncConfig"]):
    """PostgreSQL ADK memory store using Psycopg3 async driver."""

    __slots__ = ()

    _max_table_name_parts = 2

    def __init__(self, config: "PsycopgAsyncConfig", *, read_config: "PsycopgAsyncConfig | None" = None) -> None:
        """Initialize Psycopg async memory store."""
        super().__init__(config, read_config=read_config)

    async def create_tables(self) -> None:
        """Create the memory table and indexes if they don't exist."""
        if not self._enabled:
            return

        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return

        async with self._config.provide_session() as driver:
            if self._enable_bm25:
                self._config._ensure_pg_textsearch_available()
            await driver.execute_script(await self._memory_table_ddl())
            await driver.commit()

    async def prepare_reconcile_async(self, driver: Any) -> None:
        """Validate memory index settings and install PostgreSQL extensions before target DDL."""
        if not self._enabled:
            return
        _postgres_memory_index_statements(
            self._memory_table,
            self._use_fts,
            self._enable_bm25,
            self._vector_index_type,
            self._scann_num_leaves,
            self._scann_quantizer,
        )
        for ext_name, statement in _postgres_memory_extensions(enable_bm25=self._enable_bm25):
            try:
                await driver.execute_script(statement)
            except SQLSpecError as exc:
                msg = f"Failed to install required PostgreSQL extension '{ext_name}' during ADK reconciliation: {exc}"
                raise MigrationError(msg) from exc

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Ensure memory companion indexes exist on the migration driver."""
        if not self._enabled:
            return
        for statement in _postgres_memory_index_statements(
            self._memory_table,
            self._use_fts,
            self._enable_bm25,
            self._vector_index_type,
            self._scann_num_leaves,
            self._scann_quantizer,
        ):
            await driver.execute_script(statement)

    async def finalize_reconcile_async(self, driver: Any) -> None:
        """Refresh PsycopgAsyncConfig extension state and connection codecs after DDL succeeds."""
        if not self._enabled:
            return
        installed = {name for name, _ in _postgres_memory_extensions(enable_bm25=self._enable_bm25)}
        pgvector_ready = _refresh_psycopg_config_extension_flags(self._config, installed)
        connection = getattr(driver, "connection", None)
        if pgvector_ready and connection is not None:
            await register_pgvector_async(connection)

    async def insert_memory_entries(self, entries: "list[StoredMemory]", owner_id: "object | None" = None) -> int:
        """Bulk insert memory entries deduplicated by (app_name, user_id, event_id)."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        if not entries:
            return 0

        inserted_count = 0
        if self._owner_id_column_name:
            query = pg_sql.SQL("""
            INSERT INTO {table} (
                id, session_id, app_name, user_id, scope, event_id, author,
                {owner_id_col}, timestamp, embedding, content_json, content_text,
                metadata_json, inserted_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::float8[]::vector, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """).format(
                table=_build_table_identifier(self._memory_table),
                owner_id_col=pg_sql.Identifier(self._owner_id_column_name),
            )
        else:
            query = pg_sql.SQL("""
            INSERT INTO {table} (
                id, session_id, app_name, user_id, scope, event_id, author,
                timestamp, embedding, content_json, content_text, metadata_json, inserted_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s::float8[]::vector, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """).format(table=_build_table_identifier(self._memory_table))

        async with self._config.provide_connection() as conn, conn.cursor() as cur:
            for entry in entries:
                if self._owner_id_column_name:
                    await cur.execute(query, _build_insert_params_with_owner(entry, owner_id))
                else:
                    await cur.execute(query, _build_insert_params(entry))
                if cur.rowcount and cur.rowcount > 0:
                    inserted_count += cur.rowcount
            await conn.commit()

        return inserted_count

    async def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: "int | None" = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: "Sequence[float] | None" = None,
    ) -> "list[StoredMemory]":
        """Search memory entries by text query or vector embedding."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return []

        effective_limit = limit if limit is not None else self._max_results

        try:
            if embedding is not None and self._enable_bm25 and has_query:
                return await self._search_entries_hybrid(
                    query, app_name, user_id, effective_limit, scope_filter, embedding, read=True
                )
            if embedding is not None:
                return await self._search_entries_vector(
                    app_name, user_id, effective_limit, scope_filter, embedding, read=True
                )
            if self._use_fts:
                try:
                    return await self._search_entries_fts(
                        query, app_name, user_id, effective_limit, scope_filter, read=True
                    )
                except errors.UndefinedTable:
                    raise
                except Exception as exc:
                    logger.warning("FTS search failed; falling back to simple search: %s", exc)
            return await self._search_entries_simple(query, app_name, user_id, effective_limit, scope_filter, read=True)
        except errors.UndefinedTable:
            return []

    async def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Delete memory entries for a specific session."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        clauses: list[pg_sql.Composable] = [pg_sql.SQL("session_id = %s")]
        params: list[Any] = [session_id]
        clauses.append(pg_sql.SQL("app_name = %s"))
        params.append(app_name)
        clauses.append(pg_sql.SQL("user_id = %s"))
        params.append(user_id)

        sql = pg_sql.SQL("DELETE FROM {table} WHERE {where}").format(
            table=_build_table_identifier(self._memory_table), where=pg_sql.SQL(" AND ").join(clauses)
        )

        async with self._config.provide_connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, tuple(params))
            await conn.commit()
            return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    async def delete_entries_older_than(
        self, days: int, app_name: "str | None" = None, scope: "str | None" = None
    ) -> int:
        """Delete memory entries older than specified days."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        clauses: list[pg_sql.Composable] = [
            pg_sql.SQL("inserted_at < CURRENT_TIMESTAMP - {interval}::interval").format(
                interval=pg_sql.Literal(f"{days} days")
            )
        ]
        params: list[Any] = []
        if app_name is not None:
            clauses.append(pg_sql.SQL("app_name = %s"))
            params.append(app_name)
        if scope is not None:
            clauses.append(pg_sql.SQL("scope = %s"))
            params.append(scope)

        where_sql = pg_sql.SQL(" AND ").join(clauses)
        sql = pg_sql.SQL("DELETE FROM {table} WHERE {where}").format(
            table=_build_table_identifier(self._memory_table), where=where_sql
        )

        async with self._config.provide_connection() as conn, conn.cursor() as cur:
            await cur.execute(sql, tuple(params) if params else None)
            await conn.commit()
            return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    async def _memory_table_ddl(self) -> str:
        """Get PostgreSQL CREATE TABLE SQL for memory entries."""
        owner_id_line = ""
        if self._owner_id_column_ddl:
            owner_id_line = _ADK_SESSIONS_TABLE_DDL_TEMPLATE.format(self._owner_id_column_ddl)

        indexes_sql = "\n        ".join(
            _postgres_memory_index_statements(
                self._memory_table,
                self._use_fts,
                self._enable_bm25,
                self._vector_index_type,
                self._scann_num_leaves,
                self._scann_quantizer,
            )
        )

        return _ADK_MEMORY_TABLE_DDL_TEMPLATE_2.format(
            _format_ddl_identifier(self._memory_table), owner_id_line, self._vector_dimensions, indexes_sql
        )

    def _drop_memory_table_sql(self) -> "list[str]":
        """Get PostgreSQL DROP TABLE SQL statements."""
        return [f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._memory_table)}"]

    async def _search_entries_hybrid(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float]",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        candidate_limit = max(limit * 2, 50)
        sql = pg_sql.SQL(
            """
            WITH vector_matches AS (
                SELECT id, RANK() OVER (ORDER BY embedding <=> %s::float8[]::vector) AS rank_vec
                FROM {table}
                WHERE {where_scope} AND embedding IS NOT NULL
                LIMIT %s
            ),
            text_matches AS (
                SELECT id, RANK() OVER (ORDER BY content_text <@> %s) AS rank_txt
                FROM {table}
                WHERE {where_scope}
                LIMIT %s
            )
            SELECT m.*, (COALESCE(1.0 / (60 + v.rank_vec), 0.0) + COALESCE(1.0 / (60 + t.rank_txt), 0.0)) AS rrf_score
            FROM {table} m
            LEFT JOIN vector_matches v ON m.id = v.id
            LEFT JOIN text_matches t ON m.id = t.id
            WHERE v.id IS NOT NULL OR t.id IS NOT NULL
            ORDER BY rrf_score DESC, m.timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        embedding_param = [float(v) for v in embedding]
        params = (embedding_param, *scope_params, candidate_limit, query, *scope_params, candidate_limit, limit)
        async with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            self._config._ensure_pg_textsearch_available()
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        return _rows_to_records(rows)

    async def _search_entries_vector(
        self,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float]",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        sql = pg_sql.SQL(
            """
            SELECT * FROM {table}
            WHERE {where_scope} AND embedding IS NOT NULL
            ORDER BY embedding <=> %s::float8[]::vector ASC, timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        embedding_param = [float(v) for v in embedding]
        params = (*scope_params, embedding_param, limit)
        async with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        return _rows_to_records(rows)

    async def _search_entries_fts(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"] = "all",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        sql = pg_sql.SQL(
            """
            SELECT id, session_id, app_name, user_id, scope, event_id, author,
             timestamp, content_json, content_text, metadata_json, inserted_at, embedding,
             ts_rank(to_tsvector('english', content_text), plainto_tsquery('english', %s)) as rank
            FROM {table}
            WHERE {where_scope}
             AND to_tsvector('english', content_text) @@ plainto_tsquery('english', %s)
            ORDER BY rank DESC, timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        params = (query, *scope_params, query, limit)
        async with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        return _rows_to_records(rows)

    async def _search_entries_simple(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"] = "all",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        sql = pg_sql.SQL(
            """
            SELECT id, session_id, app_name, user_id, scope, event_id, author,
             timestamp, content_json, content_text, metadata_json, inserted_at, embedding
            FROM {table}
            WHERE {where_scope}
             AND content_text ILIKE %s
            ORDER BY timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        escaped_query = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        pattern = f"%{escaped_query}%"
        params = (*scope_params, pattern, limit)
        async with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(sql, params)
            rows = await cur.fetchall()
        return _rows_to_records(rows)

    @staticmethod
    def _decode_row(row: "Mapping[str, Any]") -> "StoredMemory":
        """Decode a single psycopg row dictionary into a ``StoredMemory`` record."""
        return _decode_row(row)


class PsycopgSyncADKMemoryStore(BaseSyncADKMemoryStore["PsycopgSyncConfig"]):
    """Psycopg sync ADK memory store implementation."""

    __slots__ = ()

    _max_table_name_parts = 2

    def create_tables(self) -> None:
        """Create the memory table and indexes if they don't exist."""
        if not self._enabled:
            return

        if not self.create_schema_enabled:
            self.reconcile_schema()
            return

        with self._config.provide_session() as driver:
            if self._enable_bm25:
                self._config._ensure_pg_textsearch_available()
            driver.execute_script(self._memory_table_ddl())
            driver.commit()

    def prepare_reconcile_sync(self, driver: Any) -> None:
        """Validate memory index settings and install PostgreSQL extensions before target DDL."""
        if not self._enabled:
            return
        _postgres_memory_index_statements(
            self._memory_table,
            self._use_fts,
            self._enable_bm25,
            self._vector_index_type,
            self._scann_num_leaves,
            self._scann_quantizer,
        )
        for ext_name, statement in _postgres_memory_extensions(enable_bm25=self._enable_bm25):
            try:
                driver.execute_script(statement)
            except SQLSpecError as exc:
                msg = f"Failed to install required PostgreSQL extension '{ext_name}' during ADK reconciliation: {exc}"
                raise MigrationError(msg) from exc

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Ensure memory companion indexes exist on the migration driver."""
        if not self._enabled:
            return
        for statement in _postgres_memory_index_statements(
            self._memory_table,
            self._use_fts,
            self._enable_bm25,
            self._vector_index_type,
            self._scann_num_leaves,
            self._scann_quantizer,
        ):
            driver.execute_script(statement)

    def finalize_reconcile_sync(self, driver: Any) -> None:
        """Refresh PsycopgSyncConfig extension state and connection codecs after DDL succeeds."""
        if not self._enabled:
            return
        installed = {name for name, _ in _postgres_memory_extensions(enable_bm25=self._enable_bm25)}
        pgvector_ready = _refresh_psycopg_config_extension_flags(self._config, installed)
        connection = getattr(driver, "connection", None)
        if pgvector_ready and connection is not None:
            register_pgvector_sync(connection)

    def insert_memory_entries(self, entries: "list[StoredMemory]", owner_id: "object | None" = None) -> int:
        """Bulk insert memory entries deduplicated by (app_name, user_id, event_id)."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        if not entries:
            return 0

        inserted_count = 0
        if self._owner_id_column_name:
            query = pg_sql.SQL("""
            INSERT INTO {table} (
                id, session_id, app_name, user_id, scope, event_id, author,
                {owner_id_col}, timestamp, embedding, content_json, content_text,
                metadata_json, inserted_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::float8[]::vector, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """).format(
                table=_build_table_identifier(self._memory_table),
                owner_id_col=pg_sql.Identifier(self._owner_id_column_name),
            )
        else:
            query = pg_sql.SQL("""
            INSERT INTO {table} (
                id, session_id, app_name, user_id, scope, event_id, author,
                timestamp, embedding, content_json, content_text, metadata_json, inserted_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s::float8[]::vector, %s, %s, %s, %s
            )
            ON CONFLICT DO NOTHING
            """).format(table=_build_table_identifier(self._memory_table))

        with self._config.provide_connection() as conn, conn.cursor() as cur:
            for entry in entries:
                if self._owner_id_column_name:
                    cur.execute(query, _build_insert_params_with_owner(entry, owner_id))
                else:
                    cur.execute(query, _build_insert_params(entry))
                if cur.rowcount and cur.rowcount > 0:
                    inserted_count += cur.rowcount
            conn.commit()

        return inserted_count

    def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: "int | None" = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: "Sequence[float] | None" = None,
    ) -> "list[StoredMemory]":
        """Search memory entries by text query or vector embedding."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return []

        effective_limit = limit if limit is not None else self._max_results

        try:
            if embedding is not None and self._enable_bm25 and has_query:
                return self._search_entries_hybrid(
                    query, app_name, user_id, effective_limit, scope_filter, embedding, read=True
                )
            if embedding is not None:
                return self._search_entries_vector(
                    app_name, user_id, effective_limit, scope_filter, embedding, read=True
                )
            if self._use_fts:
                try:
                    return self._search_entries_fts(query, app_name, user_id, effective_limit, scope_filter, read=True)
                except errors.UndefinedTable:
                    raise
                except Exception as exc:
                    logger.warning("FTS search failed; falling back to simple search: %s", exc)
            return self._search_entries_simple(query, app_name, user_id, effective_limit, scope_filter, read=True)
        except errors.UndefinedTable:
            return []

    def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Delete memory entries for a specific session."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        clauses: list[pg_sql.Composable] = [pg_sql.SQL("session_id = %s")]
        params: list[Any] = [session_id]
        clauses.append(pg_sql.SQL("app_name = %s"))
        params.append(app_name)
        clauses.append(pg_sql.SQL("user_id = %s"))
        params.append(user_id)

        sql = pg_sql.SQL("DELETE FROM {table} WHERE {where}").format(
            table=_build_table_identifier(self._memory_table), where=pg_sql.SQL(" AND ").join(clauses)
        )

        with self._config.provide_connection() as conn, conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            conn.commit()
            return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    def delete_entries_older_than(self, days: int, app_name: "str | None" = None, scope: "str | None" = None) -> int:
        """Delete memory entries older than specified days."""
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        clauses: list[pg_sql.Composable] = [
            pg_sql.SQL("inserted_at < CURRENT_TIMESTAMP - {interval}::interval").format(
                interval=pg_sql.Literal(f"{days} days")
            )
        ]
        params: list[Any] = []
        if app_name is not None:
            clauses.append(pg_sql.SQL("app_name = %s"))
            params.append(app_name)
        if scope is not None:
            clauses.append(pg_sql.SQL("scope = %s"))
            params.append(scope)

        where_sql = pg_sql.SQL(" AND ").join(clauses)
        sql = pg_sql.SQL("DELETE FROM {table} WHERE {where}").format(
            table=_build_table_identifier(self._memory_table), where=where_sql
        )

        with self._config.provide_connection() as conn, conn.cursor() as cur:
            cur.execute(sql, tuple(params) if params else None)
            conn.commit()
            return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

    def _memory_table_ddl(self) -> str:
        """Get PostgreSQL CREATE TABLE SQL for memory entries."""
        owner_id_line = ""
        if self._owner_id_column_ddl:
            owner_id_line = _ADK_SESSIONS_TABLE_DDL_TEMPLATE.format(self._owner_id_column_ddl)

        indexes_sql = "\n        ".join(
            _postgres_memory_index_statements(
                self._memory_table,
                self._use_fts,
                self._enable_bm25,
                self._vector_index_type,
                self._scann_num_leaves,
                self._scann_quantizer,
            )
        )

        return _ADK_MEMORY_TABLE_DDL_TEMPLATE_2.format(
            _format_ddl_identifier(self._memory_table), owner_id_line, self._vector_dimensions, indexes_sql
        )

    def _drop_memory_table_sql(self) -> "list[str]":
        """Get PostgreSQL DROP TABLE SQL statements."""
        return [f"DROP TABLE IF EXISTS {_format_ddl_identifier(self._memory_table)}"]

    def _search_entries_hybrid(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float]",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        candidate_limit = max(limit * 2, 50)
        sql = pg_sql.SQL(
            """
            WITH vector_matches AS (
                SELECT id, RANK() OVER (ORDER BY embedding <=> %s::float8[]::vector) AS rank_vec
                FROM {table}
                WHERE {where_scope} AND embedding IS NOT NULL
                LIMIT %s
            ),
            text_matches AS (
                SELECT id, RANK() OVER (ORDER BY content_text <@> %s) AS rank_txt
                FROM {table}
                WHERE {where_scope}
                LIMIT %s
            )
            SELECT m.*, (COALESCE(1.0 / (60 + v.rank_vec), 0.0) + COALESCE(1.0 / (60 + t.rank_txt), 0.0)) AS rrf_score
            FROM {table} m
            LEFT JOIN vector_matches v ON m.id = v.id
            LEFT JOIN text_matches t ON m.id = t.id
            WHERE v.id IS NOT NULL OR t.id IS NOT NULL
            ORDER BY rrf_score DESC, m.timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        embedding_param = [float(v) for v in embedding]
        params = (embedding_param, *scope_params, candidate_limit, query, *scope_params, candidate_limit, limit)
        with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            self._config._ensure_pg_textsearch_available()
            cur.execute(sql, params)
            rows = cur.fetchall()
        return _rows_to_records(rows)

    def _search_entries_vector(
        self,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float]",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        sql = pg_sql.SQL(
            """
            SELECT * FROM {table}
            WHERE {where_scope} AND embedding IS NOT NULL
            ORDER BY embedding <=> %s::float8[]::vector ASC, timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        embedding_param = [float(v) for v in embedding]
        params = (*scope_params, embedding_param, limit)
        with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return _rows_to_records(rows)

    def _search_entries_fts(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"] = "all",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        sql = pg_sql.SQL(
            """
            SELECT id, session_id, app_name, user_id, scope, event_id, author,
             timestamp, content_json, content_text, metadata_json, inserted_at, embedding,
             ts_rank(to_tsvector('english', content_text), plainto_tsquery('english', %s)) as rank
            FROM {table}
            WHERE {where_scope}
             AND to_tsvector('english', content_text) @@ plainto_tsquery('english', %s)
            ORDER BY rank DESC, timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        params = (query, *scope_params, query, limit)
        with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return _rows_to_records(rows)

    def _search_entries_simple(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"] = "all",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = _build_psycopg_scope_where(app_name, user_id, scope_filter)
        sql = pg_sql.SQL(
            """
            SELECT id, session_id, app_name, user_id, scope, event_id, author,
             timestamp, content_json, content_text, metadata_json, inserted_at, embedding
            FROM {table}
            WHERE {where_scope}
             AND content_text ILIKE %s
            ORDER BY timestamp DESC
            LIMIT %s
            """
        ).format(table=_build_table_identifier(self._memory_table), where_scope=where_scope)
        escaped_query = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        pattern = f"%{escaped_query}%"
        params = (*scope_params, pattern, limit)
        with self._provide_replica_connection(primary=not read) as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return _rows_to_records(rows)

    @staticmethod
    def _decode_row(row: "Mapping[str, Any]") -> "StoredMemory":
        """Decode a single psycopg row dictionary into a ``StoredMemory`` record."""
        return _decode_row(row)


_PGVECTOR_BINARY_HEADER_BYTES = 4
_PGVECTOR_FLOAT32_BYTES = 4


def decode_postgres_vector(raw_embedding: Any) -> "list[float] | None":
    """Normalize a PostgreSQL ``vector`` column value into ``list[float]``.

    Args:
        raw_embedding: Raw embedding value returned by ``psycopg``
            (``None``, ``str``, ``bytes``, ``PgVector``, or ``Sequence[float]``).

    Returns:
        Decoded list of floats, or ``None`` if input is ``None``.
    """
    if raw_embedding is None:
        return None
    if isinstance(raw_embedding, (bytes, bytearray, memoryview)):
        buf = bytes(raw_embedding)
        if len(buf) >= _PGVECTOR_BINARY_HEADER_BYTES:
            dim, unused = struct.unpack_from(">hh", buf, 0)
            if unused == 0 and dim >= 0 and len(buf) == _PGVECTOR_BINARY_HEADER_BYTES + _PGVECTOR_FLOAT32_BYTES * dim:
                return list(struct.unpack_from(f">{dim}f", buf, _PGVECTOR_BINARY_HEADER_BYTES))
        raw_embedding = buf.decode("utf-8")
    if isinstance(raw_embedding, str):
        stripped = raw_embedding.strip().strip("[]").strip()
        if not stripped:
            return []
        return [float(part) for part in stripped.split(",") if part.strip()]
    to_list_fn = getattr(raw_embedding, "to_list", None)
    if callable(to_list_fn):
        return [float(v) for v in cast("Sequence[Any]", to_list_fn())]
    return [float(v) for v in raw_embedding]


def _build_insert_params(entry: "StoredMemory") -> "tuple[object, ...]":
    raw_embedding = entry.get("embedding")
    embedding_val = [float(v) for v in raw_embedding] if raw_embedding is not None else None
    return (
        entry["id"],
        entry["session_id"],
        entry["app_name"],
        entry["user_id"],
        entry.get("scope", "user"),
        entry["event_id"],
        entry.get("author"),
        entry["timestamp"],
        embedding_val,
        Jsonb(entry["content_json"]),
        entry["content_text"],
        Jsonb(entry["metadata_json"]) if entry.get("metadata_json") is not None else None,
        entry["inserted_at"],
    )


def _build_insert_params_with_owner(entry: "StoredMemory", owner_id: "object | None") -> "tuple[object, ...]":
    raw_embedding = entry.get("embedding")
    embedding_val = [float(v) for v in raw_embedding] if raw_embedding is not None else None
    return (
        entry["id"],
        entry["session_id"],
        entry["app_name"],
        entry["user_id"],
        entry.get("scope", "user"),
        entry["event_id"],
        entry.get("author"),
        owner_id,
        entry["timestamp"],
        embedding_val,
        Jsonb(entry["content_json"]),
        entry["content_text"],
        Jsonb(entry["metadata_json"]) if entry.get("metadata_json") is not None else None,
        entry["inserted_at"],
    )


def _decode_row(row: "Mapping[str, Any]") -> "StoredMemory":
    return {
        "id": row["id"],
        "session_id": row["session_id"],
        "app_name": row["app_name"],
        "user_id": row["user_id"],
        "scope": row.get("scope", "user"),
        "event_id": row["event_id"],
        "author": row["author"],
        "timestamp": row["timestamp"],
        "content_json": row["content_json"],
        "content_text": row["content_text"],
        "metadata_json": row["metadata_json"],
        "inserted_at": row["inserted_at"],
        "embedding": decode_postgres_vector(row.get("embedding")),
    }


def _rows_to_records(rows: "Sequence[Mapping[str, Any]]") -> "list[StoredMemory]":
    return [_decode_row(row) for row in rows]


def _adk_config(config: Any) -> PsycopgADKConfig:
    """Return psycopg ADK extension settings from ``extension_config["adk"]``."""

    extension_config = getattr(config, "extension_config", {})
    if not isinstance(extension_config, dict):
        return {}
    adk_config = extension_config.get("adk", {})
    if not isinstance(adk_config, dict):
        return {}
    return cast("PsycopgADKConfig", adk_config)


def _build_table_identifier(table_name: str) -> pg_sql.Identifier:
    """Build a schema-aware Psycopg Identifier from a potentially qualified table name."""
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=False)
    if not parts:
        return pg_sql.Identifier(table_name)
    return pg_sql.Identifier(*parts)


def _format_identifier_part(part: str) -> str:
    """Quote an identifier segment when it contains uppercase or special characters."""
    if _SIMPLE_LOWER_IDENTIFIER.fullmatch(part) is not None:
        return part
    return quote_identifier(part)


def _format_ddl_identifier(table_name: str) -> str:
    """Format a potentially qualified table name for DDL matching Postgres folding rules."""
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=False)
    if not parts:
        return quote_identifier(table_name)
    return ".".join(_format_identifier_part(part) for part in parts)


def _format_ddl_index_name(table_name: str, suffix: str) -> str:
    """Format a safe companion index name derived from a potentially qualified table name."""
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=False)
    slug = "_".join(parts) if parts else table_name.replace(".", "_")
    return _format_identifier_part(f"idx_{slug}_{suffix}")


def _postgres_session_index_statements(session_table: str) -> list[str]:
    """Return guarded companion index DDL statements for the ADK session table."""
    session_sql = _format_ddl_identifier(session_table)
    idx_app_user = _format_ddl_index_name(session_table, "app_user")
    idx_update_time = _format_ddl_index_name(session_table, "update_time")
    idx_state = _format_ddl_index_name(session_table, "state")
    return [
        f"CREATE INDEX IF NOT EXISTS {idx_app_user} ON {session_sql}(app_name, user_id);",
        f"CREATE INDEX IF NOT EXISTS {idx_update_time} ON {session_sql}(update_time DESC);",
        f"CREATE INDEX IF NOT EXISTS {idx_state} ON {session_sql} USING GIN (state) WHERE state != '{{}}'::jsonb;",
    ]


def _postgres_event_index_statements(adk_config: PsycopgADKConfig, events_table: str) -> list[str]:
    """Return guarded companion index DDL statements for the ADK events table."""
    _, covering_columns = _postgres_event_ddl_options(adk_config)
    events_sql = _format_ddl_identifier(events_table)
    idx_session = _format_ddl_index_name(events_table, "session")
    idx_app_timestamp = _format_ddl_index_name(events_table, "app_timestamp")
    indexes = [
        f"CREATE INDEX IF NOT EXISTS {idx_session} ON {events_sql}(session_id, timestamp ASC){covering_columns};",
        f"CREATE INDEX IF NOT EXISTS {idx_app_timestamp} ON {events_sql}(app_name, timestamp ASC);",
    ]
    if adk_config.get("enable_event_generated_columns", False):
        idx_author_gc = _format_ddl_index_name(events_table, "author_gc")
        idx_node_path_gc = _format_ddl_index_name(events_table, "node_path_gc")
        indexes.extend([
            f"CREATE INDEX IF NOT EXISTS {idx_author_gc} ON {events_sql}(session_id, author_gc, timestamp ASC);",
            f"CREATE INDEX IF NOT EXISTS {idx_node_path_gc} ON {events_sql}(session_id, node_path_gc, timestamp ASC);",
        ])
    return indexes


def _postgres_memory_index_statements(
    memory_table: str,
    use_fts: bool,
    enable_bm25: bool,
    vector_index_type: str,
    scann_num_leaves: int,
    scann_quantizer: str,
) -> list[str]:
    """Return guarded companion index DDL statements for the ADK memory table."""
    memory_sql = _format_ddl_identifier(memory_table)
    idx_app_scope = _format_ddl_index_name(memory_table, "app_scope_user_time")
    idx_scope = _format_ddl_index_name(memory_table, "scope")
    idx_session = _format_ddl_index_name(memory_table, "session")
    indexes: list[str] = [
        f"CREATE INDEX IF NOT EXISTS {idx_app_scope} ON {memory_sql}(app_name, scope, user_id, timestamp DESC);",
        f"CREATE INDEX IF NOT EXISTS {idx_scope} ON {memory_sql}(app_name, scope);",
        f"CREATE INDEX IF NOT EXISTS {idx_session} ON {memory_sql}(session_id);",
    ]

    if use_fts:
        idx_fts = _format_ddl_index_name(memory_table, "fts")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_fts} ON {memory_sql} USING GIN (to_tsvector('english', content_text));"
        )

    if enable_bm25:
        idx_bm25 = _format_ddl_index_name(memory_table, "bm25")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_bm25} ON {memory_sql} USING bm25 (content_text) WITH (text_config='english');"
        )

    if vector_index_type == "scann":
        if not isinstance(scann_num_leaves, int) or isinstance(scann_num_leaves, bool) or scann_num_leaves <= 0:
            msg = "extension_config['adk']['scann_num_leaves'] must be a positive integer"
            raise ImproperConfigurationError(msg)
        if scann_quantizer not in {"SQ8", "FP32"}:
            msg = "extension_config['adk']['scann_quantizer'] must be 'SQ8' or 'FP32'"
            raise ImproperConfigurationError(msg)
        idx_scann = _format_ddl_index_name(memory_table, "scann")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_scann} ON {memory_sql} USING scann (embedding) WITH (num_leaves = {scann_num_leaves}, quantizer = '{scann_quantizer}');"
        )
    elif vector_index_type == "ivfflat":
        idx_ivfflat = _format_ddl_index_name(memory_table, "ivfflat")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_ivfflat} ON {memory_sql} USING ivfflat (embedding vector_cosine_ops);"
        )
    elif vector_index_type == "hnsw":
        idx_hnsw = _format_ddl_index_name(memory_table, "hnsw")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_hnsw} ON {memory_sql} USING hnsw (embedding vector_cosine_ops);"
        )
    else:
        msg = f"Invalid vector_index_type '{vector_index_type}'. Must be one of: hnsw, ivfflat, scann"
        raise ImproperConfigurationError(msg)

    return indexes


def _postgres_memory_extensions(*, enable_bm25: bool) -> list[tuple[str, str]]:
    """Return PostgreSQL extension name and DDL pairs required by ADK memory."""
    extensions = [("vector", "CREATE EXTENSION IF NOT EXISTS vector")]
    if enable_bm25:
        extensions.append(("pg_textsearch", "CREATE EXTENSION IF NOT EXISTS pg_textsearch"))
    return extensions


def _refresh_psycopg_config_extension_flags(config: Any, installed_extensions: set[str]) -> bool:
    """Refresh cached PostgreSQL extension flags on PsycopgSyncConfig or PsycopgAsyncConfig."""
    statement_config = getattr(config, "statement_config", None)
    driver_features = getattr(config, "driver_features", None)
    if not isinstance(statement_config, StatementConfig) or not isinstance(driver_features, dict):
        return False

    detected = set(installed_extensions)
    existing_active = driver_features.get("active_extensions")
    if isinstance(existing_active, (set, frozenset, list, tuple)):
        detected.update(str(ext) for ext in existing_active)

    base_stmt_cfg = (
        statement_config.replace(dialect="postgres")
        if statement_config.dialect in {"pgvector", "pg_textsearch", "paradedb"}
        else statement_config
    )
    config.statement_config, config._pgvector_available, config._paradedb_available = resolve_postgres_extension_state(
        base_stmt_cfg, driver_features, detected
    )
    config._pg_textsearch_available = is_postgres_extension_active(driver_features, "pg_textsearch")
    config._pg_textsearch_probe_error = None
    return bool(config._pgvector_available)


def _postgres_event_ddl_options(adk_config: PsycopgADKConfig) -> "tuple[str, str]":
    generated_columns = ""
    if adk_config.get("enable_event_generated_columns", False):
        generated_columns = """,
            author_gc VARCHAR(256) GENERATED ALWAYS AS (event_data->>'author') STORED,
            node_path_gc TEXT GENERATED ALWAYS AS (event_data->'node_info'->>'path') STORED"""

    covering_columns = ""
    if adk_config.get("enable_covering_indexes", False):
        covering_columns = " INCLUDE (invocation_id)"

    return generated_columns, covering_columns


def _raise_missing_session(session_id: str) -> NoReturn:
    msg = f"Session {session_id} not found during append_event_and_update_state."
    raise ValueError(msg)


def _psycopg_scoped_state_queries(
    table: str, key_columns: "tuple[str, ...]"
) -> "tuple[pg_sql.Composed, pg_sql.Composed, pg_sql.Composed, pg_sql.Composed]":
    """Build parameterized psycopg queries for reading, ensuring, locking, and updating scoped state."""
    table_ident = _build_table_identifier(table)
    where_clause = pg_sql.SQL(" AND ").join(
        pg_sql.SQL("{col} = %s").format(col=pg_sql.Identifier(col)) for col in key_columns
    )
    cols = pg_sql.SQL(", ").join([
        *(pg_sql.Identifier(col) for col in key_columns),
        pg_sql.Identifier("state"),
        pg_sql.Identifier("update_time"),
    ])
    placeholders = pg_sql.SQL(", ").join(pg_sql.SQL("%s") for _ in range(len(key_columns) + 1))
    conflict_cols = pg_sql.SQL(", ").join(pg_sql.Identifier(col) for col in key_columns)

    select_query = pg_sql.SQL("SELECT state FROM {table} WHERE {where_clause}").format(
        table=table_ident, where_clause=where_clause
    )
    ensure_query = pg_sql.SQL(
        "INSERT INTO {table} ({cols}) VALUES ({placeholders}, CURRENT_TIMESTAMP) "
        "ON CONFLICT ({conflict_cols}) DO NOTHING"
    ).format(table=table_ident, cols=cols, placeholders=placeholders, conflict_cols=conflict_cols)
    lock_query = pg_sql.SQL("SELECT state FROM {table} WHERE {where_clause} FOR UPDATE").format(
        table=table_ident, where_clause=where_clause
    )
    update_query = pg_sql.SQL(
        "UPDATE {table} SET state = %s, update_time = CURRENT_TIMESTAMP WHERE {where_clause}"
    ).format(table=table_ident, where_clause=where_clause)
    return select_query, ensure_query, lock_query, update_query


def _decode_json_state(raw: Any) -> "dict[str, Any]":
    """Normalize a JSONB state value from psycopg into a dictionary."""
    if isinstance(raw, str):
        decoded = from_json(raw)
        return dict(decoded) if isinstance(decoded, Mapping) else {}
    if isinstance(raw, Mapping):
        return dict(raw)
    return {}


def _build_psycopg_scope_where(
    app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"]
) -> tuple[pg_sql.Composable, tuple[Any, ...]]:
    if scope_filter == "all":
        where = pg_sql.SQL("app_name = %s AND ((scope = 'user' AND user_id = %s) OR scope = 'app')")
        return where, (app_name, user_id)
    if scope_filter == "user":
        where = pg_sql.SQL("app_name = %s AND scope = 'user' AND user_id = %s")
        return where, (app_name, user_id)
    where = pg_sql.SQL("app_name = %s AND scope = 'app'")
    return where, (app_name,)


def _session_list_query(
    session_table: str,
    app_name: str,
    user_id: "str | None",
    column: str,
    direction: str,
    limit: "int | None",
    offset: int,
) -> "tuple[pg_sql.Composed, tuple[Any, ...]]":
    """Return the bounded session-list query and its bound values."""
    params: list[Any] = [app_name]
    user_filter = pg_sql.SQL("")
    if user_id is not None:
        params.append(user_id)
        user_filter = pg_sql.SQL(" AND user_id = %s")

    page_clause = pg_sql.SQL("")
    if limit is not None:
        params.extend((limit, offset))
        page_clause = pg_sql.SQL(" LIMIT %s OFFSET %s")

    column_sql = pg_sql.SQL("create_time") if column == "create_time" else pg_sql.SQL("update_time")
    direction_sql = pg_sql.SQL("DESC") if direction == "DESC" else pg_sql.SQL("ASC")

    query = pg_sql.SQL("""
    SELECT id, app_name, user_id, state, create_time, update_time
    FROM {table}
    WHERE app_name = %s{user_filter}
    ORDER BY {column} {direction}, id {direction}{page}
    """).format(
        table=_build_table_identifier(session_table),
        user_filter=user_filter,
        column=column_sql,
        direction=direction_sql,
        page=page_clause,
    )
    return query, tuple(params)
