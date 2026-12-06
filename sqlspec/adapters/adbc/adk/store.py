"""ADBC ADK store for Google Agent Development Kit session/event storage."""

import contextlib
import re
import struct
from collections.abc import Generator, Mapping
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Final, Literal, NotRequired, cast

from sqlspec.adapters.adbc._typing import AdbcNativeError, AdbcNotSupportedError
from sqlspec.adapters.adbc.core import (
    _DB2_INDEX_EXISTS_SQL,
    _DB2_TABLE_EXISTS_SQL,
    _TERADATA_INDEX_EXISTS_SQL,
    _TERADATA_TABLE_EXISTS_SQL,
    RECONCILE_ADBC_DIALECTS,
    create_teradata_mapped_exception,
    driver_kind_from_driver_name,
    is_postgres_dialect,
    is_shared_object_driver,
    is_sqlite_reconcile_target,
    resolve_dialect_from_config,
    resolve_reconcile_adbc_dialect,
    split_teradata_table_name,
)
from sqlspec.adapters.adbc.core import split_db2_table_name as _split_db2_table_name
from sqlspec.config import ADKConfig
from sqlspec.core.parameters import ParameterStyle, ParameterValidator
from sqlspec.data_dictionary import normalize_dialect_name
from sqlspec.exceptions import ImproperConfigurationError, SerializationConflictError, TransactionError
from sqlspec.extensions.adk import BaseSyncADKStore, StoredEvent, StoredSession, normalize_session_list_options
from sqlspec.extensions.adk.converters import merge_scoped_state
from sqlspec.extensions.adk.memory.store import BaseSyncADKMemoryStore
from sqlspec.migrations.schema import DropStatement, SchemaTarget, metadata_has_index, run_drop_statements_sync
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers import from_json, to_json

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.adapters.adbc.config import AdbcConfig
    from sqlspec.extensions.adk import SessionOrderBy, StoredMemory

__all__ = ("AdbcADKConfig", "AdbcADKMemoryStore", "AdbcADKStore", "decode_adbc_pgvector", "format_pgvector_literal")

logger = get_logger("sqlspec.adapters.adbc.adk.store")
_STORE_PARAMETER_VALIDATOR: Final[ParameterValidator] = ParameterValidator()


class AdbcADKConfig(ADKConfig):
    """ADBC-specific ADK extension settings.

    Use these keys inside ``extension_config["adk"]`` with the ADBC ADK stores.
    """

    enable_bm25: NotRequired[bool]
    """Enable pg_textsearch BM25 indexing for hybrid vector search on PostgreSQL. Defaults to False."""

    vector_dimensions: NotRequired[int]
    """Dimensions for the vector embedding column on PostgreSQL. Defaults to 768."""

    vector_index_type: NotRequired[Literal["hnsw", "ivfflat", "scann", "none"]]
    """Vector index type for PostgreSQL. Defaults to 'hnsw'."""

    scann_num_leaves: NotRequired[int]
    """Number of leaves for ScaNN index on PostgreSQL. Defaults to 100."""

    scann_quantizer: NotRequired[Literal["SQ8", "FP32"]]
    """Quantizer for ScaNN index on PostgreSQL. Defaults to 'SQ8'."""


DIALECT_POSTGRESQL: Final = "postgresql"
DIALECT_SQLITE: Final = "sqlite"
DIALECT_DUCKDB: Final = "duckdb"
DIALECT_BIGQUERY: Final = "bigquery"
DIALECT_SNOWFLAKE: Final = "snowflake"
DIALECT_ORACLE: Final = "oracle"
DIALECT_DB2: Final = "db2"
DIALECT_MSSQL: Final = "mssql"
DIALECT_GENERIC: Final = "generic"
DIALECT_TERADATA: Final = "teradata"

_DB2_WITH_DEFAULT_RE: Final[re.Pattern[str]] = re.compile(r"\bWITH\s+DEFAULT\b", re.IGNORECASE)
_SCHEMA_TARGET_PARSE_DIALECTS: Final[dict[str, str]] = {DIALECT_POSTGRESQL: "postgres", DIALECT_MSSQL: "tsql"}
_MAX_STATE_MERGE_ATTEMPTS: Final[int] = 8
_MAX_DUCKDB_MERGE_ATTEMPTS: Final[int] = 32
_DUCKDB_RETRYABLE_PATTERNS: Final = (
    "conflict",
    "serialization",
    "write-write",
    "transactioncontext",
    "duplicate",
    "unique",
    "primary key",
)
_ORACLE_UNIQUE_PATTERNS: Final = ("ora-00001", "unique constraint")
_DB2_UNIQUE_PATTERNS: Final = ("23505", "-803", "sql0803n", "unique", "duplicate")
_MSSQL_UNIQUE_PATTERNS: Final = ("2627", "2601", "23000", "unique", "duplicate")
_GENERIC_UNIQUE_PATTERNS: Final = ("23505", "2802", "unique", "duplicate", "constraint", "primary key")
_SQLITE_BUSY_PATTERNS: Final = ("database is locked", "busy", "sqlite_busy")
_ROW_LOCK_SELECT_SQL_TEMPLATES: Final[dict[str, str]] = {
    DIALECT_DB2: "SELECT state FROM {table} WHERE {where_clause} FETCH FIRST 1 ROWS ONLY FOR UPDATE WITH RS",
    DIALECT_MSSQL: "SELECT TOP 1 state FROM {table} WITH (UPDLOCK, HOLDLOCK) WHERE {where_clause}",
}

ADBC_TABLE_NOT_FOUND_PATTERNS: Final = (
    "no such table",
    "table or view does not exist",
    "relation does not exist",
    "does not exist",
    "table with name",
    "invalid object name",
    "undefined name",
    "ora-00942",
    "sql0204n",
    "error 3807",
)


class AdbcADKStore(BaseSyncADKStore["AdbcConfig"]):
    """ADBC synchronous ADK store for Arrow Database Connectivity.

    Implements session and event storage for Google Agent Development Kit
    using ADBC. ADBC provides a vendor-neutral API with Arrow-native data
    transfer across multiple databases (PostgreSQL, SQLite, DuckDB, etc.).

    Events use the clean-break contract: id, session_id, invocation_id,
    timestamp, and event_data. The full ADK Event payload is stored as a
    single JSON blob in event_data using a dialect-appropriate column type
    (JSONB for PostgreSQL, JSON for DuckDB and BigQuery, VARIANT for Snowflake,
    TEXT for SQLite and generic fallback).

    Provides:
        - Session state management with JSON serialization
        - Event history tracking via single event_data blob
        - Atomic event insert + session state update
        - Timezone-aware timestamps
        - Foreign key constraints with cascade delete
        - Database-agnostic SQL (supports multiple backends)

    Args:
        config: AdbcConfig with extension_config["adk"] settings.
    """

    __slots__ = ("_dialect",)

    def __init__(self, config: "AdbcConfig", *, read_config: "AdbcConfig | None" = None) -> None:
        """Initialize ADBC ADK store.

        Args:
            config: AdbcConfig instance (any ADBC driver).
            read_config: Optional compatible reader for pure reads.
        """
        super().__init__(config, read_config=read_config)
        self._dialect = self._detect_dialect()

    @property
    def dialect(self) -> str:
        """Return the detected database dialect."""
        return self._dialect

    def drop_tables(self) -> None:
        """Drop all ADK tables in FK-safe order, probing the Teradata catalog before each drop."""
        if self._dialect != DIALECT_TERADATA:
            super().drop_tables()
            return
        _run_guarded_drops(self._config, self.downgrade_drops())
        self._log_tables_dropped()

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the extension-downgrade drops, catalog-probed on Teradata."""
        if self._dialect != DIALECT_TERADATA:
            return super().downgrade_drops()
        tables = (
            self._metadata_table,
            self._user_state_table,
            self._app_state_table,
            self._events_table,
            self._session_table,
        )
        return [_teradata_guarded_drop(table) for table in tables]

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Reconcile session and event companion indexes for the active ADBC backend.

        Args:
            driver: Synchronous migration driver executing the reconciliation phase.
        """
        if self._dialect == DIALECT_SQLITE:
            for statement in (
                f"CREATE INDEX IF NOT EXISTS idx_{self._session_table}_app_user ON {self._session_table}(app_name, user_id)",
                f"CREATE INDEX IF NOT EXISTS idx_{self._session_table}_update_time ON {self._session_table}(update_time DESC)",
                f"CREATE INDEX IF NOT EXISTS idx_{self._events_table}_session ON {self._events_table}(session_id, timestamp ASC)",
            ):
                driver.execute(statement)
            return

        if self._dialect in {DIALECT_BIGQUERY, DIALECT_SNOWFLAKE}:
            return

        _reconcile_adbc_indexes_sync(driver, self._dialect, self._session_index_specs())

    def create_tables(self) -> None:
        """Create tables if they don't exist."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return

        self._create_tables()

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
        """Create a new session."""
        return self._create_session(
            session_id,
            app_name,
            user_id,
            state,
            owner_id,
            app_state_delta=app_state_delta,
            user_state_delta=user_state_delta,
        )

    def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: "int | timedelta | None" = None
    ) -> "StoredSession | None":
        """Get session by ID."""
        return self._get_session(app_name, user_id, session_id, renew_for=renew_for, read=renew_for is None)

    def update_session_state(self, app_name: str, user_id: str, session_id: str, state: "dict[str, Any]") -> None:
        """Update session state."""
        self._update_session_state(app_name, user_id, session_id, state)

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
        return self._list_sessions(
            app_name, user_id, order_by=order_by, descending=descending, limit=limit, offset=offset, read=True
        )

    def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete session and associated events."""
        self._delete_session(app_name, user_id, session_id)

    def append_event(self, event_record: StoredEvent) -> None:
        """Append an event to a session."""
        self._append_event(event_record)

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
        """Atomically append an event and update the session's durable state."""
        return self._append_event_and_update_state(
            event_record,
            app_name,
            user_id,
            session_id,
            state,
            app_state_delta=app_state_delta,
            user_state_delta=user_state_delta,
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
        return self._get_events(app_name, user_id, session_id, after_timestamp, limit, read=True)

    def delete_expired_events(self, before: datetime, app_name: "str | None" = None) -> int:
        """Delete events older than a timestamp."""
        return self._delete_expired_events(before, app_name)

    def delete_idle_sessions(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        """Delete sessions older than a timestamp."""
        return self._delete_idle_sessions(updated_before, app_name)

    def delete_idle_user_states(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        """Delete user state rows older than a timestamp."""
        return self._delete_idle_user_states(updated_before, app_name)

    def get_app_state(self, app_name: str) -> "dict[str, Any] | None":
        """Return app-scoped state."""
        return self._get_app_state(app_name)

    def get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any] | None":
        """Return user-scoped state."""
        return self._get_user_state(app_name, user_id)

    def upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        """Insert or replace app-scoped state."""
        self._upsert_app_state(app_name, state)

    def upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        """Insert or replace user-scoped state."""
        self._upsert_user_state(app_name, user_id, state)

    def get_metadata(self, key: str) -> "str | None":
        """Return a metadata value."""
        return self._get_metadata(key)

    def set_metadata(self, key: str, value: str) -> None:
        """Set a metadata value."""
        self._set_metadata(key, value)

    def _session_index_specs(self) -> list[tuple[str, str, str]]:
        """Return ordinary session and event companion index definitions."""
        session_slug = _adbc_index_slug(self._session_table)
        events_slug = _adbc_index_slug(self._events_table)
        return [
            (f"idx_{session_slug}_app_user", self._session_table, "app_name, user_id"),
            (f"idx_{session_slug}_update_time", self._session_table, "update_time DESC"),
            (f"idx_{events_slug}_session", self._events_table, "session_id, timestamp ASC"),
        ]

    def _adbc_target(self, table: str, ddl: str) -> SchemaTarget:
        """Build a dialect-aware SchemaTarget for one ADK table."""
        return _build_adbc_schema_target(self._dialect, table, ddl)

    def _schema_targets(self) -> "list[SchemaTarget]":
        """Construct dialect-aware SchemaTarget definitions for all ADK session tables."""
        ddl_targets = (
            (self._session_table, self._sessions_table_ddl()),
            (self._events_table, self._events_table_ddl()),
            (self._app_state_table, self._app_states_table_ddl()),
            (self._user_state_table, self._user_states_table_ddl()),
            (self._metadata_table, self._metadata_table_ddl()),
        )
        return [self._adbc_target(table, ddl) for table, ddl in ddl_targets]

    def _detect_dialect(self) -> str:
        """Detect ADBC driver dialect from connection config.

        Returns:
            Dialect identifier for DDL generation.
        """
        return _detect_adbc_adk_dialect(
            self._config,
            unknown_warning=(
                "Unknown ADBC driver: %s. Using generic SQL dialect. "
                "Consider using a direct adapter for better performance."
            ),
        )

    def _encode_timestamp(self, value: datetime) -> Any:
        if self._dialect == DIALECT_SQLITE:
            return value.timestamp()
        return value

    def _decode_timestamp(self, value: Any) -> datetime:
        if isinstance(value, datetime):
            return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(float(value), tz=UTC)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value)
            return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
        parsed = datetime.fromisoformat(str(value))
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)

    def _serialize_state(self, state: "dict[str, Any]") -> str:
        """Serialize state dictionary to JSON string.

        Args:
            state: State dictionary to serialize.

        Returns:
            JSON string.
        """
        return to_json(state)

    def _deserialize_state(self, data: Any) -> "dict[str, Any]":
        """Deserialize state data from JSON string, bytes, or native mapping.

        Args:
            data: JSON string, bytes, or mapping from database.

        Returns:
            Deserialized state dictionary.
        """
        if data is None:
            return {}
        if isinstance(data, Mapping):
            return dict(data)
        if isinstance(data, (bytes, bytearray)):
            return cast("dict[str, Any]", from_json(bytes(data)))
        return cast("dict[str, Any]", from_json(str(data)))

    def _serialize_json_field(self, value: Any) -> "str | None":
        """Serialize optional JSON field for event storage.

        Args:
            value: Value to serialize (dict or None).

        Returns:
            Serialized JSON string or None.
        """
        if value is None:
            return None
        return to_json(value)

    def _json_storage_type(self) -> str:
        if self._dialect == DIALECT_POSTGRESQL:
            return "JSONB"
        if self._dialect in {DIALECT_DUCKDB, DIALECT_BIGQUERY}:
            return "JSON"
        if self._dialect == DIALECT_SNOWFLAKE:
            return "VARIANT"
        if self._dialect == DIALECT_ORACLE:
            return "CLOB"
        if self._dialect == DIALECT_TERADATA:
            return "JSON"
        if self._dialect == DIALECT_DB2:
            return "CLOB(1M)"
        if self._dialect == DIALECT_MSSQL:
            return "NVARCHAR(MAX)"
        return "TEXT"

    def _timestamp_storage_type(self) -> str:
        if self._dialect == DIALECT_POSTGRESQL:
            return "TIMESTAMPTZ"
        if self._dialect == DIALECT_SNOWFLAKE:
            return "TIMESTAMP_TZ"
        if self._dialect == DIALECT_SQLITE:
            return "REAL"
        if self._dialect == DIALECT_ORACLE:
            return "TIMESTAMP WITH TIME ZONE"
        if self._dialect == DIALECT_TERADATA:
            return "TIMESTAMP(6) WITH TIME ZONE"
        if self._dialect == DIALECT_DB2:
            return "TIMESTAMP"
        if self._dialect == DIALECT_MSSQL:
            return "DATETIME2"
        return "TIMESTAMP"

    def _deserialize_json_field(self, data: Any) -> "dict[str, Any] | None":
        """Deserialize optional JSON field from database.

        Args:
            data: JSON string, bytes, mapping, or None from database.

        Returns:
            Deserialized dictionary or None.
        """
        if data is None:
            return None
        if isinstance(data, Mapping):
            return dict(data)
        if isinstance(data, (bytes, bytearray)):
            return cast("dict[str, Any]", from_json(bytes(data)))
        return cast("dict[str, Any]", from_json(str(data)))

    def _sessions_table_ddl(self) -> str:
        """Get CREATE TABLE SQL for sessions with dialect dispatch.

        Returns:
            SQL statement to create adk_sessions table.
        """
        if self._dialect == DIALECT_TERADATA:
            return _teradata_ddl(self._sessions_ddl_db2())
        if self._dialect == DIALECT_POSTGRESQL:
            return self._sessions_ddl_postgresql()
        if self._dialect == DIALECT_SQLITE:
            return self._sessions_ddl_sqlite()
        if self._dialect == DIALECT_DUCKDB:
            return self._sessions_ddl_duckdb()
        if self._dialect == DIALECT_BIGQUERY:
            return self._sessions_ddl_bigquery()
        if self._dialect == DIALECT_SNOWFLAKE:
            return self._sessions_ddl_snowflake()
        if self._dialect == DIALECT_ORACLE:
            return self._sessions_ddl_oracle()
        if self._dialect == DIALECT_DB2:
            return self._sessions_ddl_db2()
        if self._dialect == DIALECT_MSSQL:
            return self._sessions_ddl_mssql()
        return self._sessions_ddl_generic()

    def _sessions_ddl_postgresql(self) -> str:
        """PostgreSQL DDL with JSONB and TIMESTAMPTZ.

        Returns:
            SQL to create sessions table optimized for PostgreSQL.
        """
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._session_table} (
            id VARCHAR(128) PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL{owner_id_ddl},
            state JSONB NOT NULL DEFAULT '{{}}'::jsonb,
            create_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """

    def _sessions_ddl_sqlite(self) -> str:
        """SQLite DDL with TEXT and REAL timestamps.

        Returns:
            SQL to create sessions table optimized for SQLite.
        """
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._session_table} (
            id TEXT PRIMARY KEY,
            app_name TEXT NOT NULL,
            user_id TEXT NOT NULL{owner_id_ddl},
            state TEXT NOT NULL DEFAULT '{{}}',
            create_time REAL NOT NULL,
            update_time REAL NOT NULL
        )
        """

    def _sessions_ddl_duckdb(self) -> str:
        """DuckDB DDL with native JSON type.

        Returns:
            SQL to create sessions table optimized for DuckDB.
        """
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._session_table} (
            id VARCHAR(128) PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL{owner_id_ddl},
            state JSON NOT NULL,
            create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """

    def _sessions_ddl_bigquery(self) -> str:
        """BigQuery DDL with JSON and TIMESTAMP.

        Returns:
            SQL to create sessions table optimized for BigQuery.
        """
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._session_table} (
            id STRING NOT NULL,
            app_name STRING NOT NULL,
            user_id STRING NOT NULL{owner_id_ddl},
            state JSON NOT NULL,
            create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()
        )
        """

    def _sessions_ddl_snowflake(self) -> str:
        """Snowflake DDL with VARIANT type.

        Returns:
            SQL to create sessions table optimized for Snowflake.
        """
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._session_table} (
            id VARCHAR PRIMARY KEY,
            app_name VARCHAR NOT NULL,
            user_id VARCHAR NOT NULL{owner_id_ddl},
            state VARIANT NOT NULL,
            create_time TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            update_time TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
        )
        """

    def _sessions_ddl_oracle(self) -> str:
        """Oracle DDL with CLOB and TIMESTAMP WITH TIME ZONE."""
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        BEGIN
            EXECUTE IMMEDIATE 'CREATE TABLE {self._session_table} (
                id VARCHAR2(128) PRIMARY KEY,
                app_name VARCHAR2(128) NOT NULL,
                user_id VARCHAR2(128) NOT NULL{owner_id_ddl},
                state CLOB NOT NULL,
                create_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                update_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
            )';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE != -955 THEN
                    RAISE;
                END IF;
        END;
        """

    def _sessions_ddl_db2(self) -> str:
        """Db2 DDL with CLOB(1M) and TIMESTAMP."""
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE {self._session_table} (
            id VARCHAR(128) NOT NULL PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL{owner_id_ddl},
            state CLOB(1M) NOT NULL,
            create_time TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
            update_time TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP
        )
        """

    def _sessions_ddl_mssql(self) -> str:
        """SQL Server DDL with NVARCHAR(MAX) and DATETIME2."""
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        IF OBJECT_ID(N'{self._session_table}', N'U') IS NULL
        CREATE TABLE {self._session_table} (
            id NVARCHAR(128) NOT NULL PRIMARY KEY,
            app_name NVARCHAR(128) NOT NULL,
            user_id NVARCHAR(128) NOT NULL{owner_id_ddl},
            state NVARCHAR(MAX) NOT NULL,
            create_time DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
            update_time DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
        )
        """

    def _sessions_ddl_generic(self) -> str:
        """Generic SQL-92 compatible DDL fallback.

        Returns:
            SQL to create sessions table using generic types.
        """
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._session_table} (
            id VARCHAR(128) PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL{owner_id_ddl},
            state TEXT NOT NULL DEFAULT '{{}}',
            create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """

    def _events_table_ddl(self) -> str:
        """Get CREATE TABLE SQL for events with dialect dispatch.

        Returns:
            SQL statement to create adk_events table.
        """
        if self._dialect == DIALECT_TERADATA:
            return _teradata_ddl(self._events_ddl_db2())
        if self._dialect == DIALECT_POSTGRESQL:
            return self._events_ddl_postgresql()
        if self._dialect == DIALECT_SQLITE:
            return self._events_ddl_sqlite()
        if self._dialect == DIALECT_DUCKDB:
            return self._events_ddl_duckdb()
        if self._dialect == DIALECT_BIGQUERY:
            return self._events_ddl_bigquery()
        if self._dialect == DIALECT_SNOWFLAKE:
            return self._events_ddl_snowflake()
        if self._dialect == DIALECT_ORACLE:
            return self._events_ddl_oracle()
        if self._dialect == DIALECT_DB2:
            return self._events_ddl_db2()
        if self._dialect == DIALECT_MSSQL:
            return self._events_ddl_mssql()
        return self._events_ddl_generic()

    def _events_ddl_postgresql(self) -> str:
        """PostgreSQL DDL for events table.

        Returns:
            SQL to create events table optimized for PostgreSQL.
        """
        return f"""
        CREATE TABLE IF NOT EXISTS {self._events_table} (
            id VARCHAR(128) PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            invocation_id VARCHAR(256),
            timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            event_data JSONB NOT NULL,
            FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE
        )
        """

    def _events_ddl_sqlite(self) -> str:
        """SQLite DDL for events table.

        Returns:
            SQL to create events table optimized for SQLite.
        """
        return f"""
        CREATE TABLE IF NOT EXISTS {self._events_table} (
            id TEXT PRIMARY KEY,
            app_name TEXT NOT NULL,
            user_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            invocation_id TEXT,
            timestamp REAL NOT NULL,
            event_data TEXT NOT NULL,
            FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE
        )
        """

    def _events_ddl_duckdb(self) -> str:
        """DuckDB DDL for events table.

        Returns:
            SQL to create events table optimized for DuckDB.
        """
        return f"""
        CREATE TABLE IF NOT EXISTS {self._events_table} (
            id VARCHAR(128) PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            invocation_id VARCHAR(256),
            timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            event_data JSON NOT NULL,
            FOREIGN KEY (session_id) REFERENCES {self._session_table}(id)
        )
        """

    def _events_ddl_bigquery(self) -> str:
        """BigQuery DDL for events table.

        Returns:
            SQL to create events table optimized for BigQuery.
        """
        return f"""
        CREATE TABLE IF NOT EXISTS {self._events_table} (
            id STRING NOT NULL,
            app_name STRING NOT NULL,
            user_id STRING NOT NULL,
            session_id STRING NOT NULL,
            invocation_id STRING,
            timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            event_data JSON NOT NULL
        )
        """

    def _events_ddl_snowflake(self) -> str:
        """Snowflake DDL for events table.

        Returns:
            SQL to create events table optimized for Snowflake.
        """
        return f"""
        CREATE TABLE IF NOT EXISTS {self._events_table} (
            id VARCHAR PRIMARY KEY,
            app_name VARCHAR NOT NULL,
            user_id VARCHAR NOT NULL,
            session_id VARCHAR NOT NULL,
            invocation_id VARCHAR,
            timestamp TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            event_data VARIANT NOT NULL,
            FOREIGN KEY (session_id) REFERENCES {self._session_table}(id)
        )
        """

    def _events_ddl_oracle(self) -> str:
        """Oracle DDL for events table."""
        return f"""
        BEGIN
            EXECUTE IMMEDIATE 'CREATE TABLE {self._events_table} (
                id VARCHAR2(128) PRIMARY KEY,
                app_name VARCHAR2(128) NOT NULL,
                user_id VARCHAR2(128) NOT NULL,
                session_id VARCHAR2(128) NOT NULL,
                invocation_id VARCHAR2(256),
                timestamp TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                event_data CLOB NOT NULL,
                FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE
            )';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE != -955 THEN
                    RAISE;
                END IF;
        END;
        """

    def _events_ddl_db2(self) -> str:
        """Db2 DDL for events table."""
        return f"""
        CREATE TABLE {self._events_table} (
            id VARCHAR(128) NOT NULL PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            invocation_id VARCHAR(256),
            timestamp TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
            event_data CLOB(1M) NOT NULL,
            FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE
        )
        """

    def _events_ddl_mssql(self) -> str:
        """SQL Server DDL for events table."""
        return f"""
        IF OBJECT_ID(N'{self._events_table}', N'U') IS NULL
        CREATE TABLE {self._events_table} (
            id NVARCHAR(128) NOT NULL PRIMARY KEY,
            app_name NVARCHAR(128) NOT NULL,
            user_id NVARCHAR(128) NOT NULL,
            session_id NVARCHAR(128) NOT NULL,
            invocation_id NVARCHAR(256),
            timestamp DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
            event_data NVARCHAR(MAX) NOT NULL,
            FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE
        )
        """

    def _events_ddl_generic(self) -> str:
        """Generic SQL-92 compatible DDL for events table.

        Returns:
            SQL to create events table using generic types.
        """
        return f"""
        CREATE TABLE IF NOT EXISTS {self._events_table} (
            id VARCHAR(128) PRIMARY KEY,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            session_id VARCHAR(128) NOT NULL,
            invocation_id VARCHAR(256),
            timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            event_data TEXT NOT NULL,
            FOREIGN KEY (session_id) REFERENCES {self._session_table}(id) ON DELETE CASCADE
        )
        """

    def _app_states_table_ddl(self) -> str:
        if self._dialect == DIALECT_BIGQUERY:
            return f"""
            CREATE TABLE IF NOT EXISTS {self._app_state_table} (
                app_name STRING NOT NULL,
                state JSON NOT NULL,
                update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()
            )
            """
        if self._dialect == DIALECT_ORACLE:
            return f"""
            BEGIN
                EXECUTE IMMEDIATE 'CREATE TABLE {self._app_state_table} (
                    app_name VARCHAR2(128) PRIMARY KEY,
                    state CLOB NOT NULL,
                    update_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL
                )';
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLCODE != -955 THEN
                        RAISE;
                    END IF;
            END;
            """
        if self._dialect == DIALECT_TERADATA:
            return _teradata_ddl(f"""
            CREATE TABLE {self._app_state_table} (
                app_name VARCHAR(128) NOT NULL PRIMARY KEY,
                state CLOB(1M) NOT NULL,
                update_time TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP
            )
            """)
        if self._dialect == DIALECT_DB2:
            return f"""
            CREATE TABLE {self._app_state_table} (
                app_name VARCHAR(128) NOT NULL PRIMARY KEY,
                state CLOB(1M) NOT NULL,
                update_time TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP
            )
            """
        if self._dialect == DIALECT_MSSQL:
            return f"""
            IF OBJECT_ID(N'{self._app_state_table}', N'U') IS NULL
            CREATE TABLE {self._app_state_table} (
                app_name NVARCHAR(128) NOT NULL PRIMARY KEY,
                state NVARCHAR(MAX) NOT NULL,
                update_time DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
            )
            """
        json_type = self._json_storage_type()
        timestamp_type = self._timestamp_storage_type()
        if self._dialect == DIALECT_SQLITE:
            default = ""
        elif self._dialect == DIALECT_SNOWFLAKE:
            default = " DEFAULT CURRENT_TIMESTAMP()"
        else:
            default = " DEFAULT CURRENT_TIMESTAMP"
        return f"""
        CREATE TABLE IF NOT EXISTS {self._app_state_table} (
            app_name VARCHAR(128) PRIMARY KEY,
            state {json_type} NOT NULL,
            update_time {timestamp_type} NOT NULL{default}
        )
        """

    def _user_states_table_ddl(self) -> str:
        if self._dialect == DIALECT_BIGQUERY:
            return f"""
            CREATE TABLE IF NOT EXISTS {self._user_state_table} (
                app_name STRING NOT NULL,
                user_id STRING NOT NULL,
                state JSON NOT NULL,
                update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()
            )
            """
        if self._dialect == DIALECT_ORACLE:
            return f"""
            BEGIN
                EXECUTE IMMEDIATE 'CREATE TABLE {self._user_state_table} (
                    app_name VARCHAR2(128) NOT NULL,
                    user_id VARCHAR2(128) NOT NULL,
                    state CLOB NOT NULL,
                    update_time TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                    PRIMARY KEY (app_name, user_id)
                )';
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLCODE != -955 THEN
                        RAISE;
                    END IF;
            END;
            """
        if self._dialect == DIALECT_TERADATA:
            return _teradata_ddl(f"""
            CREATE TABLE {self._user_state_table} (
                app_name VARCHAR(128) NOT NULL,
                user_id VARCHAR(128) NOT NULL,
                state CLOB(1M) NOT NULL,
                update_time TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
                PRIMARY KEY (app_name, user_id)
            )
            """)
        if self._dialect == DIALECT_DB2:
            return f"""
            CREATE TABLE {self._user_state_table} (
                app_name VARCHAR(128) NOT NULL,
                user_id VARCHAR(128) NOT NULL,
                state CLOB(1M) NOT NULL,
                update_time TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
                PRIMARY KEY (app_name, user_id)
            )
            """
        if self._dialect == DIALECT_MSSQL:
            return f"""
            IF OBJECT_ID(N'{self._user_state_table}', N'U') IS NULL
            CREATE TABLE {self._user_state_table} (
                app_name NVARCHAR(128) NOT NULL,
                user_id NVARCHAR(128) NOT NULL,
                state NVARCHAR(MAX) NOT NULL,
                update_time DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
                PRIMARY KEY (app_name, user_id)
            )
            """
        json_type = self._json_storage_type()
        timestamp_type = self._timestamp_storage_type()
        if self._dialect == DIALECT_SQLITE:
            default = ""
        elif self._dialect == DIALECT_SNOWFLAKE:
            default = " DEFAULT CURRENT_TIMESTAMP()"
        else:
            default = " DEFAULT CURRENT_TIMESTAMP"
        return f"""
        CREATE TABLE IF NOT EXISTS {self._user_state_table} (
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            state {json_type} NOT NULL,
            update_time {timestamp_type} NOT NULL{default},
            PRIMARY KEY (app_name, user_id)
        )
        """

    def _metadata_table_ddl(self) -> str:
        if self._dialect == DIALECT_BIGQUERY:
            return f"""
            CREATE TABLE IF NOT EXISTS {self._metadata_table} (
                key STRING NOT NULL,
                value STRING NOT NULL
            )
            """
        if self._dialect == DIALECT_ORACLE:
            return f"""
            BEGIN
                EXECUTE IMMEDIATE 'CREATE TABLE {self._metadata_table} (
                    key VARCHAR2(128) PRIMARY KEY,
                    value VARCHAR2(512) NOT NULL
                )';
            EXCEPTION
                WHEN OTHERS THEN
                    IF SQLCODE != -955 THEN
                        RAISE;
                    END IF;
            END;
            """
        if self._dialect == DIALECT_TERADATA:
            return _teradata_ddl(f"""
            CREATE TABLE {self._metadata_table} (
                "KEY" VARCHAR(128) NOT NULL PRIMARY KEY,
                value VARCHAR(512) NOT NULL
            )
            """)
        if self._dialect == DIALECT_DB2:
            return f"""
            CREATE TABLE {self._metadata_table} (
                "KEY" VARCHAR(128) NOT NULL PRIMARY KEY,
                value VARCHAR(512) NOT NULL
            )
            """
        if self._dialect == DIALECT_MSSQL:
            return f"""
            IF OBJECT_ID(N'{self._metadata_table}', N'U') IS NULL
            CREATE TABLE {self._metadata_table} (
                [key] NVARCHAR(128) NOT NULL PRIMARY KEY,
                value NVARCHAR(512) NOT NULL
            )
            """
        return f"""
        CREATE TABLE IF NOT EXISTS {self._metadata_table} (
            key VARCHAR(128) PRIMARY KEY,
            value VARCHAR(512) NOT NULL
        )
        """

    def _drop_app_states_table_sql(self) -> str:
        return _drop_table_sql_for_dialect(self._dialect, self._app_state_table)

    def _drop_user_states_table_sql(self) -> str:
        return _drop_table_sql_for_dialect(self._dialect, self._user_state_table)

    def _drop_metadata_table_sql(self) -> str:
        return _drop_table_sql_for_dialect(self._dialect, self._metadata_table)

    def _drop_tables_sql(self) -> "list[str]":
        """Get DROP TABLE SQL statements.

        Returns:
            List of SQL statements to drop tables and indexes.
        """
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            _drop_table_sql_for_dialect(self._dialect, self._events_table),
            _drop_table_sql_for_dialect(self._dialect, self._session_table),
        ]

    def _create_tables(self) -> None:
        """Create both sessions and events tables if they don't exist."""
        skip_indexes = self._dialect in {DIALECT_BIGQUERY, DIALECT_SNOWFLAKE}
        with self._config.provide_connection() as conn:
            cursor = conn.cursor()
            try:
                self._enable_foreign_keys(cursor, conn)

                _execute_table_ddl(cursor, self._dialect, self._session_table, self._sessions_table_ddl())
                conn.commit()

                if not skip_indexes:
                    _execute_index_ddl(
                        cursor,
                        self._dialect,
                        f"idx_{self._session_table}_app_user",
                        self._session_table,
                        "app_name, user_id",
                    )
                    conn.commit()

                    _execute_index_ddl(
                        cursor,
                        self._dialect,
                        f"idx_{self._session_table}_update_time",
                        self._session_table,
                        "update_time DESC",
                    )
                    conn.commit()

                _execute_table_ddl(cursor, self._dialect, self._events_table, self._events_table_ddl())
                conn.commit()

                if not skip_indexes:
                    _execute_index_ddl(
                        cursor,
                        self._dialect,
                        f"idx_{self._events_table}_session",
                        self._events_table,
                        "session_id, timestamp ASC",
                    )
                    conn.commit()

                _execute_table_ddl(cursor, self._dialect, self._app_state_table, self._app_states_table_ddl())
                conn.commit()

                _execute_table_ddl(cursor, self._dialect, self._user_state_table, self._user_states_table_ddl())
                conn.commit()

                _execute_table_ddl(cursor, self._dialect, self._metadata_table, self._metadata_table_ddl())
                conn.commit()
            finally:
                cursor.close()

    def _enable_foreign_keys(self, cursor: Any, conn: Any) -> None:
        """Enable foreign key constraints for SQLite.

        Args:
            cursor: Database cursor.
            conn: Database connection.
        """
        if self._dialect != DIALECT_SQLITE:
            return
        try:
            cursor.execute("PRAGMA foreign_keys = ON")
            conn.commit()
        except Exception:
            logger.debug("Foreign key enforcement not supported or already enabled")

    def _format_sql(self, sql: str) -> str:
        """Return SQL with dialect-appropriate positional placeholders."""
        if self._dialect == DIALECT_POSTGRESQL:
            return _postgresql_store_sql(sql)
        if self._dialect == DIALECT_ORACLE:
            return _oracle_store_sql(sql)
        return sql

    def _execute(self, cursor: Any, sql: str, params: "tuple[Any, ...] | list[Any]") -> Any:
        """Execute parameterized SQL using the current ADBC dialect's placeholder style."""
        return cursor.execute(self._format_sql(sql), params)

    def _session_list_query(
        self, app_name: str, user_id: "str | None", column: str, direction: str, limit: "int | None", offset: int
    ) -> "tuple[str, tuple[Any, ...]]":
        """Return the bounded session-list query in the current dialect's page grammar."""
        params: list[Any] = [app_name]
        where_clause = "app_name = ?"
        if user_id is not None:
            params.append(user_id)
            where_clause = f"{where_clause} AND user_id = ?"

        if self._dialect == DIALECT_TERADATA:
            order = f"{column} {direction}, id {direction}"
            top = f"TOP {int(limit)} " if limit is not None and not offset else ""
            page = ""
            if offset:
                if limit is None:
                    page = f" QUALIFY ROW_NUMBER() OVER (ORDER BY {order}) >= ?"
                    params.append(offset + 1)
                else:
                    page = f" QUALIFY ROW_NUMBER() OVER (ORDER BY {order}) BETWEEN ? AND ?"
                    params.extend((offset + 1, offset + limit))
            return (
                (
                    f"SELECT {top}id, app_name, user_id, state, create_time, update_time "
                    f"FROM {self._session_table} WHERE {where_clause}{page} ORDER BY {order}"
                ),
                tuple(params),
            )

        page_clause = ""
        if limit is not None:
            if self._dialect in {DIALECT_GENERIC, DIALECT_ORACLE, DIALECT_DB2, DIALECT_MSSQL}:
                params.extend((offset, limit))
                page_clause = "\n            OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
            else:
                params.extend((limit, offset))
                page_clause = "\n            LIMIT ? OFFSET ?"

        sql = f"""
        SELECT id, app_name, user_id, state, create_time, update_time
        FROM {self._session_table}
        WHERE {where_clause}
        ORDER BY {column} {direction}, id {direction}{page_clause}
        """
        return sql, tuple(params)

    def _json_placeholder(self) -> str:
        """Return a JSON parameter placeholder for the current dialect."""
        if self._dialect == DIALECT_POSTGRESQL:
            return "?::jsonb"
        if self._dialect == DIALECT_SNOWFLAKE:
            return "PARSE_JSON(?)"
        return "?"

    def _snowflake_state_merge_sql(self, table: str, key_columns: tuple[str, ...]) -> str:
        """Build a Snowflake MERGE upsert statement for app or user state tables."""
        source_cols = [*(f"? AS {col}" for col in key_columns), "PARSE_JSON(?) AS state", "? AS update_time"]
        join_predicate = " AND ".join(f"t.{col} = s.{col}" for col in key_columns)
        insert_cols = (*key_columns, "state", "update_time")
        insert_vals = ", ".join(f"s.{col}" for col in insert_cols)
        return (
            f"MERGE INTO {table} t USING (SELECT {', '.join(source_cols)}) s ON {join_predicate} "
            "WHEN MATCHED THEN UPDATE SET state = s.state, update_time = s.update_time "
            f"WHEN NOT MATCHED THEN INSERT ({', '.join(insert_cols)}) VALUES ({insert_vals})"
        )

    def _session_insert_sql_and_params(
        self, session_id: str, app_name: str, user_id: str, state_json: str, now_val: Any, owner_id: "Any | None"
    ) -> "tuple[str, tuple[Any, ...]]":
        """Build dialect-specific INSERT SQL and parameters for session creation."""
        state_placeholder = self._json_placeholder()
        if self._owner_id_column_name:
            columns = f"id, app_name, user_id, {self._owner_id_column_name}, state, create_time, update_time"
            params: tuple[Any, ...] = (session_id, app_name, user_id, owner_id, state_json, now_val, now_val)
            values_expr = f"?, ?, ?, ?, {state_placeholder}, ?, ?"
        else:
            columns = "id, app_name, user_id, state, create_time, update_time"
            params = (session_id, app_name, user_id, state_json, now_val, now_val)
            values_expr = f"?, ?, ?, {state_placeholder}, ?, ?"
        if self._dialect == DIALECT_SNOWFLAKE:
            sql = f"INSERT INTO {self._session_table} ({columns}) SELECT {values_expr}"
        else:
            sql = f"INSERT INTO {self._session_table} ({columns}) VALUES ({values_expr})"
        return sql, params

    def _create_session(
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
        """Create a new session and atomically merge any scoped state deltas.

        Args:
            session_id: Unique session identifier.
            app_name: Application name.
            user_id: User identifier.
            state: Initial session-only state dictionary.
            owner_id: Optional owner ID value for owner_id_column.
            app_state_delta: Optional app-scoped state delta to merge.
            user_state_delta: Optional user-scoped state delta to merge.

        Returns:
            Created session record with merged effective state view.
        """
        state_json = self._serialize_state(state)
        select_sql = f"""
        SELECT id, app_name, user_id, state, create_time, update_time
        FROM {self._session_table}
        WHERE app_name = ? AND user_id = ? AND id = ?
        """

        if self._dialect == DIALECT_BIGQUERY:
            now_dt = datetime.now(UTC)
            now_val = self._encode_timestamp(now_dt)
            sql, params = self._session_insert_sql_and_params(
                session_id, app_name, user_id, state_json, now_val, owner_id
            )
            with self._config.provide_connection() as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, sql, params)
                    conn.commit()
                finally:
                    cursor.close()
            merged_app = self._resolve_state_with_retry(
                self._app_state_table, ("app_name",), (app_name,), app_state_delta, now_dt
            )
            merged_user = self._resolve_state_with_retry(
                self._user_state_table, ("app_name", "user_id"), (app_name, user_id), user_state_delta, now_dt
            )
            result = self._get_session(app_name, user_id, session_id)
            if result is None:
                msg = "Failed to fetch created session"
                raise RuntimeError(msg)
            return StoredSession(
                id=result["id"],
                app_name=result["app_name"],
                user_id=result["user_id"],
                state=merge_scoped_state(result["state"], merged_app, merged_user),
                create_time=result["create_time"],
                update_time=result["update_time"],
            )

        max_attempts = self._max_state_merge_attempts()
        for attempt in range(max_attempts):
            try:
                with _provide_state_transaction(self._config, self._dialect) as conn:
                    cursor = conn.cursor()
                    try:
                        now_dt = datetime.now(UTC)
                        now_val = self._encode_timestamp(now_dt)
                        sql, params = self._session_insert_sql_and_params(
                            session_id, app_name, user_id, state_json, now_val, owner_id
                        )
                        self._execute(cursor, sql, params)
                        merged_app = self._resolve_state(
                            cursor, self._app_state_table, ("app_name",), (app_name,), app_state_delta, now_dt
                        )
                        merged_user = self._resolve_state(
                            cursor,
                            self._user_state_table,
                            ("app_name", "user_id"),
                            (app_name, user_id),
                            user_state_delta,
                            now_dt,
                        )
                        self._execute(cursor, select_sql, (app_name, user_id, session_id))
                        row = cursor.fetchone()
                        conn.commit()
                    finally:
                        cursor.close()
                row = _require_created_session_row(row)
                return StoredSession(
                    id=row[0],
                    app_name=row[1],
                    user_id=row[2],
                    state=merge_scoped_state(self._deserialize_state(row[3]), merged_app, merged_user),
                    create_time=self._decode_timestamp(row[4]),
                    update_time=self._decode_timestamp(row[5]),
                )
            except Exception as exc:
                if self._is_retryable_error(exc) and attempt + 1 < max_attempts:
                    continue
                if isinstance(exc, _StateWriteConflictError) or self._is_retryable_error(exc):
                    msg = f"Failed to merge scoped state after {max_attempts} attempts for session {session_id}"
                    raise SerializationConflictError(msg) from exc
                raise

        msg = f"Failed to merge scoped state after {max_attempts} attempts for session {session_id}"
        raise SerializationConflictError(msg)

    def _get_session(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        *,
        renew_for: "int | timedelta | None" = None,
        read: bool = False,
    ) -> "StoredSession | None":
        """Get session by ID.

        Args:
            read: Whether this call permits offloading a pure read.
            app_name: Application name.
            user_id: User identifier.
            session_id: Session identifier.
            renew_for: If positive, touch the session update timestamp.

        Returns:
            Session record or None if not found.
        """
        if self._is_renewal_requested(renew_for):
            now_val = self._encode_timestamp(datetime.now(UTC))
            sql = f"""
            UPDATE {self._session_table}
            SET update_time = ?
            WHERE app_name = ? AND user_id = ? AND id = ?
            """
            params: tuple[Any, ...] = (now_val, app_name, user_id, session_id)
            select_after_update = True
        else:
            sql = f"""
            SELECT id, app_name, user_id, state, create_time, update_time
            FROM {self._session_table}
            WHERE app_name = ? AND user_id = ? AND id = ?
            """
            params = (app_name, user_id, session_id)
            select_after_update = False

        try:
            with self._provide_replica_connection(primary=not read) as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, sql, params)
                    if select_after_update:
                        conn.commit()
                        self._execute(
                            cursor,
                            f"""
                            SELECT id, app_name, user_id, state, create_time, update_time
                            FROM {self._session_table}
                            WHERE app_name = ? AND user_id = ? AND id = ?
                            """,
                            (app_name, user_id, session_id),
                        )
                    row = cursor.fetchone()

                    if row is None:
                        return None

                    return StoredSession(
                        id=row[0],
                        app_name=row[1],
                        user_id=row[2],
                        state=self._deserialize_state(row[3]),
                        create_time=self._decode_timestamp(row[4]),
                        update_time=self._decode_timestamp(row[5]),
                    )
                finally:
                    cursor.close()
        except Exception as e:
            error_msg = str(e).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return None
            raise

    def _update_session_state(self, app_name: str, user_id: str, session_id: str, state: "dict[str, Any]") -> None:
        """Update session state.

        Args:
            app_name: Application name.
            user_id: User identifier.
            session_id: Session identifier.
            state: New state dictionary (replaces existing state).
        """
        state_json = self._serialize_state(state)
        now_val = self._encode_timestamp(datetime.now(UTC))
        sql = f"""
        UPDATE {self._session_table}
        SET state = {self._json_placeholder()}, update_time = ?
        WHERE app_name = ? AND user_id = ? AND id = ?
        """

        with self._config.provide_connection() as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, sql, (state_json, now_val, app_name, user_id, session_id))
                conn.commit()
            finally:
                cursor.close()

    def _delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete session and all associated events (cascade).

        Args:
            app_name: Application name.
            user_id: User identifier.
            session_id: Session identifier.
        """
        owner_check_sql = f"SELECT 1 FROM {self._session_table} WHERE app_name = ? AND user_id = ? AND id = ?"
        delete_events_sql = f"DELETE FROM {self._events_table} WHERE app_name = ? AND user_id = ? AND session_id = ?"
        delete_session_sql = f"DELETE FROM {self._session_table} WHERE app_name = ? AND user_id = ? AND id = ?"

        with _adbc_atomic_connection(self._config, self._dialect) as conn:
            cursor = conn.cursor()
            try:
                self._enable_foreign_keys(cursor, conn)
                if self._dialect == DIALECT_DUCKDB:
                    self._execute(cursor, owner_check_sql, (app_name, user_id, session_id))
                    if cursor.fetchone() is None:
                        return
                self._execute(cursor, delete_events_sql, (app_name, user_id, session_id))
                if self._dialect == DIALECT_DUCKDB:
                    conn.commit()
                self._execute(cursor, delete_session_sql, (app_name, user_id, session_id))
                conn.commit()
            finally:
                cursor.close()

    def _list_sessions(
        self,
        app_name: str,
        user_id: "str | None" = None,
        *,
        order_by: "SessionOrderBy" = "update_time",
        descending: bool = True,
        limit: "int | None" = None,
        offset: "int | None" = None,
        read: bool = False,
    ) -> "list[StoredSession]":
        """List sessions for an app, optionally filtered by user.

        Args:
            read: Whether this call permits offloading a pure read.
            app_name: Application name.
            user_id: User identifier. If None, lists all sessions for the app.
            order_by: Timestamp column to sort on.
            descending: Sort direction for the timestamp column and the id tie-break.
            limit: Maximum number of sessions to return.
            offset: Number of leading rows to skip.

        Returns:
            List of session records.
        """
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return []

        sql, params = self._session_list_query(app_name, user_id, column, direction, page_limit, page_offset)

        try:
            with self._provide_replica_connection(primary=not read) as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, sql, params)
                    rows = cursor.fetchall()

                    return [
                        StoredSession(
                            id=row[0],
                            app_name=row[1],
                            user_id=row[2],
                            state=self._deserialize_state(row[3]),
                            create_time=self._decode_timestamp(row[4]),
                            update_time=self._decode_timestamp(row[5]),
                        )
                        for row in rows
                    ]
                finally:
                    cursor.close()
        except Exception as e:
            error_msg = str(e).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return []
            raise

    def _insert_event(self, event_record: "StoredEvent") -> None:
        """Insert an event record into the events table when the owning session exists.

        Args:
            event_record: Event record to store.
        """
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        event_data = self._serialize_json_field(event_record["event_data"])
        use_returning = self._dialect in {DIALECT_SQLITE, DIALECT_POSTGRESQL, DIALECT_DUCKDB}
        if self._dialect == DIALECT_DB2:
            select_expr = (
                "SELECT CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(128)), "
                "CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(256)), CAST(? AS TIMESTAMP), CAST(? AS CLOB(1M))"
            )
        else:
            select_expr = f"SELECT ?, ?, ?, ?, ?, ?, {self._json_placeholder()}"
        returning_clause = " RETURNING 1" if use_returning else ""
        sql = (
            f"INSERT INTO {self._events_table} "
            "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
            f"{select_expr} FROM {self._session_table} "
            f"WHERE id = ? AND app_name = ? AND user_id = ?{returning_clause}"
        )

        with _adbc_atomic_connection(self._config, self._dialect) as conn:
            cursor = conn.cursor()
            try:
                self._execute(
                    cursor,
                    sql,
                    (
                        event_record["id"],
                        app_name,
                        user_id,
                        session_id,
                        event_record["invocation_id"],
                        self._encode_timestamp(event_record["timestamp"]),
                        event_data,
                        session_id,
                        app_name,
                        user_id,
                    ),
                )
                if use_returning:
                    inserted = cursor.fetchone() is not None
                else:
                    rowcount = getattr(cursor, "rowcount", None)
                    if isinstance(rowcount, int) and rowcount == 0:
                        inserted = False
                    elif isinstance(rowcount, int) and rowcount < 0:
                        self._execute(
                            cursor,
                            f"SELECT 1 FROM {self._session_table} WHERE id = ? AND app_name = ? AND user_id = ?",
                            (session_id, app_name, user_id),
                        )
                        inserted = cursor.fetchone() is not None
                    else:
                        inserted = True
                if not inserted:
                    with contextlib.suppress(Exception):
                        conn.rollback()
                    msg = f"Session {session_id} not found for app={app_name!r}, user={user_id!r}"
                    raise ValueError(msg)
                conn.commit()
            finally:
                cursor.close()

    def _append_event_and_update_state(
        self,
        event_record: "StoredEvent",
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        *,
        app_state_delta: "dict[str, Any] | None" = None,
        user_state_delta: "dict[str, Any] | None" = None,
    ) -> StoredSession:
        """Atomically insert an event, update session state, and merge scoped state deltas.

        Args:
            event_record: Event record to store.
            app_name: Application name.
            user_id: User identifier.
            session_id: Session identifier whose state should be updated.
            state: Post-append durable session-only state snapshot.
            app_state_delta: Optional app-scoped state delta to merge.
            user_state_delta: Optional user-scoped state delta to merge.

        Returns:
            Updated session record with merged effective state view.
        """
        if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
            app_name,
            user_id,
            session_id,
        ):
            msg = (
                f"Event scope ({event_record['app_name']!r}, {event_record['user_id']!r}, "
                f"{event_record['session_id']!r}) does not match target ({app_name!r}, {user_id!r}, {session_id!r})."
            )
            raise ValueError(msg)

        if self._dialect == DIALECT_SNOWFLAKE:
            insert_sql = (
                f"INSERT INTO {self._events_table} "
                "(id, app_name, user_id, session_id, invocation_id, timestamp, event_data) "
                f"SELECT ?, ?, ?, ?, ?, ?, {self._json_placeholder()}"
            )
        else:
            insert_sql = f"""
            INSERT INTO {self._events_table} (
                id, app_name, user_id, session_id, invocation_id, timestamp, event_data
            ) VALUES (?, ?, ?, ?, ?, ?, {self._json_placeholder()})
            """
        update_sql = f"""
        UPDATE {self._session_table}
        SET state = {self._json_placeholder()}, update_time = ?
        WHERE app_name = ? AND user_id = ? AND id = ?
        """
        select_sql = f"""
        SELECT id, app_name, user_id, state, create_time, update_time
        FROM {self._session_table}
        WHERE app_name = ? AND user_id = ? AND id = ?
        """
        state_json = self._serialize_state(state)
        event_data = self._serialize_json_field(event_record["event_data"])
        event_params = (
            event_record["id"],
            event_record["app_name"],
            event_record["user_id"],
            event_record["session_id"],
            event_record["invocation_id"],
            self._encode_timestamp(event_record["timestamp"]),
            event_data,
        )

        if self._dialect == DIALECT_BIGQUERY:
            now_dt = datetime.now(UTC)
            now_val = self._encode_timestamp(now_dt)
            with self._config.provide_connection() as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, update_sql, (state_json, now_val, app_name, user_id, session_id))
                    self._execute(cursor, select_sql, (app_name, user_id, session_id))
                    row = cursor.fetchone()
                    if row is None:
                        with contextlib.suppress(Exception):
                            conn.rollback()
                        msg = f"Session {session_id} not found during append_event_and_update_state."
                        raise ValueError(msg)
                    self._execute(cursor, insert_sql, event_params)
                    conn.commit()
                finally:
                    cursor.close()
            merged_app = self._resolve_state_with_retry(
                self._app_state_table, ("app_name",), (app_name,), app_state_delta, now_dt
            )
            merged_user = self._resolve_state_with_retry(
                self._user_state_table, ("app_name", "user_id"), (app_name, user_id), user_state_delta, now_dt
            )
            return StoredSession(
                id=row[0],
                app_name=row[1],
                user_id=row[2],
                state=merge_scoped_state(self._deserialize_state(row[3]), merged_app, merged_user),
                create_time=self._decode_timestamp(row[4]),
                update_time=self._decode_timestamp(row[5]),
            )

        max_attempts = self._max_state_merge_attempts()
        for attempt in range(max_attempts):
            try:
                with _provide_state_transaction(self._config, self._dialect) as conn:
                    cursor = conn.cursor()
                    try:
                        now_dt = datetime.now(UTC)
                        now_val = self._encode_timestamp(now_dt)
                        self._execute(cursor, update_sql, (state_json, now_val, app_name, user_id, session_id))
                        self._execute(cursor, select_sql, (app_name, user_id, session_id))
                        row = cursor.fetchone()
                        if row is None:
                            with contextlib.suppress(Exception):
                                conn.rollback()
                            msg = f"Session {session_id} not found during append_event_and_update_state."
                            raise ValueError(msg)
                        self._execute(cursor, insert_sql, event_params)
                        merged_app = self._resolve_state(
                            cursor, self._app_state_table, ("app_name",), (app_name,), app_state_delta, now_dt
                        )
                        merged_user = self._resolve_state(
                            cursor,
                            self._user_state_table,
                            ("app_name", "user_id"),
                            (app_name, user_id),
                            user_state_delta,
                            now_dt,
                        )
                        conn.commit()
                    finally:
                        cursor.close()
                return StoredSession(
                    id=row[0],
                    app_name=row[1],
                    user_id=row[2],
                    state=merge_scoped_state(self._deserialize_state(row[3]), merged_app, merged_user),
                    create_time=self._decode_timestamp(row[4]),
                    update_time=self._decode_timestamp(row[5]),
                )
            except Exception as exc:
                if self._is_retryable_error(exc) and attempt + 1 < max_attempts:
                    continue
                if isinstance(exc, _StateWriteConflictError) or self._is_retryable_error(exc):
                    msg = f"Failed to merge scoped state after {max_attempts} attempts for session {session_id}"
                    raise SerializationConflictError(msg) from exc
                raise

        msg = f"Failed to merge scoped state after {max_attempts} attempts for session {session_id}"
        raise SerializationConflictError(msg)

    def _max_state_merge_attempts(self) -> int:
        """Return bounded retry budget for atomic state merges on the active dialect."""
        return _MAX_DUCKDB_MERGE_ATTEMPTS if self._dialect == DIALECT_DUCKDB else _MAX_STATE_MERGE_ATTEMPTS

    def _is_retryable_error(self, exc: Exception) -> bool:
        """Return True when an exception indicates a retryable lock, conflict, or CAS race."""
        if isinstance(exc, _StateWriteConflictError):
            return True
        if self._dialect == DIALECT_DUCKDB:
            return _is_error_matching(exc, _DUCKDB_RETRYABLE_PATTERNS)
        if self._dialect == DIALECT_SQLITE:
            return _is_error_matching(exc, _SQLITE_BUSY_PATTERNS)
        if self._dialect == DIALECT_DB2:
            return _is_error_matching(exc, _DB2_UNIQUE_PATTERNS)
        if self._dialect == DIALECT_MSSQL:
            return _is_error_matching(exc, _MSSQL_UNIQUE_PATTERNS)
        if self._dialect == DIALECT_TERADATA:
            return _is_error_matching(exc, _GENERIC_UNIQUE_PATTERNS) or _is_error_matching(
                exc, _DUCKDB_RETRYABLE_PATTERNS
            )
        return _is_error_matching(exc, _GENERIC_UNIQUE_PATTERNS)

    def _next_monotonic_timestamp(self, now_dt: datetime, expected_raw_time: Any) -> datetime:
        """Compute a monotonic UTC timestamp strictly greater than ``expected_raw_time``."""
        current_dt = self._decode_timestamp(expected_raw_time)
        candidate = now_dt if now_dt.tzinfo is not None else now_dt.replace(tzinfo=UTC)
        minimum_next = current_dt + timedelta(microseconds=1)
        return max(minimum_next, candidate)

    def _resolve_state(
        self,
        cursor: Any,
        table: str,
        key_columns: "tuple[str, ...]",
        key_values: "tuple[Any, ...]",
        delta: "dict[str, Any] | None",
        now_dt: datetime,
    ) -> "dict[str, Any]":
        """Read scoped state when delta is empty, otherwise merge delta using dialect strategy."""
        if not delta:
            return self._select_state(cursor, table, key_columns, key_values)
        return self._apply_state_delta(cursor, table, key_columns, key_values, delta, now_dt)

    def _select_state(
        self, cursor: Any, table: str, key_columns: "tuple[str, ...]", key_values: "tuple[Any, ...]"
    ) -> "dict[str, Any]":
        """Read current scoped state dictionary within an active cursor."""
        where_clause = " AND ".join(f"{col} = ?" for col in key_columns)
        self._execute(cursor, f"SELECT state FROM {table} WHERE {where_clause}", key_values)
        row = cursor.fetchone()
        return self._deserialize_state(row[0]) if row is not None else {}

    def _apply_state_delta(
        self,
        cursor: Any,
        table: str,
        key_columns: "tuple[str, ...]",
        key_values: "tuple[Any, ...]",
        delta: "dict[str, Any]",
        now_dt: datetime,
    ) -> "dict[str, Any]":
        """Atomically merge delta into app or user state using dialect locking or CAS."""
        where_clause = " AND ".join(f"{col} = ?" for col in key_columns)
        cols_sql = ", ".join(key_columns)
        key_placeholders = ", ".join("?" for _ in key_columns)
        now_val = self._encode_timestamp(now_dt)

        if self._dialect == DIALECT_POSTGRESQL:
            sql = (
                f"INSERT INTO {table} ({cols_sql}, state, update_time) "
                f"VALUES ({key_placeholders}, ?::jsonb, ?) "
                f"ON CONFLICT ({cols_sql}) DO UPDATE "
                f"SET state = COALESCE({table}.state, '{{}}'::jsonb) || EXCLUDED.state, "
                "update_time = EXCLUDED.update_time "
                "RETURNING state"
            )
            self._execute(cursor, sql, (*key_values, self._serialize_state(delta), now_val))
            row = cursor.fetchone()
            return self._deserialize_state(row[0]) if row is not None else dict(delta)

        if self._dialect == DIALECT_SQLITE:
            self._execute(cursor, f"SELECT state FROM {table} WHERE {where_clause}", key_values)
            row = cursor.fetchone()
            if row is not None:
                merged = self._deserialize_state(row[0])
                merged.update(delta)
                self._execute(
                    cursor,
                    f"UPDATE {table} SET state = ?, update_time = ? WHERE {where_clause}",
                    (self._serialize_state(merged), now_val, *key_values),
                )
                return merged
            merged = dict(delta)
            self._execute(
                cursor,
                f"INSERT INTO {table} ({cols_sql}, state, update_time) VALUES ({key_placeholders}, ?, ?)",
                (*key_values, self._serialize_state(merged), now_val),
            )
            return merged

        if self._dialect == DIALECT_ORACLE:
            select_locked = f"SELECT state FROM {table} WHERE {where_clause} FOR UPDATE"
            self._execute(cursor, select_locked, key_values)
            row = cursor.fetchone()
            if row is None:
                merged = dict(delta)
                insert_sql = f"INSERT INTO {table} ({cols_sql}, state, update_time) VALUES ({key_placeholders}, ?, ?)"
                try:
                    self._execute(cursor, insert_sql, (*key_values, self._serialize_state(merged), now_val))
                except Exception as exc:
                    if not _is_error_matching(exc, _ORACLE_UNIQUE_PATTERNS):
                        raise
                    self._execute(cursor, select_locked, key_values)
                    row = cursor.fetchone()
                    if row is None:
                        raise
                else:
                    return merged
            merged = self._deserialize_state(row[0])
            merged.update(delta)
            self._execute(
                cursor,
                f"UPDATE {table} SET state = ?, update_time = ? WHERE {where_clause}",
                (self._serialize_state(merged), now_val, *key_values),
            )
            return merged

        if self._dialect in _ROW_LOCK_SELECT_SQL_TEMPLATES:
            select_locked = _ROW_LOCK_SELECT_SQL_TEMPLATES[self._dialect].format(table=table, where_clause=where_clause)
            unique_patterns = _DB2_UNIQUE_PATTERNS if self._dialect == DIALECT_DB2 else _MSSQL_UNIQUE_PATTERNS
            self._execute(cursor, select_locked, key_values)
            row = cursor.fetchone()
            if row is not None:
                merged = self._deserialize_state(row[0])
                merged.update(delta)
                self._execute(
                    cursor,
                    f"UPDATE {table} SET state = ?, update_time = ? WHERE {where_clause}",
                    (self._serialize_state(merged), now_val, *key_values),
                )
                return merged
            merged = dict(delta)
            try:
                self._execute(
                    cursor,
                    f"INSERT INTO {table} ({cols_sql}, state, update_time) VALUES ({key_placeholders}, ?, ?)",
                    (*key_values, self._serialize_state(merged), now_val),
                )
            except Exception as exc:
                if _is_error_matching(exc, unique_patterns):
                    raise _StateWriteConflictError from exc
                raise
            return merged

        if self._dialect == DIALECT_DUCKDB:
            return self._apply_state_delta_duckdb(cursor, table, key_columns, key_values, delta, now_dt)

        return self._apply_state_delta_optimistic(cursor, table, key_columns, key_values, delta, now_dt)

    def _apply_state_delta_duckdb(
        self,
        cursor: Any,
        table: str,
        key_columns: "tuple[str, ...]",
        key_values: "tuple[Any, ...]",
        delta: "dict[str, Any]",
        now_dt: datetime,
    ) -> "dict[str, Any]":
        """Merge scoped state on DuckDB using ON CONFLICT insert and update_time CAS."""
        where_clause = " AND ".join(f"{col} = ?" for col in key_columns)
        cols_sql = ", ".join(key_columns)
        key_placeholders = ", ".join("?" for _ in key_columns)
        now_val = self._encode_timestamp(now_dt)

        insert_sql = (
            f"INSERT INTO {table} ({cols_sql}, state, update_time) "
            f"VALUES ({key_placeholders}, ?, ?) "
            f"ON CONFLICT ({cols_sql}) DO NOTHING RETURNING state"
        )
        self._execute(cursor, insert_sql, (*key_values, self._serialize_state(delta), now_val))
        inserted_row = cursor.fetchone()
        if inserted_row is not None:
            return self._deserialize_state(inserted_row[0])

        self._execute(cursor, f"SELECT state, update_time FROM {table} WHERE {where_clause}", key_values)
        existing = cursor.fetchone()
        if existing is None:
            raise _StateWriteConflictError

        expected_raw_time = existing[1]
        next_dt = self._next_monotonic_timestamp(now_dt, expected_raw_time)
        merged = self._deserialize_state(existing[0])
        merged.update(delta)
        update_sql = (
            f"UPDATE {table} SET state = ?, update_time = ? WHERE {where_clause} AND update_time = ? RETURNING state"
        )
        self._execute(
            cursor,
            update_sql,
            (self._serialize_state(merged), self._encode_timestamp(next_dt), *key_values, expected_raw_time),
        )
        updated_row = cursor.fetchone()
        if updated_row is None:
            raise _StateWriteConflictError
        return self._deserialize_state(updated_row[0])

    def _apply_state_delta_optimistic(
        self,
        cursor: Any,
        table: str,
        key_columns: "tuple[str, ...]",
        key_values: "tuple[Any, ...]",
        delta: "dict[str, Any]",
        now_dt: datetime,
    ) -> "dict[str, Any]":
        """Merge scoped state using update_time compare-and-swap on warehouse/generic dialects."""
        where_clause = " AND ".join(f"{col} = ?" for col in key_columns)
        cols_sql = ", ".join(key_columns)
        key_placeholders = ", ".join("?" for _ in key_columns)
        now_val = self._encode_timestamp(now_dt)

        self._execute(cursor, f"SELECT state, update_time FROM {table} WHERE {where_clause}", key_values)
        row = cursor.fetchone()
        if row is None:
            merged = dict(delta)
            serialized = self._serialize_state(merged)
            if self._dialect in {DIALECT_BIGQUERY, DIALECT_SNOWFLAKE}:
                insert_sql = (
                    f"INSERT INTO {table} ({cols_sql}, state, update_time) "
                    f"SELECT {key_placeholders}, {self._json_placeholder()}, ? "
                    f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE {where_clause})"
                )
                self._execute(cursor, insert_sql, (*key_values, serialized, now_val, *key_values))
                self._ensure_state_row_written(cursor, table, where_clause, key_values, now_dt)
                return merged

            insert_sql = (
                f"INSERT INTO {table} ({cols_sql}, state, update_time) "
                f"VALUES ({key_placeholders}, {self._json_placeholder()}, ?)"
            )
            try:
                self._execute(cursor, insert_sql, (*key_values, serialized, now_val))
            except Exception as exc:
                if _is_error_matching(exc, _GENERIC_UNIQUE_PATTERNS):
                    raise _StateWriteConflictError from exc
                raise
            return merged

        raw_state, expected_raw_time = row[0], row[1]
        next_dt = self._next_monotonic_timestamp(now_dt, expected_raw_time)
        next_val = self._encode_timestamp(next_dt)
        merged = self._deserialize_state(raw_state)
        merged.update(delta)
        update_sql = (
            f"UPDATE {table} SET state = {self._json_placeholder()}, update_time = ? "
            f"WHERE {where_clause} AND update_time = ?"
        )
        self._execute(cursor, update_sql, (self._serialize_state(merged), next_val, *key_values, expected_raw_time))
        self._ensure_state_row_written(cursor, table, where_clause, key_values, next_dt)
        return merged

    def _ensure_state_row_written(
        self, cursor: Any, table: str, where_clause: str, key_values: "tuple[Any, ...]", expected_dt: datetime
    ) -> None:
        """Raise ``_StateWriteConflictError`` when a CAS DML statement applied to zero rows."""
        rowcount = getattr(cursor, "rowcount", None)
        if isinstance(rowcount, int) and rowcount == 0:
            raise _StateWriteConflictError
        if isinstance(rowcount, int) and rowcount < 0:
            self._execute(cursor, f"SELECT update_time FROM {table} WHERE {where_clause}", key_values)
            check_row = cursor.fetchone()
            if check_row is None or self._decode_timestamp(check_row[0]) != expected_dt:
                raise _StateWriteConflictError

    def _resolve_state_with_retry(
        self,
        table: str,
        key_columns: "tuple[str, ...]",
        key_values: "tuple[Any, ...]",
        delta: "dict[str, Any] | None",
        now_dt: datetime,
    ) -> "dict[str, Any]":
        """Execute independent BigQuery scoped-state read or CAS retry outside session/event writes."""
        for attempt in range(_MAX_STATE_MERGE_ATTEMPTS):
            try:
                with self._config.provide_connection() as conn:
                    cursor = conn.cursor()
                    try:
                        merged = self._resolve_state(cursor, table, key_columns, key_values, delta, now_dt)
                        conn.commit()
                        return merged
                    finally:
                        cursor.close()
            except _StateWriteConflictError as exc:
                if attempt + 1 < _MAX_STATE_MERGE_ATTEMPTS:
                    now_dt = datetime.now(UTC)
                    continue
                msg = f"Failed to merge scoped state after {_MAX_STATE_MERGE_ATTEMPTS} attempts"
                raise SerializationConflictError(msg) from exc
        msg = f"Failed to merge scoped state after {_MAX_STATE_MERGE_ATTEMPTS} attempts"
        raise SerializationConflictError(msg)

    def _get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: "datetime | None" = None,
        limit: "int | None" = None,
        *,
        read: bool = False,
    ) -> "list[StoredEvent]":
        """List events for a session ordered chronologically ascending.

        When ``limit`` is set, selects the ``limit`` most recent events before
        re-ordering them chronologically ascending.

        Args:
            read: Whether this call permits offloading a pure read.
            app_name: Application name.
            user_id: User identifier.
            session_id: Session identifier.
            after_timestamp: Only return events after this time.
            limit: Maximum number of events to return.

        Returns:
            List of event records ordered chronologically ascending.
        """
        if limit is not None and (isinstance(limit, bool) or limit < 0):
            msg = "limit must be a non-negative integer"
            raise ValueError(msg)
        if limit == 0:
            return []

        where_clauses = ["s.app_name = ?", "s.user_id = ?", "s.id = ?"]
        params: list[Any] = [app_name, user_id, session_id]

        if after_timestamp is not None:
            where_clauses.append("e.timestamp > ?")
            params.append(self._encode_timestamp(after_timestamp))

        where_clause = " AND ".join(where_clauses)
        order_direction = "DESC" if limit is not None else "ASC"
        limit_clause = ""
        if limit is not None:
            if self._dialect == DIALECT_TERADATA:
                pass
            elif self._dialect in {DIALECT_GENERIC, DIALECT_ORACLE, DIALECT_DB2, DIALECT_MSSQL}:
                limit_clause = " OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY"
            else:
                limit_clause = " LIMIT ?"
            if self._dialect != DIALECT_TERADATA:
                params.append(limit)
        sql = f"""
        SELECT {f"TOP {int(limit)} " if self._dialect == DIALECT_TERADATA and limit is not None else ""}e.id, e.session_id, e.invocation_id, e.timestamp, e.event_data, s.app_name, s.user_id
        FROM {self._events_table} e
        JOIN {self._session_table} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id
        WHERE {where_clause}
        ORDER BY e.timestamp {order_direction}, e.id {order_direction}{limit_clause}
        """

        try:
            with self._provide_replica_connection(primary=not read) as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, sql, params)
                    rows = cursor.fetchall()
                    if limit is not None:
                        rows = list(reversed(rows))

                    return [
                        StoredEvent(
                            id=row[0],
                            session_id=row[1],
                            invocation_id=row[2] or "",
                            timestamp=self._decode_timestamp(row[3]),
                            event_data=self._deserialize_json_field(row[4]) or {},
                            app_name=row[5],
                            user_id=row[6],
                        )
                        for row in rows
                    ]
                finally:
                    cursor.close()
        except Exception as e:
            error_msg = str(e).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return []
            raise

    def _delete_expired_events(self, before: datetime, app_name: "str | None" = None) -> int:
        encoded_before = self._encode_timestamp(before)
        where = "WHERE timestamp < ?"
        params: tuple[Any, ...] = (encoded_before,)
        if app_name is not None:
            where += " AND app_name = ?"
            params = (encoded_before, app_name)
        count_sql = f"SELECT COUNT(*) FROM {self._events_table} {where}"
        delete_sql = f"DELETE FROM {self._events_table} {where}"

        try:
            with self._config.provide_connection() as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, count_sql, params)
                    row = cursor.fetchone()
                    count = int(row[0]) if row is not None else 0
                    self._execute(cursor, delete_sql, params)
                    conn.commit()
                    return count
                finally:
                    cursor.close()
        except Exception as exc:
            error_msg = str(exc).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return 0
            raise

    def _delete_idle_sessions(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        encoded_updated_before = self._encode_timestamp(updated_before)
        where = "WHERE update_time < ?"
        params: tuple[Any, ...] = (encoded_updated_before,)
        if app_name is not None:
            where += " AND app_name = ?"
            params = (encoded_updated_before, app_name)
        count_sql = f"SELECT COUNT(*) FROM {self._session_table} {where}"
        delete_events_sql = f"""
        DELETE FROM {self._events_table}
        WHERE session_id IN (SELECT id FROM {self._session_table} {where})
        """
        delete_sessions_sql = f"DELETE FROM {self._session_table} {where}"

        try:
            with _adbc_atomic_connection(self._config, self._dialect) as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, count_sql, params)
                    row = cursor.fetchone()
                    count = int(row[0]) if row is not None else 0
                    self._execute(cursor, delete_events_sql, params)
                    if self._dialect == DIALECT_DUCKDB:
                        conn.commit()
                    self._execute(cursor, delete_sessions_sql, params)
                    conn.commit()
                    return count
                finally:
                    cursor.close()
        except Exception as exc:
            error_msg = str(exc).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return 0
            raise

    def _delete_idle_user_states(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        encoded_updated_before = self._encode_timestamp(updated_before)
        where = "WHERE update_time < ?"
        params: tuple[Any, ...] = (encoded_updated_before,)
        if app_name is not None:
            where += " AND app_name = ?"
            params = (encoded_updated_before, app_name)
        count_sql = f"SELECT COUNT(*) FROM {self._user_state_table} {where}"
        delete_sql = f"DELETE FROM {self._user_state_table} {where}"

        try:
            with self._config.provide_connection() as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, count_sql, params)
                    row = cursor.fetchone()
                    count = int(row[0]) if row is not None else 0
                    self._execute(cursor, delete_sql, params)
                    conn.commit()
                    return count
                finally:
                    cursor.close()
        except Exception as exc:
            error_msg = str(exc).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return 0
            raise

    def _get_app_state(self, app_name: str) -> "dict[str, Any] | None":
        sql = f"SELECT state FROM {self._app_state_table} WHERE app_name = ?"
        try:
            with self._config.provide_connection() as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, sql, (app_name,))
                    row = cursor.fetchone()
                    return self._deserialize_state(row[0]) if row is not None else None
                finally:
                    cursor.close()
        except Exception as exc:
            error_msg = str(exc).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return None
            raise

    def _get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any] | None":
        sql = f"SELECT state FROM {self._user_state_table} WHERE app_name = ? AND user_id = ?"
        try:
            with self._config.provide_connection() as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, sql, (app_name, user_id))
                    row = cursor.fetchone()
                    return self._deserialize_state(row[0]) if row is not None else None
                finally:
                    cursor.close()
        except Exception as exc:
            error_msg = str(exc).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return None
            raise

    def _upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        now_val = self._encode_timestamp(datetime.now(UTC))
        serialized = self._serialize_state(state)
        if self._dialect == DIALECT_SNOWFLAKE:
            merge_sql = self._snowflake_state_merge_sql(self._app_state_table, ("app_name",))
            with _adbc_atomic_connection(self._config, self._dialect) as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, merge_sql, (app_name, serialized, now_val))
                    conn.commit()
                finally:
                    cursor.close()
            return
        delete_sql = f"DELETE FROM {self._app_state_table} WHERE app_name = ?"
        insert_sql = f"INSERT INTO {self._app_state_table} (app_name, state, update_time) VALUES (?, {self._json_placeholder()}, ?)"
        with _adbc_atomic_connection(self._config, self._dialect) as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, delete_sql, (app_name,))
                self._execute(cursor, insert_sql, (app_name, serialized, now_val))
                conn.commit()
            finally:
                cursor.close()

    def _upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        now_val = self._encode_timestamp(datetime.now(UTC))
        serialized = self._serialize_state(state)
        if self._dialect == DIALECT_SNOWFLAKE:
            merge_sql = self._snowflake_state_merge_sql(self._user_state_table, ("app_name", "user_id"))
            with _adbc_atomic_connection(self._config, self._dialect) as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, merge_sql, (app_name, user_id, serialized, now_val))
                    conn.commit()
                finally:
                    cursor.close()
            return
        delete_sql = f"DELETE FROM {self._user_state_table} WHERE app_name = ? AND user_id = ?"
        insert_sql = f"""
        INSERT INTO {self._user_state_table} (app_name, user_id, state, update_time)
        VALUES (?, ?, {self._json_placeholder()}, ?)
        """
        with _adbc_atomic_connection(self._config, self._dialect) as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, delete_sql, (app_name, user_id))
                self._execute(cursor, insert_sql, (app_name, user_id, serialized, now_val))
                conn.commit()
            finally:
                cursor.close()

    def _get_metadata(self, key: str) -> "str | None":
        key_col = _metadata_key_column(self._dialect)
        sql = f"SELECT value FROM {self._metadata_table} WHERE {key_col} = ?"
        try:
            with self._config.provide_connection() as conn:
                cursor = conn.cursor()
                try:
                    self._execute(cursor, sql, (key,))
                    row = cursor.fetchone()
                    return row[0] if row is not None else None
                finally:
                    cursor.close()
        except Exception as exc:
            error_msg = str(exc).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return None
            raise

    def _set_metadata(self, key: str, value: str) -> None:
        key_col = _metadata_key_column(self._dialect)
        delete_sql = f"DELETE FROM {self._metadata_table} WHERE {key_col} = ?"
        insert_sql = f"INSERT INTO {self._metadata_table} ({key_col}, value) VALUES (?, ?)"
        with _adbc_atomic_connection(self._config, self._dialect) as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, delete_sql, (key,))
                self._execute(cursor, insert_sql, (key, value))
                conn.commit()
            finally:
                cursor.close()

    def _append_event(self, event_record: StoredEvent) -> None:
        """Synchronous implementation of append_event."""
        self._insert_event(event_record)


class AdbcADKMemoryStore(BaseSyncADKMemoryStore["AdbcConfig"]):
    """ADBC synchronous ADK memory store for Arrow Database Connectivity."""

    __slots__ = ("_dialect", "_sqlite_fts_enabled")

    def __init__(self, config: "AdbcConfig", *, read_config: "AdbcConfig | None" = None) -> None:
        super().__init__(config, read_config=read_config)
        self._dialect = self._detect_dialect()
        self._sqlite_fts_enabled = (
            self._use_fts and self._dialect == DIALECT_SQLITE and is_sqlite_reconcile_target(config.connection_config)
        )
        if self._vector_dimensions <= 0:
            msg = "vector_dimensions must be a positive integer"
            raise ImproperConfigurationError(msg)

    @property
    def dialect(self) -> str:
        return self._dialect

    def drop_tables(self) -> None:
        """Drop the memory table, probing the Teradata catalog before dropping."""
        if self._dialect != DIALECT_TERADATA:
            super().drop_tables()
            return
        _run_guarded_drops(self._config, self.downgrade_drops())

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the extension-downgrade drops, catalog-probed on Teradata."""
        if self._dialect != DIALECT_TERADATA:
            return super().downgrade_drops()
        return [_teradata_guarded_drop(self._memory_table)]

    def prepare_reconcile_sync(self, driver: Any) -> None:
        """Validate PostgreSQL memory index settings before executing target DDL."""
        del driver
        if not self._enabled or self._dialect != DIALECT_POSTGRESQL:
            return
        self._postgres_memory_extra_index_specs()
        if self._enable_bm25 and getattr(self._config, "_pg_textsearch_available", None) is False:
            ensure_bm25 = getattr(self._config, "_ensure_pg_textsearch_available", None)
            if callable(ensure_bm25):
                ensure_bm25()

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Reconcile memory companion indexes and SQLite FTS5 objects on the migration driver.

        Args:
            driver: Synchronous migration driver executing the reconciliation phase.
        """
        if not self._enabled:
            return

        if self._dialect == DIALECT_SQLITE:
            for statement in self._memory_index_statements():
                driver.execute(statement)

            if not self._use_fts:
                return

            fts_statements = self._memory_fts_statements()
            if not fts_statements:
                return

            expected = list(fts_statements)
            rows = driver.select(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'trigger') AND lower(name) IN (?, ?, ?, ?)",
                tuple(name.lower() for name in expected),
            )
            existing = {
                str(row.get("name") or row.get("NAME") if isinstance(row, Mapping) else row[0]).lower() for row in rows
            }
            missing = [name for name in expected if name.lower() not in existing]
            if not missing:
                return

            for name in missing:
                driver.execute(fts_statements[name])

            if driver.select(f"SELECT 1 AS present FROM {self._memory_table} LIMIT 1"):
                driver.execute(self._memory_fts_rebuild_statement())
            return

        if self._dialect in {DIALECT_BIGQUERY, DIALECT_SNOWFLAKE}:
            return

        extra_specs = self._postgres_memory_extra_index_specs() if self._dialect == DIALECT_POSTGRESQL else ()
        _reconcile_adbc_indexes_sync(
            driver,
            self._dialect,
            self._memory_index_specs(),
            extra_statement_specs=extra_specs,
            extra_table_name=self._memory_table,
        )

    def create_tables(self) -> None:
        """Create tables if they don't exist."""
        if not self._enabled:
            return

        if not self.create_schema_enabled:
            self.reconcile_schema()
            return

        self._create_tables()

    def insert_memory_entries(self, entries: "list[StoredMemory]", owner_id: "object | None" = None) -> int:
        """Bulk insert memory entries with deduplication."""
        return self._insert_memory_entries(entries, owner_id)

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
        return self._search_entries(query, app_name, user_id, limit, scope_filter, embedding=embedding, read=True)

    def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Delete memory entries for a specific session, owned by an app and user."""
        return self._delete_entries_by_session(session_id, app_name=app_name, user_id=user_id)

    def delete_entries_older_than(self, days: int, app_name: "str | None" = None, scope: "str | None" = None) -> int:
        """Delete memory entries older than specified days."""
        return self._delete_entries_older_than(days, app_name, scope)

    def _memory_index_specs(self) -> list[tuple[str, str, str]]:
        """Return ordinary memory companion index definitions."""
        slug = _adbc_index_slug(self._memory_table)
        return [
            (f"idx_{slug}_app_scope_user_time", self._memory_table, "app_name, scope, user_id, timestamp DESC"),
            (f"idx_{slug}_scope", self._memory_table, "app_name, scope"),
            (f"idx_{slug}_session", self._memory_table, "session_id"),
        ]

    def _adbc_target(self, table: str, ddl: str) -> SchemaTarget:
        """Build a dialect-aware SchemaTarget for the ADK memory table."""
        return _build_adbc_schema_target(self._dialect, table, ddl)

    def _schema_targets(self) -> "list[SchemaTarget]":
        """Construct the dialect-aware SchemaTarget definition for the ADK memory table when enabled."""
        if not self._enabled:
            return []
        return [self._adbc_target(self._memory_table, self._memory_base_table_ddl())]

    def _pgvector_enabled(self) -> bool:
        if self._dialect != DIALECT_POSTGRESQL:
            return False
        pgvector_available = getattr(self._config, "_pgvector_available", None)
        return pgvector_available is not False

    def _ensure_postgres_vector_supported(self) -> None:
        if self._dialect != DIALECT_POSTGRESQL:
            msg = f"Vector embeddings in AdbcADKMemoryStore are only supported on PostgreSQL (current dialect: {self._dialect})."
            raise ImproperConfigurationError(msg)
        if getattr(self._config, "_pgvector_available", None) is False:
            msg = "PostgreSQL extension 'vector' (pgvector) is required for vector embeddings in AdbcADKMemoryStore."
            raise ImproperConfigurationError(msg)
        if self._vector_dimensions <= 0:
            msg = "vector_dimensions must be a positive integer."
            raise ImproperConfigurationError(msg)

    def _detect_dialect(self) -> str:
        return _detect_adbc_adk_dialect(
            self._config, unknown_warning="Unknown ADBC driver: %s. Using generic SQL dialect."
        )

    def _format_sql(self, sql: str) -> str:
        """Return SQL with dialect-appropriate positional placeholders."""
        if self._dialect == DIALECT_POSTGRESQL:
            return _postgresql_store_sql(sql)
        if self._dialect == DIALECT_ORACLE:
            return _oracle_store_sql(sql)
        return sql

    def _execute(self, cursor: Any, sql: str, params: "tuple[Any, ...] | list[Any]") -> Any:
        """Execute parameterized SQL using the current ADBC dialect's placeholder style."""
        return cursor.execute(self._format_sql(sql), params)

    def _json_placeholder(self) -> str:
        if self._dialect == DIALECT_POSTGRESQL:
            return "?::jsonb"
        return "?"

    def _serialize_json_field(self, value: Any) -> "str | None":
        if value is None:
            return None
        return to_json(value)

    def _encode_timestamp(self, value: datetime) -> Any:
        if self._dialect == DIALECT_SQLITE:
            return value.timestamp()
        return value

    def _decode_timestamp(self, value: Any) -> datetime:
        if isinstance(value, datetime):
            return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(float(value), tz=UTC)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value)
            return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
        parsed = datetime.fromisoformat(str(value))
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)

    def _memory_base_table_ddl(self) -> str:
        """Return the base CREATE TABLE DDL for the current dialect without FTS companions."""
        if self._dialect == DIALECT_TERADATA:
            return _teradata_ddl(self._memory_ddl_db2())
        if self._dialect == DIALECT_POSTGRESQL:
            return self._memory_ddl_postgresql()
        if self._dialect == DIALECT_SQLITE:
            return self._memory_ddl_sqlite()
        if self._dialect == DIALECT_DUCKDB:
            return self._memory_ddl_duckdb()
        if self._dialect == DIALECT_BIGQUERY:
            return self._memory_ddl_bigquery()
        if self._dialect == DIALECT_SNOWFLAKE:
            return self._memory_ddl_snowflake()
        if self._dialect == DIALECT_ORACLE:
            return self._memory_ddl_oracle()
        if self._dialect == DIALECT_DB2:
            return self._memory_ddl_db2()
        if self._dialect == DIALECT_MSSQL:
            return self._memory_ddl_mssql()
        return self._memory_ddl_generic()

    def _memory_table_ddl(self) -> str | list[str]:
        """Return memory table DDL, appending FTS5 companion statements on local SQLite."""
        if self._sqlite_fts_enabled:
            return [self._memory_base_table_ddl(), *self._memory_fts_statements().values()]
        return self._memory_base_table_ddl()

    def _memory_fts_statements(self) -> dict[str, str]:
        """Return ordered SQLite FTS5 virtual table and trigger DDL statements when enabled."""
        if not self._sqlite_fts_enabled:
            return {}
        table = self._memory_table
        return {
            f"{table}_fts": f"""
            CREATE VIRTUAL TABLE IF NOT EXISTS {table}_fts USING fts5(
                content_text,
                content={table},
                content_rowid=rowid
            )
            """,
            f"{table}_ai": f"""
            CREATE TRIGGER IF NOT EXISTS {table}_ai AFTER INSERT ON {table} BEGIN
                INSERT INTO {table}_fts(rowid, content_text) VALUES (new.rowid, new.content_text);
            END
            """,
            f"{table}_ad": f"""
            CREATE TRIGGER IF NOT EXISTS {table}_ad AFTER DELETE ON {table} BEGIN
                INSERT INTO {table}_fts({table}_fts, rowid, content_text)
                VALUES('delete', old.rowid, old.content_text);
            END
            """,
            f"{table}_au": f"""
            CREATE TRIGGER IF NOT EXISTS {table}_au AFTER UPDATE ON {table} BEGIN
                INSERT INTO {table}_fts({table}_fts, rowid, content_text)
                VALUES('delete', old.rowid, old.content_text);
                INSERT INTO {table}_fts(rowid, content_text) VALUES (new.rowid, new.content_text);
            END
            """,
        }

    def _memory_fts_rebuild_statement(self) -> str:
        """Return the SQLite FTS5 external-content rebuild statement."""
        table = self._memory_table
        return f"INSERT INTO {table}_fts({table}_fts) VALUES('rebuild')"

    def _memory_index_statements(self) -> list[str]:
        """Return SQLite ordinary CREATE INDEX statements for the memory table."""
        return [
            f"CREATE INDEX IF NOT EXISTS idx_{self._memory_table}_app_scope_user_time ON {self._memory_table}(app_name, scope, user_id, timestamp DESC)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._memory_table}_scope ON {self._memory_table}(app_name, scope)",
            f"CREATE INDEX IF NOT EXISTS idx_{self._memory_table}_session ON {self._memory_table}(session_id)",
        ]

    def _missing_fts_objects(self, cursor: Any) -> list[str]:
        """Return expected SQLite FTS5 object names missing from sqlite_master in creation order."""
        expected = list(self._memory_fts_statements())
        if not expected:
            return []
        self._execute(
            cursor,
            "SELECT name FROM sqlite_master WHERE type IN ('table', 'trigger') AND lower(name) IN (?, ?, ?, ?)",
            tuple(name.lower() for name in expected),
        )
        rows = cursor.fetchall() or []
        existing = {str(row[0]).lower() for row in rows}
        return [name for name in expected if name.lower() not in existing]

    def _memory_ddl_postgresql(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        embedding_line = (
            f"\n            embedding VECTOR({self._vector_dimensions})," if self._pgvector_enabled() else ""
        )
        return f"""
        CREATE TABLE IF NOT EXISTS {self._memory_table} (
            id VARCHAR(128) PRIMARY KEY,
            session_id VARCHAR(128) NOT NULL,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            scope VARCHAR(16) NOT NULL DEFAULT 'user',
            event_id VARCHAR(128) NOT NULL,
            author VARCHAR(256){owner_id_ddl},
            timestamp TIMESTAMPTZ NOT NULL,{embedding_line}
            content_json JSONB NOT NULL,
            content_text TEXT NOT NULL,
            metadata_json JSONB,
            inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (app_name, user_id, event_id)
        )
        """

    def _memory_ddl_sqlite(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._memory_table} (
            id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            app_name TEXT NOT NULL,
            user_id TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT 'user',
            event_id TEXT NOT NULL,
            author TEXT{owner_id_ddl},
            timestamp REAL NOT NULL,
            content_json TEXT NOT NULL,
            content_text TEXT NOT NULL,
            metadata_json TEXT,
            inserted_at REAL NOT NULL,
            UNIQUE (app_name, user_id, event_id)
        )
        """

    def _memory_ddl_duckdb(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._memory_table} (
            id VARCHAR(128) PRIMARY KEY,
            session_id VARCHAR(128) NOT NULL,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            scope VARCHAR(16) NOT NULL DEFAULT 'user',
            event_id VARCHAR(128) NOT NULL,
            author VARCHAR(256){owner_id_ddl},
            timestamp TIMESTAMP NOT NULL,
            content_json JSON NOT NULL,
            content_text TEXT NOT NULL,
            metadata_json JSON,
            inserted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (app_name, user_id, event_id)
        )
        """

    def _memory_ddl_bigquery(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._memory_table} (
            id STRING NOT NULL,
            session_id STRING NOT NULL,
            app_name STRING NOT NULL,
            user_id STRING NOT NULL,
            scope STRING NOT NULL DEFAULT 'user',
            event_id STRING NOT NULL,
            author STRING{owner_id_ddl},
            timestamp TIMESTAMP NOT NULL,
            content_json JSON NOT NULL,
            content_text STRING NOT NULL,
            metadata_json JSON,
            inserted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP()
        )
        """

    def _memory_ddl_snowflake(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._memory_table} (
            id VARCHAR PRIMARY KEY,
            session_id VARCHAR NOT NULL,
            app_name VARCHAR NOT NULL,
            user_id VARCHAR NOT NULL,
            scope VARCHAR NOT NULL DEFAULT 'user',
            event_id VARCHAR NOT NULL,
            author VARCHAR{owner_id_ddl},
            timestamp TIMESTAMP_TZ NOT NULL,
            content_json VARIANT NOT NULL,
            content_text TEXT NOT NULL,
            metadata_json VARIANT,
            inserted_at TIMESTAMP_TZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
            UNIQUE (app_name, user_id, event_id)
        )
        """

    def _memory_ddl_oracle(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        BEGIN
            EXECUTE IMMEDIATE 'CREATE TABLE {self._memory_table} (
                id VARCHAR2(128) PRIMARY KEY,
                session_id VARCHAR2(128) NOT NULL,
                app_name VARCHAR2(128) NOT NULL,
                user_id VARCHAR2(128) NOT NULL,
                scope VARCHAR2(16) DEFAULT ''user'' NOT NULL,
                event_id VARCHAR2(128) NOT NULL,
                author VARCHAR2(256){owner_id_ddl},
                timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
                content_json CLOB NOT NULL,
                content_text CLOB NOT NULL,
                metadata_json CLOB,
                inserted_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
                UNIQUE (app_name, user_id, event_id)
            )';
        EXCEPTION
            WHEN OTHERS THEN
                IF SQLCODE != -955 THEN
                    RAISE;
                END IF;
        END;
        """

    def _memory_ddl_db2(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE {self._memory_table} (
            id VARCHAR(128) NOT NULL PRIMARY KEY,
            session_id VARCHAR(128) NOT NULL,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            scope VARCHAR(16) NOT NULL WITH DEFAULT 'user',
            event_id VARCHAR(128) NOT NULL,
            author VARCHAR(256){owner_id_ddl},
            timestamp TIMESTAMP NOT NULL,
            content_json CLOB(1M) NOT NULL,
            content_text CLOB(1M) NOT NULL,
            metadata_json CLOB(1M),
            inserted_at TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP,
            UNIQUE (app_name, user_id, event_id)
        )
        """

    def _memory_ddl_mssql(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        IF OBJECT_ID(N'{self._memory_table}', N'U') IS NULL
        CREATE TABLE {self._memory_table} (
            id NVARCHAR(128) NOT NULL PRIMARY KEY,
            session_id NVARCHAR(128) NOT NULL,
            app_name NVARCHAR(128) NOT NULL,
            user_id NVARCHAR(128) NOT NULL,
            scope NVARCHAR(16) NOT NULL DEFAULT 'user',
            event_id NVARCHAR(128) NOT NULL,
            author NVARCHAR(256){owner_id_ddl},
            timestamp DATETIME2 NOT NULL,
            content_json NVARCHAR(MAX) NOT NULL,
            content_text NVARCHAR(MAX) NOT NULL,
            metadata_json NVARCHAR(MAX),
            inserted_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
            UNIQUE (app_name, user_id, event_id)
        )
        """

    def _memory_ddl_generic(self) -> str:
        owner_id_ddl = f", {self._owner_id_column_ddl}" if self._owner_id_column_ddl else ""
        return f"""
        CREATE TABLE IF NOT EXISTS {self._memory_table} (
            id VARCHAR(128) PRIMARY KEY,
            session_id VARCHAR(128) NOT NULL,
            app_name VARCHAR(128) NOT NULL,
            user_id VARCHAR(128) NOT NULL,
            scope VARCHAR(16) NOT NULL DEFAULT 'user',
            event_id VARCHAR(128) NOT NULL,
            author VARCHAR(256){owner_id_ddl},
            timestamp TIMESTAMP NOT NULL,
            content_json TEXT NOT NULL,
            content_text TEXT NOT NULL,
            metadata_json TEXT,
            inserted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE (app_name, user_id, event_id)
        )
        """

    def _drop_memory_table_sql(self) -> list[str]:
        base_drop = _drop_table_sql_for_dialect(self._dialect, self._memory_table)
        if not self._sqlite_fts_enabled:
            return [base_drop]
        table = self._memory_table
        return [
            f"DROP TABLE IF EXISTS {table}_fts",
            base_drop,
            f"DROP TRIGGER IF EXISTS {table}_ai",
            f"DROP TRIGGER IF EXISTS {table}_ad",
            f"DROP TRIGGER IF EXISTS {table}_au",
        ]

    def _create_tables(self) -> None:
        if not self._enabled:
            return

        if self._dialect == DIALECT_POSTGRESQL:
            if getattr(self._config, "_pgvector_available", None) is None:
                detect_fn = getattr(self._config, "_detect_extensions_if_needed", None)
                if callable(detect_fn):
                    with contextlib.suppress(Exception):
                        detect_fn()
            if self._enable_bm25 and getattr(self._config, "_pg_textsearch_available", None) is False:
                ensure_bm25 = getattr(self._config, "_ensure_pg_textsearch_available", None)
                if callable(ensure_bm25):
                    ensure_bm25()

        skip_indexes = self._dialect in {DIALECT_BIGQUERY, DIALECT_SNOWFLAKE}
        with self._config.provide_connection() as conn:
            cursor = conn.cursor()
            try:
                _execute_table_ddl(cursor, self._dialect, self._memory_table, self._memory_base_table_ddl())
                conn.commit()

                missing_fts = self._missing_fts_objects(cursor) if self._sqlite_fts_enabled else []

                if not skip_indexes:
                    _execute_index_ddl(
                        cursor,
                        self._dialect,
                        f"idx_{self._memory_table}_app_scope_user_time",
                        self._memory_table,
                        "app_name, scope, user_id, timestamp DESC",
                    )
                    conn.commit()

                    _execute_index_ddl(
                        cursor, self._dialect, f"idx_{self._memory_table}_scope", self._memory_table, "app_name, scope"
                    )
                    conn.commit()

                    _execute_index_ddl(
                        cursor, self._dialect, f"idx_{self._memory_table}_session", self._memory_table, "session_id"
                    )
                    conn.commit()

                    if self._dialect == DIALECT_POSTGRESQL:
                        for index_sql in self._postgres_memory_extra_index_sql():
                            cursor.execute(index_sql)
                            conn.commit()

                if self._sqlite_fts_enabled and missing_fts:
                    fts_statements = self._memory_fts_statements()
                    for name in missing_fts:
                        cursor.execute(fts_statements[name])
                    cursor.execute(f"SELECT 1 FROM {self._memory_table} LIMIT 1")
                    if cursor.fetchone() is not None:
                        cursor.execute(self._memory_fts_rebuild_statement())
                    conn.commit()
            finally:
                cursor.close()

    def _postgres_memory_extra_index_specs(self) -> "list[tuple[str, str]]":
        slug = _adbc_index_slug(self._memory_table)
        indexes: list[tuple[str, str]] = []
        if self._use_fts:
            index_name = f"idx_{slug}_fts"
            indexes.append((
                index_name,
                f"CREATE INDEX IF NOT EXISTS {index_name} ON {self._memory_table} USING GIN (to_tsvector('english', content_text))",
            ))
        if self._enable_bm25:
            index_name = f"idx_{slug}_bm25"
            indexes.append((
                index_name,
                f"CREATE INDEX IF NOT EXISTS {index_name} ON {self._memory_table} USING bm25 (content_text) WITH (text_config='english')",
            ))
        if not self._pgvector_enabled():
            return indexes

        if self._vector_index_type == "scann":
            if (
                not isinstance(self._scann_num_leaves, int)
                or isinstance(self._scann_num_leaves, bool)
                or self._scann_num_leaves <= 0
            ):
                msg = "extension_config['adk']['scann_num_leaves'] must be a positive integer"
                raise ValueError(msg)
            if self._scann_quantizer not in {"SQ8", "FP32"}:
                msg = "extension_config['adk']['scann_quantizer'] must be 'SQ8' or 'FP32'"
                raise ValueError(msg)
            index_name = f"idx_{slug}_scann"
            indexes.append((
                index_name,
                f"CREATE INDEX IF NOT EXISTS {index_name} ON {self._memory_table} USING scann (embedding) WITH (num_leaves = {self._scann_num_leaves}, quantizer = '{self._scann_quantizer}')",
            ))
        elif self._vector_index_type == "ivfflat":
            index_name = f"idx_{slug}_ivfflat"
            indexes.append((
                index_name,
                f"CREATE INDEX IF NOT EXISTS {index_name} ON {self._memory_table} USING ivfflat (embedding vector_cosine_ops)",
            ))
        elif self._vector_index_type == "hnsw":
            index_name = f"idx_{slug}_hnsw"
            indexes.append((
                index_name,
                f"CREATE INDEX IF NOT EXISTS {index_name} ON {self._memory_table} USING hnsw (embedding vector_cosine_ops)",
            ))
        return indexes

    def _postgres_memory_extra_index_sql(self) -> "list[str]":
        return [sql for _, sql in self._postgres_memory_extra_index_specs()]

    def _snowflake_memory_merge_sql(self) -> str:
        merge_columns = ["id", "session_id", "app_name", "user_id", "scope", "event_id", "author"]
        if self._owner_id_column_name:
            merge_columns.append(self._owner_id_column_name)
        merge_columns.extend(("timestamp", "content_json", "content_text", "metadata_json", "inserted_at"))
        merge_source = ", ".join(
            f"PARSE_JSON(?) AS {col}" if col in {"content_json", "metadata_json"} else f"? AS {col}"
            for col in merge_columns
        )
        return (
            f"MERGE INTO {self._memory_table} t USING (SELECT {merge_source}) s "
            "ON t.app_name = s.app_name AND t.user_id = s.user_id AND t.event_id = s.event_id "
            f"WHEN NOT MATCHED THEN INSERT ({', '.join(merge_columns)}) "
            f"VALUES ({', '.join(f's.{col}' for col in merge_columns)})"
        )

    def _insert_memory_entries(self, entries: "list[StoredMemory]", owner_id: "object | None" = None) -> int:
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        if not entries:
            return 0

        has_non_null_embedding = any(entry.get("embedding") is not None for entry in entries)
        if has_non_null_embedding:
            self._ensure_postgres_vector_supported()

        include_vector = self._pgvector_enabled()
        inserted_count = 0
        use_returning = self._dialect in {DIALECT_SQLITE, DIALECT_POSTGRESQL, DIALECT_DUCKDB}
        json_placeholder = self._json_placeholder()

        if include_vector:
            if self._owner_id_column_name:
                sql = f"""
                INSERT INTO {self._memory_table} (
                    id, session_id, app_name, user_id, scope, event_id, author,
                    {self._owner_id_column_name}, timestamp, embedding, content_json, content_text,
                    metadata_json, inserted_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::text::vector, {json_placeholder}, ?, {json_placeholder}, ?
                ) ON CONFLICT DO NOTHING RETURNING 1
                """
            else:
                sql = f"""
                INSERT INTO {self._memory_table} (
                    id, session_id, app_name, user_id, scope, event_id, author,
                    timestamp, embedding, content_json, content_text, metadata_json, inserted_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?::text::vector, {json_placeholder}, ?, {json_placeholder}, ?
                ) ON CONFLICT DO NOTHING RETURNING 1
                """
        elif self._dialect == DIALECT_SNOWFLAKE:
            sql = self._snowflake_memory_merge_sql()
        elif self._owner_id_column_name:
            if use_returning:
                sql = f"""
                INSERT INTO {self._memory_table} (
                    id, session_id, app_name, user_id, scope, event_id, author,
                    {self._owner_id_column_name}, timestamp, content_json, content_text,
                    metadata_json, inserted_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, {json_placeholder}, ?, {json_placeholder}, ?
                ) ON CONFLICT DO NOTHING RETURNING 1
                """
            else:
                sql = f"""
                INSERT INTO {self._memory_table} (
                    id, session_id, app_name, user_id, scope, event_id, author,
                    {self._owner_id_column_name}, timestamp, content_json, content_text,
                    metadata_json, inserted_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, {json_placeholder}, ?, {json_placeholder}, ?
                )
                """
        elif use_returning:
            sql = f"""
                INSERT INTO {self._memory_table} (
                    id, session_id, app_name, user_id, scope, event_id, author,
                    timestamp, content_json, content_text, metadata_json, inserted_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, {json_placeholder}, ?, {json_placeholder}, ?
                ) ON CONFLICT DO NOTHING RETURNING 1
                """
        else:
            sql = f"""
                INSERT INTO {self._memory_table} (
                    id, session_id, app_name, user_id, scope, event_id, author,
                    timestamp, content_json, content_text, metadata_json, inserted_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, {json_placeholder}, ?, {json_placeholder}, ?
                )
                """

        with _adbc_atomic_connection(self._config, self._dialect) as conn:
            cursor = conn.cursor()
            try:
                entries_to_insert = entries
                if not use_returning and self._dialect != DIALECT_SNOWFLAKE:
                    lookup_keys = [
                        (entry["app_name"], entry["user_id"], entry["event_id"])
                        for entry in entries
                        if "event_id" in entry
                    ]
                    if lookup_keys:
                        predicate_sql = " OR ".join(
                            "(app_name = ? AND user_id = ? AND event_id = ?)" for _ in lookup_keys
                        )
                        lookup_params = tuple(value for key in lookup_keys for value in key)
                        select_sql = (
                            f"SELECT app_name, user_id, event_id FROM {self._memory_table} WHERE {predicate_sql}"
                        )
                        self._execute(cursor, select_sql, lookup_params)
                        existing_rows = cursor.fetchall()
                        existing_keys = {(row[0], row[1], row[2]) for row in existing_rows}
                        entries_to_insert = []
                        for entry in entries:
                            entry_key = (entry["app_name"], entry["user_id"], entry["event_id"])
                            if entry_key not in existing_keys:
                                entries_to_insert.append(entry)
                                existing_keys.add(entry_key)

                for entry in entries_to_insert:
                    content_json = self._serialize_json_field(entry["content_json"])
                    metadata_json = self._serialize_json_field(entry.get("metadata_json"))
                    raw_emb = entry.get("embedding")
                    embedding_literal = format_pgvector_literal(raw_emb) if raw_emb is not None else None
                    params: tuple[Any, ...]
                    if include_vector:
                        if self._owner_id_column_name:
                            params = (
                                entry["id"],
                                entry["session_id"],
                                entry["app_name"],
                                entry["user_id"],
                                entry.get("scope", "user"),
                                entry["event_id"],
                                entry.get("author"),
                                owner_id,
                                self._encode_timestamp(entry["timestamp"]),
                                embedding_literal,
                                content_json,
                                entry["content_text"],
                                metadata_json,
                                self._encode_timestamp(entry["inserted_at"]),
                            )
                        else:
                            params = (
                                entry["id"],
                                entry["session_id"],
                                entry["app_name"],
                                entry["user_id"],
                                entry.get("scope", "user"),
                                entry["event_id"],
                                entry.get("author"),
                                self._encode_timestamp(entry["timestamp"]),
                                embedding_literal,
                                content_json,
                                entry["content_text"],
                                metadata_json,
                                self._encode_timestamp(entry["inserted_at"]),
                            )
                    elif self._owner_id_column_name:
                        params = (
                            entry["id"],
                            entry["session_id"],
                            entry["app_name"],
                            entry["user_id"],
                            entry.get("scope", "user"),
                            entry["event_id"],
                            entry.get("author"),
                            owner_id,
                            self._encode_timestamp(entry["timestamp"]),
                            content_json,
                            entry["content_text"],
                            metadata_json,
                            self._encode_timestamp(entry["inserted_at"]),
                        )
                    else:
                        params = (
                            entry["id"],
                            entry["session_id"],
                            entry["app_name"],
                            entry["user_id"],
                            entry.get("scope", "user"),
                            entry["event_id"],
                            entry.get("author"),
                            self._encode_timestamp(entry["timestamp"]),
                            content_json,
                            entry["content_text"],
                            metadata_json,
                            self._encode_timestamp(entry["inserted_at"]),
                        )
                    if use_returning:
                        self._execute(cursor, sql, params)
                        if cursor.fetchone():
                            inserted_count += 1
                    elif self._dialect == DIALECT_SNOWFLAKE:
                        self._execute(cursor, sql, params)
                        rowcount = getattr(cursor, "rowcount", None)
                        inserted_count += rowcount if isinstance(rowcount, int) and rowcount >= 0 else 1
                    else:
                        try:
                            self._execute(cursor, sql, params)
                        except Exception as exc:
                            error_message = str(exc).lower()
                            if not (
                                getattr(exc, "sqlstate", None) == "23505"
                                or "unique" in error_message
                                or "duplicate" in error_message
                                or any(
                                    code in error_message
                                    for code in ("error 2801", "error 2802", "error 2803", "uniqueness violation")
                                )
                                or "ora-00001" in error_message
                                or "sql0803n" in error_message
                            ):
                                raise
                            self._execute(
                                cursor,
                                f"SELECT event_id FROM {self._memory_table} WHERE app_name = ? AND user_id = ? AND event_id = ?",
                                (entry["app_name"], entry["user_id"], entry["event_id"]),
                            )
                            if cursor.fetchone() is None:
                                raise
                            continue
                        inserted_count += 1
                conn.commit()
            except Exception:
                with contextlib.suppress(Exception):
                    conn.rollback()
                raise
            finally:
                cursor.close()

        return inserted_count

    def _search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: "int | None" = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        *,
        embedding: "Sequence[float] | None" = None,
        read: bool = False,
    ) -> "list[StoredMemory]":
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return []

        if limit is not None and (isinstance(limit, bool) or limit < 0):
            msg = "limit must be a non-negative integer"
            raise ValueError(msg)
        if limit == 0:
            return []
        effective_limit = limit if limit is not None else self._max_results

        if embedding is not None:
            self._ensure_postgres_vector_supported()
            try:
                if self._enable_bm25 and has_query:
                    ensure_bm25 = getattr(self._config, "_ensure_pg_textsearch_available", None)
                    if callable(ensure_bm25) and getattr(self._config, "_pg_textsearch_available", None) is False:
                        ensure_bm25()
                    return self._search_entries_hybrid(
                        query, app_name, user_id, effective_limit, scope_filter, embedding, read=read
                    )
                return self._search_entries_vector(
                    app_name, user_id, effective_limit, scope_filter, embedding, read=read
                )
            except Exception as exc:
                error_msg = str(exc).lower()
                if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                    return []
                raise

        if self._sqlite_fts_enabled:
            try:
                return self._search_entries_fts(query, app_name, user_id, effective_limit, scope_filter, read=read)
            except Exception as exc:
                text = str(exc).lower()
                if (
                    any(pattern in text for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS)
                    and f"{self._memory_table}_fts".lower() not in text
                ):
                    return []
                logger.warning("FTS search failed; falling back to simple search: %s", exc)

        if self._use_fts and self._dialect != DIALECT_POSTGRESQL and not self._sqlite_fts_enabled:
            logger.warning("ADBC memory store does not support FTS, falling back to simple search")

        where_scope, scope_params = _build_adbc_scope_where(app_name, user_id, scope_filter)
        if self._dialect == DIALECT_POSTGRESQL and self._use_fts:
            match_clause = "to_tsvector('english', content_text) @@ plainto_tsquery('english', ?)"
            search_param = query
        elif self._dialect == DIALECT_DB2:
            match_clause = "POSSTR(LOWER(content_text), LOWER(?)) > 0"
            search_param = query
        elif self._dialect == DIALECT_SNOWFLAKE:
            match_clause = "content_text ILIKE ? ESCAPE '!'"
            escaped_query = query.strip().replace("!", "!!").replace("%", "!%").replace("_", "!_")
            search_param = f"%{escaped_query}%"
        elif self._dialect == DIALECT_BIGQUERY:
            match_clause = "content_text LIKE ?"
            escaped_query = query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            search_param = f"%{escaped_query}%"
        else:
            match_clause = "content_text LIKE ? ESCAPE '!'"
            escaped_query = query.replace("!", "!!").replace("%", "!%").replace("_", "!_")
            search_param = f"%{escaped_query}%"

        if self._dialect == DIALECT_TERADATA:
            limit_clause = ""
        elif self._dialect in {DIALECT_GENERIC, DIALECT_ORACLE, DIALECT_DB2, DIALECT_MSSQL}:
            limit_clause = "OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY"
        else:
            limit_clause = "LIMIT ?"

        embedding_projection = ", embedding::text AS embedding" if self._pgvector_enabled() else ""
        sql = f"""
        SELECT {f"TOP {int(effective_limit)} " if self._dialect == DIALECT_TERADATA else ""}id, session_id, app_name, user_id, scope, event_id, author,
               timestamp, content_json, content_text, metadata_json, inserted_at{embedding_projection}
        FROM {self._memory_table}
        WHERE {where_scope}
          AND {match_clause}
        ORDER BY timestamp DESC
        {limit_clause}
        """

        try:
            with self._provide_replica_connection(primary=not read) as conn:
                cursor = conn.cursor()
                try:
                    self._execute(
                        cursor,
                        sql,
                        (*scope_params, search_param)
                        if self._dialect == DIALECT_TERADATA
                        else (*scope_params, search_param, effective_limit),
                    )
                    rows = cursor.fetchall()
                finally:
                    cursor.close()
        except Exception as exc:
            error_msg = str(exc).lower()
            if any(pattern in error_msg for pattern in ADBC_TABLE_NOT_FOUND_PATTERNS):
                return []
            raise

        return self._rows_to_records(rows)

    def _search_entries_fts(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"],
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        """Search local SQLite memory entries via the external-content FTS5 virtual table."""
        where_scope, scope_params = _build_adbc_scope_where(app_name, user_id, scope_filter)
        sql = f"""
        SELECT m.id, m.session_id, m.app_name, m.user_id, m.scope, m.event_id, m.author,
               m.timestamp, m.content_json, m.content_text, m.metadata_json, m.inserted_at
        FROM {self._memory_table} m
        JOIN {self._memory_table}_fts fts ON m.rowid = fts.rowid
        WHERE {where_scope}
          AND fts.content_text MATCH ?
        ORDER BY m.timestamp DESC
        LIMIT ?
        """
        with self._provide_replica_connection(primary=not read) as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, sql, (*scope_params, query, limit))
                rows = cursor.fetchall()
            finally:
                cursor.close()
        return self._rows_to_records(rows)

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
        where_scope, scope_params = _build_adbc_scope_where(app_name, user_id, scope_filter)
        vector_literal = format_pgvector_literal(embedding)
        sql = f"""
        SELECT id, session_id, app_name, user_id, scope, event_id, author,
               timestamp, content_json, content_text, metadata_json, inserted_at,
               embedding::text AS embedding
        FROM {self._memory_table}
        WHERE {where_scope} AND embedding IS NOT NULL
        ORDER BY embedding <=> ?::text::vector ASC, timestamp DESC
        LIMIT ?
        """
        params = (*scope_params, vector_literal, limit)
        with self._provide_replica_connection(primary=not read) as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, sql, params)
                rows = cursor.fetchall()
            finally:
                cursor.close()
        return self._rows_to_records(rows)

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
        where_scope, scope_params = _build_adbc_scope_where(app_name, user_id, scope_filter)
        vector_literal = format_pgvector_literal(embedding)
        candidate_limit = max(limit * 2, 50)
        sql = f"""
        WITH vector_matches AS (
            SELECT id, RANK() OVER (ORDER BY embedding <=> ?::text::vector) AS rank_vec
            FROM {self._memory_table}
            WHERE {where_scope} AND embedding IS NOT NULL
            LIMIT ?
        ),
        text_matches AS (
            SELECT id, RANK() OVER (ORDER BY content_text <@> ?) AS rank_txt
            FROM {self._memory_table}
            WHERE {where_scope}
            LIMIT ?
        )
        SELECT m.id, m.session_id, m.app_name, m.user_id, m.scope, m.event_id, m.author,
               m.timestamp, m.content_json, m.content_text, m.metadata_json, m.inserted_at,
               m.embedding::text AS embedding,
               (COALESCE(1.0 / (60 + v.rank_vec), 0.0) + COALESCE(1.0 / (60 + t.rank_txt), 0.0)) AS rrf_score
        FROM {self._memory_table} m
        LEFT JOIN vector_matches v ON m.id = v.id
        LEFT JOIN text_matches t ON m.id = t.id
        WHERE v.id IS NOT NULL OR t.id IS NOT NULL
        ORDER BY rrf_score DESC, m.timestamp DESC
        LIMIT ?
        """
        params = (vector_literal, *scope_params, candidate_limit, query, *scope_params, candidate_limit, limit)
        with self._provide_replica_connection(primary=not read) as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, sql, params)
                rows = cursor.fetchall()
            finally:
                cursor.close()
        return self._rows_to_records(rows)

    def _delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        use_returning = self._dialect in {DIALECT_SQLITE, DIALECT_POSTGRESQL, DIALECT_DUCKDB}
        clauses = ["session_id = ?"]
        params: list[Any] = [session_id]
        clauses.append("app_name = ?")
        params.append(app_name)
        clauses.append("user_id = ?")
        params.append(user_id)
        where_sql = " AND ".join(clauses)
        if use_returning:
            sql = f"DELETE FROM {self._memory_table} WHERE {where_sql} RETURNING 1"
        else:
            sql = f"DELETE FROM {self._memory_table} WHERE {where_sql}"
        with self._config.provide_connection() as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, sql, tuple(params))
                if use_returning:
                    deleted_rows = cursor.fetchall()
                    conn.commit()
                    return len(deleted_rows)
                conn.commit()
                return cursor.rowcount if cursor.rowcount and cursor.rowcount > 0 else 0
            finally:
                cursor.close()

    def _delete_entries_older_than(self, days: int, app_name: "str | None" = None, scope: "str | None" = None) -> int:
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        cutoff = self._encode_timestamp(datetime.now(UTC) - timedelta(days=days))
        use_returning = self._dialect in {DIALECT_SQLITE, DIALECT_POSTGRESQL, DIALECT_DUCKDB}
        clauses = ["inserted_at < ?"]
        params: list[Any] = [cutoff]
        if app_name is not None:
            clauses.append("app_name = ?")
            params.append(app_name)
        if scope is not None:
            clauses.append("scope = ?")
            params.append(scope)
        where_sql = " AND ".join(clauses)
        if use_returning:
            sql = f"DELETE FROM {self._memory_table} WHERE {where_sql} RETURNING 1"
        else:
            sql = f"DELETE FROM {self._memory_table} WHERE {where_sql}"
        with self._config.provide_connection() as conn:
            cursor = conn.cursor()
            try:
                self._execute(cursor, sql, tuple(params))
                if use_returning:
                    deleted_rows = cursor.fetchall()
                    conn.commit()
                    return len(deleted_rows)
                conn.commit()
                return cursor.rowcount if cursor.rowcount and cursor.rowcount > 0 else 0
            finally:
                cursor.close()

    def _rows_to_records(self, rows: "list[Any]") -> "list[StoredMemory]":
        records: list[StoredMemory] = []
        for row in rows:
            if isinstance(row, Mapping):
                content_json = row["content_json"]
                metadata_json = row.get("metadata_json")
                raw_embedding = row.get("embedding")
                row_id = row["id"]
                session_id = row["session_id"]
                app_name = row["app_name"]
                user_id = row["user_id"]
                scope = row.get("scope", "user")
                event_id = row["event_id"]
                author = row.get("author")
                timestamp_raw = row["timestamp"]
                content_text = row["content_text"]
                inserted_at_raw = row["inserted_at"]
            else:
                content_json = row[8]
                metadata_json = row[10]
                raw_embedding = row[_ADBC_EMBEDDING_COLUMN_INDEX] if len(row) > _ADBC_EMBEDDING_COLUMN_INDEX else None
                row_id = row[0]
                session_id = row[1]
                app_name = row[2]
                user_id = row[3]
                scope = row[4]
                event_id = row[5]
                author = row[6]
                timestamp_raw = row[7]
                content_text = row[9]
                inserted_at_raw = row[11]

            if isinstance(content_json, Mapping):
                content_value = dict(content_json)
            elif isinstance(content_json, (bytes, bytearray)):
                content_value = from_json(bytes(content_json))
            else:
                content_value = from_json(content_json if isinstance(content_json, str) else str(content_json))

            if metadata_json is None:
                metadata_value = None
            elif isinstance(metadata_json, Mapping):
                metadata_value = dict(metadata_json)
            elif isinstance(metadata_json, (bytes, bytearray)):
                metadata_value = from_json(bytes(metadata_json))
            else:
                metadata_value = from_json(metadata_json if isinstance(metadata_json, str) else str(metadata_json))

            records.append({
                "id": row_id,
                "session_id": session_id,
                "app_name": app_name,
                "user_id": user_id,
                "scope": scope,
                "event_id": event_id,
                "author": author,
                "timestamp": self._decode_timestamp(timestamp_raw),
                "content_json": content_value,
                "content_text": content_text,
                "metadata_json": metadata_value,
                "inserted_at": self._decode_timestamp(inserted_at_raw),
                "embedding": decode_adbc_pgvector(raw_embedding),
            })
        return records


def format_pgvector_literal(embedding: "Sequence[float]") -> str:
    """Serialize a sequence of floats into a canonical pgvector literal ``'[v1,v2,...]'``.

    Args:
        embedding: Sequence of numeric values representing a vector embedding.

    Returns:
        Canonical pgvector text literal string.
    """
    return "[" + ",".join(str(float(v)) for v in embedding) + "]"


_ADBC_EMBEDDING_COLUMN_INDEX: Final = 12
_PGVECTOR_BINARY_HEADER_BYTES: Final = 4
_PGVECTOR_FLOAT32_BYTES: Final = 4


def decode_adbc_pgvector(raw_embedding: Any) -> "list[float] | None":
    """Decode a PostgreSQL ``vector`` value returned over ADBC into ``list[float]``.

    Supports text literals (``'[0.1,0.2,...]'``), UTF-8 byte strings, pgvector
    binary wire frames (``>hh{dim}f``), ``PgVector`` objects, and Python sequences.

    Args:
        raw_embedding: Raw column value returned by the ADBC PostgreSQL cursor.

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


@lru_cache(maxsize=256)
def _postgresql_store_sql(sql: str) -> str:
    """Cache positional SQL conversion without changing quoted or commented text."""
    segments: list[str] = []
    last_end = 0
    index = 0
    for param in _STORE_PARAMETER_VALIDATOR.extract_parameters(sql, dialect="postgres"):
        if param.style == ParameterStyle.QMARK:
            index += 1
            segments.extend((sql[last_end : param.position], f"${index}"))
            last_end = param.position + len(param.placeholder_text)
    segments.append(sql[last_end:])
    return "".join(segments)


@lru_cache(maxsize=256)
def _oracle_store_sql(sql: str) -> str:
    """Rewrite positional ``?`` placeholders in store SQL to ``:1, :2, ...``."""
    segments: list[str] = []
    last_end = 0
    index = 0
    for param in _STORE_PARAMETER_VALIDATOR.extract_parameters(sql, dialect="oracle"):
        if param.style == ParameterStyle.QMARK:
            index += 1
            segments.extend((sql[last_end : param.position], f":{index}"))
            last_end = param.position + len(param.placeholder_text)
    segments.append(sql[last_end:])
    return "".join(segments)


def _metadata_key_column(dialect: str) -> str:
    if dialect == DIALECT_MSSQL:
        return "[key]"
    if dialect in {DIALECT_DB2, DIALECT_TERADATA}:
        return '"KEY"'
    return "key"


def _db2_table_exists(cursor: Any, table_name: str) -> bool:
    schema_name, catalog_table = _split_db2_table_name(table_name)
    cursor.execute(_DB2_TABLE_EXISTS_SQL, (schema_name, catalog_table))
    return cursor.fetchone() is not None


def _db2_index_exists(cursor: Any, index_name: str) -> bool:
    schema_name, catalog_index = _split_db2_table_name(index_name)
    cursor.execute(_DB2_INDEX_EXISTS_SQL, (schema_name, catalog_index))
    return cursor.fetchone() is not None


def _execute_table_ddl(cursor: Any, dialect: str, table_name: str, ddl: str) -> None:
    if dialect == DIALECT_TERADATA:
        if not _teradata_table_exists(cursor, table_name):
            cursor.execute(ddl)
        return
    if dialect == DIALECT_DB2:
        if not _db2_table_exists(cursor, table_name):
            cursor.execute(ddl)
        return
    cursor.execute(ddl)


def _adbc_index_slug(table_name: str) -> str:
    return table_name.replace(".", "_").replace('"', "").replace("`", "").replace("[", "").replace("]", "")


def _split_adbc_table_name(dialect: str, table_name: str) -> tuple[str | None, str]:
    if dialect == DIALECT_TERADATA:
        return split_teradata_table_name(table_name)
    if dialect == DIALECT_DB2:
        return _split_db2_table_name(table_name)
    raw_schema, dot, raw_table = table_name.rpartition(".")
    if dot:
        return raw_schema.strip('"`[]') or None, raw_table.strip('"`[]')
    return None, table_name.strip('"`[]')


def _detect_adbc_adk_dialect(config: "AdbcConfig", *, unknown_warning: str) -> str:
    driver_name = config.connection_config.get("driver_name") or config.connection_config.get("driver") or ""
    if (
        isinstance(driver_name, str)
        and driver_name
        and driver_kind_from_driver_name(driver_name) is None
        and not is_shared_object_driver(driver_name)
    ):
        logger.warning(unknown_warning, driver_name)
        return DIALECT_GENERIC

    explicit_dialect = getattr(config, "explicit_statement_dialect", None)
    if bool(config.connection_config):
        reconciled = resolve_reconcile_adbc_dialect(config.connection_config, explicit_dialect)
        if reconciled is not None:
            return DIALECT_POSTGRESQL if is_postgres_dialect(reconciled) else reconciled
    elif isinstance(explicit_dialect, str) and explicit_dialect.strip():
        normalized_explicit = normalize_dialect_name(explicit_dialect.strip())
        if normalized_explicit in RECONCILE_ADBC_DIALECTS:
            return DIALECT_POSTGRESQL if is_postgres_dialect(normalized_explicit) else normalized_explicit

    resolved = resolve_dialect_from_config(config.connection_config)
    stmt_dialect = config.statement_config.dialect
    if (
        isinstance(stmt_dialect, str)
        and stmt_dialect.lower() in {"oracle", "db2", "mssql", "tsql", "teradata", "vantage"}
    ) or (
        resolved is None
        and isinstance(stmt_dialect, str)
        and stmt_dialect.lower() in {"sqlite", "duckdb", "bigquery", "snowflake"}
    ):
        resolved = stmt_dialect.lower()
    if is_postgres_dialect(resolved):
        return DIALECT_POSTGRESQL
    if resolved == "sqlite":
        return DIALECT_SQLITE
    if resolved == "duckdb":
        return DIALECT_DUCKDB
    if resolved == "bigquery":
        return DIALECT_BIGQUERY
    if resolved == "snowflake":
        return DIALECT_SNOWFLAKE
    if resolved == "oracle":
        return DIALECT_ORACLE
    if resolved in {"teradata", "vantage"}:
        return DIALECT_TERADATA
    if resolved == "db2":
        return DIALECT_DB2
    if resolved in {"mssql", "tsql"}:
        return DIALECT_MSSQL

    logger.warning(unknown_warning, driver_name)
    return DIALECT_GENERIC


def _build_adbc_schema_target(dialect: str, table: str, ddl: str) -> SchemaTarget:
    parse_dialect = _SCHEMA_TARGET_PARSE_DIALECTS.get(dialect, dialect)
    schema_name, catalog_table = _split_adbc_table_name(dialect, table)
    if dialect == DIALECT_DB2:
        parse_ddl = _DB2_WITH_DEFAULT_RE.sub("DEFAULT", ddl)
        parsed = SchemaTarget.from_ddl(catalog_table, parse_ddl, schema=schema_name, dialect=parse_dialect)
        return SchemaTarget(
            catalog_table,
            parsed.create_table,
            schema=schema_name,
            create_statement=ddl,
            constraint_columns=parsed.constraint_columns,
            unsafe_add_columns=parsed.unsafe_add_columns,
        )
    return SchemaTarget.from_ddl(catalog_table, ddl, schema=schema_name, dialect=parse_dialect)


def _index_ddl_for_dialect(dialect: str, index_name: str, table_name: str, columns: str) -> str:
    if dialect == DIALECT_TERADATA:
        columns = re.sub(r"\s+(?:ASC|DESC)\b", "", columns, flags=re.IGNORECASE)
        return f"CREATE INDEX {index_name} ({columns}) ON {table_name}"
    if dialect == DIALECT_ORACLE:
        return (
            f"BEGIN EXECUTE IMMEDIATE 'CREATE INDEX {index_name} ON {table_name}({columns})'; "
            "EXCEPTION WHEN OTHERS THEN IF SQLCODE NOT IN (-955, -1408) THEN RAISE; END IF; END;"
        )
    if dialect == DIALECT_DB2:
        schema_name, _ = _split_db2_table_name(table_name)
        qualified_index = f"{schema_name}.{index_name}" if schema_name is not None else index_name
        return f"CREATE INDEX {qualified_index} ON {table_name}({columns})"
    if dialect == DIALECT_MSSQL:
        return (
            f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{index_name}' "
            f"AND object_id = OBJECT_ID(N'{table_name}')) "
            f"CREATE INDEX {index_name} ON {table_name}({columns})"
        )
    return f"CREATE INDEX IF NOT EXISTS {index_name} ON {table_name}({columns})"


def _reconcile_adbc_indexes_sync(
    driver: Any,
    dialect: str,
    index_specs: "Sequence[tuple[str, str, str]]",
    *,
    extra_statement_specs: "Sequence[tuple[str, str]]" = (),
    extra_table_name: str | None = None,
) -> None:
    indexes_by_table: dict[tuple[str | None, str], list[Any]] = {}
    for index_name, table_name, columns in index_specs:
        schema_name, catalog_table = _split_adbc_table_name(dialect, table_name)
        cache_key = (schema_name, catalog_table)
        rows = indexes_by_table.get(cache_key)
        if rows is None:
            rows = list(driver.data_dictionary.get_indexes(driver, table=catalog_table, schema=schema_name))
            indexes_by_table[cache_key] = rows
        if not metadata_has_index(rows, catalog_table, index_name, schema_name=schema_name):
            driver.execute(_index_ddl_for_dialect(dialect, index_name, table_name, columns))

    if extra_statement_specs and extra_table_name is not None:
        schema_name, catalog_table = _split_adbc_table_name(dialect, extra_table_name)
        cache_key = (schema_name, catalog_table)
        rows = indexes_by_table.get(cache_key)
        if rows is None:
            rows = list(driver.data_dictionary.get_indexes(driver, table=catalog_table, schema=schema_name))
            indexes_by_table[cache_key] = rows
        for extra_index_name, extra_statement in extra_statement_specs:
            if not metadata_has_index(rows, catalog_table, extra_index_name, schema_name=schema_name):
                driver.execute(extra_statement)


def _execute_index_ddl(cursor: Any, dialect: str, index_name: str, table_name: str, columns: str) -> None:
    if dialect == DIALECT_TERADATA:
        schema, table = split_teradata_table_name(table_name)
        cursor.execute(_TERADATA_INDEX_EXISTS_SQL, (schema, table, index_name))
        if cursor.fetchone() is None:
            cursor.execute(_index_ddl_for_dialect(dialect, index_name, table_name, columns))
        return
    if dialect == DIALECT_DB2:
        if not _db2_index_exists(cursor, index_name):
            cursor.execute(_index_ddl_for_dialect(dialect, index_name, table_name, columns))
        return
    cursor.execute(_index_ddl_for_dialect(dialect, index_name, table_name, columns))


def _drop_table_sql_for_dialect(dialect: str, table_name: str) -> str:
    if dialect == DIALECT_TERADATA:
        return f"DROP TABLE {table_name}"
    if dialect == DIALECT_ORACLE:
        return (
            f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {table_name}'; "
            "EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;"
        )
    if dialect == DIALECT_DB2:
        schema_name, catalog_table = _split_db2_table_name(table_name)
        schema_filter = f"TABSCHEMA = '{schema_name}'" if schema_name is not None else "TABSCHEMA = CURRENT SCHEMA"
        return (
            f"BEGIN IF EXISTS (SELECT 1 FROM SYSCAT.TABLES WHERE {schema_filter} AND TABNAME = '{catalog_table}') "
            f"THEN EXECUTE IMMEDIATE 'DROP TABLE {table_name}'; END IF; END"
        )
    if dialect == DIALECT_MSSQL:
        return f"IF OBJECT_ID(N'{table_name}', N'U') IS NOT NULL DROP TABLE {table_name}"
    return f"DROP TABLE IF EXISTS {table_name}"


def _build_adbc_scope_where(
    app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"]
) -> tuple[str, tuple[Any, ...]]:
    if scope_filter == "all":
        return "app_name = ? AND ((scope = 'user' AND user_id = ?) OR scope = 'app')", (app_name, user_id)
    if scope_filter == "user":
        return "app_name = ? AND scope = 'user' AND user_id = ?", (app_name, user_id)
    return "app_name = ? AND scope = 'app'", (app_name,)


def _teradata_ddl(ddl: str) -> str:
    """Translate the sized relational schema into Teradata storage types."""
    return (
        ddl
        .strip()
        .replace("CREATE TABLE", "CREATE MULTISET TABLE", 1)
        .replace("content_text CLOB(1M)", "content_text CLOB")
        .replace("CLOB(1M)", "JSON")
        .replace("NOT NULL WITH DEFAULT 'user'", "DEFAULT 'user' NOT NULL")
        .replace(
            "TIMESTAMP NOT NULL WITH DEFAULT CURRENT TIMESTAMP",
            "TIMESTAMP(6) WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP(6) NOT NULL",
        )
        .replace("TIMESTAMP NOT NULL", "TIMESTAMP(6) WITH TIME ZONE NOT NULL")
        .replace(" ON DELETE CASCADE", "")
    )


def _teradata_guarded_drop(table_name: str) -> DropStatement:
    """Return a DROP TABLE that runs only when the Teradata catalog lists the table."""
    return DropStatement(
        _drop_table_sql_for_dialect(DIALECT_TERADATA, table_name),
        exists_sql=_TERADATA_TABLE_EXISTS_SQL,
        exists_parameters=split_teradata_table_name(table_name),
    )


def _run_guarded_drops(config: "AdbcConfig", drops: "list[DropStatement]") -> None:
    """Run catalog-probed drops in one session and commit."""
    with config.provide_session() as driver:
        run_drop_statements_sync(driver, drops)
        driver.commit()


def _teradata_table_exists(cursor: Any, table_name: str) -> bool:
    schema, table = split_teradata_table_name(table_name)
    cursor.execute(_TERADATA_TABLE_EXISTS_SQL, (schema, table))
    return cursor.fetchone() is not None


class _AdbcNativeTransactionConnection:
    """DB-API connection view that commits and rolls back on the native ADBC connection.

    The DB-API wrapper disables ``commit()`` when the connection opened in autocommit mode, so a
    transaction started with ``set_autocommit(False)`` must finish on ``adbc_connection``.
    """

    __slots__ = ("_connection", "_native")

    def __init__(self, connection: Any, native: Any) -> None:
        self._connection = connection
        self._native = native

    def cursor(self) -> Any:
        """Return a cursor from the wrapped DB-API connection."""
        return self._connection.cursor()

    def commit(self) -> None:
        """Commit the native transaction."""
        self._native.commit()

    def rollback(self) -> None:
        """Roll back the native transaction."""
        self._native.rollback()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)


@contextlib.contextmanager
def _adbc_atomic_connection(config: "AdbcConfig", dialect: str) -> Generator[Any, None, None]:
    """Require transaction support before compound Teradata and DuckDB mutations.

    Yields:
        A connection with autocommit disabled for the compound operation.

    Raises:
        TransactionError: If the Teradata or DuckDB connection cannot provide transactions.
    """
    with config.provide_connection() as raw_connection:
        connection: Any = raw_connection
        if dialect not in {DIALECT_TERADATA, DIALECT_DUCKDB}:
            yield connection
            return
        dialect_label = "Teradata" if dialect == DIALECT_TERADATA else "DuckDB"
        native = getattr(connection, "adbc_connection", None)
        set_autocommit = getattr(native, "set_autocommit", None)
        get_option = getattr(native, "get_option", None)
        mode = None
        if callable(get_option):
            try:
                mode = get_option("adbc.connection.autocommit")
            except (AdbcNotSupportedError, NotImplementedError):
                mode = None
            except AdbcNativeError as exc:
                if dialect == DIALECT_TERADATA:
                    raise create_teradata_mapped_exception(exc) from exc
                raise
        previous = mode == "true" if mode in {"true", "false"} else getattr(connection, "_autocommit", None)
        if not callable(set_autocommit) or not isinstance(previous, bool):
            msg = f"ADBC {dialect_label} cannot establish a transaction for this compound mutation."
            raise TransactionError(msg)
        try:
            set_autocommit(False)
        except (AdbcNotSupportedError, NotImplementedError) as exc:
            msg = f"ADBC {dialect_label} supports autocommit-only operations; this compound mutation requires a transaction."
            raise TransactionError(msg) from exc
        transaction_connection = _AdbcNativeTransactionConnection(connection, native) if previous else connection
        failed = False
        try:
            yield transaction_connection
        except BaseException:
            failed = True
            rolled_back = False
            native_rollback = getattr(native, "rollback", None)
            if callable(native_rollback):
                try:
                    native_rollback()
                    rolled_back = True
                except Exception:
                    rolled_back = False
            if not rolled_back:
                conn_rollback = getattr(connection, "rollback", None)
                if callable(conn_rollback):
                    with contextlib.suppress(Exception):
                        conn_rollback()
            raise
        finally:
            if previous is True:
                if failed:
                    with contextlib.suppress(Exception):
                        set_autocommit(True)
                else:
                    set_autocommit(True)


class _StateWriteConflictError(Exception):
    """Internal sentinel raised when a compare-and-swap state update conflicts."""


class _AdbcSqlTransactionConnection:
    """Wrap an ADBC connection whose SQL transaction lifecycle is managed explicitly."""

    __slots__ = ("_connection",)

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def cursor(self) -> Any:
        return self._connection.cursor()

    def commit(self) -> None:
        cursor = self._connection.cursor()
        try:
            cursor.execute("COMMIT")
        finally:
            cursor.close()

    def rollback(self) -> None:
        cursor = self._connection.cursor()
        try:
            cursor.execute("ROLLBACK")
        finally:
            cursor.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)


def _is_error_matching(exc: Exception, patterns: "tuple[str, ...]") -> bool:
    """Return True when the lowercase exception text contains any target pattern."""
    message = str(exc).lower()
    return any(pattern in message for pattern in patterns)


@contextlib.contextmanager
def _provide_state_transaction(config: "AdbcConfig", dialect: str) -> Generator[Any, None, None]:
    """Open a transaction for scoped-state merges with SQLite immediate write locking.

    Yields:
        Active connection or transaction wrapper for the scoped state merge.
    """
    if dialect != DIALECT_SQLITE:
        with _adbc_atomic_connection(config, dialect) as conn:
            try:
                yield conn
            except BaseException:
                conn_rollback = getattr(conn, "rollback", None)
                if callable(conn_rollback):
                    with contextlib.suppress(Exception):
                        conn_rollback()
                raise
        return

    with config.provide_connection() as conn:
        native = getattr(conn, "adbc_connection", None)
        set_autocommit = getattr(native, "set_autocommit", None)
        get_option = getattr(native, "get_option", None)
        mode = None
        if callable(get_option):
            with contextlib.suppress(Exception):
                mode = get_option("adbc.connection.autocommit")
        previous = mode == "true" if mode in {"true", "false"} else getattr(conn, "_autocommit", None)
        if not callable(set_autocommit) or not isinstance(previous, bool):
            try:
                yield conn
            except BaseException:
                conn_rollback = getattr(conn, "rollback", None)
                if callable(conn_rollback):
                    with contextlib.suppress(Exception):
                        conn_rollback()
                raise
            return

        if previous is False:
            set_autocommit(True)
        began = False
        wrapped = _AdbcSqlTransactionConnection(conn)
        try:
            cursor = conn.cursor()
            try:
                with contextlib.suppress(Exception):
                    cursor.execute("PRAGMA busy_timeout = 5000")
                cursor.execute("BEGIN IMMEDIATE")
                began = True
            finally:
                cursor.close()
            yield wrapped
        except BaseException:
            if began:
                with contextlib.suppress(Exception):
                    wrapped.rollback()
            raise
        finally:
            if previous is False:
                with contextlib.suppress(Exception):
                    set_autocommit(False)


def _require_created_session_row(row: Any) -> Any:
    if row is None:
        msg = "Failed to fetch created session"
        raise RuntimeError(msg)
    return row
