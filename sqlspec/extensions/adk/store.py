"""Base store class for ADK session backends."""

import inspect
import logging
from abc import ABC, abstractmethod
from collections.abc import Generator
from contextlib import AbstractAsyncContextManager, AbstractContextManager, contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Final, Generic, TypeVar, cast

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.adk._config_utils import _adk_session_store_config, _warn_adk_deprecated, resolve_adk_config
from sqlspec.extensions.adk._table_utils import (
    ensure_table_name,
    owner_id_column_name,
    unique_statements,
    validate_owner_id_column_ddl,
)
from sqlspec.migrations.schema import DropStatement, SchemaTarget, ensure_schema_async, ensure_schema_sync
from sqlspec.observability import resolve_db_system
from sqlspec.utils.adapters import resolve_adapter_name
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.routing import RoutingContext, is_valid_routing_token
from sqlspec.utils.sync_tools import async_

if TYPE_CHECKING:
    from sqlspec.config import DatabaseConfigProtocol
    from sqlspec.extensions.adk._types import SessionOrderBy, StoredEvent, StoredSession

__all__ = ("BaseAsyncADKStore", "BaseSyncADKStore", "adk_primary_read_scope", "normalize_session_list_options")

ConfigT = TypeVar("ConfigT", bound="DatabaseConfigProtocol[Any, Any, Any]")

logger = get_logger("sqlspec.extensions.adk.store")

SESSION_ORDER_COLUMNS: Final = ("create_time", "update_time")

ADK_RESET_TABLE_PROFILES: Final = (
    ("adk_session", "adk_event", "adk_app_state", "adk_user_state", "adk_internal_metadata"),
    ("adk_session", "adk_event", "adk_app_state", "adk_user_state", "adk_metadata"),
    ("adk_sessions", "adk_events", "adk_app_states", "adk_user_states", "adk_internal_metadata"),
    ("adk_sessions", "adk_events", "adk_app_states", "adk_user_states", "adk_metadata"),
)


_ADK_PRIMARY_READ: ContextVar[bool] = ContextVar("sqlspec_adk_primary_read", default=False)


@contextmanager
def adk_primary_read_scope() -> Generator[None, None, None]:
    """Keep reads inside a mutating ADK operation on the primary.

    Yields:
        None while the primary read directive is bound to this context.
    """
    token = _ADK_PRIMARY_READ.set(True)
    try:
        yield
    finally:
        _ADK_PRIMARY_READ.reset(token)


class _ADKBaseStoreCommon(Generic[ConfigT]):
    """Configuration and read-routing state shared by ADK session, memory, and artifact stores."""

    __slots__ = ("_config", "_default_replica_group", "_enable_replica_reads", "_read_config")

    def __init__(self, config: ConfigT, *, read_config: ConfigT | None = None) -> None:
        """Bind the primary configuration and resolve read-offload settings.

        Args:
            config: SQLSpec database configuration.
            read_config: Optional compatible configuration for pure reads.
        """
        _warn_adk_deprecated(type(self).__name__, "class")
        self._config = config
        self._read_config = read_config
        self._enable_replica_reads, self._default_replica_group = _resolve_adk_read_settings(config, read_config)

    @property
    def read_config(self) -> ConfigT | None:
        """Return the explicitly configured reader, when supplied."""
        return self._read_config

    @property
    def enable_replica_reads(self) -> bool:
        """Return whether this store opts into pure-read offload."""
        return self._enable_replica_reads

    @property
    def default_replica_group(self) -> str | None:
        """Return the configured named replica group for ADK reads."""
        return self._default_replica_group

    @property
    def config(self) -> ConfigT:
        """Return the database configuration."""
        return self._config

    def _provide_replica_connection(
        self, *, primary: bool = False, **kwargs: Any
    ) -> AbstractContextManager[Any] | AbstractAsyncContextManager[Any]:
        return _provide_adk_read_context(
            self._config,
            self._read_config,
            self._enable_replica_reads,
            self._default_replica_group,
            primary,
            False,
            kwargs,
        )

    def _provide_replica_session(
        self, *, primary: bool = False, **kwargs: Any
    ) -> AbstractContextManager[Any] | AbstractAsyncContextManager[Any]:
        return _provide_adk_read_context(
            self._config,
            self._read_config,
            self._enable_replica_reads,
            self._default_replica_group,
            primary,
            True,
            kwargs,
        )


class _ADKStoreCommon(_ADKBaseStoreCommon[ConfigT]):
    """Shared non-async ADK store state and helpers.

    ``extension_config_options`` names extra ``extension_config["adk"]`` keys that a store accepts when set as
    ``adk_store_class`` or ``adk_memory_store_class``.
    """

    __slots__ = (
        "_app_state_table",
        "_events_table",
        "_metadata_table",
        "_owner_id_column_ddl",
        "_owner_id_column_name",
        "_session_table",
        "_user_state_table",
    )

    _max_table_name_parts: ClassVar[int] = 1
    adapter_name: ClassVar[str | None] = None
    extension_config_options: ClassVar[frozenset[str]] = frozenset()

    def __init__(self, config: ConfigT, *, read_config: ConfigT | None = None) -> None:
        """Initialize the ADK store.

        Args:
            config: SQLSpec database configuration.
            read_config: Optional compatible configuration for pure reads.

        Notes:
            Reads configuration from config.extension_config["adk"]:
            - session_table: Sessions table name (default: "adk_session")
            - events_table: Events table name (default: "adk_event")
            - app_state_table: App-scoped state table name (default: "adk_app_state")
            - user_state_table: User-scoped state table name (default: "adk_user_state")
            - metadata_table: Internal metadata table name (default: "adk_internal_metadata")
            - owner_id_column: Optional owner FK column DDL (default: None)
        """
        super().__init__(config, read_config=read_config)
        store_config = self._store_config_from_extension()
        self._session_table: str = str(store_config["session_table"])
        self._events_table: str = str(store_config["events_table"])
        self._app_state_table: str = str(store_config["app_state_table"])
        self._user_state_table: str = str(store_config["user_state_table"])
        self._metadata_table: str = str(store_config["metadata_table"])
        raw_owner_id_column_ddl: str | None = store_config.get("owner_id_column")
        self._owner_id_column_ddl: str | None = (
            validate_owner_id_column_ddl(raw_owner_id_column_ddl) if raw_owner_id_column_ddl is not None else None
        )
        self._owner_id_column_name: str | None = (
            owner_id_column_name(self._owner_id_column_ddl) if self._owner_id_column_ddl is not None else None
        )
        ensure_table_name(self._session_table, max_parts=self._max_table_name_parts)
        ensure_table_name(self._events_table, max_parts=self._max_table_name_parts)
        ensure_table_name(self._app_state_table, max_parts=self._max_table_name_parts)
        ensure_table_name(self._user_state_table, max_parts=self._max_table_name_parts)
        ensure_table_name(self._metadata_table, max_parts=self._max_table_name_parts)

    @property
    def session_table(self) -> str:
        """Return the sessions table name."""
        return self._session_table

    @property
    def events_table(self) -> str:
        """Return the events table name."""
        return self._events_table

    @property
    def app_state_table(self) -> str:
        """Return the app-scoped state table name."""
        return self._app_state_table

    @property
    def user_state_table(self) -> str:
        """Return the user-scoped state table name."""
        return self._user_state_table

    @property
    def metadata_table(self) -> str:
        """Return the ADK metadata table name."""
        return self._metadata_table

    @property
    def owner_id_column_ddl(self) -> "str | None":
        """Return the full owner ID column DDL (or None if not configured)."""
        return self._owner_id_column_ddl

    @property
    def owner_id_column_name(self) -> "str | None":
        """Return the owner ID column name only (or None if not configured)."""
        return self._owner_id_column_name

    @property
    def create_schema_enabled(self) -> bool:
        """Return whether adapter-level table creation should run."""
        manage_schema, create_schema = self._schema_management_flags()
        return manage_schema and create_schema

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the extension-downgrade drops for the session store tables in FK-safe order."""
        return [DropStatement(statement) for statement in self._drop_tables_sql()]

    def _drop_tables_sql(self) -> "list[str]":
        """Get the DROP TABLE SQL statements for this database dialect."""
        raise NotImplementedError

    def _reset_drop_statements(self) -> "list[str]":
        """Return all table drops needed before recreating the clean-break schema."""
        statements = list(self._drop_tables_sql())
        for table_profile in ADK_RESET_TABLE_PROFILES:
            statements.extend(self._drop_sql_for_table_profile(table_profile))
        return unique_statements(statements)

    def _store_config_from_extension(self) -> "dict[str, Any]":
        """Extract ADK store configuration from config.extension_config.

        Returns:
            Dict with ADK table names and optionally owner_id_column.
        """
        return dict(_adk_session_store_config(self._config))

    def _schema_management_flags(self) -> "tuple[bool, bool]":
        """Return automatic-management and missing-table creation flags."""
        settings = resolve_adk_config(self._config)
        return bool(settings.get("manage_schema", True)), bool(settings.get("create_schema", True))

    def _calculate_expires_at(self, expires_in: "int | timedelta | None") -> "datetime | None":
        """Calculate expiration timestamp from ``expires_in``.

        Non-positive durations return an already-expired UTC timestamp rather than
        ``None`` so sessions expire immediately instead of becoming persistent.

        Args:
            expires_in: Seconds or timedelta until expiration, or ``None`` for no expiration.

        Returns:
            UTC datetime of expiration, or ``None`` when ``expires_in`` is ``None``.
        """
        if expires_in is None:
            return None

        expires_in_seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else float(expires_in)

        if expires_in_seconds <= 0:
            return datetime.now(UTC) - timedelta(microseconds=1)

        return datetime.now(UTC) + timedelta(seconds=expires_in_seconds)

    def _is_renewal_requested(self, renew_for: "int | timedelta | None") -> bool:
        """Return whether ``renew_for`` requests session expiration renewal.

        Args:
            renew_for: Seconds or timedelta to extend expiration by, or ``None``.

        Returns:
            ``True`` only when ``renew_for`` represents a positive duration.
        """
        if renew_for is None:
            return False
        return (renew_for.total_seconds() if isinstance(renew_for, timedelta) else float(renew_for)) > 0

    def _drop_sql_for_table_profile(self, table_profile: "tuple[str, str, str, str, str]") -> "list[str]":
        session_table, events_table, app_state_table, user_state_table, metadata_table = table_profile
        current_session_table = self._session_table
        current_events_table = self._events_table
        current_app_state_table = self._app_state_table
        current_user_state_table = self._user_state_table
        current_table = self._metadata_table
        self._session_table = session_table
        self._events_table = events_table
        self._app_state_table = app_state_table
        self._user_state_table = user_state_table
        self._metadata_table = metadata_table
        try:
            return list(self._drop_tables_sql())
        finally:
            self._session_table = current_session_table
            self._events_table = current_events_table
            self._app_state_table = current_app_state_table
            self._user_state_table = current_user_state_table
            self._metadata_table = current_table

    def _log_tables_created(self) -> None:
        log_with_context(
            logger,
            logging.DEBUG,
            "adk.tables.ready",
            db_system=resolve_db_system(type(self).__name__),
            session_table=self._session_table,
            events_table=self._events_table,
        )

    def _log_tables_dropped(self) -> None:
        log_with_context(
            logger,
            logging.DEBUG,
            "adk.tables.dropped",
            db_system=resolve_db_system(type(self).__name__),
            session_table=self._session_table,
            events_table=self._events_table,
        )

    def _log_tables_recreated(self) -> None:
        log_with_context(
            logger,
            logging.DEBUG,
            "adk.tables.recreated",
            db_system=resolve_db_system(type(self).__name__),
            session_table=self._session_table,
            events_table=self._events_table,
        )


class BaseAsyncADKStore(_ADKStoreCommon[ConfigT], ABC):
    """Base class for async SQLSpec-backed ADK session stores.

    Implements storage operations for Google ADK sessions and events using
    SQLSpec database adapters with async/await.

    This abstract base class provides common functionality for all database-specific
    store implementations including:
    - Connection management via SQLSpec configs
    - Table name validation
    - Session and event CRUD operations

    Subclasses must implement dialect-specific SQL queries and will be created
    in each adapter directory (e.g., sqlspec/adapters/asyncpg/adk/store.py).

    Args:
        config: SQLSpec database configuration with extension_config["adk"] settings.

    Notes:
        Configuration is read from config.extension_config["adk"]:
        - session_table: Sessions table name (default: "adk_session")
        - events_table: Events table name (default: "adk_event")
        - app_state_table: App-scoped state table name (default: "adk_app_state")
        - user_state_table: User-scoped state table name (default: "adk_user_state")
        - metadata_table: Internal metadata table name (default: "adk_internal_metadata")
        - owner_id_column: Optional owner FK column DDL (default: None)
    """

    __slots__ = ()

    @abstractmethod
    async def create_tables(self) -> None:
        """Create the sessions and events tables if they don't exist."""
        raise NotImplementedError

    async def prepare_schema_async(self, driver: Any) -> None:
        """Prepare adapter-specific schema decisions with an asynchronous driver."""

    async def prepare_reconcile_async(self, driver: Any) -> None:
        """Run reconcile-only prerequisite DDL; the default does nothing."""

    async def get_schema_targets_async(self, driver: Any) -> "list[SchemaTarget]":
        """Return session-store SchemaTarget definitions without opening a session."""
        del driver
        return await self._schema_targets()

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Reconcile adapter-specific companion objects; the default does nothing."""

    async def finalize_reconcile_async(self, driver: Any) -> None:
        """Refresh config state after every DDL phase succeeds; the default does nothing."""

    @abstractmethod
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
    ) -> "StoredSession":
        """Create a new session and atomically merge any initial scoped state deltas.

        Args:
            session_id: Unique identifier for the session.
            app_name: Name of the application.
            user_id: ID of the user.
            state: Session-scoped state dictionary.
            owner_id: Optional owner ID value for owner_id_column (if configured).
            app_state_delta: Delta of ``app:*`` keys to merge atomically into
                the app state store inside the same transaction, or ``None``.
            user_state_delta: Delta of ``user:*`` keys to merge atomically into
                the user state store inside the same transaction, or ``None``.

        Returns:
            The created session record with its ``state`` merged with current
            app and user state.
        """
        raise NotImplementedError

    @abstractmethod
    async def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: "int | timedelta | None" = None
    ) -> "StoredSession | None":
        """Get a session.

        Args:
            app_name: Name of the application.
            user_id: ID of the user.
            session_id: Session identifier.
            renew_for: If positive, touch the session update timestamp while reading.

        Returns:
            Session record if found, None otherwise.
        """
        raise NotImplementedError

    @abstractmethod
    async def update_session_state(self, app_name: str, user_id: str, session_id: str, state: "dict[str, Any]") -> None:
        """Update session state.

        Args:
            app_name: Name of the application.
            user_id: ID of the user.
            session_id: Session identifier.
            state: New state dictionary.
        """
        raise NotImplementedError

    @abstractmethod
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
        """List all sessions for an app, optionally filtered by user.

        Args:
            app_name: Name of the application.
            user_id: ID of the user. If None, returns all sessions for the app.
            order_by: Timestamp column to sort on.
            descending: Sort direction applied to the timestamp column and the
                ``id`` tie-break.
            limit: Maximum number of sessions to return. ``0`` returns an empty
                list without database work.
            offset: Number of leading rows to skip. Requires a finite limit
                when positive.

        Returns:
            List of session records.
        """
        raise NotImplementedError

    @abstractmethod
    async def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete a session and its events.

        Args:
            app_name: Name of the application.
            user_id: ID of the user.
            session_id: Session identifier.
        """
        raise NotImplementedError

    @abstractmethod
    async def append_event(self, event_record: "StoredEvent") -> None:
        """Append an event to a session.

        Args:
            event_record: Event record to insert.
        """
        raise NotImplementedError

    @abstractmethod
    async def append_event_and_update_state(
        self,
        event_record: "StoredEvent",
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        *,
        app_state_delta: "dict[str, Any] | None" = None,
        user_state_delta: "dict[str, Any] | None" = None,
    ) -> "StoredSession":
        """Atomically append an event and merge session and scoped state deltas.

        This is the authoritative durable write boundary for post-creation
        mutations. When ``app_state_delta`` or ``user_state_delta`` is provided,
        the store merges those keys atomically into the durable app or user
        state inside the store transaction instead of overwriting concurrent
        writes. ``None`` or empty deltas leave the corresponding scoped row
        untouched.

        Args:
            event_record: Event record to store.
            app_name: Application name for routing scoped-state merges.
            user_id: User identifier for routing user-scoped merges.
            session_id: Session identifier whose state should be updated.
            state: Post-append durable session-scoped state snapshot
                (``temp:`` keys already stripped by the service layer).
            app_state_delta: Delta of ``app:*`` keys to merge atomically into
                the durable app state, or ``None`` when untouched.
            user_state_delta: Delta of ``user:*`` keys to merge atomically into
                the durable user state, or ``None`` when untouched.

        Returns:
            The updated StoredSession reflecting the new session state merged
            with any updated app and user state scopes and the new update_time.

        Raises:
            ValueError: If the session row no longer exists at update time
                (raced with delete_session).
        """
        raise NotImplementedError

    @abstractmethod
    async def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: "datetime | None" = None,
        limit: "int | None" = None,
    ) -> "list[StoredEvent]":
        """Get events for a session.

        Args:
            app_name: Name of the application.
            user_id: ID of the user.
            session_id: Session identifier.
            after_timestamp: Only return events after this time.
            limit: Maximum number of most recent events to return.

        Returns:
            List of event records ordered by timestamp ascending.
        """
        raise NotImplementedError

    @abstractmethod
    async def delete_expired_events(self, before: datetime, app_name: "str | None" = None) -> int:
        """Delete events older than the given timestamp.

        Args:
            before: Timestamp threshold; events with timestamp earlier than this value are deleted.
            app_name: When given, restrict deletion to events belonging to this application.

        Returns:
            Number of event rows deleted.
        """
        raise NotImplementedError

    @abstractmethod
    async def delete_idle_user_states(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        """Delete user-scoped state rows whose update_time predates the given threshold.

        Args:
            updated_before: Timestamp threshold; rows updated earlier than this value are deleted.
            app_name: When given, restrict deletion to rows belonging to this application.

        Returns:
            Number of user state rows deleted.
        """
        raise NotImplementedError

    @abstractmethod
    async def delete_idle_sessions(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        """Delete sessions whose update_time predates the given threshold.

        Args:
            updated_before: Timestamp threshold; sessions updated earlier than this value are deleted.
            app_name: When given, restrict deletion to sessions belonging to this application.

        Returns:
            Number of session rows deleted.
        """
        raise NotImplementedError

    @abstractmethod
    async def get_app_state(self, app_name: str) -> "dict[str, Any] | None":
        """Return app-scoped state for an application.

        Args:
            app_name: Application name.

        Returns:
            App-scoped state mapping if present, otherwise ``None``.
        """
        raise NotImplementedError

    @abstractmethod
    async def get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any] | None":
        """Return user-scoped state for an application user.

        Args:
            app_name: Application name.
            user_id: User identifier.

        Returns:
            User-scoped state mapping if present, otherwise ``None``.
        """
        raise NotImplementedError

    @abstractmethod
    async def upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        """Insert or replace app-scoped state for an application.

        Args:
            app_name: Application name.
            state: App-scoped state mapping.
        """
        raise NotImplementedError

    @abstractmethod
    async def upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        """Insert or replace user-scoped state for an application user.

        Args:
            app_name: Application name.
            user_id: User identifier.
            state: User-scoped state mapping.
        """
        raise NotImplementedError

    @abstractmethod
    async def get_metadata(self, key: str) -> "str | None":
        """Return a value from the ADK internal metadata table.

        Args:
            key: Metadata key.

        Returns:
            Metadata value if present, otherwise ``None``.
        """
        raise NotImplementedError

    @abstractmethod
    async def set_metadata(self, key: str, value: str) -> None:
        """Set a value in the ADK internal metadata table.

        Args:
            key: Metadata key.
            value: Metadata value.
        """
        raise NotImplementedError

    async def reconcile_schema(self, *, assume_existing: bool = False) -> None:
        """Apply additive ADK table changes from canonical adapter DDL.

        Args:
            assume_existing: Skip table discovery after adapter-level creation.
        """
        manage_schema, create_schema = self._schema_management_flags()
        if not manage_schema:
            return
        targets = await self._schema_targets()
        session_context = self._config.provide_session()
        if hasattr(session_context, "__aenter__"):
            async with cast("Any", session_context) as driver:
                await ensure_schema_async(
                    driver, targets, manage_schema=True, create_schema=create_schema, assume_existing=assume_existing
                )
            return
        await async_(_reconcile_adk_schema_sync)(
            self._config, targets, create_schema=create_schema, assume_existing=assume_existing
        )

    async def ensure_tables(self) -> None:
        """Create tables and emit a standardized log entry."""

        if self.create_schema_enabled:
            await self.create_tables()
        await self.reconcile_schema(assume_existing=self.create_schema_enabled)
        self._log_tables_created()

    async def drop_tables(self) -> None:
        """Drop all ADK tables managed by this store in FK-safe order."""
        await self._execute_lifecycle_scripts(self._drop_tables_sql())
        self._log_tables_dropped()

    async def recreate_tables(self) -> None:
        """Drop and recreate all ADK tables managed by this store."""
        await self.drop_tables()
        await self.ensure_tables()
        self._log_tables_recreated()

    async def _schema_targets(self) -> "list[SchemaTarget]":
        """Construct SchemaTarget definitions for all ADK session tables."""
        statement_config = getattr(self._config, "statement_config", None)
        dialect = getattr(statement_config, "dialect", None)
        ddl_targets = (
            (self._session_table, await self._sessions_table_ddl()),
            (self._events_table, await self._events_table_ddl()),
            (self._app_state_table, await self._app_states_table_ddl()),
            (self._user_state_table, await self._user_states_table_ddl()),
            (self._metadata_table, await self._metadata_table_ddl()),
        )
        return [SchemaTarget.from_ddl(table, ddl, dialect=dialect) for table, ddl in ddl_targets]

    async def _execute_lifecycle_scripts(self, statements: list[str]) -> None:
        """Execute lifecycle DDL scripts for async and sync-backed configs."""
        session_context = self._config.provide_session()
        if hasattr(session_context, "__aenter__"):
            async with cast("Any", session_context) as driver:
                for statement in statements:
                    result = driver.execute_script(statement)
                    if inspect.isawaitable(result):
                        await result
                commit = getattr(driver, "commit", None)
                if callable(commit):
                    result = commit()
                    if inspect.isawaitable(result):
                        await result
            return

        await async_(_run_lifecycle_sync)(self._config, statements)

    @abstractmethod
    async def _sessions_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the sessions table.

        Returns:
            SQL statement to create the sessions table.
        """
        raise NotImplementedError

    @abstractmethod
    async def _events_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the events table.

        Returns:
            SQL statement to create the events table.
        """
        raise NotImplementedError

    @abstractmethod
    async def _app_states_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the app-scoped state table.

        Returns:
            SQL statement to create the app-scoped state table.
        """
        raise NotImplementedError

    @abstractmethod
    async def _user_states_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the user-scoped state table.

        Returns:
            SQL statement to create the user-scoped state table.
        """
        raise NotImplementedError

    @abstractmethod
    async def _metadata_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the ADK internal metadata table.

        Returns:
            SQL statement to create the ADK internal metadata table.
        """
        raise NotImplementedError

    @abstractmethod
    def _drop_app_states_table_sql(self) -> str:
        """Get the DROP TABLE SQL statement for the app-scoped state table.

        Returns:
            SQL statement to drop the app-scoped state table.
        """
        raise NotImplementedError

    @abstractmethod
    def _drop_user_states_table_sql(self) -> str:
        """Get the DROP TABLE SQL statement for the user-scoped state table.

        Returns:
            SQL statement to drop the user-scoped state table.
        """
        raise NotImplementedError

    @abstractmethod
    def _drop_metadata_table_sql(self) -> str:
        """Get the DROP TABLE SQL statement for the ADK internal metadata table.

        Returns:
            SQL statement to drop the ADK internal metadata table.
        """
        raise NotImplementedError

    @abstractmethod
    def _drop_tables_sql(self) -> "list[str]":
        """Get the DROP TABLE SQL statements for this database dialect.

        Returns:
            List of SQL statements to drop the tables and all indexes.
            Order matters: drop events table before sessions table due to FK.

        Notes:
            Should use IF EXISTS or dialect-specific error handling
            to allow idempotent migrations.
        """
        raise NotImplementedError

    async def _reset_drop_tables_sql(self) -> "list[str]":
        """Return the drops that remove configured and legacy ADK session tables."""
        return self._reset_drop_statements()

    def _provide_replica_connection(self, *, primary: bool = False, **kwargs: Any) -> AbstractAsyncContextManager[Any]:
        return cast("AbstractAsyncContextManager[Any]", super()._provide_replica_connection(primary=primary, **kwargs))

    def _provide_replica_session(self, *, primary: bool = False, **kwargs: Any) -> AbstractAsyncContextManager[Any]:
        return cast("AbstractAsyncContextManager[Any]", super()._provide_replica_session(primary=primary, **kwargs))


class BaseSyncADKStore(_ADKStoreCommon[ConfigT], ABC):
    """Base class for sync SQLSpec-backed ADK session stores.

    Sync-backed adapters expose a real synchronous API for direct use in
    synchronous applications. Async bridging belongs in ``SQLSpecSessionService``
    when Google ADK calls into a sync store from its async service surface.

    Args:
        config: SQLSpec database configuration with extension_config["adk"] settings.
    """

    __slots__ = ()

    @abstractmethod
    def create_tables(self) -> None:
        """Create the sessions and events tables if they don't exist."""
        raise NotImplementedError

    def prepare_schema_sync(self, driver: Any) -> None:
        """Prepare adapter-specific schema decisions with a synchronous driver."""

    def prepare_reconcile_sync(self, driver: Any) -> None:
        """Run reconcile-only prerequisite DDL; the default does nothing."""

    def get_schema_targets_sync(self, driver: Any) -> "list[SchemaTarget]":
        """Return session-store SchemaTarget definitions without opening a session."""
        del driver
        return self._schema_targets()

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Reconcile adapter-specific companion objects; the default does nothing."""

    def finalize_reconcile_sync(self, driver: Any) -> None:
        """Refresh config state after every DDL phase succeeds; the default does nothing."""

    @abstractmethod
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
    ) -> "StoredSession":
        """Create a new session and atomically merge any initial scoped state deltas."""
        raise NotImplementedError

    @abstractmethod
    def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: "int | timedelta | None" = None
    ) -> "StoredSession | None":
        """Get a session.

        Args:
            app_name: Name of the application.
            user_id: ID of the user.
            session_id: Session identifier.
            renew_for: If positive, touch the session update timestamp while reading.

        Returns:
            Session record if found, None otherwise.
        """
        raise NotImplementedError

    @abstractmethod
    def update_session_state(self, app_name: str, user_id: str, session_id: str, state: "dict[str, Any]") -> None:
        """Update session state."""
        raise NotImplementedError

    @abstractmethod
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
        """List all sessions for an app, optionally filtered by user.

        Args:
            app_name: Name of the application.
            user_id: ID of the user. If None, returns all sessions for the app.
            order_by: Timestamp column to sort on.
            descending: Sort direction applied to the timestamp column and the
                ``id`` tie-break.
            limit: Maximum number of sessions to return. ``0`` returns an empty
                list without database work.
            offset: Number of leading rows to skip. Requires a finite limit
                when positive.

        Returns:
            List of session records.
        """
        raise NotImplementedError

    @abstractmethod
    def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete a session and its events."""
        raise NotImplementedError

    @abstractmethod
    def append_event(self, event_record: "StoredEvent") -> None:
        """Append an event to a session."""
        raise NotImplementedError

    @abstractmethod
    def append_event_and_update_state(
        self,
        event_record: "StoredEvent",
        app_name: str,
        user_id: str,
        session_id: str,
        state: "dict[str, Any]",
        *,
        app_state_delta: "dict[str, Any] | None" = None,
        user_state_delta: "dict[str, Any] | None" = None,
    ) -> "StoredSession":
        """Atomically append an event and merge session and scoped state deltas."""
        raise NotImplementedError

    @abstractmethod
    def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: "datetime | None" = None,
        limit: "int | None" = None,
    ) -> "list[StoredEvent]":
        """Get the most recent events for a session ordered chronologically."""
        raise NotImplementedError

    @abstractmethod
    def delete_expired_events(self, before: datetime, app_name: "str | None" = None) -> int:
        """Delete events older than the given timestamp, optionally scoped to one application."""
        raise NotImplementedError

    @abstractmethod
    def delete_idle_user_states(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        """Delete user-scoped state rows whose update_time predates the threshold, optionally scoped to one application."""
        raise NotImplementedError

    @abstractmethod
    def delete_idle_sessions(self, updated_before: datetime, app_name: "str | None" = None) -> int:
        """Delete sessions whose update_time predates the given threshold, optionally scoped to one application."""
        raise NotImplementedError

    @abstractmethod
    def get_app_state(self, app_name: str) -> "dict[str, Any] | None":
        """Return app-scoped state for an application."""
        raise NotImplementedError

    @abstractmethod
    def get_user_state(self, app_name: str, user_id: str) -> "dict[str, Any] | None":
        """Return user-scoped state for an application user."""
        raise NotImplementedError

    @abstractmethod
    def upsert_app_state(self, app_name: str, state: "dict[str, Any]") -> None:
        """Insert or replace app-scoped state for an application."""
        raise NotImplementedError

    @abstractmethod
    def upsert_user_state(self, app_name: str, user_id: str, state: "dict[str, Any]") -> None:
        """Insert or replace user-scoped state for an application user."""
        raise NotImplementedError

    @abstractmethod
    def get_metadata(self, key: str) -> "str | None":
        """Return a value from the ADK internal metadata table."""
        raise NotImplementedError

    @abstractmethod
    def set_metadata(self, key: str, value: str) -> None:
        """Set a value in the ADK internal metadata table."""
        raise NotImplementedError

    def reconcile_schema(self, *, assume_existing: bool = False) -> None:
        """Apply additive ADK table changes from canonical adapter DDL.

        Args:
            assume_existing: Skip table discovery after adapter-level creation.
        """
        manage_schema, create_schema = self._schema_management_flags()
        if not manage_schema:
            return
        targets = self._schema_targets()
        _reconcile_adk_schema_sync(self._config, targets, create_schema=create_schema, assume_existing=assume_existing)

    def ensure_tables(self) -> None:
        """Create tables and emit a standardized log entry."""

        if self.create_schema_enabled:
            self.create_tables()
        self.reconcile_schema(assume_existing=self.create_schema_enabled)
        self._log_tables_created()

    def drop_tables(self) -> None:
        """Drop all ADK tables managed by this store in FK-safe order."""
        self._execute_lifecycle_scripts(self._drop_tables_sql())
        self._log_tables_dropped()

    def recreate_tables(self) -> None:
        """Drop and recreate all ADK tables managed by this store."""
        self.drop_tables()
        self.ensure_tables()
        self._log_tables_recreated()

    def _schema_targets(self) -> "list[SchemaTarget]":
        """Construct SchemaTarget definitions for all ADK session tables."""
        statement_config = getattr(self._config, "statement_config", None)
        dialect = getattr(statement_config, "dialect", None)
        ddl_targets = (
            (self._session_table, self._sessions_table_ddl()),
            (self._events_table, self._events_table_ddl()),
            (self._app_state_table, self._app_states_table_ddl()),
            (self._user_state_table, self._user_states_table_ddl()),
            (self._metadata_table, self._metadata_table_ddl()),
        )
        return [SchemaTarget.from_ddl(table, ddl, dialect=dialect) for table, ddl in ddl_targets]

    def _execute_lifecycle_scripts(self, statements: list[str]) -> None:
        """Execute lifecycle DDL scripts using the sync driver session."""
        _run_lifecycle_sync(self._config, statements)

    @abstractmethod
    def _sessions_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the sessions table."""
        raise NotImplementedError

    @abstractmethod
    def _events_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the events table."""
        raise NotImplementedError

    @abstractmethod
    def _app_states_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the app-scoped state table."""
        raise NotImplementedError

    @abstractmethod
    def _user_states_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the user-scoped state table."""
        raise NotImplementedError

    @abstractmethod
    def _metadata_table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for the ADK internal metadata table."""
        raise NotImplementedError

    @abstractmethod
    def _drop_app_states_table_sql(self) -> str:
        """Get the DROP TABLE SQL statement for the app-scoped state table."""
        raise NotImplementedError

    @abstractmethod
    def _drop_user_states_table_sql(self) -> str:
        """Get the DROP TABLE SQL statement for the user-scoped state table."""
        raise NotImplementedError

    @abstractmethod
    def _drop_metadata_table_sql(self) -> str:
        """Get the DROP TABLE SQL statement for the ADK internal metadata table."""
        raise NotImplementedError

    @abstractmethod
    def _drop_tables_sql(self) -> "list[str]":
        """Get the DROP TABLE SQL statements for this database dialect."""
        raise NotImplementedError

    def _reset_drop_tables_sql(self) -> "list[str]":
        """Return the drops that remove configured and legacy ADK session tables."""
        return self._reset_drop_statements()

    def _provide_replica_connection(self, *, primary: bool = False, **kwargs: Any) -> AbstractContextManager[Any]:
        return cast("AbstractContextManager[Any]", super()._provide_replica_connection(primary=primary, **kwargs))

    def _provide_replica_session(self, *, primary: bool = False, **kwargs: Any) -> AbstractContextManager[Any]:
        return cast("AbstractContextManager[Any]", super()._provide_replica_session(primary=primary, **kwargs))


def normalize_session_list_options(
    order_by: "SessionOrderBy" = "update_time",
    descending: bool = True,
    limit: "int | None" = None,
    offset: "int | None" = None,
) -> "tuple[SessionOrderBy, str, int | None, int]":
    """Validate session listing options and resolve their ordering parts.

    Args:
        order_by: Timestamp column to sort on. Only ``create_time`` and
            ``update_time`` are accepted.
        descending: Sort direction applied to both the timestamp column and the
            ``id`` tie-break.
        limit: Maximum number of sessions to return, or ``None`` for an
            unbounded listing.
        offset: Number of leading rows to skip. ``None`` is equivalent to zero.

    Returns:
        The allowlisted order column, the ``ASC``/``DESC`` direction keyword,
        the validated limit, and the normalized offset. Callers render the
        ``ORDER BY`` body in whichever form their driver accepts.

    Raises:
        ValueError: If the order column is outside the allowlist, a page bound
            is a boolean or a negative integer, or a positive offset is
            combined with an unbounded limit.
    """
    if order_by not in SESSION_ORDER_COLUMNS:
        msg = f"order_by must be one of {SESSION_ORDER_COLUMNS}, got {order_by!r}"
        raise ValueError(msg)
    if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 0):
        msg = f"limit must be a non-negative integer or None, got {limit!r}"
        raise ValueError(msg)
    if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int) or offset < 0):
        msg = f"offset must be a non-negative integer or None, got {offset!r}"
        raise ValueError(msg)

    normalized_offset = 0 if offset is None else offset
    if normalized_offset > 0 and limit is None:
        msg = "offset requires a limit; unbounded offset is not supported"
        raise ValueError(msg)

    return order_by, "DESC" if descending else "ASC", limit, normalized_offset


def _run_lifecycle_sync(config: Any, statements: "list[str]") -> None:
    """Execute lifecycle statements through a synchronous config session."""
    with cast("Any", config.provide_session()) as driver:
        for statement in statements:
            driver.execute_script(statement)
        commit = getattr(driver, "commit", None)
        if callable(commit):
            commit()


def _reconcile_adk_schema_sync(
    config: Any, targets: "list[SchemaTarget]", *, create_schema: bool, assume_existing: bool
) -> None:
    """Run additive reconciliation for a synchronous ADK store."""
    with cast("Any", config.provide_session()) as driver:
        ensure_schema_sync(
            driver, targets, manage_schema=True, create_schema=create_schema, assume_existing=assume_existing
        )


def _resolve_adk_read_settings(
    config: "DatabaseConfigProtocol[Any, Any, Any]", read_config: "DatabaseConfigProtocol[Any, Any, Any] | None"
) -> tuple[bool, str | None]:
    settings = resolve_adk_config(config)
    default_replica_group = settings.get("default_replica_group")
    if default_replica_group is not None and (
        not isinstance(default_replica_group, str) or not is_valid_routing_token(default_replica_group)
    ):
        msg = "ADK default_replica_group must be None or a non-empty printable string of at most 256 characters"
        raise ImproperConfigurationError(msg)
    enabled = settings.get("enable_replica_reads", read_config is not None or default_replica_group is not None)
    if not isinstance(enabled, bool):
        msg = "ADK enable_replica_reads must be a boolean"
        raise ImproperConfigurationError(msg)
    if read_config is not None and (
        config.is_async != read_config.is_async or resolve_adapter_name(config) != resolve_adapter_name(read_config)
    ):
        msg = "ADK reader configuration must use the same adapter and execution mode as the primary"
        raise ImproperConfigurationError(msg)
    return enabled, default_replica_group


def _provide_adk_read_context(
    config: "DatabaseConfigProtocol[Any, Any, Any]",
    read_config: "DatabaseConfigProtocol[Any, Any, Any] | None",
    enabled: bool,
    default_replica_group: str | None,
    primary: bool,
    session: bool,
    kwargs: dict[str, Any],
) -> AbstractContextManager[Any] | AbstractAsyncContextManager[Any]:
    if primary or not enabled or _ADK_PRIMARY_READ.get():
        return config.provide_session(**kwargs) if session else config.provide_connection(**kwargs)
    entry = RoutingContext.get_entry(config.bind_key)
    if entry is not None and (entry.mode == "primary" or entry.pinned_by_write):
        return config.provide_session(**kwargs) if session else config.provide_connection(**kwargs)
    if read_config is not None:
        return read_config.provide_session(**kwargs) if session else read_config.provide_connection(**kwargs)
    call_kwargs = dict(kwargs)
    explicit_group = call_kwargs.pop("replica_group", None)
    effective_group = (
        explicit_group
        if explicit_group is not None
        else entry.replica_group
        if entry is not None and entry.replica_group is not None
        else default_replica_group
    )
    if effective_group is not None:
        return (
            config.provide_replica_session(replica_group=effective_group, **call_kwargs)
            if session
            else config.provide_replica_connection(replica_group=effective_group, **call_kwargs)
        )
    return (
        config.provide_replica_session(**call_kwargs) if session else config.provide_replica_connection(**call_kwargs)
    )
