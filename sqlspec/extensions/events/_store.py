"""Base classes and shared listener helpers for adapter-specific event queue stores."""

import logging
from abc import ABC
from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Generic, TypeVar, cast

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events._buffer import enqueue_with_capacity, validate_queue_capacity
from sqlspec.extensions.events._names import normalize_event_channel_name, normalize_queue_table_name
from sqlspec.migrations.schema import DropStatement, SchemaEnsureResult, SchemaTarget, metadata_has_index
from sqlspec.utils.adapters import resolve_adapter_name
from sqlspec.utils.logging import log_with_context

if TYPE_CHECKING:
    from sqlspec.config import DatabaseConfigProtocol

__all__ = (
    "BaseEventQueueStore",
    "Db2EventQueueStoreBase",
    "MySQLEventQueueStoreBase",
    "PostgresEventQueueStoreBase",
    "TsqlEventQueueStoreBase",
    "dispatch_listener_queues",
    "normalize_event_channel_name",
    "normalize_queue_table_name",
    "quote_postgres_channel_identifier",
    "record_listener_queue_depth",
    "record_postgres_listener_lifecycle",
    "register_pool_destroying_hook",
    "resolve_postgres_listener_config",
)

ConfigT = TypeVar("ConfigT", bound="DatabaseConfigProtocol[Any, Any, Any]")
_SQLGLOT_PARSE_DIALECTS: Final[dict[str, str]] = {"mariadb": "mysql", "mssql": "tsql", "postgresql": "postgres"}
_SCHEMA_QUALIFIED_SEGMENTS: Final[int] = 2
_DB2_EVENT_TABLE_DDL: Final[str] = (
    "CREATE TABLE {table} (event_id VARCHAR(64) NOT NULL PRIMARY KEY, channel VARCHAR(128) NOT NULL, "
    "payload_json VARCHAR(2048) NOT NULL, metadata_json VARCHAR(1024), status VARCHAR(32) NOT NULL DEFAULT 'pending', "
    "available_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, lease_expires_at TIMESTAMP, "
    "attempts INTEGER NOT NULL DEFAULT 0, created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP, "
    "acknowledged_at TIMESTAMP)"
)


class BaseEventQueueStore(ABC, Generic[ConfigT]):
    """Base class for adapter-specific event queue DDL generators.

    This class provides a hook-based pattern for DDL generation. Adapters only
    need to override `_column_types()` and optionally any hook methods for
    dialect-specific variations:

    - `_string_type(length)`: String type syntax (default: VARCHAR(N))
    - `_integer_type()`: Integer type syntax (default: INTEGER)
    - `_timestamp_default()`: Timestamp default expression (default: CURRENT_TIMESTAMP)
    - `_primary_key_syntax()`: Inline PRIMARY KEY clause (default: empty, PK on column)
    - `_table_clause()`: Additional table options (default: empty)

    For complex dialects (Oracle PL/SQL, BigQuery CLUSTER BY), adapters may
    override `_table_ddl()` directly.
    """

    __slots__ = ("_config", "_extension_settings", "_table_name")

    adapter_name: ClassVar[str | None] = None
    column_types: ClassVar[tuple[str, str, str] | None] = None
    string_type_template: ClassVar[str] = "VARCHAR({length})"
    long_string_type: ClassVar[str | None] = None
    long_string_threshold: ClassVar[int] = 4000
    integer_type: ClassVar[str] = "INTEGER"
    timestamp_default: ClassVar[str] = "CURRENT_TIMESTAMP"
    primary_key_syntax: ClassVar[str] = ""
    table_clause: ClassVar[str] = ""
    table_ddl_template: ClassVar[str | None] = None
    create_index: ClassVar[bool] = True
    wrap_create_if_not_exists: ClassVar[bool] = True
    wrap_drop_if_exists: ClassVar[bool] = True

    extension_config_options: ClassVar[frozenset[str]] = frozenset({
        "backend",
        "cleanup_on_ack",
        "create_schema",
        "event_poll_interval",
        "lease_seconds",
        "manage_schema",
        "max_attempts",
        "migration_mode",
        "migrations_path",
        "poll_interval",
        "queue_table",
        "retention_seconds",
        "retry_backoff_seconds",
        "select_for_update",
        "shard_count",
        "skip_locked",
    })

    def __init__(self, config: ConfigT) -> None:
        self._config = config
        extension_config = cast("dict[str, Any]", config.extension_config)
        self._extension_settings = cast("dict[str, Any]", extension_config.get("events", {}))
        self._validate_extension_config()
        table_name = self._extension_settings.get("queue_table", "sqlspec_event_queue")
        self._table_name = normalize_queue_table_name(str(table_name))

    @property
    def table_name(self) -> str:
        """Return the configured queue table name."""
        return self._table_name

    @property
    def settings(self) -> "dict[str, Any]":
        """Return extension settings for adapters to inspect."""
        return self._extension_settings

    def create_statements(self) -> "list[str]":
        """Return statements required to create the queue table and indexes."""
        statements = [self._wrap_create_statement(self._table_ddl(), "table")]
        index_statement = self._index_ddl()
        if index_statement:
            statements.append(self._wrap_create_statement(index_statement, "index"))
        return statements

    def drop_statements(self) -> "list[str]":
        """Return statements required to drop queue artifacts."""
        return [self._wrap_drop_statement(f"DROP TABLE {self.table_name}")]

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the extension-downgrade drops for the queue table and its companion objects."""
        return [DropStatement(statement) for statement in self.drop_statements()]

    def prepare_schema_sync(self, driver: Any) -> None:
        """Prepare adapter-specific schema decisions with a synchronous driver."""

    async def prepare_schema_async(self, driver: Any) -> None:
        """Prepare adapter-specific schema decisions with an asynchronous driver."""

    def get_schema_targets(self) -> "list[SchemaTarget]":
        """Return ordered SchemaTarget definitions for the event queue table."""
        return [self._schema_target()]

    def companion_index_statement(self) -> str | None:
        """Return wrapped companion index DDL, or None when the dialect uses no index."""
        index_statement = self._index_ddl()
        if not index_statement:
            return None
        return self._wrap_create_statement(index_statement, "index")

    def preview_companion_objects_sync(self, driver: Any) -> "list[str]":
        """Return missing companion queue index DDL without executing statements."""
        statement = self.companion_index_statement()
        if statement is None:
            return []
        target = self._index_existence_target()
        if target is not None:
            schema, table = target
            rows = driver.data_dictionary.get_indexes(driver, table=table, schema=schema)
            if metadata_has_index(rows, table, self._index_name(), schema_name=schema):
                return []
        return [statement]

    async def preview_companion_objects_async(self, driver: Any) -> "list[str]":
        """Return missing companion queue index DDL on an async driver without executing statements."""
        statement = self.companion_index_statement()
        if statement is None:
            return []
        target = self._index_existence_target()
        if target is not None:
            schema, table = target
            rows = await driver.data_dictionary.get_indexes(driver, table=table, schema=schema)
            if metadata_has_index(rows, table, self._index_name(), schema_name=schema):
                return []
        return [statement]

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing companion queue index on a synchronous driver without committing."""
        for statement in self.preview_companion_objects_sync(driver):
            driver.execute_script(statement)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing companion queue index on an asynchronous driver without committing."""
        for statement in await self.preview_companion_objects_async(driver):
            await driver.execute_script(statement)

    def native_backend_targets(self, backend_name: str) -> tuple[str, ...]:
        """Return validated native object names, refusing invalid settings; the default returns none."""
        return ()

    def reconcile_native_backend_sync(
        self, driver: Any, backend_name: str, targets: tuple[str, ...], *, create_schema: bool
    ) -> None:
        """Provision native backend objects; the default does nothing."""

    async def reconcile_native_backend_async(
        self, driver: Any, backend_name: str, targets: tuple[str, ...], *, create_schema: bool
    ) -> None:
        """Provision native backend objects; the default does nothing."""

    def reconcile_schema_sync(self, driver: Any) -> SchemaEnsureResult:
        """Apply additive queue-table changes with a synchronous driver."""
        from sqlspec.migrations.schema import ensure_schema_sync

        manage_schema, create_schema = self._schema_management_flags()
        if not manage_schema:
            return ensure_schema_sync(driver, [], manage_schema=False)
        return ensure_schema_sync(driver, [self._schema_target()], manage_schema=True, create_schema=create_schema)

    async def reconcile_schema_async(self, driver: Any) -> SchemaEnsureResult:
        """Apply additive queue-table changes with an asynchronous driver."""
        from sqlspec.migrations.schema import ensure_schema_async

        manage_schema, create_schema = self._schema_management_flags()
        if not manage_schema:
            return await ensure_schema_async(driver, [], manage_schema=False)
        return await ensure_schema_async(
            driver, [self._schema_target()], manage_schema=True, create_schema=create_schema
        )

    def _schema_target(self) -> SchemaTarget:
        """Build a schema target from the canonical queue table DDL."""
        statement_config = getattr(self._config, "statement_config", None)
        raw_dialect = getattr(self, "dialect", None) or getattr(statement_config, "dialect", None)
        dialect = (
            _SQLGLOT_PARSE_DIALECTS.get(raw_dialect.lower(), raw_dialect)
            if isinstance(raw_dialect, str)
            else raw_dialect
        )
        return SchemaTarget.from_ddl(self.table_name, self.create_statements()[0], dialect=dialect)

    def _validate_extension_config(self) -> None:
        """Reject events options that this adapter store cannot honor."""
        unsupported = sorted(set(self._extension_settings).difference(type(self).extension_config_options))
        if unsupported:
            adapter = resolve_adapter_name(self) or type(self).__name__
            keys = ", ".join(repr(key) for key in unsupported)
            msg = f"Unsupported events configuration key(s) for {adapter}: {keys}"
            raise ImproperConfigurationError(msg)
        validate_queue_capacity(self._extension_settings.get("listener_queue_capacity"), name="listener_queue_capacity")

    def _schema_management_flags(self) -> "tuple[bool, bool]":
        """Return automatic-management and missing-table creation flags."""
        return bool(self.settings.get("manage_schema", True)), bool(self.settings.get("create_schema", True))

    def _string_type(self, length: int) -> str:
        """Return string type syntax for the given length.

        Override or set ``string_type_template`` / ``long_string_type`` for dialect variations.

        Args:
            length: Maximum string length.

        Returns:
            String type declaration.
        """
        cls = type(self)
        if cls.long_string_type is not None and length >= cls.long_string_threshold:
            return cls.long_string_type
        return cls.string_type_template.format(length=length)

    def _integer_type(self) -> str:
        """Return integer type syntax.

        Override or set ``integer_type`` for dialect variations.

        Returns:
            Integer type declaration.
        """
        return type(self).integer_type

    def _timestamp_default(self) -> str:
        """Return timestamp default expression.

        Override or set ``timestamp_default`` for dialect variations.

        Returns:
            Default timestamp expression.
        """
        return type(self).timestamp_default

    def _primary_key_syntax(self) -> str:
        """Return inline PRIMARY KEY clause for table definition.

        Override or set ``primary_key_syntax`` for table-level primary keys.

        Returns:
            Empty string for column-level PK, or " PRIMARY KEY (event_id)" for table-level.
        """
        return type(self).primary_key_syntax

    def _table_ddl(self) -> str:
        """Build CREATE TABLE SQL using declarative templates or hook methods.

        Most adapters should set class-level dialect attributes or override the
        hook methods rather than overriding this method directly.
        """
        template = type(self).table_ddl_template
        if template is not None:
            return template.format(table=self.table_name)
        payload_type, metadata_type, timestamp_type = self._column_types()
        string_64 = self._string_type(64)
        string_128 = self._string_type(128)
        string_32 = self._string_type(32)
        integer_type = self._integer_type()
        ts_default = self._timestamp_default()
        pk_inline = self._primary_key_syntax()
        table_clause = self._table_clause()

        pk_column = " PRIMARY KEY" if not pk_inline else ""

        return f"CREATE TABLE {self.table_name} (event_id {string_64}{pk_column}, channel {string_128} NOT NULL, payload_json {payload_type} NOT NULL, metadata_json {metadata_type}, status {string_32} NOT NULL DEFAULT 'pending', available_at {timestamp_type} NOT NULL DEFAULT {ts_default}, lease_expires_at {timestamp_type}, attempts {integer_type} NOT NULL DEFAULT 0, created_at {timestamp_type} NOT NULL DEFAULT {ts_default}, acknowledged_at {timestamp_type}){pk_inline}{table_clause}"

    def _index_ddl(self) -> str | None:
        """Build CREATE INDEX SQL for queue operations."""
        if not type(self).create_index:
            return None
        index_name = self._index_name()
        return f"CREATE INDEX {index_name} ON {self.table_name}(channel, status, available_at)"

    def _table_clause(self) -> str:
        """Return additional table options clause.

        Override or set ``table_clause`` for options after column definitions.
        """
        return type(self).table_clause

    def _index_name(self) -> str:
        """Return the index name for the queue table."""
        return f"idx_{self.table_name.replace('.', '_')}_channel_status"

    def _index_existence_target(self) -> "tuple[str | None, str] | None":
        """Return the ``(schema, table)`` target for a data-dictionary index check.

        Adapters whose index DDL is self-idempotent (``CREATE INDEX IF NOT
        EXISTS``) return ``None``: no external existence check is needed. Adapters
        whose dialect lacks an idempotent index DDL (MySQL) return the schema and
        table so the migration can consult ``driver.data_dictionary.get_indexes``
        and skip the ``ADD INDEX`` statement when the index already exists.
        """
        return None

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        """Wrap CREATE statement with IF NOT EXISTS when supported."""
        if not type(self).wrap_create_if_not_exists:
            return statement
        if object_type == "table":
            return statement.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)
        if object_type == "index":
            return statement.replace("CREATE INDEX", "CREATE INDEX IF NOT EXISTS", 1)
        return statement

    def _wrap_drop_statement(self, statement: str) -> str:
        """Wrap DROP statement with IF EXISTS when supported."""
        if not type(self).wrap_drop_if_exists:
            return statement
        return statement.replace("DROP TABLE", "DROP TABLE IF EXISTS", 1)

    def _column_types(self) -> "tuple[str, str, str]":
        """Return payload, metadata, and timestamp column types for the adapter.

        Returns:
            Tuple of (payload_type, metadata_type, timestamp_type).

        Raises:
            NotImplementedError: When neither ``column_types`` nor ``_column_types`` is defined.
        """
        declared = type(self).column_types
        if declared is not None:
            return declared
        msg = f"{type(self).__name__} must set column_types or override _column_types()"
        raise NotImplementedError(msg)


class MySQLEventQueueStoreBase(BaseEventQueueStore[ConfigT]):
    """Declarative MySQL/MariaDB event queue store base with JSON and DATETIME(6) DDL."""

    __slots__ = ()
    column_types: ClassVar[tuple[str, str, str] | None] = ("JSON", "JSON", "DATETIME(6)")
    timestamp_default: ClassVar[str] = "CURRENT_TIMESTAMP(6)"

    def _index_ddl(self) -> str | None:
        """Build the plain MySQL ``ADD INDEX`` statement gated by catalog inspection."""
        return f"ALTER TABLE {self.table_name} ADD INDEX {self._index_name()} (channel, status, available_at)"

    def _index_existence_target(self) -> "tuple[str | None, str] | None":
        """Return the ``(schema, table)`` target for the data-dictionary index check."""
        segments = self.table_name.split(".", 1)
        if len(segments) == _SCHEMA_QUALIFIED_SEGMENTS:
            return segments[0], segments[1]
        return None, segments[0]


class PostgresEventQueueStoreBase(BaseEventQueueStore[ConfigT]):
    """Declarative PostgreSQL and CockroachDB event queue store base with JSONB and TIMESTAMPTZ."""

    __slots__ = ()
    column_types: ClassVar[tuple[str, str, str] | None] = ("JSONB", "JSONB", "TIMESTAMPTZ")
    postgres_storage_options: ClassVar[frozenset[str]] = frozenset({
        "autovacuum_analyze_scale_factor",
        "autovacuum_vacuum_scale_factor",
        "fillfactor",
    })


class TsqlEventQueueStoreBase(BaseEventQueueStore[ConfigT]):
    """Declarative T-SQL event queue store base with OBJECT_ID and sys.indexes guards."""

    __slots__ = ()
    column_types: ClassVar[tuple[str, str, str] | None] = ("NVARCHAR(MAX)", "NVARCHAR(MAX)", "DATETIME2(6)")
    string_type_template: ClassVar[str] = "NVARCHAR({length})"
    long_string_type: ClassVar[str | None] = "NVARCHAR(MAX)"
    integer_type: ClassVar[str] = "INT"
    timestamp_default: ClassVar[str] = "SYSUTCDATETIME()"

    def _format_object_name(self) -> str:
        """Return the formatted T-SQL table name used inside OBJECT_ID probes."""
        return self.table_name

    def _wrap_create_statement(self, statement: str, object_type: str) -> str:
        object_name = self._format_object_name().replace("'", "''")
        if object_type == "table":
            return f"IF OBJECT_ID(N'{object_name}', N'U') IS NULL BEGIN {statement}; END"
        if object_type == "index":
            index_name = self._index_name().replace("'", "''")
            return f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{index_name}' AND object_id = OBJECT_ID(N'{object_name}')) BEGIN {statement}; END"
        return statement

    def _wrap_drop_statement(self, statement: str) -> str:
        object_name = self._format_object_name().replace("'", "''")
        return f"IF OBJECT_ID(N'{object_name}', N'U') IS NOT NULL {statement};"


class Db2EventQueueStoreBase(BaseEventQueueStore[ConfigT]):
    """Declarative IBM Db2 LUW event queue store base with catalog-checked plain DDL."""

    __slots__ = ()
    column_types: ClassVar[tuple[str, str, str] | None] = ("VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP")
    table_ddl_template: ClassVar[str | None] = _DB2_EVENT_TABLE_DDL
    wrap_create_if_not_exists: ClassVar[bool] = False
    wrap_drop_if_exists: ClassVar[bool] = False


def quote_postgres_channel_identifier(channel: str) -> str:
    """Return a double-quoted PostgreSQL identifier for a validated channel name."""
    return '"' + channel.replace('"', '""') + '"'


def resolve_postgres_listener_config(config: Any, logger: logging.Logger) -> Any:
    """Resolve the direct-connection config for PostgreSQL LISTEN/NOTIFY hubs.

    Raises:
        ImproperConfigurationError: When pooler_mode is transaction/statement without direct_dsn.
    """
    raw_features = getattr(config, "driver_features", None)
    driver_features = raw_features if isinstance(raw_features, dict) else {}
    pooler_mode = str(driver_features.get("pooler_mode") or "session").lower()
    raw_direct_dsn = driver_features.get("direct_dsn")
    direct_dsn = raw_direct_dsn if isinstance(raw_direct_dsn, (str, Mapping)) and raw_direct_dsn else None
    if pooler_mode in {"transaction", "statement"} and not direct_dsn:
        logger.warning(
            "PostgreSQL LISTEN/NOTIFY cannot run under pooler_mode=%r without configuring driver_features['direct_dsn']",
            pooler_mode,
        )
        msg = (
            f"PostgreSQL LISTEN/NOTIFY cannot run under pooler_mode={pooler_mode!r} without "
            "configuring driver_features['direct_dsn']"
        )
        raise ImproperConfigurationError(msg)
    derive_fn = getattr(config, "derive_direct_config", None)
    return derive_fn() if direct_dsn and callable(derive_fn) else config


def record_postgres_listener_lifecycle(
    config: Any, logger: logging.Logger, *, adapter_name: str, backend_name: str, status: str, mode: str | None = None
) -> None:
    """Emit observability metrics and debug context for a PostgreSQL listener lifecycle transition."""
    config.get_observability_runtime().increment_metric(f"events.listener.{status}")
    extra: dict[str, Any] = {
        "adapter_name": adapter_name,
        "backend_name": backend_name,
        "connection_role": "listener",
        "status": status,
    }
    if mode is not None:
        extra["mode"] = mode
    log_with_context(logger, logging.DEBUG, "event.listener.connection", **extra)


def dispatch_listener_queues(
    config: Any, queues: Iterable[Any], payload: str, *, capacity: int | None, empty_error: type[Exception]
) -> None:
    """Fan out a notification payload across consumer queues and record drop metrics."""
    for queue in queues:
        if enqueue_with_capacity(queue, payload, capacity, empty_error=empty_error):
            config.get_observability_runtime().increment_metric("events.listener.queue.dropped")


def record_listener_queue_depth(config: Any, queue_groups: Iterable[Mapping[Any, Any]]) -> None:
    """Record total buffered notification count across all active consumer queues."""
    depth = sum(queue.qsize() for queues in queue_groups for queue in list(queues.values()))
    config.get_observability_runtime().record_metric("events.listener.queue.depth", depth)


def register_pool_destroying_hook(config: Any, callback: Callable[[dict[str, Any]], Any], *, registered: bool) -> bool:
    """Register ``on_pool_destroying`` once on ``config``'s observability runtime."""
    if registered:
        return True
    runtime = config.get_observability_runtime()
    runtime.register_lifecycle_hook("on_pool_destroying", callback)
    return True
