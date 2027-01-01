"""Base session store classes for Litestar integration.

Litestar's ``Store`` methods receive no ``scope`` or ``connection`` parameter,
so ``_PINNED_LEASE`` (a ``ContextVar``) forwards the caller task's resolved
``StoreLease`` into synchronous worker threads inside ``_run_sync()`` and resets
the token in its ``finally:`` block.
"""

import contextlib
import re
from abc import abstractmethod
from collections.abc import Mapping
from contextlib import AbstractAsyncContextManager, AbstractContextManager, asynccontextmanager, contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Final, Generic, NamedTuple, TypeVar, cast

from litestar.stores.base import Store

from sqlspec.config import LitestarConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar._utils import StoreLease, resolve_store_lease
from sqlspec.migrations.schema import (
    DropStatement,
    SchemaTarget,
    ensure_schema_async,
    ensure_schema_sync,
    metadata_has_index,
)
from sqlspec.observability import resolve_db_system
from sqlspec.utils.adapters import resolve_adapter_name
from sqlspec.utils.logging import get_logger
from sqlspec.utils.sync_tools import async_
from sqlspec.utils.text import quote_identifier, split_qualified_identifier
from sqlspec.utils.type_guards import has_extension_config

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator

__all__ = (
    "AsyncCursorSQLSpecStore",
    "AsyncSessionSQLSpecStore",
    "BaseSQLSpecStore",
    "BaseSyncSQLSpecStore",
    "CockroachAsyncStoreBase",
    "CockroachSyncStoreBase",
    "CompanionIndex",
    "Db2AsyncStoreBase",
    "Db2SyncStoreBase",
    "MySQLAsyncStoreBase",
    "MySQLSyncStoreBase",
    "PostgresAsyncStoreBase",
    "PostgresSyncStoreBase",
    "SqliteAsyncStoreBase",
    "SqliteSyncStoreBase",
    "SyncCursorSQLSpecStore",
    "SyncSessionSQLSpecStore",
    "TsqlSyncStoreBase",
)


ConfigT = TypeVar("ConfigT")
ReturnT = TypeVar("ReturnT")


logger: Final = get_logger("sqlspec.extensions.litestar.store")


VALID_TABLE_NAME_PATTERN: Final = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
MAX_TABLE_NAME_LENGTH: Final = 63
_SQLGLOT_PARSE_DIALECTS: Final[dict[str, str]] = {"mariadb": "mysql", "mssql": "tsql", "postgresql": "postgres"}
_PROCEDURAL_DDL_PATTERN: Final = re.compile(
    r"^\s*(?:BEGIN\b|DECLARE\b|IF\s+NOT\s+EXISTS\b[\s\S]*?\bBEGIN\b)", re.IGNORECASE
)
_STANDALONE_CREATE_INDEX_PATTERN: Final = re.compile(
    r"^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?(?P<name>[^\s(]+)\s+ON\b", re.IGNORECASE
)
_INLINE_MYSQL_INDEX_PATTERN: Final = re.compile(
    r"\bINDEX\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*\(\s*expires_at\s*\)", re.IGNORECASE
)
_PINNED_LEASE: Final["ContextVar[StoreLease | None]"] = ContextVar("sqlspec_litestar_store_lease", default=None)


class CompanionIndex(NamedTuple):
    """Companion index definition reconciled alongside Litestar session tables."""

    name: str
    table: str
    schema: str | None
    ddl: str


class _StoreConnection(NamedTuple):
    """Connection a store operation runs on and whether the store owns its transaction."""

    connection: Any
    owned: bool


class _StoreSession(NamedTuple):
    """Database session a store operation runs on and whether the store owns its transaction."""

    session: Any
    owned: bool


class BaseSQLSpecStore(Store, Generic[ConfigT]):
    """Base class for SQLSpec-backed Litestar session stores.

    Inherits Litestar's ``Store`` abstract base class for server-side session
    storage backed by SQLSpec database adapters.

    This abstract base class provides common functionality for all database-specific
    store implementations including:
    - Connection management via SQLSpec configs
    - Session expiration calculation
    - Table creation utilities

    Inside a Litestar request that holds an open session for the store's config, store
    operations started by the request task run on that session inside the request
    transaction. In ``autocommit`` modes the request commits or rolls back the write. In
    ``manual`` mode the write joins uncommitted handler work when a transaction is open;
    otherwise the store begins its own transaction on the request session and commits it.
    After a request fails and releases its session, later store writes from the request
    task are rolled back. Outside a request, from other tasks, and after a successful
    release the store opens its own short session and commits itself.

    Subclasses must implement dialect-specific SQL queries.

    Args:
        config: SQLSpec database configuration with extension_config["litestar"] settings.
    """

    __slots__ = ("_config", "_table_name")

    adapter_name: ClassVar[str | None] = None

    extension_config_options: ClassVar[frozenset[str]] = frozenset(
        LitestarConfig.__required_keys__ | LitestarConfig.__optional_keys__
    )

    def __init__(self, config: ConfigT) -> None:
        """Initialize the session store.

        Args:
            config: SQLSpec database configuration.
        """
        self._config = config
        self._validate_extension_config()
        self._table_name = self._table_name_from_config()
        self._validate_table_name(self._table_name)

    @property
    def config(self) -> ConfigT:
        """Return the database configuration."""
        return self._config

    @property
    def table_name(self) -> str:
        """Return the session table name."""
        return self._table_name

    @property
    def create_schema_enabled(self) -> bool:
        """Return whether adapter-level creation should run."""
        manage_schema, create_schema = self._schema_management_flags()
        return manage_schema and create_schema

    @abstractmethod
    async def delete_expired(self) -> int:
        """Delete all expired sessions.

        Returns:
            Number of sessions deleted.
        """
        raise NotImplementedError

    @abstractmethod
    async def create_table(self) -> None:
        """Create the session table if it doesn't exist."""
        raise NotImplementedError

    def prepare_schema_sync(self, driver: Any) -> None:
        """Prepare adapter-specific schema decisions with a synchronous driver."""

    async def prepare_schema_async(self, driver: Any) -> None:
        """Prepare adapter-specific schema decisions with an asynchronous driver."""

    def get_schema_targets(self) -> "list[SchemaTarget]":
        """Return ordered SchemaTarget definitions for this session store."""
        return [self._schema_target()]

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Extract standalone or inline companion index definitions from store DDL."""
        ddl = self._table_ddl()
        if _PROCEDURAL_DDL_PATTERN.match(ddl):
            return []

        raw_schema, dot, raw_table = self._table_name.partition(".")
        if dot:
            schema_name = raw_schema.strip('"`[]') or None
            bare_table = raw_table.strip('"`[]')
        else:
            schema_name = None
            bare_table = self._table_name.strip('"`[]')

        companion_indexes: list[CompanionIndex] = []
        for raw_stmt in ddl.split(";"):
            stmt = raw_stmt.strip()
            if not stmt:
                continue
            match = _STANDALONE_CREATE_INDEX_PATTERN.match(stmt)
            if match is not None:
                companion_indexes.append(
                    CompanionIndex(
                        name=match.group("name").strip('"`[]'), table=bare_table, schema=schema_name, ddl=f"{stmt};"
                    )
                )
        if companion_indexes:
            return companion_indexes

        inline_match = _INLINE_MYSQL_INDEX_PATTERN.search(ddl)
        if inline_match is not None:
            index_name = inline_match.group("name")
            index_options = getattr(self, "_index_options", "")
            return [
                CompanionIndex(
                    name=index_name,
                    table=bare_table,
                    schema=schema_name,
                    ddl=f"CREATE INDEX {index_name} ON {self._table_name} (expires_at){index_options}",
                )
            ]
        return []

    def preview_companion_objects_sync(self, driver: Any) -> list[str]:
        """Return DDL for missing companion indexes without executing statements."""
        planned: list[str] = []
        for index in self.get_companion_indexes():
            rows = driver.data_dictionary.get_indexes(driver, table=index.table, schema=index.schema)
            if not metadata_has_index(rows, index.table, index.name, schema_name=index.schema):
                planned.append(index.ddl)
        return planned

    async def preview_companion_objects_async(self, driver: Any) -> list[str]:
        """Return DDL for missing companion indexes on an async driver without executing statements."""
        planned: list[str] = []
        for index in self.get_companion_indexes():
            rows = await driver.data_dictionary.get_indexes(driver, table=index.table, schema=index.schema)
            if not metadata_has_index(rows, index.table, index.name, schema_name=index.schema):
                planned.append(index.ddl)
        return planned

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create any missing companion indexes using the active sync driver."""
        for statement in self.preview_companion_objects_sync(driver):
            driver.execute_script(statement)

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create any missing companion indexes using the active async driver."""
        for statement in await self.preview_companion_objects_async(driver):
            await driver.execute_script(statement)

    async def reconcile_schema(self, *, assume_existing: bool = False) -> None:
        """Apply additive session-table changes from the canonical store DDL.

        Args:
            assume_existing: Skip table discovery after adapter-level creation.
        """
        manage_schema, create_schema = self._schema_management_flags()
        if not manage_schema:
            return
        session_context = cast("Any", self._config).provide_session()
        if hasattr(session_context, "__aenter__"):
            async with session_context as driver:
                await self.prepare_schema_async(driver)
                targets = self.get_schema_targets()
                await ensure_schema_async(
                    driver, targets, manage_schema=True, create_schema=create_schema, assume_existing=assume_existing
                )
            return
        await async_(_reconcile_schema_sync)(self, create_schema=create_schema, assume_existing=assume_existing)

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the extension-downgrade drops for the session table and its indexes."""
        return [DropStatement(statement) for statement in self._drop_table_sql()]

    @asynccontextmanager
    async def _store_connection(self, *, read_only: bool = False) -> "AsyncGenerator[_StoreConnection, None]":
        """Yield the connection a store operation runs on for the current task.

        Args:
            read_only: When ``True``, skip opening a transaction on a borrowed session.

        Yields:
            The connection to use and whether the store must commit it.
        """
        lease = _current_lease(self._config)
        if lease.session is not None:
            async with _borrowed_session_async(lease, read_only=read_only) as session:
                yield _StoreConnection(session.connection, False)
            return
        if lease.discard:
            async with self._discarding_session_async() as session:
                yield _StoreConnection(session.connection, False)
            return
        async with cast("Any", self._config).provide_connection() as connection:
            yield _StoreConnection(connection, True)

    @contextmanager
    def _store_connection_sync(self, *, read_only: bool = False) -> "Generator[_StoreConnection, None, None]":
        """Yield the connection a store operation runs on for the current task.

        Args:
            read_only: When ``True``, skip opening a transaction on a borrowed session.

        Yields:
            The connection to use and whether the store must commit it.
        """
        lease = _current_lease(self._config)
        if lease.session is not None:
            with _borrowed_session_sync(lease, read_only=read_only) as session:
                yield _StoreConnection(session.connection, False)
            return
        if lease.discard:
            with self._discarding_session_sync() as session:
                yield _StoreConnection(session.connection, False)
            return
        with cast("Any", self._config).provide_connection() as connection:
            yield _StoreConnection(connection, True)

    @asynccontextmanager
    async def _store_session(self, *, read_only: bool = False) -> "AsyncGenerator[_StoreSession, None]":
        """Yield the database session a store operation runs on for the current task.

        Args:
            read_only: When ``True``, skip opening a transaction on a borrowed session.

        Yields:
            The database session to use and whether the store must commit it.
        """
        lease = _current_lease(self._config)
        if lease.session is not None:
            async with _borrowed_session_async(lease, read_only=read_only) as session:
                yield _StoreSession(session, False)
            return
        if lease.discard:
            async with self._discarding_session_async() as session:
                yield _StoreSession(session, False)
            return
        async with cast("Any", self._config).provide_session() as owned_session:
            yield _StoreSession(owned_session, True)

    @contextmanager
    def _store_session_sync(self, *, read_only: bool = False) -> "Generator[_StoreSession, None, None]":
        """Yield the database session a store operation runs on for the current task.

        Args:
            read_only: When ``True``, skip opening a transaction on a borrowed session.

        Yields:
            The database session to use and whether the store must commit it.
        """
        lease = _current_lease(self._config)
        if lease.session is not None:
            with _borrowed_session_sync(lease, read_only=read_only) as session:
                yield _StoreSession(session, False)
            return
        if lease.discard:
            with self._discarding_session_sync() as session:
                yield _StoreSession(session, False)
            return
        with cast("Any", self._config).provide_session() as owned_session:
            yield _StoreSession(owned_session, True)

    @asynccontextmanager
    async def _discarding_session_async(self) -> "AsyncGenerator[Any, None]":
        """Yield an owned session inside a transaction that is always rolled back.

        Yields:
            The owned database session.
        """
        async with cast("Any", self._config).provide_session() as session:
            await _begin_async(session)
            try:
                yield session
            finally:
                await session.rollback()

    @contextmanager
    def _discarding_session_sync(self) -> "Generator[Any, None, None]":
        """Yield an owned session inside a transaction that is always rolled back.

        Yields:
            The owned database session.
        """
        with cast("Any", self._config).provide_session() as session:
            _begin_sync(session)
            try:
                yield session
            finally:
                session.rollback()

    async def _run_sync(self, function: "Callable[..., ReturnT]", /, *args: Any, **kwargs: Any) -> ReturnT:
        """Run a blocking store operation in a worker thread with the caller's store lease.

        The lease is resolved in the calling task, so a worker thread borrows the request
        session only when the request task itself started the operation.

        Args:
            function: Blocking store operation.
            *args: Positional arguments for ``function``.
            **kwargs: Keyword arguments for ``function``.

        Returns:
            The operation result.
        """
        lease = resolve_store_lease(self._config)

        def run() -> ReturnT:
            token = _PINNED_LEASE.set(lease)
            try:
                return function(*args, **kwargs)
            finally:
                _PINNED_LEASE.reset(token)

        return await async_(run)()

    def _schema_target(self) -> SchemaTarget:
        """Build the primary session table SchemaTarget from store DDL."""
        statement_config = getattr(self._config, "statement_config", None)
        raw_dialect = getattr(self, "_dialect", None) or getattr(statement_config, "dialect", None)
        dialect = (
            _SQLGLOT_PARSE_DIALECTS.get(raw_dialect.lower(), raw_dialect)
            if isinstance(raw_dialect, str)
            else raw_dialect
        )
        return SchemaTarget.from_ddl(self._table_name, self._table_ddl(), dialect=dialect)

    def _table_name_from_config(self) -> str:
        """Extract the configured session table name."""
        default_name = "litestar_session"
        if has_extension_config(self._config):
            extension_config = cast("dict[str, dict[str, Any]]", self._config.extension_config)
            litestar_config: dict[str, Any] = extension_config.get("litestar", {})
            session_table = litestar_config.get("session_table", default_name)
            if session_table is True:
                return default_name
            return str(session_table)
        return default_name

    def _validate_extension_config(self) -> None:
        """Reject Litestar options that this adapter store cannot honor."""
        if not has_extension_config(self._config):
            return
        extension_config = cast("dict[str, dict[str, Any]]", self._config.extension_config)
        settings = extension_config.get("litestar", {})
        unsupported = sorted(set(settings).difference(type(self).extension_config_options))
        if unsupported:
            adapter = resolve_adapter_name(self) or type(self).__name__
            keys = ", ".join(repr(key) for key in unsupported)
            msg = f"Unsupported Litestar configuration key(s) for {adapter}: {keys}"
            raise ImproperConfigurationError(msg)

    def _schema_management_flags(self) -> "tuple[bool, bool]":
        """Return automatic-management and missing-table creation flags."""
        if not has_extension_config(self._config):
            return True, True
        extension_config = cast("dict[str, dict[str, Any]]", self._config.extension_config)
        settings = extension_config.get("litestar", {})
        return bool(settings.get("manage_schema", True)), bool(settings.get("create_schema", True))

    @abstractmethod
    def _table_ddl(self) -> str:
        """Get the CREATE TABLE SQL for this database dialect.

        Returns:
            SQL statement to create the sessions table.
        """
        raise NotImplementedError

    @abstractmethod
    def _drop_table_sql(self) -> "list[str]":
        """Get the DROP TABLE SQL statements for this database dialect.

        Returns:
            List of SQL statements to drop the table and all indexes.
            Order matters: drop indexes before table.
        """
        raise NotImplementedError

    def _log_table_created(self) -> None:
        logger.debug(
            "Litestar session table ready",
            extra={"db.system": resolve_db_system(type(self).__name__), "session_table": self._table_name},
        )

    def _log_delete_all(self) -> None:
        logger.debug(
            "Litestar sessions cleared",
            extra={"db.system": resolve_db_system(type(self).__name__), "session_table": self._table_name},
        )

    def _log_delete_expired(self, count: int) -> None:
        logger.debug(
            "Litestar sessions expired cleanup",
            extra={
                "db.system": resolve_db_system(type(self).__name__),
                "session_table": self._table_name,
                "deleted_sessions": count,
            },
        )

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
            return datetime.now(UTC) - timedelta(seconds=1)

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

    def _value_to_bytes(self, value: "str | bytes") -> bytes:
        """Convert value to bytes if needed.

        Args:
            value: String or bytes value.

        Returns:
            Value as bytes.
        """
        if isinstance(value, str):
            return value.encode("utf-8")
        return value

    def _validate_table_name(self, table_name: str) -> None:
        """Validate the configured session table name; adapters may accept qualified names.

        Args:
            table_name: Table name to validate.
        """
        self._ensure_table_name(table_name)

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        """Validate table name for SQL safety.

        Args:
            table_name: Table name to validate.

        Raises:
            ValueError: If table name is invalid.
        """
        if not table_name:
            msg = "Table name cannot be empty"
            raise ValueError(msg)

        if len(table_name) > MAX_TABLE_NAME_LENGTH:
            msg = f"Table name too long: {len(table_name)} chars (max {MAX_TABLE_NAME_LENGTH})"
            raise ValueError(msg)

        if not VALID_TABLE_NAME_PATTERN.fullmatch(table_name):
            msg = f"Invalid table name: {table_name!r}. Must start with letter/underscore and contain only alphanumeric characters and underscores"
            raise ValueError(msg)

    @staticmethod
    def _row_value(row: object, key: str, index: int) -> Any:
        """Return a field value from mapping, sequence, subscriptable record, or attribute rows."""
        if isinstance(row, Mapping):
            if key in row:
                return row[key]
            upper_key = key.upper()
            if upper_key in row:
                return row[upper_key]
            return None
        if isinstance(row, (list, tuple)):
            return row[index] if len(row) > index else None
        if hasattr(row, "__getitem__") and not isinstance(row, (str, bytes, bytearray)):
            subscriptable = cast("Any", row)
            try:
                return subscriptable[key]
            except (KeyError, TypeError, IndexError):
                pass
            upper_key = key.upper()
            if upper_key != key:
                try:
                    return subscriptable[upper_key]
                except (KeyError, TypeError, IndexError):
                    pass
            try:
                return subscriptable[index]
            except (KeyError, TypeError, IndexError):
                pass
        return getattr(row, key, None)

    @staticmethod
    def _coerce_bytes(value: Any, *, decode_hex_str: bool = False) -> bytes:
        """Convert driver binary payload values to ``bytes``."""
        if value is None:
            return b""
        if isinstance(value, bytes):
            return value
        if isinstance(value, bytearray):
            return bytes(value)
        if isinstance(value, memoryview):
            return value.tobytes()
        if isinstance(value, str):
            return bytes.fromhex(value) if decode_hex_str else value.encode("utf-8")
        return bytes(value)

    @staticmethod
    def _normalize_utc(value: Any, *, parse_iso: bool = False) -> "datetime | None":
        """Normalize a datetime (or optional ISO string) to timezone-aware UTC."""
        if value is None:
            return None
        if isinstance(value, str):
            if not parse_iso:
                return None
            value = datetime.fromisoformat(value)
        if not isinstance(value, datetime):
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @classmethod
    def _seconds_until_expiry(cls, expires_at: Any, *, parse_iso: bool = False) -> "int | None":
        """Return remaining non-negative seconds until ``expires_at``, or None."""
        normalized = cls._normalize_utc(expires_at, parse_iso=parse_iso)
        if normalized is None:
            return None
        now = datetime.now(UTC)
        if normalized <= now:
            return 0
        return int((normalized - now).total_seconds())

    @staticmethod
    def _parse_ddl_option(config: Any, key: str) -> str:
        """Extract and validate an optional string DDL clause from Litestar config."""
        if not has_extension_config(config):
            return ""
        litestar_config = cast("dict[str, dict[str, Any]]", config.extension_config).get("litestar", {})
        raw_value = litestar_config.get(key)
        if raw_value is None:
            return ""
        if not isinstance(raw_value, str):
            msg = f"extension_config['litestar']['{key}'] must be a string"
            raise ImproperConfigurationError(msg)
        stripped = raw_value.strip()
        return f" {stripped}" if stripped else ""

    @staticmethod
    def _is_mysql_table_missing(exc: BaseException) -> bool:
        """Return True when a MySQL-family driver exception reports errno 1146."""
        errno = getattr(exc, "errno", None)
        if errno == _MYSQL_ERRNO_NO_SUCH_TABLE:
            return True
        args = getattr(exc, "args", ())
        if args and args[0] == _MYSQL_ERRNO_NO_SUCH_TABLE:
            return True
        return "doesn't exist" in str(exc)

    @staticmethod
    def _validate_tsql_table_name(table_name: str) -> None:
        """Validate a 1- or 2-part T-SQL session table name."""
        if not table_name or not table_name.strip():
            msg = "Table name must not be empty"
            raise ValueError(msg)
        if table_name != table_name.strip():
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        raw_segments = table_name.split(".")
        if len(raw_segments) > _MAX_TSQL_TABLE_PARTS:
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)
        unwrapped: list[str] = []
        for raw_segment in raw_segments:
            segment = _unwrap_tsql_segment(raw_segment)
            if (
                segment is None
                or len(segment) > MAX_TABLE_NAME_LENGTH
                or not VALID_TABLE_NAME_PATTERN.fullmatch(segment)
            ):
                msg = f"Invalid table name: {table_name!r}"
                raise ValueError(msg)
            unwrapped.append(segment)
        parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=True)
        if parts != tuple(unwrapped):
            msg = f"Invalid table name: {table_name!r}"
            raise ValueError(msg)


class BaseSyncSQLSpecStore(BaseSQLSpecStore[ConfigT]):
    """Base class for synchronous SQLSpec session stores wrapped for Litestar's async Store API."""

    __slots__ = ()

    _use_lease_runner: ClassVar[bool] = True
    _create_table_commits: ClassVar[bool] = True

    async def create_table(self) -> None:
        """Create the session table if it doesn't exist."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        await self._dispatch_sync(self._create_table)
        await self.reconcile_schema(assume_existing=True)

    async def get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        """Get a session value by key."""
        return await self._dispatch_sync(self._get, key, renew_for)

    async def set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        """Store a session value."""
        await self._dispatch_sync(self._set, key, value, expires_in)

    async def delete(self, key: str) -> None:
        """Delete a session by key."""
        await self._dispatch_sync(self._delete, key)

    async def delete_all(self) -> None:
        """Delete all sessions from the store."""
        await self._dispatch_sync(self._delete_all)

    async def exists(self, key: str) -> bool:
        """Check if a session key exists and is not expired."""
        return await self._dispatch_sync(self._exists, key)

    async def expires_in(self, key: str) -> "int | None":
        """Get the time in seconds until the session expires."""
        return await self._dispatch_sync(self._expires_in, key)

    async def delete_expired(self) -> int:
        """Delete all expired sessions."""
        return await self._dispatch_sync(self._delete_expired)

    async def _dispatch_sync(self, function: "Callable[..., ReturnT]", /, *args: Any, **kwargs: Any) -> ReturnT:
        if type(self)._use_lease_runner:
            return await self._run_sync(function, *args, **kwargs)
        return await async_(function)(*args, **kwargs)

    def _create_table(self) -> None:
        """Create the session table using a synchronous session."""
        sql = self._table_ddl()
        with cast("Any", self._config).provide_session() as driver:
            self.prepare_schema_sync(driver)
            driver.execute_script(sql)
            if type(self)._create_table_commits:
                driver.commit()
        self._log_table_created()

    @abstractmethod
    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        raise NotImplementedError

    @abstractmethod
    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        raise NotImplementedError

    @abstractmethod
    def _delete(self, key: str) -> None:
        raise NotImplementedError

    @abstractmethod
    def _delete_all(self) -> None:
        raise NotImplementedError

    @abstractmethod
    def _exists(self, key: str) -> bool:
        raise NotImplementedError

    @abstractmethod
    def _expires_in(self, key: str) -> "int | None":
        raise NotImplementedError

    @abstractmethod
    def _delete_expired(self) -> int:
        raise NotImplementedError


class SyncCursorSQLSpecStore(BaseSyncSQLSpecStore[ConfigT]):
    """Declarative synchronous DB-API cursor session store."""

    __slots__ = ()

    _select_sql_template: ClassVar[str] = ""
    _renew_sql_template: ClassVar[str] = ""
    _upsert_sql_template: ClassVar[str] = ""
    _delete_sql_template: ClassVar[str] = ""
    _delete_all_sql_template: ClassVar[str] = ""
    _exists_sql_template: ClassVar[str] = ""
    _expires_in_sql_template: ClassVar[str] = ""
    _delete_expired_sql_template: ClassVar[str] = ""
    _direct_execute_connection: ClassVar[bool] = False
    _close_direct_cursor: ClassVar[bool] = False
    _delete_expired_uses_fetchall: ClassVar[bool] = False
    _parse_iso_expires_at: ClassVar[bool] = False

    def _table_ref(self) -> str:
        return self._table_name

    def _format_sql(self, template: str) -> Any:
        return template.format(table=self._table_ref())

    def _encode_expires_at(self, expires_at: "datetime | None") -> Any:
        return expires_at

    def _decode_expires_at(self, raw: Any) -> "datetime | None":
        return self._normalize_utc(raw, parse_iso=type(self)._parse_iso_expires_at)

    def _upsert_params(self, key: str, data: bytes, expires_at: Any) -> tuple[Any, ...]:
        return (key, data, expires_at)

    def _prepare_connection_sync(self, conn: Any) -> None:
        pass

    def _open_cursor_sync(self, conn: Any, *, dict_cursor: bool = False) -> AbstractContextManager[Any]:
        _ = dict_cursor
        return cast("AbstractContextManager[Any]", conn.cursor())

    def _commit_if_owned_sync(self, conn: Any, owned: bool) -> None:
        if owned:
            conn.commit()

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        _ = exc
        return False

    def _guard_missing_table_sync(self, cursor: Any, conn: Any, *, owned: bool) -> AbstractContextManager[None]:
        _ = cursor, conn, owned
        return contextlib.nullcontext()

    def _map_error(self, exc: Exception) -> Exception | None:
        _ = exc
        return None

    def _resolve_rowcount(self, cursor: Any) -> int:
        rowcount = getattr(cursor, "rowcount", 0)
        return int(rowcount) if rowcount and rowcount > 0 else 0

    def _exec_direct_sync(self, conn: Any, sql: Any, params: tuple[Any, ...] | None = None) -> Any:
        return conn.execute(sql, params) if params is not None else conn.execute(sql)

    def _close_cursor_if_needed(self, cursor: Any) -> None:
        if type(self)._close_direct_cursor and cursor is not None:
            try:
                cursor.close()
            except Exception:
                logger.debug("Ignoring cursor.close() error during session store cleanup", exc_info=True)

    def _run_guarded_sync(self, fn: "Callable[[], ReturnT]", *, missing_default: ReturnT) -> ReturnT:
        try:
            return fn()
        except Exception as exc:
            if self._is_missing_table_error(exc):
                return missing_default
            mapped = self._map_error(exc)
            if mapped is not None:
                raise mapped from exc
            raise

    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        sql = self._format_sql(type(self)._select_sql_template)
        read_only = not self._is_renewal_requested(renew_for)

        def _op() -> "bytes | None":
            with self._store_connection_sync(read_only=read_only) as store_connection:
                conn = store_connection.connection
                self._prepare_connection_sync(conn)
                if type(self)._direct_execute_connection:
                    cursor = self._exec_direct_sync(conn, sql, (key,))
                    try:
                        row = cursor.fetchone()
                    finally:
                        self._close_cursor_if_needed(cursor)
                    if row is None:
                        return None
                    raw_data = self._row_value(row, "data", 0)
                    raw_expires = self._row_value(row, "expires_at", 1)
                    if self._is_renewal_requested(renew_for) and raw_expires is not None:
                        new_expires = self._encode_expires_at(self._calculate_expires_at(renew_for))
                        if new_expires is not None:
                            update_sql = self._format_sql(type(self)._renew_sql_template)
                            self._close_cursor_if_needed(self._exec_direct_sync(conn, update_sql, (new_expires, key)))
                            self._commit_if_owned_sync(conn, store_connection.owned)
                    return self._coerce_bytes(raw_data)

                with (
                    self._open_cursor_sync(conn, dict_cursor=True) as cursor,
                    self._guard_missing_table_sync(cursor, conn, owned=store_connection.owned),
                ):
                    cursor.execute(sql, (key,))
                    row = cursor.fetchone()
                    if row is None:
                        return None
                    raw_data = self._row_value(row, "data", 0)
                    raw_expires = self._row_value(row, "expires_at", 1)
                    if self._is_renewal_requested(renew_for) and raw_expires is not None:
                        new_expires = self._encode_expires_at(self._calculate_expires_at(renew_for))
                        if new_expires is not None:
                            update_sql = self._format_sql(type(self)._renew_sql_template)
                            cursor.execute(update_sql, (new_expires, key))
                            self._commit_if_owned_sync(conn, store_connection.owned)
                    return self._coerce_bytes(raw_data)

        return self._run_guarded_sync(_op, missing_default=None)

    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = self._value_to_bytes(value)
        encoded_expires = self._encode_expires_at(self._calculate_expires_at(expires_in))
        sql = self._format_sql(type(self)._upsert_sql_template)
        params = self._upsert_params(key, data, encoded_expires)

        def _op() -> None:
            with self._store_connection_sync() as store_connection:
                conn = store_connection.connection
                self._prepare_connection_sync(conn)
                if type(self)._direct_execute_connection:
                    self._close_cursor_if_needed(self._exec_direct_sync(conn, sql, params))
                    self._commit_if_owned_sync(conn, store_connection.owned)
                    return
                with self._open_cursor_sync(conn) as cursor:
                    cursor.execute(sql, params)
                    self._commit_if_owned_sync(conn, store_connection.owned)

        try:
            _op()
        except Exception as exc:
            mapped = self._map_error(exc)
            if mapped is not None:
                raise mapped from exc
            raise

    def _delete(self, key: str) -> None:
        sql = self._format_sql(type(self)._delete_sql_template)

        def _op() -> None:
            with self._store_connection_sync() as store_connection:
                conn = store_connection.connection
                self._prepare_connection_sync(conn)
                if type(self)._direct_execute_connection:
                    self._close_cursor_if_needed(self._exec_direct_sync(conn, sql, (key,)))
                    self._commit_if_owned_sync(conn, store_connection.owned)
                    return
                with (
                    self._open_cursor_sync(conn) as cursor,
                    self._guard_missing_table_sync(cursor, conn, owned=store_connection.owned),
                ):
                    cursor.execute(sql, (key,))
                    self._commit_if_owned_sync(conn, store_connection.owned)

        self._run_guarded_sync(_op, missing_default=None)

    def _delete_all(self) -> None:
        sql = self._format_sql(type(self)._delete_all_sql_template)

        def _op() -> bool:
            with self._store_connection_sync() as store_connection:
                conn = store_connection.connection
                self._prepare_connection_sync(conn)
                if type(self)._direct_execute_connection:
                    self._close_cursor_if_needed(self._exec_direct_sync(conn, sql))
                    self._commit_if_owned_sync(conn, store_connection.owned)
                    return True
                with (
                    self._open_cursor_sync(conn) as cursor,
                    self._guard_missing_table_sync(cursor, conn, owned=store_connection.owned),
                ):
                    cursor.execute(sql)
                    self._commit_if_owned_sync(conn, store_connection.owned)
                    return True

        if self._run_guarded_sync(_op, missing_default=False):
            self._log_delete_all()

    def _exists(self, key: str) -> bool:
        sql = self._format_sql(type(self)._exists_sql_template)

        def _op() -> bool:
            with self._store_connection_sync(read_only=True) as store_connection:
                conn = store_connection.connection
                self._prepare_connection_sync(conn)
                if type(self)._direct_execute_connection:
                    cursor = self._exec_direct_sync(conn, sql, (key,))
                    try:
                        return cursor.fetchone() is not None
                    finally:
                        self._close_cursor_if_needed(cursor)
                with (
                    self._open_cursor_sync(conn) as cursor,
                    self._guard_missing_table_sync(cursor, conn, owned=store_connection.owned),
                ):
                    cursor.execute(sql, (key,))
                    return cursor.fetchone() is not None

        return self._run_guarded_sync(_op, missing_default=False)

    def _expires_in(self, key: str) -> "int | None":
        sql = self._format_sql(type(self)._expires_in_sql_template)

        def _op() -> "int | None":
            with self._store_connection_sync(read_only=True) as store_connection:
                conn = store_connection.connection
                self._prepare_connection_sync(conn)
                if type(self)._direct_execute_connection:
                    cursor = self._exec_direct_sync(conn, sql, (key,))
                    try:
                        row = cursor.fetchone()
                    finally:
                        self._close_cursor_if_needed(cursor)
                else:
                    with (
                        self._open_cursor_sync(conn, dict_cursor=True) as cursor,
                        self._guard_missing_table_sync(cursor, conn, owned=store_connection.owned),
                    ):
                        cursor.execute(sql, (key,))
                        row = cursor.fetchone()
            if row is None:
                return None
            expires_at = self._decode_expires_at(self._row_value(row, "expires_at", 0))
            return self._seconds_until_expiry(expires_at)

        return self._run_guarded_sync(_op, missing_default=None)

    def _delete_expired(self) -> int:
        sql = self._format_sql(type(self)._delete_expired_sql_template)

        def _op() -> int:
            with self._store_connection_sync() as store_connection:
                conn = store_connection.connection
                self._prepare_connection_sync(conn)
                if type(self)._direct_execute_connection:
                    cursor = self._exec_direct_sync(conn, sql)
                    try:
                        if type(self)._delete_expired_uses_fetchall:
                            count = len(cursor.fetchall())
                            self._commit_if_owned_sync(conn, store_connection.owned)
                        else:
                            self._commit_if_owned_sync(conn, store_connection.owned)
                            count = self._resolve_rowcount(cursor)
                    finally:
                        self._close_cursor_if_needed(cursor)
                    return count
                with (
                    self._open_cursor_sync(conn) as cursor,
                    self._guard_missing_table_sync(cursor, conn, owned=store_connection.owned),
                ):
                    cursor.execute(sql)
                    count = self._resolve_rowcount(cursor)
                    self._commit_if_owned_sync(conn, store_connection.owned)
                    return count

        count = self._run_guarded_sync(_op, missing_default=0)
        if count > 0:
            self._log_delete_expired(count)
        return count


class AsyncCursorSQLSpecStore(BaseSQLSpecStore[ConfigT]):
    """Declarative asynchronous session store supporting cursor and connection drivers."""

    __slots__ = ()

    _create_table_commits: ClassVar[bool] = True
    _select_sql_template: ClassVar[str] = ""
    _renew_sql_template: ClassVar[str] = ""
    _renew_returning_sql_template: ClassVar[str | None] = None
    _upsert_sql_template: ClassVar[str] = ""
    _delete_sql_template: ClassVar[str] = ""
    _delete_all_sql_template: ClassVar[str] = ""
    _exists_sql_template: ClassVar[str] = ""
    _expires_in_sql_template: ClassVar[str] = ""
    _delete_expired_sql_template: ClassVar[str] = ""
    _parse_iso_expires_at: ClassVar[bool] = False

    async def create_table(self) -> None:
        """Create the session table if it doesn't exist."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        await self._create_table()
        await self.reconcile_schema(assume_existing=True)

    async def get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        """Get a session value by key."""
        try:
            renew_returning = type(self)._renew_returning_sql_template
            renewal_requested = self._is_renewal_requested(renew_for)
            if renew_returning is not None and renewal_requested:
                new_expires = self._encode_expires_at(self._calculate_expires_at(renew_for))
                if new_expires is not None:
                    update_sql = self._format_sql(renew_returning)
                    async with self._store_connection() as store_connection:
                        conn = store_connection.connection
                        await self._prepare_connection_async(conn)
                        row = await self._fetch_one_async(conn, update_sql, (new_expires, key), dict_cursor=True)
                        if row is None:
                            return None
                        await self._commit_if_owned_async(conn, store_connection.owned)
                        return self._coerce_bytes(self._row_value(row, "data", 0))

            sql = self._format_sql(type(self)._select_sql_template)
            async with self._store_connection(read_only=not renewal_requested) as store_connection:
                conn = store_connection.connection
                await self._prepare_connection_async(conn)
                row = await self._fetch_one_async(conn, sql, (key,), dict_cursor=True)
                if row is None:
                    return None
                raw_data = self._row_value(row, "data", 0)
                raw_expires = self._row_value(row, "expires_at", 1)
                if renewal_requested and raw_expires is not None:
                    new_expires = self._encode_expires_at(self._calculate_expires_at(renew_for))
                    if new_expires is not None:
                        update_sql = self._format_sql(type(self)._renew_sql_template)
                        await self._execute_async(conn, update_sql, (new_expires, key), owned=store_connection.owned)
                return self._coerce_bytes(raw_data)
        except Exception as exc:
            if self._is_missing_table_error(exc):
                return None
            raise

    async def set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        """Store a session value."""
        data = self._value_to_bytes(value)
        encoded_expires = self._encode_expires_at(self._calculate_expires_at(expires_in))
        sql = self._format_sql(type(self)._upsert_sql_template)
        params = self._upsert_params(key, data, encoded_expires)
        async with self._store_connection() as store_connection:
            conn = store_connection.connection
            await self._prepare_connection_async(conn)
            await self._execute_async(conn, sql, params, owned=store_connection.owned)

    async def delete(self, key: str) -> None:
        """Delete a session by key."""
        sql = self._format_sql(type(self)._delete_sql_template)
        try:
            async with self._store_connection() as store_connection:
                conn = store_connection.connection
                await self._prepare_connection_async(conn)
                await self._execute_async(conn, sql, (key,), owned=store_connection.owned)
        except Exception as exc:
            if self._is_missing_table_error(exc):
                return
            raise

    async def delete_all(self) -> None:
        """Delete all sessions from the store."""
        sql = self._format_sql(type(self)._delete_all_sql_template)
        try:
            async with self._store_connection() as store_connection:
                conn = store_connection.connection
                await self._prepare_connection_async(conn)
                await self._execute_async(conn, sql, None, owned=store_connection.owned)
        except Exception as exc:
            if self._is_missing_table_error(exc):
                return
            raise
        self._log_delete_all()

    async def exists(self, key: str) -> bool:
        """Check if a session key exists and is not expired."""
        sql = self._format_sql(type(self)._exists_sql_template)
        try:
            async with self._store_connection(read_only=True) as store_connection:
                conn = store_connection.connection
                await self._prepare_connection_async(conn)
                return (await self._fetch_one_async(conn, sql, (key,))) is not None
        except Exception as exc:
            if self._is_missing_table_error(exc):
                return False
            raise

    async def expires_in(self, key: str) -> "int | None":
        """Get the time in seconds until the session expires."""
        sql = self._format_sql(type(self)._expires_in_sql_template)
        try:
            async with self._store_connection(read_only=True) as store_connection:
                conn = store_connection.connection
                await self._prepare_connection_async(conn)
                row = await self._fetch_one_async(conn, sql, (key,), dict_cursor=True)
        except Exception as exc:
            if self._is_missing_table_error(exc):
                return None
            raise
        if row is None:
            return None
        expires_at = self._decode_expires_at(self._row_value(row, "expires_at", 0))
        return self._seconds_until_expiry(expires_at)

    async def delete_expired(self) -> int:
        """Delete all expired sessions."""
        sql = self._format_sql(type(self)._delete_expired_sql_template)
        try:
            async with self._store_connection() as store_connection:
                conn = store_connection.connection
                await self._prepare_connection_async(conn)
                count = await self._delete_expired_async(conn, sql, owned=store_connection.owned)
        except Exception as exc:
            if self._is_missing_table_error(exc):
                return 0
            raise
        if count > 0:
            self._log_delete_expired(count)
        return count

    def _table_ref(self) -> str:
        return self._table_name

    def _format_sql(self, template: str) -> Any:
        return template.format(table=self._table_ref())

    def _encode_expires_at(self, expires_at: "datetime | None") -> Any:
        return expires_at

    def _decode_expires_at(self, raw: Any) -> "datetime | None":
        return self._normalize_utc(raw, parse_iso=type(self)._parse_iso_expires_at)

    def _upsert_params(self, key: str, data: bytes, expires_at: Any) -> tuple[Any, ...]:
        return (key, data, expires_at)

    async def _prepare_connection_async(self, conn: Any) -> None:
        pass

    def _open_cursor_async(self, conn: Any, *, dict_cursor: bool = False) -> AbstractAsyncContextManager[Any]:
        _ = dict_cursor
        return cast("AbstractAsyncContextManager[Any]", conn.cursor())

    async def _commit_if_owned_async(self, conn: Any, owned: bool) -> None:
        if owned:
            commit = getattr(conn, "commit", None)
            if callable(commit):
                await cast("Any", commit)()

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        _ = exc
        return False

    async def _fetch_one_async(
        self, conn: Any, sql: Any, params: tuple[Any, ...] = (), *, dict_cursor: bool = False
    ) -> Any:
        async with self._open_cursor_async(conn, dict_cursor=dict_cursor) as cursor:
            await cursor.execute(sql, params)
            return await cursor.fetchone()

    async def _execute_async(self, conn: Any, sql: Any, params: tuple[Any, ...] | None = None, *, owned: bool) -> None:
        async with self._open_cursor_async(conn) as cursor:
            if params is None:
                await cursor.execute(sql)
            else:
                await cursor.execute(sql, params)
            await self._commit_if_owned_async(conn, owned)

    def _resolve_rowcount(self, cursor: Any) -> int:
        rowcount = getattr(cursor, "rowcount", 0)
        return int(rowcount) if rowcount and rowcount > 0 else 0

    async def _delete_expired_async(self, conn: Any, sql: Any, *, owned: bool) -> int:
        async with self._open_cursor_async(conn) as cursor:
            await cursor.execute(sql)
            await self._commit_if_owned_async(conn, owned)
            return self._resolve_rowcount(cursor)

    async def _create_table(self) -> None:
        sql = self._table_ddl()
        async with cast("Any", self._config).provide_session() as driver:
            await self.prepare_schema_async(driver)
            await driver.execute_script(sql)
            if type(self)._create_table_commits:
                await driver.commit()
        self._log_table_created()


class _SessionStoreTemplateMixin:
    """Shared SQL and parameter-shaping hooks for session-driver Litestar stores."""

    __slots__ = ()

    _parse_iso_expires_at: ClassVar[bool] = False
    _decode_hex_str_data: ClassVar[bool] = False
    _encode_hex_data: ClassVar[bool] = False
    _commit_on_write: ClassVar[bool] = True
    _expires_in_uses_select_value: ClassVar[bool] = False

    def _select_sql(self) -> str:
        raise NotImplementedError

    def _renew_sql(self) -> str:
        raise NotImplementedError

    def _upsert_sql(self) -> str:
        raise NotImplementedError

    def _delete_sql(self) -> str:
        raise NotImplementedError

    def _delete_all_sql(self) -> str:
        raise NotImplementedError

    def _exists_sql(self) -> str:
        raise NotImplementedError

    def _expires_in_sql(self) -> str:
        raise NotImplementedError

    def _delete_expired_sql(self) -> str:
        raise NotImplementedError

    def _count_expired_sql(self) -> str | None:
        return None

    def _encode_session_expires_at(self, expires_at: "datetime | None") -> Any:
        return expires_at

    def _decode_session_data(self, raw: Any) -> "bytes | None":
        if raw is None:
            return None
        return BaseSQLSpecStore._coerce_bytes(raw, decode_hex_str=type(self)._decode_hex_str_data)

    def _select_params(self, key: str) -> Any:
        return (key,)

    def _renew_params(self, new_expires_at: Any, key: str) -> Any:
        return (new_expires_at, key)

    def _upsert_params(self, key: str, data: bytes, expires_at: Any) -> Any:
        encoded_data: Any = data.hex() if type(self)._encode_hex_data else data
        return (key, encoded_data, expires_at)

    def _delete_params(self, key: str) -> Any:
        return (key,)

    def _exists_params(self, key: str) -> Any:
        return (key,)

    def _expires_in_params(self, key: str) -> Any:
        return (key,)

    def _delete_expired_params(self) -> Any:
        return None

    def _extract_affected_count(self, result: Any) -> int:
        return int(max(result.get_affected_count(), 0))


class SyncSessionSQLSpecStore(_SessionStoreTemplateMixin, BaseSyncSQLSpecStore[ConfigT]):
    """Declarative synchronous driver-session Litestar store."""

    __slots__ = ()

    def _get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        read_only = not self._is_renewal_requested(renew_for)
        with self._store_session_sync(read_only=read_only) as store_session:
            driver = store_session.session
            row = driver.select_one_or_none(self._select_sql(), self._select_params(key))
            if row is None:
                return None
            expires_at = self._row_value(row, "expires_at", 1)
            if self._is_renewal_requested(renew_for) and expires_at is not None:
                renewed = self._encode_session_expires_at(self._calculate_expires_at(renew_for))
                if renewed is not None:
                    driver.execute(self._renew_sql(), self._renew_params(renewed, key))
                    if store_session.owned and type(self)._commit_on_write:
                        driver.commit()
            return self._decode_session_data(self._row_value(row, "data", 0))

    def _set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        data = self._value_to_bytes(value)
        expires_at = self._encode_session_expires_at(self._calculate_expires_at(expires_in))
        with self._store_session_sync() as store_session:
            driver = store_session.session
            driver.execute(self._upsert_sql(), self._upsert_params(key, data, expires_at))
            if store_session.owned and type(self)._commit_on_write:
                driver.commit()

    def _delete(self, key: str) -> None:
        with self._store_session_sync() as store_session:
            driver = store_session.session
            driver.execute(self._delete_sql(), self._delete_params(key))
            if store_session.owned and type(self)._commit_on_write:
                driver.commit()

    def _delete_all(self) -> None:
        with self._store_session_sync() as store_session:
            driver = store_session.session
            driver.execute(self._delete_all_sql())
            if store_session.owned and type(self)._commit_on_write:
                driver.commit()
        self._log_delete_all()

    def _exists(self, key: str) -> bool:
        with self._store_session_sync(read_only=True) as store_session:
            driver = store_session.session
            return driver.select_one_or_none(self._exists_sql(), self._exists_params(key)) is not None

    def _expires_in(self, key: str) -> "int | None":
        with self._store_session_sync(read_only=True) as store_session:
            driver = store_session.session
            if type(self)._expires_in_uses_select_value:
                raw_expires = driver.select_value_or_none(self._expires_in_sql(), self._expires_in_params(key))
            else:
                row = driver.select_one_or_none(self._expires_in_sql(), self._expires_in_params(key))
                raw_expires = None if row is None else self._row_value(row, "expires_at", 0)
        if raw_expires is None:
            return None
        return self._seconds_until_expiry(raw_expires, parse_iso=type(self)._parse_iso_expires_at)

    def _delete_expired(self) -> int:
        count_sql = self._count_expired_sql()
        params = self._delete_expired_params()
        with self._store_session_sync() as store_session:
            driver = store_session.session
            if count_sql is not None:
                count = int(
                    (driver.select_value(count_sql, params) if params is not None else driver.select_value(count_sql))
                    or 0
                )
                if count <= 0:
                    return 0
                if params is not None:
                    driver.execute(self._delete_expired_sql(), params)
                else:
                    driver.execute(self._delete_expired_sql())
            else:
                result = (
                    driver.execute(self._delete_expired_sql(), params)
                    if params is not None
                    else driver.execute(self._delete_expired_sql())
                )
                count = self._extract_affected_count(result)
            if store_session.owned and type(self)._commit_on_write:
                driver.commit()
        if count > 0:
            self._log_delete_expired(count)
        return count


class AsyncSessionSQLSpecStore(_SessionStoreTemplateMixin, BaseSQLSpecStore[ConfigT]):
    """Declarative asynchronous driver-session Litestar store."""

    __slots__ = ()

    _create_table_commits: ClassVar[bool] = True

    async def create_table(self) -> None:
        """Create the session table if it doesn't exist."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return
        await self._create_table()
        await self.reconcile_schema(assume_existing=True)

    async def get(self, key: str, renew_for: "int | timedelta | None" = None) -> "bytes | None":
        """Get a session value by key."""
        renewal_requested = self._is_renewal_requested(renew_for)
        async with self._store_session(read_only=not renewal_requested) as store_session:
            driver = store_session.session
            row = await driver.select_one_or_none(self._select_sql(), self._select_params(key))
            if row is None:
                return None
            expires_at = self._row_value(row, "expires_at", 1)
            if renewal_requested and expires_at is not None:
                renewed = self._encode_session_expires_at(self._calculate_expires_at(renew_for))
                if renewed is not None:
                    await driver.execute(self._renew_sql(), self._renew_params(renewed, key))
                    if store_session.owned and type(self)._commit_on_write:
                        await driver.commit()
            return self._decode_session_data(self._row_value(row, "data", 0))

    async def set(self, key: str, value: "str | bytes", expires_in: "int | timedelta | None" = None) -> None:
        """Store a session value."""
        data = self._value_to_bytes(value)
        expires_at = self._encode_session_expires_at(self._calculate_expires_at(expires_in))
        async with self._store_session() as store_session:
            driver = store_session.session
            await driver.execute(self._upsert_sql(), self._upsert_params(key, data, expires_at))
            if store_session.owned and type(self)._commit_on_write:
                await driver.commit()

    async def delete(self, key: str) -> None:
        """Delete a session by key."""
        async with self._store_session() as store_session:
            driver = store_session.session
            await driver.execute(self._delete_sql(), self._delete_params(key))
            if store_session.owned and type(self)._commit_on_write:
                await driver.commit()

    async def delete_all(self) -> None:
        """Delete all sessions from the store."""
        async with self._store_session() as store_session:
            driver = store_session.session
            await driver.execute(self._delete_all_sql())
            if store_session.owned and type(self)._commit_on_write:
                await driver.commit()
        self._log_delete_all()

    async def exists(self, key: str) -> bool:
        """Check if a session key exists and is not expired."""
        async with self._store_session(read_only=True) as store_session:
            driver = store_session.session
            return (await driver.select_one_or_none(self._exists_sql(), self._exists_params(key))) is not None

    async def expires_in(self, key: str) -> "int | None":
        """Get the time in seconds until the session expires."""
        async with self._store_session(read_only=True) as store_session:
            driver = store_session.session
            if type(self)._expires_in_uses_select_value:
                raw_expires = await driver.select_value_or_none(self._expires_in_sql(), self._expires_in_params(key))
            else:
                row = await driver.select_one_or_none(self._expires_in_sql(), self._expires_in_params(key))
                raw_expires = None if row is None else self._row_value(row, "expires_at", 0)
        if raw_expires is None:
            return None
        return self._seconds_until_expiry(raw_expires, parse_iso=type(self)._parse_iso_expires_at)

    async def delete_expired(self) -> int:
        """Delete all expired sessions."""
        count_sql = self._count_expired_sql()
        params = self._delete_expired_params()
        async with self._store_session() as store_session:
            driver = store_session.session
            if count_sql is not None:
                count = int(
                    (
                        await driver.select_value(count_sql, params)
                        if params is not None
                        else await driver.select_value(count_sql)
                    )
                    or 0
                )
                if count <= 0:
                    return 0
                if params is not None:
                    await driver.execute(self._delete_expired_sql(), params)
                else:
                    await driver.execute(self._delete_expired_sql())
            else:
                result = (
                    await driver.execute(self._delete_expired_sql(), params)
                    if params is not None
                    else await driver.execute(self._delete_expired_sql())
                )
                count = self._extract_affected_count(result)
            if store_session.owned and type(self)._commit_on_write:
                await driver.commit()
        if count > 0:
            self._log_delete_expired(count)
        return count

    async def _create_table(self) -> None:
        sql = self._table_ddl()
        async with cast("Any", self._config).provide_session() as driver:
            await self.prepare_schema_async(driver)
            await driver.execute_script(sql)
            if type(self)._create_table_commits:
                await driver.commit()
        self._log_table_created()


class _MySQLStoreTemplateMixin:
    """Declarative MySQL/MariaDB SQL templates and DDL option parsing."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = BaseSQLSpecStore.extension_config_options | frozenset({
        "index_options",
        "table_options",
    })
    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = %s AND (expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6))"
    )
    _renew_sql_template: ClassVar[str] = (
        "UPDATE {table} SET expires_at = %s, updated_at = UTC_TIMESTAMP(6) "
        "WHERE session_id = %s AND expires_at IS NOT NULL AND expires_at > UTC_TIMESTAMP(6)"
    )
    _upsert_sql_template: ClassVar[str] = (
        "INSERT INTO {table} (session_id, data, expires_at) VALUES (%s, %s, %s) "
        "ON DUPLICATE KEY UPDATE data = VALUES(data), expires_at = VALUES(expires_at), updated_at = UTC_TIMESTAMP(6)"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = %s"
    _delete_all_sql_template: ClassVar[str] = "DELETE FROM {table}"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = %s AND (expires_at IS NULL OR expires_at > UTC_TIMESTAMP(6))"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = %s"
    _delete_expired_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE expires_at <= UTC_TIMESTAMP(6)"

    if TYPE_CHECKING:
        _config: Any
        _index_options: str
        _table_name: str
        _table_options: str

    def _encode_expires_at(self, expires_at: "datetime | None") -> "datetime | None":
        return expires_at.replace(tzinfo=None) if expires_at is not None else None

    def _is_missing_table_error(self, exc: BaseException) -> bool:
        return BaseSQLSpecStore._is_mysql_table_missing(exc)

    def _table_ddl(self) -> str:
        return _build_mysql_table_ddl(
            self._table_name, index_options=self._index_options, table_options=self._table_options
        )

    def _drop_table_sql(self) -> "list[str]":
        return [f"DROP TABLE IF EXISTS {self._table_name}"]


class MySQLSyncStoreBase(_MySQLStoreTemplateMixin, SyncCursorSQLSpecStore[ConfigT]):
    """Declarative synchronous MySQL/MariaDB Litestar session store."""

    __slots__ = ("_index_options", "_table_options")

    def __init__(self, config: ConfigT) -> None:
        super().__init__(config)
        self._table_options = BaseSQLSpecStore._parse_ddl_option(config, "table_options")
        self._index_options = BaseSQLSpecStore._parse_ddl_option(config, "index_options")


class MySQLAsyncStoreBase(_MySQLStoreTemplateMixin, AsyncCursorSQLSpecStore[ConfigT]):
    """Declarative asynchronous MySQL/MariaDB Litestar session store."""

    __slots__ = ("_index_options", "_table_options")

    _create_table_commits: ClassVar[bool] = False

    def __init__(self, config: ConfigT) -> None:
        super().__init__(config)
        self._table_options = BaseSQLSpecStore._parse_ddl_option(config, "table_options")
        self._index_options = BaseSQLSpecStore._parse_ddl_option(config, "index_options")


_POSTGRES_RENEW_RETURNING_SQL_TEMPLATE: Final = (
    "UPDATE {table} SET expires_at = CASE WHEN expires_at IS NOT NULL THEN {p1} ELSE expires_at END, "
    "updated_at = CURRENT_TIMESTAMP WHERE session_id = {p2} "
    "AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP) RETURNING data"
)


class _PostgresStoreTemplateMixin:
    """Declarative PostgreSQL SQL templates and DDL options."""

    __slots__ = ()

    _ATOMIC_RENEW_RETURNING_SQL: ClassVar[str] = _POSTGRES_RENEW_RETURNING_SQL_TEMPLATE
    extension_config_options: ClassVar[frozenset[str]] = BaseSQLSpecStore.extension_config_options | frozenset({
        "autovacuum_analyze_scale_factor",
        "autovacuum_vacuum_scale_factor",
        "fillfactor",
    })
    _use_dollar_params: ClassVar[bool] = False
    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = {p1} AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)"
    )
    _renew_sql_template: ClassVar[str] = (
        "UPDATE {table} SET expires_at = {p1}, updated_at = CURRENT_TIMESTAMP "
        "WHERE session_id = {p2} AND expires_at IS NOT NULL AND expires_at > CURRENT_TIMESTAMP"
    )
    _upsert_sql_template: ClassVar[str] = (
        "INSERT INTO {table} (session_id, data, expires_at) VALUES ({p1}, {p2}, {p3}) "
        "ON CONFLICT (session_id) DO UPDATE SET "
        "data = EXCLUDED.data, expires_at = EXCLUDED.expires_at, updated_at = CURRENT_TIMESTAMP"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = {p1}"
    _delete_all_sql_template: ClassVar[str] = "DELETE FROM {table}"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = {p1} AND (expires_at IS NULL OR expires_at > CURRENT_TIMESTAMP)"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = {p1}"
    _delete_expired_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE expires_at <= CURRENT_TIMESTAMP"

    if TYPE_CHECKING:
        _table_name: str

        def _table_ref(self) -> str: ...

    def _format_sql(self, template: str) -> Any:
        if type(self)._use_dollar_params:
            return template.format(table=self._table_ref(), p1="$1", p2="$2", p3="$3")
        return template.format(table=self._table_ref(), p1="%s", p2="%s", p3="%s")

    def _postgres_tuning_clause(self) -> str:
        return ""

    def _table_ddl(self) -> str:
        return _build_postgres_table_ddl(self._table_name, self._postgres_tuning_clause())

    def _drop_table_sql(self) -> "list[str]":
        return _build_postgres_drop_sql(self._table_name)


class PostgresSyncStoreBase(_PostgresStoreTemplateMixin, SyncCursorSQLSpecStore[ConfigT]):
    """Declarative synchronous PostgreSQL Litestar session store."""

    __slots__ = ()


class PostgresAsyncStoreBase(_PostgresStoreTemplateMixin, AsyncCursorSQLSpecStore[ConfigT]):
    """Declarative asynchronous PostgreSQL Litestar session store."""

    __slots__ = ()


class _CockroachStoreTemplateMixin(_PostgresStoreTemplateMixin):
    """Declarative CockroachDB SQL templates and DDL options."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = BaseSQLSpecStore.extension_config_options | frozenset({
        "enable_hash_sharded_indexes",
        "hash_shard_bucket_count",
        "ttl_expiration_expression",
    })

    if TYPE_CHECKING:
        _config: Any

    def _table_ddl(self) -> str:
        settings = cast("dict[str, Any]", self._config.extension_config.get("litestar", {}))
        return _build_cockroach_table_ddl(self._table_name, settings)

    def _drop_table_sql(self) -> "list[str]":
        return _build_cockroach_drop_sql(self._table_name)


class CockroachSyncStoreBase(_CockroachStoreTemplateMixin, SyncCursorSQLSpecStore[ConfigT]):
    """Declarative synchronous CockroachDB Litestar session store."""

    __slots__ = ()


class CockroachAsyncStoreBase(_CockroachStoreTemplateMixin, AsyncCursorSQLSpecStore[ConfigT]):
    """Declarative asynchronous CockroachDB Litestar session store."""

    __slots__ = ()


class _SqliteStoreTemplateMixin:
    """Declarative SQLite SQL templates, pragma options, and DDL."""

    __slots__ = ()

    extension_config_options: ClassVar[frozenset[str]] = BaseSQLSpecStore.extension_config_options | frozenset({
        "pragma_overrides",
        "pragma_profile",
    })
    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = ? AND (expires_at IS NULL OR expires_at > julianday('now'))"
    )
    _renew_sql_template: ClassVar[str] = (
        "UPDATE {table} SET expires_at = ? WHERE session_id = ? "
        "AND expires_at IS NOT NULL AND expires_at > julianday('now')"
    )
    _upsert_sql_template: ClassVar[str] = (
        "INSERT OR REPLACE INTO {table} (session_id, data, expires_at) VALUES (?, ?, ?)"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = ?"
    _delete_all_sql_template: ClassVar[str] = "DELETE FROM {table}"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > julianday('now'))"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = ?"
    _delete_expired_sql_template: ClassVar[str] = (
        "DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= julianday('now')"
    )

    if TYPE_CHECKING:
        _table_name: str

    def _table_ddl(self) -> str:
        return _build_sqlite_table_ddl(self._table_name)

    def _drop_table_sql(self) -> "list[str]":
        return [f"DROP INDEX IF EXISTS idx_{self._table_name}_expires_at", f"DROP TABLE IF EXISTS {self._table_name}"]


class SqliteSyncStoreBase(_SqliteStoreTemplateMixin, SyncCursorSQLSpecStore[ConfigT]):
    """Declarative synchronous SQLite Litestar session store."""

    __slots__ = ()

    _direct_execute_connection: ClassVar[bool] = True
    _close_direct_cursor: ClassVar[bool] = True


class SqliteAsyncStoreBase(_SqliteStoreTemplateMixin, AsyncCursorSQLSpecStore[ConfigT]):
    """Declarative asynchronous SQLite Litestar session store."""

    __slots__ = ()


class TsqlSyncStoreBase(SyncCursorSQLSpecStore[ConfigT]):
    """Declarative synchronous SQL Server (T-SQL) Litestar session store."""

    __slots__ = ()

    _param_placeholder: ClassVar[str] = "?"
    _select_sql_template: ClassVar[str] = (
        "SELECT data, expires_at FROM {table} "
        "WHERE session_id = {p} AND (expires_at IS NULL OR expires_at > SYSUTCDATETIME())"
    )
    _renew_sql_template: ClassVar[str] = (
        "UPDATE {table} SET expires_at = {p}, updated_at = SYSUTCDATETIME() "
        "WHERE session_id = {p} AND expires_at IS NOT NULL AND expires_at > SYSUTCDATETIME()"
    )
    _upsert_sql_template: ClassVar[str] = (
        "MERGE INTO {table} WITH (HOLDLOCK) AS target "
        "USING (SELECT {p} AS session_id, CONVERT(VARBINARY(MAX), {p}) AS data, {p} AS expires_at) AS src "
        "ON target.session_id = src.session_id "
        "WHEN MATCHED THEN UPDATE SET data = src.data, expires_at = src.expires_at, updated_at = SYSUTCDATETIME() "
        "WHEN NOT MATCHED THEN INSERT (session_id, data, expires_at) "
        "VALUES (src.session_id, src.data, src.expires_at);"
    )
    _delete_sql_template: ClassVar[str] = "DELETE FROM {table} WHERE session_id = {p}"
    _delete_all_sql_template: ClassVar[str] = "TRUNCATE TABLE {table}"
    _exists_sql_template: ClassVar[str] = (
        "SELECT 1 FROM {table} WHERE session_id = {p} AND (expires_at IS NULL OR expires_at > SYSUTCDATETIME())"
    )
    _expires_in_sql_template: ClassVar[str] = "SELECT expires_at FROM {table} WHERE session_id = {p}"
    _delete_expired_sql_template: ClassVar[str] = (
        "DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= SYSUTCDATETIME()"
    )

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the filtered SQL Server session expiry index metadata and guarded DDL."""
        schema_name, bare_table = self._split_schema_and_table(self._table_name)
        table_ref = self._table_ref()
        raw_index_name = f"IX_{bare_table}_expires_at"
        quoted_index_name = self._quote_bracket_identifier(raw_index_name)
        ddl = f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.indexes
            WHERE name = N'{self._escape_sql_literal(raw_index_name)}'
              AND object_id = OBJECT_ID(N'{self._escape_sql_literal(table_ref)}')
        )
        BEGIN
            CREATE INDEX {quoted_index_name}
                ON {table_ref}(expires_at)
                WHERE expires_at IS NOT NULL;
        END;
        """
        return [CompanionIndex(name=raw_index_name, table=bare_table, schema=schema_name, ddl=ddl)]

    def _split_schema_and_table(self, table_name: str) -> "tuple[str, str]":
        raise NotImplementedError

    def _quote_bracket_identifier(self, identifier: str) -> str:
        raise NotImplementedError

    @staticmethod
    def _escape_sql_literal(value: str) -> str:
        return value.replace("'", "''")

    @staticmethod
    def _ensure_table_name(table_name: str) -> None:
        BaseSQLSpecStore._validate_tsql_table_name(table_name)

    def _table_ref(self) -> str:
        schema_name, bare_table = self._split_schema_and_table(self._table_name)
        return f"{self._quote_bracket_identifier(schema_name)}.{self._quote_bracket_identifier(bare_table)}"

    def _format_sql(self, template: str) -> Any:
        return template.format(table=self._table_ref(), p=type(self)._param_placeholder)

    def _schema_target(self) -> SchemaTarget:
        schema_name, bare_table = self._split_schema_and_table(self._table_name)
        return SchemaTarget.from_ddl(bare_table, self._table_ddl(), schema=schema_name, dialect="tsql")

    def _table_ddl(self) -> str:
        schema_name, table_name = self._split_schema_and_table(self._table_name)
        table_ref = self._table_ref()
        index_name = self._quote_bracket_identifier(f"IX_{table_name}_expires_at")
        return f"""
        IF NOT EXISTS (
            SELECT 1
            FROM sys.tables
            WHERE name = N'{self._escape_sql_literal(table_name)}'
              AND schema_id = SCHEMA_ID(N'{self._escape_sql_literal(schema_name)}')
        )
        BEGIN
            CREATE TABLE {table_ref} (
                session_id NVARCHAR(255) PRIMARY KEY,
                data VARBINARY(MAX) NOT NULL,
                expires_at DATETIME2(6) NULL,
                created_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME(),
                updated_at DATETIME2(6) NOT NULL DEFAULT SYSUTCDATETIME()
            );

            CREATE INDEX {index_name}
                ON {table_ref}(expires_at)
                WHERE expires_at IS NOT NULL;
        END;
        """

    def _drop_table_sql(self) -> "list[str]":
        table_ref = self._table_ref()
        return [f"IF OBJECT_ID(N'{self._escape_sql_literal(table_ref)}', N'U') IS NOT NULL DROP TABLE {table_ref};"]


class _Db2StoreTemplateMixin:
    """Shared IBM Db2 DDL, SQL template, and naive-UTC parameter hooks."""

    __slots__ = ()

    _expires_in_uses_select_value: ClassVar[bool] = True
    _select_data_expr: ClassVar[str] = "data"
    _table_exists_sql: ClassVar[str] = ""
    _index_exists_sql: ClassVar[str] = ""

    if TYPE_CHECKING:
        _table_name: str

    def get_companion_indexes(self) -> list[CompanionIndex]:
        """Return the catalog-probed Db2 session expiry companion index."""
        return [_db2_session_companion_index(self._table_name, self._split_table_name)]

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return the catalog-probed drop for the session table."""
        return [self._build_guarded_drop_table(self._table_name, _db2_drop_session_table_sql(self._table_name))]

    def _split_table_name(self, table_name: str) -> "tuple[str | None, str]":
        raise NotImplementedError

    def _build_guarded_drop_table(self, table_name: str, drop_sql: str) -> DropStatement:
        raise NotImplementedError

    def _to_db_timestamp(self, expires_at: "datetime | None") -> "datetime | None":
        raise NotImplementedError

    def _utc_now(self) -> datetime:
        raise NotImplementedError

    def _table_ddl(self) -> str:
        return _db2_session_table_ddl(self._table_name)

    def _drop_table_sql(self) -> "list[str]":
        return [_db2_drop_session_table_sql(self._table_name)]

    def _select_sql(self) -> str:
        return _db2_select_session_sql(self._table_name, data_expr=type(self)._select_data_expr)

    def _renew_sql(self) -> str:
        return _db2_renew_session_sql(self._table_name)

    def _upsert_sql(self) -> str:
        return _db2_upsert_session_sql(self._table_name)

    def _delete_sql(self) -> str:
        return _db2_delete_session_sql(self._table_name)

    def _delete_all_sql(self) -> str:
        return _db2_delete_all_sql(self._table_name)

    def _exists_sql(self) -> str:
        return _db2_exists_session_sql(self._table_name)

    def _expires_in_sql(self) -> str:
        return _db2_expires_at_sql(self._table_name)

    def _delete_expired_sql(self) -> str:
        return _db2_delete_expired_sql(self._table_name)

    def _encode_session_expires_at(self, expires_at: "datetime | None") -> "datetime | None":
        return self._to_db_timestamp(expires_at)

    def _select_params(self, key: str) -> tuple[Any, ...]:
        return (key, self._utc_now())

    def _renew_params(self, new_expires_at: Any, key: str) -> tuple[Any, ...]:
        return (new_expires_at, self._utc_now(), key)

    def _upsert_params(self, key: str, data: bytes, expires_at: Any) -> tuple[Any, ...]:
        return (key, data, expires_at, self._utc_now())

    def _exists_params(self, key: str) -> tuple[Any, ...]:
        return (key, self._utc_now())


class Db2SyncStoreBase(_Db2StoreTemplateMixin, SyncSessionSQLSpecStore[ConfigT]):
    """Declarative synchronous IBM Db2 Litestar session store."""

    __slots__ = ()

    def _create_table(self) -> None:
        """Create the table and its expiry index when the catalog does not list them."""
        schema, table = self._split_table_name(self._table_name)
        index_name = _db2_session_index_name(self._table_name, self._split_table_name)
        with cast("Any", self._config).provide_session() as driver:
            if driver.select_one_or_none(type(self)._table_exists_sql, (schema, table)) is None:
                driver.execute(_db2_session_table_ddl(self._table_name))
            if driver.select_one_or_none(type(self)._index_exists_sql, (schema, index_name)) is None:
                driver.execute(_db2_session_index_ddl(self._table_name, self._split_table_name))
            driver.commit()
        self._log_table_created()


class Db2AsyncStoreBase(_Db2StoreTemplateMixin, AsyncSessionSQLSpecStore[ConfigT]):
    """Declarative asynchronous IBM Db2 Litestar session store."""

    __slots__ = ()

    async def _create_table(self) -> None:
        """Create the table and its expiry index when the catalog does not list them."""
        schema, table = self._split_table_name(self._table_name)
        index_name = _db2_session_index_name(self._table_name, self._split_table_name)
        async with cast("Any", self._config).provide_session() as driver:
            if await driver.select_one_or_none(type(self)._table_exists_sql, (schema, table)) is None:
                await driver.execute(_db2_session_table_ddl(self._table_name))
            if await driver.select_one_or_none(type(self)._index_exists_sql, (schema, index_name)) is None:
                await driver.execute(_db2_session_index_ddl(self._table_name, self._split_table_name))
            await driver.commit()
        self._log_table_created()


def _db2_session_index_name(table_name: str, split_name: "Callable[[str], tuple[str | None, str]]") -> str:
    """Return the uppercase catalog name of the Db2 session expiry index."""
    return f"IX_{split_name(table_name)[1]}_EXP".upper()


def _db2_session_table_ddl(table: str) -> str:
    """Return the CREATE TABLE statement for a Db2 session table."""
    return f"""
    CREATE TABLE {table} (
        session_id VARCHAR(255) NOT NULL PRIMARY KEY,
        data BLOB(10M) NOT NULL,
        expires_at TIMESTAMP,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP,
        updated_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP
    )
    """


def _db2_session_index_ddl(table: str, split_name: "Callable[[str], tuple[str | None, str]]") -> str:
    """Return the CREATE INDEX statement for the Db2 session expiry index."""
    schema, _ = split_name(table)
    idx_name = _db2_session_index_name(table, split_name)
    if schema is not None:
        return f"CREATE INDEX {quote_identifier(schema)}.{quote_identifier(idx_name)} ON {table}(expires_at)"
    return f"CREATE INDEX {idx_name} ON {table}(expires_at)"


def _db2_session_companion_index(
    table_name: str, split_name: "Callable[[str], tuple[str | None, str]]"
) -> CompanionIndex:
    """Build the catalog-probed Db2 session expiry companion index definition."""
    schema, table = split_name(table_name)
    return CompanionIndex(
        name=_db2_session_index_name(table_name, split_name),
        table=table,
        schema=schema,
        ddl=_db2_session_index_ddl(table_name, split_name),
    )


def _db2_select_session_sql(table: str, *, data_expr: str = "data") -> str:
    """Return the query reading an unexpired Db2 session."""
    return (
        f"SELECT {data_expr}, expires_at FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)"
    )


def _db2_renew_session_sql(table: str) -> str:
    """Return the statement extending a Db2 session's expiry."""
    return f"UPDATE {table} SET expires_at = ?, updated_at = ? WHERE session_id = ?"


def _db2_upsert_session_sql(table: str) -> str:
    """Return the MERGE statement inserting or replacing a Db2 session."""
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


def _db2_delete_session_sql(table: str) -> str:
    """Return the statement deleting one Db2 session."""
    return f"DELETE FROM {table} WHERE session_id = ?"


def _db2_delete_all_sql(table: str) -> str:
    """Return the statement deleting every Db2 session."""
    return f"DELETE FROM {table}"


def _db2_exists_session_sql(table: str) -> str:
    """Return the query checking that an unexpired Db2 session exists."""
    return f"SELECT 1 AS present FROM {table} WHERE session_id = ? AND (expires_at IS NULL OR expires_at > ?)"


def _db2_expires_at_sql(table: str) -> str:
    """Return the query reading a Db2 session's expiry."""
    return f"SELECT expires_at FROM {table} WHERE session_id = ?"


def _db2_count_expired_sql(table: str) -> str:
    """Return the query counting expired Db2 sessions."""
    return f"SELECT COUNT(*) AS expired_count FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?"


def _db2_delete_expired_sql(table: str) -> str:
    """Return the statement deleting expired Db2 sessions."""
    return f"DELETE FROM {table} WHERE expires_at IS NOT NULL AND expires_at <= ?"


def _db2_drop_session_table_sql(table: str) -> str:
    """Return the statement dropping the Db2 session table."""
    return f"DROP TABLE {table}"


_MYSQL_ERRNO_NO_SUCH_TABLE: Final = 1146
_MAX_TSQL_TABLE_PARTS: Final = 2
_MIN_QUOTED_SEGMENT_LENGTH: Final = 2


def _unwrap_tsql_segment(segment: str) -> str | None:
    if not segment or segment != segment.strip():
        return None
    if segment.startswith("["):
        if len(segment) < _MIN_QUOTED_SEGMENT_LENGTH or not segment.endswith("]"):
            return None
        inner = segment[1:-1]
        if "[" in inner or "]" in inner.replace("]]", ""):
            return None
        return inner.replace("]]", "]")
    if segment.startswith('"'):
        if len(segment) < _MIN_QUOTED_SEGMENT_LENGTH or not segment.endswith('"'):
            return None
        inner = segment[1:-1]
        if '"' in inner.replace('""', ""):
            return None
        return inner.replace('""', '"')
    return segment


def _cockroach_storage_clauses(settings: "dict[str, Any]") -> "tuple[str, str]":
    """Build CockroachDB table TTL and hash-sharded index DDL clauses."""
    ttl = settings.get("ttl_expiration_expression", False)
    if ttl not in {False, None, True, "expires_at"}:
        msg = "extension_config['litestar']['ttl_expiration_expression'] must be true, false, or 'expires_at'"
        raise ValueError(msg)
    table_options = " WITH (ttl_expiration_expression = 'expires_at')" if ttl else ""
    if not settings.get("enable_hash_sharded_indexes", False):
        return table_options, ""
    bucket_count = settings.get("hash_shard_bucket_count")
    if bucket_count is None:
        return table_options, " USING HASH"
    if not isinstance(bucket_count, int) or isinstance(bucket_count, bool) or bucket_count <= 0:
        msg = "extension_config['litestar']['hash_shard_bucket_count'] must be a positive integer"
        raise ValueError(msg)
    return table_options, f" USING HASH WITH (bucket_count = {bucket_count})"


def _build_postgres_table_ddl(table_name: str, tuning_clause: str) -> str:
    return f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            session_id TEXT PRIMARY KEY,
            data BYTEA NOT NULL,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        ){tuning_clause};

        CREATE INDEX IF NOT EXISTS idx_{table_name}_expires_at
        ON {table_name}(expires_at) WHERE expires_at IS NOT NULL;
        """


def _build_postgres_drop_sql(table_name: str) -> "list[str]":
    return [f"DROP INDEX IF EXISTS idx_{table_name}_expires_at", f"DROP TABLE IF EXISTS {table_name}"]


def _build_cockroach_table_ddl(table_name: str, settings: "dict[str, Any]") -> str:
    table_options, hash_clause = _cockroach_storage_clauses(settings)
    idx_table_name = table_name.replace(".", "_")
    return f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            session_id TEXT PRIMARY KEY,
            data BYTEA NOT NULL,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        ){table_options};

        CREATE INDEX IF NOT EXISTS idx_{idx_table_name}_expires_at
        ON {table_name}(expires_at){hash_clause} WHERE expires_at IS NOT NULL;
        """


def _build_cockroach_drop_sql(table_name: str) -> "list[str]":
    idx_table_name = table_name.replace(".", "_")
    return [f"DROP INDEX IF EXISTS idx_{idx_table_name}_expires_at", f"DROP TABLE IF EXISTS {table_name}"]


def _build_mysql_table_ddl(table_name: str, *, index_options: str, table_options: str) -> str:
    safe_index_table = table_name.replace(".", "_")
    return f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            session_id VARCHAR(255) PRIMARY KEY,
            data LONGBLOB NOT NULL,
            expires_at DATETIME(6),
            created_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6),
            updated_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
            INDEX idx_{safe_index_table}_expires_at (expires_at){index_options}
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci{table_options}
        """


def _build_sqlite_table_ddl(table_name: str) -> str:
    return f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            session_id TEXT PRIMARY KEY,
            data BLOB NOT NULL,
            expires_at REAL
        );
        CREATE INDEX IF NOT EXISTS idx_{table_name}_expires_at
        ON {table_name}(expires_at) WHERE expires_at IS NOT NULL;
        """


def _reconcile_schema_sync(store: "BaseSQLSpecStore[Any]", *, create_schema: bool, assume_existing: bool) -> None:
    """Run additive reconciliation for a synchronous Litestar store."""
    with cast("Any", store.config).provide_session() as driver:
        store.prepare_schema_sync(driver)
        targets = store.get_schema_targets()
        ensure_schema_sync(
            driver, targets, manage_schema=True, create_schema=create_schema, assume_existing=assume_existing
        )


async def _begin_async(session: Any) -> None:
    if not await _session_in_transaction_async(session):
        await session.begin()


def _begin_sync(session: Any) -> None:
    if not session._connection_in_transaction():
        session.begin()


async def _session_in_transaction_async(session: Any) -> bool:
    check_async = getattr(session, "_is_in_transaction_async", None)
    if callable(check_async):
        return bool(await cast("Any", check_async)())
    return bool(session._connection_in_transaction())


def _current_lease(config: Any) -> StoreLease:
    pinned = _PINNED_LEASE.get()
    return pinned if pinned is not None else resolve_store_lease(config)


@asynccontextmanager
async def _borrowed_session_async(lease: StoreLease, *, read_only: bool = False) -> "AsyncGenerator[Any, None]":
    """Yield the borrowed request session, opening a transaction only for writes.

    The store joins an open request transaction. When none is open and ``read_only`` is
    ``False``, it begins one; in ``manual`` commit mode the store owns that transaction
    and commits it, otherwise the request commits or rolls it back.

    Args:
        lease: Active request store lease.
        read_only: When ``True``, yield the session without beginning a transaction.

    Yields:
        The borrowed database session.
    """
    session = lease.session
    if read_only:
        yield session
        return
    began = not await _session_in_transaction_async(session)
    if began:
        await session.begin()
    if not (began and lease.manual):
        yield session
        return
    try:
        yield session
    except BaseException:
        await session.rollback()
        raise
    await session.commit()


@contextmanager
def _borrowed_session_sync(lease: StoreLease, *, read_only: bool = False) -> "Generator[Any, None, None]":
    """Yield the borrowed request session, opening a transaction only for writes.

    The store joins an open request transaction. When none is open and ``read_only`` is
    ``False``, it begins one; in ``manual`` commit mode the store owns that transaction
    and commits it, otherwise the request commits or rolls it back.

    Args:
        lease: Active request store lease.
        read_only: When ``True``, yield the session without beginning a transaction.

    Yields:
        The borrowed database session.
    """
    session = lease.session
    if read_only:
        yield session
        return
    began = not session._connection_in_transaction()
    if began:
        session.begin()
    if not (began and lease.manual):
        yield session
        return
    try:
        yield session
    except BaseException:
        session.rollback()
        raise
    session.commit()
