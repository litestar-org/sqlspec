"""Common driver attributes and utilities.

``SyncExceptionHandler`` and ``AsyncExceptionHandler`` record mapped exceptions on
``pending_exception`` rather than raising inside ``__exit__`` or ``__aexit__`` so
compiled mypyc callers re-raise outside the context-manager ABI boundary.
"""

import contextlib
import hashlib
import inspect
import logging
import re
from collections.abc import Awaitable, Callable, Mapping
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
from itertools import count as _itertools_count
from time import perf_counter
from types import BuiltinFunctionType, FunctionType
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Final,
    Literal,
    NamedTuple,
    NoReturn,
    Protocol,
    Self,
    TypeVar,
    cast,
    overload,
)
from uuid import UUID

import sqlglot
from mypy_extensions import mypyc_attr, trait
from sqlglot import exp
from sqlglot.errors import ParseError, SqlglotError
from sqlglot.tokenizer_core import TokenType

from sqlspec.core._pool import ObjectPool, get_processed_state_pool, get_sql_pool
from sqlspec.core.cache import (
    CachedQuery,
    CachedStatement,
    QueryCache,
    StatementCacheHolder,
    get_cache,
    get_cache_config,
    resolve_statement_cache_size,
)
from sqlspec.core.compiler import (
    OperationProfile,
    _split_leading_keyword,  # pyright: ignore[reportPrivateUsage]
)
from sqlspec.core.metrics import StackExecutionMetrics
from sqlspec.core.parameters._converter import ambiguous_index_message
from sqlspec.core.parameters._declared import ParameterDeclaration, is_registered_json_wrapper, matches_param_type
from sqlspec.core.parameters._processor import (
    ParameterProcessor,
    apply_type_coercion,
    structural_fingerprint,
    type_coercion_dispatcher,
    type_coercion_fallbacks,
    value_fingerprint,
)
from sqlspec.core.parameters._types import ParameterStyle, TypedParameter, _CoercionMap
from sqlspec.core.result._base import DMLResult, RowFormat, SQLResult
from sqlspec.core.splitter import split_sql_script
from sqlspec.core.sqlcommenter import format_wire_sqlcomment, strip_sqlcomment
from sqlspec.core.statement import (
    SQL,
    ProcessedState,
    Statement,
    StatementConfig,
    _is_uncacheable_callable,
    is_batch_parameters,
)
from sqlspec.data_dictionary._capabilities import (
    DEFAULT_SYSTEM_METADATA_DOMAINS,
    ensure_system_metadata_request,
    system_metadata_capabilities_from_domains,
    system_metadata_gated_result,
    unsupported_system_metadata_capability,
)
from sqlspec.data_dictionary._dependencies import (
    DependencyEdge,
    DependencyEdgeKind,
    DependencyStrength,
    dependency_edges_from_foreign_keys,
    sort_ddl_results,
    sort_dependencies,
)
from sqlspec.data_dictionary._loader import get_data_dictionary_loader
from sqlspec.data_dictionary._registry import get_dialect_config
from sqlspec.data_dictionary._types import (
    DDL_PARENT_TABLE_CONTEXT_KEY,
    ColumnProfileMetadata,
    DDLResult,
    ForeignKeyMetadata,
    MetadataCapability,
    MetadataCapabilityProfile,
    MetadataFidelity,
    MetadataResult,
    MetadataSource,
    MetadataSupport,
    ObjectIdentity,
    VersionCacheResult,
    VersionInfo,
)
from sqlspec.driver._stream import _CLOSED_CONNECTION_MESSAGE, SyncRowStream
from sqlspec.exceptions import (
    ImproperConfigurationError,
    MultipleResultsFoundError,
    NotFoundError,
    SQLFileNotFoundError,
    SQLSpecError,
    StorageCapabilityError,
    TransactionError,
)
from sqlspec.observability._common import get_trace_context, redact_sql_literals, resolve_db_system
from sqlspec.observability._runtime import ObservabilityRuntime
from sqlspec.protocols import StatementProtocol
from sqlspec.utils._lock import Lock as _Lock
from sqlspec.utils.arrow_helpers import (
    arrow_batch_to_rows,
    arrow_table_needs_parameter_preparation,
    arrow_table_to_rows,
    build_ingest_telemetry,
    coerce_arrow_batches,
    coerce_arrow_table,
    records_to_arrow_table,
)
from sqlspec.utils.deprecation import warn_deprecation
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.schema import (
    _TUPLE_HYDRATE_FALLBACK,
    to_schema,
    to_value_type,
    try_hydrate_tuple_row,
    try_hydrate_tuple_rows,
)
from sqlspec.utils.serializers._json import from_json
from sqlspec.utils.text import normalize_identifier, quote_identifier, split_qualified_identifier
from sqlspec.utils.type_guards import (
    has_asdict_method,
    has_cursor_metadata,
    has_statement_type,
    is_dict_row,
    is_mapping_like,
    is_statement_filter,
)

if TYPE_CHECKING:
    import weakref
    from collections import OrderedDict, abc
    from types import TracebackType

    from sqlspec.builder._base import QueryBuilder
    from sqlspec.core.compiler import OperationType
    from sqlspec.core.filters import FilterTypeT, StatementFilter
    from sqlspec.core.parameters._types import ConvertedParameters
    from sqlspec.core.result._base import ArrowResult
    from sqlspec.core.stack import StatementStack
    from sqlspec.data_dictionary._types import (
        DialectConfig,
        SystemMetadataCapability,
        SystemMetadataRequest,
        SystemMetadataResult,
    )
    from sqlspec.storage.pipeline import (
        AsyncStoragePipeline,
        StorageBridgeJob,
        StorageCapabilities,
        StorageTelemetry,
        SyncStoragePipeline,
    )
    from sqlspec.typing import ArrowRecordBatch, ArrowTable, SchemaT, StatementParameters
    from sqlspec.utils.schema import DataT, ValueT


__all__ = (
    "VERSION_GROUPS_MIN_FOR_MINOR",
    "VERSION_GROUPS_MIN_FOR_PATCH",
    "AsyncCachedStatementExecutor",
    "AsyncExceptionHandler",
    "CachedQuery",
    "CommonDriverAttributesMixin",
    "DataDictionaryDialectMixin",
    "DataDictionaryMixin",
    "ExecutionResult",
    "StackExecutionObserver",
    "SyncCachedStatementExecutor",
    "SyncExceptionHandler",
    "cache_hit_hooks_unchanged",
    "describe_stack_statement",
    "handle_single_row_error",
    "hash_stack_operations",
    "operation_requires_transaction",
    "parameter_value_needs_processing",
    "parameter_values_need_processing",
    "type_coercion_fallbacks",
    "validate_load_from_storage_kwargs",
    "validate_savepoint_name",
)


logger: Final = get_logger("sqlspec.driver")

_DEFAULT_METADATA_DOMAINS: Final[tuple[str, ...]] = (
    "schemas",
    "objects",
    "tables",
    "columns",
    "constraints",
    "indexes",
    "views",
    "routines",
    "privileges",
    "dependencies",
    "ddl",
)
_SAVEPOINT_NAME_PATTERN: Final["re.Pattern[str]"] = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

VERSION_GROUPS_MIN_FOR_MINOR: Final = 1
VERSION_GROUPS_MIN_FOR_PATCH: Final = 2
_MIN_QUOTED_IDENTIFIER_LEN: Final[int] = 2
_INT64_MIN: Final[int] = -9223372036854775808
_INT64_MAX: Final[int] = 9223372036854775807
_MAX_NUMERIC_PRECISION: Final[int] = 38

StreamT = TypeVar("StreamT")
_SCRIPT_BIND_KEYWORDS: Final[frozenset[str]] = frozenset({
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "WITH",
    "VALUES",
    "CALL",
    "EXEC",
    "EXECUTE",
})
_ORACLE_SCRIPT_BIND_KEYWORDS: Final[frozenset[str]] = frozenset({"BEGIN", "DECLARE"})
_SCRIPT_NAMED_STYLES: Final[frozenset[ParameterStyle]] = frozenset({
    ParameterStyle.NAMED_COLON,
    ParameterStyle.NAMED_AT,
    ParameterStyle.NAMED_DOLLAR,
    ParameterStyle.NAMED_PYFORMAT,
})
_SCRIPT_INDEX_STYLES: Final[frozenset[ParameterStyle]] = frozenset({
    ParameterStyle.NUMERIC,
    ParameterStyle.POSITIONAL_COLON,
})
_DEFAULT_DML_METADATA: Final = {"status_message": "OK"}
_EMPTY_DML_DATA: Final[tuple[()]] = ()
_READ_ONLY_OPERATION_TYPES: Final[frozenset[str]] = frozenset({"SELECT", "PRAGMA", "COPY_TO"})

_POSITIONAL_DRIVER_STYLES: Final[frozenset[ParameterStyle]] = frozenset((
    ParameterStyle.NUMERIC,
    ParameterStyle.QMARK,
    ParameterStyle.POSITIONAL_COLON,
    ParameterStyle.POSITIONAL_PYFORMAT,
))
_PYFORMAT_EXECUTION_STYLES: Final[frozenset[ParameterStyle]] = frozenset((
    ParameterStyle.POSITIONAL_PYFORMAT,
    ParameterStyle.NAMED_PYFORMAT,
))
_TOP_LIMIT_DIALECTS: Final[frozenset[str]] = frozenset({"tsql", "mssql"})
_LINE_COMMENT_MARKERS: Final[dict[str, str]] = {"snowflake": "//", "mysql": "#", "mariadb": "#"}
_LOAD_FROM_STORAGE_KWARGS: Final[frozenset[str]] = frozenset({
    "arrow_schema",
    "checkpoint_phase",
    "checkpoint_table",
    "concurrent_indexes",
    "conflict_keys",
    "drop_indexes",
    "drop_stage_table",
    "exclude_update_columns",
    "executor",
    "max_workers",
    "on_conflict",
    "stage_table",
    "storage_options",
    "type_casts",
})
_DYNAMIC_CALLABLE_COUNTER: Final = _itertools_count(1)
_TWO_COLUMN_THRESHOLD: Final[int] = 2
_THREE_COLUMN_THRESHOLD: Final[int] = 3
_FOUR_COLUMN_THRESHOLD: Final[int] = 4
_FIVE_COLUMN_THRESHOLD: Final[int] = 5


class SyncExceptionHandler(Protocol):
    """Protocol for synchronous context managers that map driver errors to SQLSpec exceptions.

    Implementations suppress recognized driver exceptions in ``__exit__`` and expose the
    mapped SQLSpec exception on ``pending_exception`` for the caller to raise.
    """

    def __enter__(self) -> Self: ...
    def __exit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: "TracebackType | None"
    ) -> bool: ...
    @property
    def pending_exception(self) -> Exception | None: ...


class AsyncExceptionHandler(Protocol):
    """Protocol for asynchronous context managers that map driver errors to SQLSpec exceptions.

    Implementations suppress recognized driver exceptions in ``__aexit__`` and expose the
    mapped SQLSpec exception on ``pending_exception`` for the caller to raise.
    """

    async def __aenter__(self) -> Self: ...
    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: "TracebackType | None"
    ) -> bool: ...
    @property
    def pending_exception(self) -> Exception | None: ...


class SyncCachedStatementExecutor(Protocol):
    """Protocol for callables that run a cached statement on a synchronous driver.

    Called positionally with ``(connection, sql, params, cached, statement_config, state)``
    when a statement is found in the driver's statement cache. Returning ``None``
    hands the call back to the driver's own cached execution methods.
    """

    def __call__(
        self,
        connection: Any,
        sql: str,
        params: Any,
        cached: CachedQuery,
        statement_config: StatementConfig,
        state: Any,
        /,
    ) -> SQLResult | None: ...


class AsyncCachedStatementExecutor(Protocol):
    """Protocol for callables that run a cached statement on an asynchronous driver.

    Called positionally with ``(connection, sql, params, cached, statement_config, state)``
    when a statement is found in the driver's statement cache. Returning ``None``
    (directly or when awaited) hands the call back to the driver's own cached
    execution methods.
    """

    def __call__(
        self,
        connection: Any,
        sql: str,
        params: Any,
        cached: CachedQuery,
        statement_config: StatementConfig,
        state: Any,
        /,
    ) -> Awaitable[SQLResult | None] | SQLResult | None: ...


class ExecutionResult(NamedTuple):
    """Execution result containing all data needed for SQLResult building."""

    cursor_result: Any
    rowcount_override: int | None
    special_data: Any
    selected_data: list[Any] | None
    column_names: list[str] | None
    data_row_count: int | None
    statement_count: int | None
    successful_statements: int | None
    is_script_result: bool
    is_select_result: bool
    is_many_result: bool
    row_format: RowFormat = "dict"
    last_inserted_id: int | str | None = None
    column_types: dict[str, str] | None = None


def describe_stack_statement(statement: "StatementProtocol | str") -> str:
    """Return a readable representation of a stack statement for diagnostics."""
    if isinstance(statement, str):
        return statement
    if isinstance(statement, StatementProtocol):
        return statement.raw_sql or repr(statement)
    return repr(statement)


def validate_savepoint_name(name: str) -> str:
    """Return the savepoint name when it is a safe SQL identifier."""
    if not _SAVEPOINT_NAME_PATTERN.fullmatch(name):
        msg = f"Invalid savepoint name: {name!r}"
        raise TransactionError(msg)
    return name


def handle_single_row_error(error: ValueError) -> "NoReturn":
    """Normalize single-row selection errors to SQLSpec exceptions."""
    message = str(error)
    if message.startswith("No result found"):
        msg = "No rows found"
        not_found = NotFoundError(msg)
        not_found.__cause__ = error
        raise not_found from error
    raise error


def hash_stack_operations(stack: "StatementStack") -> "tuple[str, ...]":
    """Return SHA256 fingerprints for statements contained in the stack."""
    hashes: list[str] = []
    for operation in stack.operations:
        summary = describe_stack_statement(operation.statement)
        if not isinstance(summary, str):
            summary = str(summary)
        digest = hashlib.sha256(summary.encode("utf-8")).hexdigest()
        hashes.append(digest[:16])
    return tuple(hashes)


@mypyc_attr(allow_interpreted_subclasses=False)
class StackExecutionObserver:
    """Context manager that aggregates telemetry for stack execution."""

    __slots__ = (
        "continue_on_error",
        "driver",
        "hashed_operations",
        "metrics",
        "native_pipeline",
        "runtime",
        "span",
        "stack",
        "started",
    )

    def __init__(
        self,
        driver: "CommonDriverAttributesMixin",
        stack: "StatementStack",
        continue_on_error: bool,
        native_pipeline: bool,
    ) -> None:
        self.driver = driver
        self.stack = stack
        self.continue_on_error = continue_on_error
        self.native_pipeline = native_pipeline
        self.runtime = driver.observability
        self.metrics = StackExecutionMetrics(
            adapter=type(driver).__name__,
            statement_count=len(stack.operations),
            continue_on_error=continue_on_error,
            native_pipeline=native_pipeline,
            forced_disable=driver.stack_native_disabled,
        )
        self.hashed_operations = hash_stack_operations(stack)
        self.span: Any | None = None
        self.started = 0.0

    def __enter__(self) -> Self:
        self.started = perf_counter()
        trace_id, span_id = get_trace_context()
        attributes = {
            "sqlspec.stack.statement_count": len(self.stack.operations),
            "sqlspec.stack.continue_on_error": self.continue_on_error,
            "sqlspec.stack.native_pipeline": self.native_pipeline,
            "sqlspec.stack.forced_disable": self.driver.stack_native_disabled,
        }
        self.span = self.runtime.start_span("sqlspec.stack.execute", attributes=attributes)
        log_with_context(
            logger,
            logging.DEBUG,
            "stack.execute.start",
            driver=type(self.driver).__name__,
            db_system=resolve_db_system(type(self.driver).__name__),
            stack_size=len(self.stack.operations),
            continue_on_error=self.continue_on_error,
            native_pipeline=self.native_pipeline,
            forced_disable=self.driver.stack_native_disabled,
            hashed_operations=self.hashed_operations,
            trace_id=trace_id,
            span_id=span_id,
        )
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: "TracebackType | None"
    ) -> Literal[False]:
        duration = perf_counter() - self.started
        self.metrics.record_duration(duration)
        if isinstance(exc_val, Exception):
            self.metrics.record_error(exc_val)
        self.runtime.span_manager.end_span(self.span, error=exc_val if exc_val is not None else None)
        self.metrics.emit(self.runtime)
        level = logging.ERROR if exc_val is not None else logging.DEBUG
        trace_id, span_id = get_trace_context()
        log_with_context(
            logger,
            level,
            "stack.execute.failed" if exc_val is not None else "stack.execute.complete",
            driver=type(self.driver).__name__,
            db_system=resolve_db_system(type(self.driver).__name__),
            stack_size=len(self.stack.operations),
            continue_on_error=self.continue_on_error,
            native_pipeline=self.native_pipeline,
            forced_disable=self.driver.stack_native_disabled,
            hashed_operations=self.hashed_operations,
            duration_ms=duration * 1000,
            error_type=type(exc_val).__name__ if exc_val is not None else None,
            trace_id=trace_id,
            span_id=span_id,
        )
        return False

    def record_operation_error(self, error: Exception) -> None:
        """Record an operation error when continue-on-error is enabled."""
        self.metrics.record_operation_error(error)


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class DataDictionaryDialectMixin:
    """Mixin providing dialect SQL helpers for data dictionaries."""

    __slots__ = ()

    dialect: "ClassVar[str]"

    def get_dialect_config(self) -> "DialectConfig":
        """Return the dialect configuration for this data dictionary."""
        return get_dialect_config(type(self).dialect)

    def get_query(self, domain: str, operation: str, *, mode: str | None = None) -> "SQL":
        """Return an exact domain query for this dialect."""
        loader = get_data_dictionary_loader()
        query = loader.get_domain_query(type(self).dialect, domain, operation, mode=mode)
        if query.sql is None:
            msg = f"No data-dictionary query found for {type(self).dialect}/{domain}/{operation}"
            raise SQLFileNotFoundError(msg)
        return query.sql

    def get_query_text(self, domain: str, operation: str, *, mode: str | None = None) -> str:
        """Return raw SQL text for an exact domain query."""
        return self.get_query(domain, operation, mode=mode).raw_sql

    def get_query_text_or_none(self, domain: str, operation: str, *, mode: str | None = None) -> "str | None":
        """Return raw SQL text for a named query or None if missing."""
        try:
            return self.get_query_text(domain, operation, mode=mode)
        except SQLFileNotFoundError:
            return None

    def resolve_schema(self, schema: "str | None") -> "str | None":
        """Return a schema name using dialect defaults when missing."""
        config = self.get_dialect_config()
        if schema is not None:
            return normalize_identifier(schema, config.name)
        if config.default_schema is None:
            return None
        return normalize_identifier(config.default_schema, config.name)

    def resolve_identifier(self, identifier: str) -> str:
        """Return a dialect-normalized identifier value."""
        return normalize_identifier(identifier, self.get_dialect_config().name)

    def resolve_ddl_object_name(self, driver: Any, object_name: str, schema: "str | None") -> "tuple[str, str | None]":
        """Normalize a caller-supplied object name and schema into exact catalog names.

        Unquoted names follow the dialect's identifier folding; quoted names are kept verbatim.
        Multi-dialect data dictionaries override this to resolve against the dialect detected
        from ``driver``.

        Args:
            driver: Database driver instance.
            object_name: Caller-supplied object name.
            schema: Caller-supplied schema name, or None for the dialect default.

        Returns:
            Exact catalog object name and schema name.
        """
        return (self.resolve_identifier(object_name), self.resolve_schema(schema))

    def exact_catalog_identifier(self, driver: Any, name: str) -> str:
        """Return ``name`` in the form metadata getters resolve back to the exact catalog name.

        Metadata getters such as ``get_columns`` normalize their ``table``/``schema`` arguments
        as caller input (for example PostgreSQL folds unquoted names to lower case). Names read
        from the catalog are already exact, so any name that normalization would change is
        passed quoted.

        Args:
            driver: Database driver instance.
            name: Exact catalog identifier.

        Returns:
            Identifier text that round-trips through the dictionary's normalization unchanged.
        """
        if self.resolve_identifier(name) == name:
            return name
        return quote_identifier(name)

    def resolve_feature_flag(self, feature: str, version: "VersionInfo | None") -> bool:
        """Resolve a feature flag using dialect config and version info."""
        config = self.get_dialect_config()
        flag = config.get_feature_flag(feature)
        if flag is not None:
            return flag
        required_version = config.get_feature_version(feature)
        if required_version is None or version is None:
            return False
        return bool(version >= required_version)

    def get_default_features(self) -> "list[str]":
        """Get default feature flags for this dialect."""
        return []

    def list_available_features(self) -> "list[str]":
        """List all features that can be checked via get_feature_flag.

        Returns:
            List of feature names this data dictionary supports
        """
        config = self.get_dialect_config()
        features = set(self.get_default_features())
        features.update(config.feature_flags.keys())
        features.update(config.feature_versions.keys())
        return sorted(features)


_UNFETCHED: Final[object] = object()
_FALLBACK_VERSION_CACHE_MAX_SIZE: Final[int] = 256


@mypyc_attr(allow_interpreted_subclasses=True)
@trait
class DataDictionaryMixin:
    """Mixin providing common data dictionary functionality.

    Includes version caching to avoid repeated database queries when checking
    feature flags or optimal types.
    """

    __slots__ = ()

    dialect: "ClassVar[str]"

    _version_cache: "dict[int, VersionInfo | None]"
    _version_fetch_attempted: "set[int]"
    _connection_version_cache: "weakref.WeakKeyDictionary[Any, VersionInfo | None]"
    _fallback_connection_versions: "dict[int, tuple[object, VersionInfo | None]]"
    _fallback_driver_versions: "weakref.WeakKeyDictionary[Any, VersionInfo | None]"

    def get_cached_version(self, driver_id: int) -> "VersionCacheResult":
        """Get cached version info for a driver.

        .. deprecated:: 0.80.0
            Will be removed in SQLSpec 0.81.0.

        Args:
            driver_id: The id() of the driver instance.

        Returns:
            Tuple of (was_cached, version_info). If was_cached is False,
            the caller should fetch the version and call cache_version().
        """
        warn_deprecation("0.80.0", "DataDictionaryMixin.get_cached_version", "method", removal_in="0.81.0")
        return self._read_legacy_version_cache(driver_id)

    def cache_version(self, driver_id: int, version: "VersionInfo | None") -> None:
        """Cache version info for a driver.

        Args:
            driver_id: The id() of the driver instance.
            version: The version info to cache (can be None if detection failed).
        """
        if (
            driver_id not in self._version_fetch_attempted
            and len(self._version_fetch_attempted) >= _FALLBACK_VERSION_CACHE_MAX_SIZE
        ):
            self._version_fetch_attempted.clear()
            self._version_cache.clear()
        self._version_fetch_attempted.add(driver_id)
        if version is not None:
            self._version_cache[driver_id] = version

    def parse_version_with_pattern(self, pattern: "re.Pattern[str]", version_str: str) -> "VersionInfo | None":
        """Parse version string using a specific regex pattern.

        Args:
            pattern: Compiled regex pattern for the version format
            version_str: Raw version string from database

        Returns:
            VersionInfo instance or None if parsing fails
        """
        match = pattern.search(version_str)
        if not match:
            return None

        groups = match.groups()
        if not groups:
            return None

        major = int(groups[0])
        minor = int(groups[1]) if len(groups) > VERSION_GROUPS_MIN_FOR_MINOR and groups[1] else 0
        patch = int(groups[2]) if len(groups) > VERSION_GROUPS_MIN_FOR_PATCH and groups[2] else 0
        return VersionInfo(major, minor, patch)

    def get_default_type_mapping(self) -> "dict[str, str]":
        """Get default type mappings for common categories.

        Returns:
            Dictionary mapping type categories to generic SQL types
        """
        return {
            "json": "TEXT",
            "uuid": "VARCHAR(36)",
            "boolean": "INTEGER",
            "timestamp": "TIMESTAMP",
            "text": "TEXT",
            "blob": "BLOB",
        }

    def sort_tables_topologically(self, tables: "list[str]", foreign_keys: "list[ForeignKeyMetadata]") -> "list[str]":
        """Sort tables topologically based on typed foreign key dependency edges.

        Args:
            tables: List of table names.
            foreign_keys: List of foreign key metadata.

        Returns:
            List of table names in topological order (dependencies first).
        """
        table_schemas: dict[str, str | None] = {}
        for fk in foreign_keys:
            table_schemas.setdefault(fk.table_name, fk.schema)
            table_schemas.setdefault(fk.referenced_table, fk.referenced_schema or fk.schema)
        table_objects = tuple(ObjectIdentity(table, "table", schema=table_schemas.get(table)) for table in tables)
        result = sort_dependencies(table_objects, dependency_edges_from_foreign_keys(foreign_keys, source="unknown"))
        result.raise_for_cycles()
        return [identity.name for identity in result.ordered]

    def build_synthesized_table_ddl(
        self,
        table_name: str,
        columns: "abc.Sequence[Any]",
        *,
        schema: str | None = None,
        constraints: "abc.Sequence[Any] | None" = None,
        foreign_keys: "abc.Sequence[Any] | None" = None,
        indexes: "abc.Sequence[Any] | None" = None,
        target_dialect: str | None = None,
        source_dialect: str | None = None,
        warnings: tuple[str, ...] = (),
    ) -> "DDLResult":
        """Synthesize a table DDLResult from catalog metadata rows via sqlspec.builder.

        Args:
            table_name: Exact catalog table name.
            columns: Column metadata rows.
            schema: Exact catalog schema name.
            constraints: Constraint metadata rows.
            foreign_keys: Foreign key metadata rows.
            indexes: Index metadata rows.
            target_dialect: Dialect to render; defaults to the source dialect.
            source_dialect: Dialect the catalog types, defaults, and expressions are written in;
                defaults to this dictionary's dialect.
            warnings: Warnings to attach to the result.

        Returns:
            Generated table DDL result.
        """
        from sqlspec.builder._ddl import compile_table_ddl_results

        resolved_source = _ddl_dialect_or_none(source_dialect or type(self).dialect)
        return compile_table_ddl_results(
            table_name,
            columns,
            schema=schema,
            constraints=constraints,
            foreign_keys=foreign_keys,
            indexes=indexes,
            dialect=_ddl_dialect_or_none(target_dialect) or resolved_source,
            source_dialect=resolved_source,
            warnings=warnings,
        )

    def resolve_ddl_dialect(self, driver: Any) -> "str | None":
        """Return the SQLGlot dialect used to parse and render DDL for ``driver``.

        Multi-dialect data dictionaries override this to report the dialect detected from the driver.

        Args:
            driver: Database driver instance.

        Returns:
            SQLGlot dialect name, or None for generic SQL.
        """
        engine_family = getattr(driver, "engine_family", None)
        if not isinstance(engine_family, str) or not engine_family.strip():
            cached_engine = (
                getattr(driver, "_dd_engine_version_cache", _UNFETCHED)
                if issubclass(type(driver), CommonDriverAttributesMixin)
                else _UNFETCHED
            )
            if cached_engine is not _UNFETCHED:
                engine_family = getattr(cached_engine, "engine_family", None)
            else:
                engine_cache = getattr(self, "_engine_version_cache", None)
                if (type(engine_cache) is dict or isinstance(engine_cache, Mapping)) and id(driver) in engine_cache:
                    engine_family = getattr(engine_cache[id(driver)], "engine_family", None)
                else:
                    get_engine_version = getattr(self, "_get_engine_version", None)
                    if (
                        callable(get_engine_version)
                        and not getattr(driver, "is_async", False)
                        and not inspect.iscoroutinefunction(get_engine_version)
                    ):
                        with contextlib.suppress(Exception):
                            engine_family = getattr(get_engine_version(driver), "engine_family", None)
        if isinstance(engine_family, str) and engine_family.strip():
            return _ddl_dialect_or_none(engine_family.strip().lower())
        return _ddl_dialect_or_none(type(self).dialect)

    def _read_legacy_version_cache(self, driver_id: int) -> "VersionCacheResult":
        """Read cached version info from the legacy id-keyed fallback dictionaries."""
        if driver_id in self._version_fetch_attempted:
            return True, self._version_cache.get(driver_id)
        return False, None

    def _get_driver_cached_version(self, driver: Any, *, key_by_connection: bool = False) -> "VersionCacheResult":
        """Read cached version info from a driver slot or weak-reference fallback."""
        if key_by_connection:
            conn = getattr(driver, "connection", None)
            target = conn if conn is not None else driver
            if (
                issubclass(type(driver), CommonDriverAttributesMixin)
                and getattr(driver, "_dd_version_connection", _UNFETCHED) is target
                and (cached := getattr(driver, "_dd_version_cache", _UNFETCHED)) is not _UNFETCHED
            ):
                return True, cast("VersionInfo | None", cached)
            conn_cache = getattr(self, "_connection_version_cache", None)
            if conn_cache is not None:
                try:
                    cached = conn_cache.get(target, _UNFETCHED)
                except TypeError:
                    fallback = getattr(self, "_fallback_connection_versions", None)
                    if fallback is not None:
                        entry = fallback.get(id(target))
                        if entry is not None and entry[0] is target:
                            return True, entry[1]
                    return False, None
                if cached is not _UNFETCHED:
                    return True, cast("VersionInfo | None", cached)
            return False, None

        if issubclass(type(driver), CommonDriverAttributesMixin):
            cached = getattr(driver, "_dd_version_cache", _UNFETCHED)
            if cached is not _UNFETCHED:
                return True, cast("VersionInfo | None", cached)
            return False, None

        driver_cache = getattr(self, "_fallback_driver_versions", None)
        if driver_cache is not None:
            try:
                cached = driver_cache.get(driver, _UNFETCHED)
            except TypeError:
                return self._read_legacy_version_cache(id(driver))
            if cached is not _UNFETCHED:
                return True, cast("VersionInfo | None", cached)
            return False, None
        return self._read_legacy_version_cache(id(driver))

    def _cache_driver_version(
        self, driver: Any, version: "VersionInfo | None", *, key_by_connection: bool = False
    ) -> None:
        """Store version info on a driver slot or weak-reference fallback."""
        if key_by_connection:
            conn = getattr(driver, "connection", None)
            target = conn if conn is not None else driver
            if issubclass(type(driver), CommonDriverAttributesMixin):
                driver._dd_version_connection = target
                driver._dd_version_cache = version
            conn_cache = getattr(self, "_connection_version_cache", None)
            if conn_cache is not None:
                try:
                    conn_cache[target] = version
                except TypeError:
                    fallback = getattr(self, "_fallback_connection_versions", None)
                    if fallback is not None:
                        if len(fallback) >= _FALLBACK_VERSION_CACHE_MAX_SIZE:
                            fallback.pop(next(iter(fallback)))
                        fallback[id(target)] = (target, version)
            return

        if issubclass(type(driver), CommonDriverAttributesMixin):
            driver._dd_version_cache = version
            return

        driver_cache = getattr(self, "_fallback_driver_versions", None)
        if driver_cache is not None:
            try:
                driver_cache[driver] = version
            except TypeError:
                self.cache_version(id(driver), version)
            return
        self.cache_version(id(driver), version)

    def _get_driver_cached_engine_version(self, driver: Any) -> "tuple[bool, Any]":
        """Read cached engine version metadata from a driver slot or bounded fallback."""
        if issubclass(type(driver), CommonDriverAttributesMixin):
            cached = getattr(driver, "_dd_engine_version_cache", _UNFETCHED)
            if cached is not _UNFETCHED:
                return True, cached
            return False, None
        engine_cache = getattr(self, "_engine_version_cache", None)
        if isinstance(engine_cache, dict) and id(driver) in engine_cache:
            return True, engine_cache[id(driver)]
        return False, None

    def _cache_driver_engine_version(self, driver: Any, engine_version: Any) -> None:
        """Store engine version metadata on a driver slot or bounded fallback."""
        if issubclass(type(driver), CommonDriverAttributesMixin):
            driver._dd_engine_version_cache = engine_version
            return
        engine_cache = getattr(self, "_engine_version_cache", None)
        if isinstance(engine_cache, dict):
            if len(engine_cache) >= _FALLBACK_VERSION_CACHE_MAX_SIZE:
                engine_cache.pop(next(iter(engine_cache)))
            engine_cache[id(driver)] = engine_version

    def _transpile_ddl_result(self, result: "DDLResult", target_dialect: str | None = None) -> "DDLResult":
        """Transpile a supported DDLResult into ``target_dialect``.

        Returns an explicit unsupported result carrying the parser error when SQLGlot cannot
        transpile the statement, instead of returning untranslated SQL labelled as the target.
        """
        if not target_dialect or not result.ddl or result.status != MetadataSupport.SUPPORTED:
            return result
        source_dialect = _ddl_dialect_or_none(result.identity.dialect or type(self).dialect)
        if source_dialect == target_dialect:
            return result
        identity = self._copy_identity(result.identity, dialect=target_dialect)
        try:
            transpiled = sqlglot.transpile(
                result.ddl, read=_sqlglot_dialect(source_dialect), write=_sqlglot_dialect(target_dialect)
            )
        except SqlglotError as exc:
            return DDLResult.unsupported(
                identity,
                source=result.source,
                warnings=(
                    *result.warnings,
                    (
                        f"Could not transpile {result.identity.object_type} {result.identity.name} DDL "
                        f"from {source_dialect or 'generic'} to {target_dialect}: {exc}"
                    ),
                ),
            )
        statements = [stmt.rstrip(";").strip() for stmt in transpiled if stmt.strip()]
        if not statements:
            return DDLResult.unsupported(
                identity,
                source=result.source,
                warnings=(*result.warnings, f"Transpiling {result.identity.name} DDL produced no statements"),
            )
        return DDLResult(
            identity=identity,
            status=result.status,
            fidelity=result.fidelity,
            source=result.source,
            ddl=";\n\n".join(statements) + ";",
            dependencies=result.dependencies,
            redactions=result.redactions,
            context=result.context,
            warnings=result.warnings,
        )

    def _build_drop_ddl_result(self, result: "DDLResult", target_dialect: str | None = None) -> "DDLResult":
        """Build a ``DROP <kind> IF EXISTS`` DDLResult for a schema object.

        Identifiers are always quoted so the statement targets the exact catalog name.
        Object kinds without a portable DROP form return an explicit unsupported result.
        """
        identity = result.identity
        dialect = _ddl_dialect_or_none(target_dialect or identity.dialect or type(self).dialect)
        drop_identity = self._copy_identity(identity, dialect=dialect or identity.dialect)
        drop_kind = _DROP_OBJECT_KINDS.get(identity.object_type.lower())
        if drop_kind is None:
            return DDLResult.unsupported(
                drop_identity,
                source=result.source,
                warnings=(f"No DROP statement form is defined for {identity.object_type} {identity.name}",),
            )
        kind, materialized = drop_kind
        drop_expr = exp.Drop(
            tables=[self._quoted_table(identity.name, identity.schema, identity.catalog)],
            kind=kind,
            exists=True,
            materialized=materialized,
        )
        return DDLResult(
            identity=drop_identity,
            status=MetadataSupport.SUPPORTED,
            fidelity=result.fidelity,
            source=result.source,
            ddl=f"{drop_expr.sql(dialect=_sqlglot_dialect(dialect), copy=False)};",
            dependencies=result.dependencies,
            redactions=result.redactions,
            context=result.context,
            warnings=result.warnings,
        )

    def _extract_table_name_and_schema(
        self, item: Any, default_schema: str | None = None
    ) -> tuple[str | None, str | None]:
        """Extract table name and schema from a table metadata row or object."""
        resolved_name: str | None = None
        resolved_schema: str | None = default_schema
        if type(item) is dict or isinstance(item, Mapping):
            name = item.get("table_name") or item.get("name") or item.get("object_name")
            tbl_schema = item.get("schema_name") or item.get("table_schema") or default_schema
            resolved_name = str(name) if name else None
            resolved_schema = str(tbl_schema) if tbl_schema else default_schema
        else:
            ident = getattr(item, "identity", None)
            if isinstance(ident, ObjectIdentity):
                resolved_name = ident.name
                resolved_schema = ident.schema or default_schema
            else:
                name = getattr(item, "table_name", None) or getattr(item, "name", None)
                tbl_schema = getattr(item, "schema_name", None) or default_schema
                resolved_name = str(name) if name else None
                resolved_schema = str(tbl_schema) if tbl_schema else default_schema
        if (
            resolved_schema
            and resolved_schema.lower() == "main"
            and default_schema is None
            and _sqlglot_dialect(type(self).dialect) in {"sqlite", "duckdb"}
        ):
            resolved_schema = None
        return (resolved_name, resolved_schema)

    def _resolve_schema_ddl_input(self, driver: Any, schema: str | None) -> tuple[str | None, str | None]:
        """Resolve caller-supplied ``schema`` into ``(exact_catalog_schema, getter_schema_arg)``."""
        if schema is None:
            return (None, None)
        if _ddl_dialect_or_none(type(self).dialect) is not None and isinstance(self, DataDictionaryDialectMixin):
            with contextlib.suppress(ValueError):
                _, exact_schema = type(self).resolve_ddl_object_name(self, driver, "_", schema)
                getter_schema = (
                    type(self).exact_catalog_identifier(self, driver, exact_schema)
                    if exact_schema is not None
                    else None
                )
                return (exact_schema, getter_schema)
        stripped = schema.strip()
        if len(stripped) >= _MIN_QUOTED_IDENTIFIER_LEN and (
            (stripped[0] == stripped[-1] and stripped[0] in {'"', "`"}) or (stripped[0] == "[" and stripped[-1] == "]")
        ):
            return (stripped[1:-1], schema)
        return (stripped, schema)

    def _build_view_ddl_from_row(
        self, row: Any, *, default_schema: str | None = None, dialect: str | None = None
    ) -> "DDLResult | None":
        """Build a view DDLResult from a view metadata row when a definition is present.

        Full ``CREATE`` statements from the catalog are kept verbatim. Body-only definitions are
        wrapped in ``CREATE VIEW`` with a quoted view name. The result identity carries the
        source ``dialect`` so a later transpile step can convert it to a target dialect.
        """
        attrs: Mapping[str, Any]
        ident = getattr(row, "identity", None)
        raw_attrs = getattr(row, "attributes", None)
        if type(row) is dict or isinstance(row, Mapping):
            attrs = row
            view_name_raw = (
                attrs.get("view_name") or attrs.get("table_name") or attrs.get("object_name") or attrs.get("name")
            )
            view_schema_raw = attrs.get("schema_name") or attrs.get("table_schema") or default_schema
        elif isinstance(ident, ObjectIdentity) and (type(raw_attrs) is dict or isinstance(raw_attrs, Mapping)):
            attrs = raw_attrs
            view_name_raw = ident.name
            view_schema_raw = ident.schema or default_schema
        else:
            return None

        if not view_name_raw:
            return None
        view_name = str(view_name_raw)
        view_schema = str(view_schema_raw) if view_schema_raw else default_schema
        definition_raw = (
            attrs.get("ddl")
            or attrs.get("view_definition")
            or attrs.get("definition")
            or attrs.get("text")
            or attrs.get("native_sql")
        )
        if not definition_raw or not str(definition_raw).strip():
            return None

        definition_text = str(definition_raw).strip().rstrip(";").strip()
        is_native_statement = definition_text.upper().startswith("CREATE")
        if is_native_statement:
            ddl_text = f"{definition_text};"
        else:
            quoted_view = self._quoted_table(view_name, view_schema).sql(dialect=_sqlglot_dialect(dialect), copy=False)
            ddl_text = f"CREATE VIEW {quoted_view} AS {definition_text};"
        source = MetadataSource.CATALOG if is_native_statement else MetadataSource.GENERATED
        return DDLResult(
            identity=ObjectIdentity(
                name=view_name, object_type="view", schema=view_schema, dialect=dialect, source=source
            ),
            status=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.NATIVE if is_native_statement else MetadataFidelity.GENERATED,
            source=source,
            ddl=ddl_text,
        )

    def _build_sequence_ddl_from_row(
        self, row: Any, *, default_schema: str | None = None, dialect: str | None = None
    ) -> "DDLResult | None":
        """Build a ``CREATE SEQUENCE`` DDLResult from a sequence metadata row.

        The sequence name is quoted and options are rendered through SQLGlot for ``dialect``.
        Sequences owned by identity columns or extensions are skipped because their owner
        recreates them. Dialects whose sequence options cannot be rebuilt from catalog rows
        return an explicit unsupported result.
        """
        attrs: Mapping[str, Any]
        ident = getattr(row, "identity", None)
        raw_attrs = getattr(row, "attributes", None)
        if type(row) is dict or isinstance(row, Mapping):
            attrs = row
            name_raw = attrs.get("sequence_name") or attrs.get("object_name") or attrs.get("name")
            schema_raw = attrs.get("schema_name") or attrs.get("sequence_schema") or default_schema
        elif isinstance(ident, ObjectIdentity) and (type(raw_attrs) is dict or isinstance(raw_attrs, Mapping)):
            attrs = raw_attrs
            name_raw = ident.name
            schema_raw = ident.schema or default_schema
        else:
            return None
        if not name_raw or attrs.get("is_identity_owned") or attrs.get("is_extension_owned"):
            return None
        identity = ObjectIdentity(
            name=str(name_raw),
            object_type="sequence",
            schema=str(schema_raw) if schema_raw else None,
            dialect=dialect,
            source=MetadataSource.GENERATED,
        )
        if dialect in _SEQUENCE_SYNTHESIS_UNSUPPORTED_DIALECTS:
            return DDLResult.unsupported(
                identity,
                source=MetadataSource.GENERATED,
                warnings=(f"{dialect} sequence options cannot be rebuilt from catalog rows",),
            )
        properties: dict[str, Any] = {}
        for prop_name, keys in _SEQUENCE_NUMERIC_PROPERTIES:
            value = next((attrs.get(key) for key in keys if attrs.get(key) is not None), None)
            if value is not None:
                properties[prop_name] = exp.Literal.number(str(value))
        cycle_raw = next(
            (attrs.get(key) for key in ("cycle", "cycles", "cycle_option") if attrs.get(key) is not None), None
        )
        cycles = str(cycle_raw).strip().upper() in {"TRUE", "YES", "1", "Y"} if cycle_raw is not None else False
        properties["options"] = [exp.var("CYCLE" if cycles else "NO CYCLE")]
        create_expr = exp.Create(
            this=self._quoted_table(identity.name, identity.schema),
            kind="SEQUENCE",
            properties=exp.Properties(expressions=[exp.SequenceProperties(**properties)]),
        )
        return DDLResult(
            identity=identity,
            status=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.GENERATED,
            source=MetadataSource.GENERATED,
            ddl=f"{create_expr.sql(dialect=_sqlglot_dialect(dialect), copy=False)};",
        )

    def _build_type_ddl_from_row(
        self, row: Any, *, default_schema: str | None = None, dialect: str | None = None
    ) -> "DDLResult | None":
        """Build a ``CREATE TYPE ... AS ENUM`` DDLResult from a user-defined type row.

        Only enum types can be rebuilt from catalog rows; other kinds return an explicit
        unsupported result with a warning.
        """
        if type(row) is not dict and not isinstance(row, Mapping):
            return None
        name_raw = row.get("type_name") or row.get("name")
        if not name_raw:
            return None
        schema_raw = row.get("schema_name") or default_schema
        identity = ObjectIdentity(
            name=str(name_raw),
            object_type="type",
            schema=str(schema_raw) if schema_raw else None,
            dialect=dialect,
            source=MetadataSource.GENERATED,
        )
        logical_type = str(row.get("logical_type") or "").strip().upper()
        labels = row.get("labels")
        if logical_type != "ENUM" or labels is None:
            return DDLResult.unsupported(
                identity,
                source=MetadataSource.GENERATED,
                warnings=(f"{logical_type or 'unknown'} type {identity.name} cannot be rebuilt from catalog rows",),
            )
        render_dialect = _sqlglot_dialect(dialect)
        quoted_type = self._quoted_table(identity.name, identity.schema).sql(dialect=render_dialect, copy=False)
        rendered_labels = ", ".join(
            exp.Literal.string(str(label)).sql(dialect=render_dialect, copy=False) for label in labels
        )
        return DDLResult(
            identity=identity,
            status=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.GENERATED,
            source=MetadataSource.GENERATED,
            ddl=f"CREATE TYPE {quoted_type} AS ENUM ({rendered_labels});",
        )

    def _synthesize_table_from_catalog(
        self,
        table_name: str,
        schema: str | None,
        catalog: "Mapping[str, Mapping[str, abc.Sequence[Any]]]",
        *,
        source_dialect: str | None,
        target_dialect: str | None,
        warnings: tuple[str, ...] = (),
    ) -> "DDLResult":
        """Synthesize one table's DDL from schema-wide catalog rows grouped by table."""
        columns = catalog.get("columns", {}).get(table_name, ())
        if not columns:
            return DDLResult.unsupported(
                ObjectIdentity(table_name, "table", schema=schema, dialect=type(self).dialect),
                warnings=(*warnings, f"No catalog columns found for table {table_name}"),
            )
        return self.build_synthesized_table_ddl(
            table_name,
            columns,
            schema=schema,
            constraints=catalog.get("constraints", {}).get(table_name, ()),
            foreign_keys=catalog.get("foreign_keys", {}).get(table_name, ()),
            indexes=catalog.get("indexes", {}).get(table_name, ()),
            target_dialect=target_dialect,
            source_dialect=source_dialect,
            warnings=warnings,
        )

    def _group_rows_by_table(
        self, rows: "abc.Iterable[Any]", table_names: "abc.Sequence[str]"
    ) -> "dict[str, list[Any]] | None":
        """Group schema-wide catalog rows by exact table name.

        Returns None when a row does not name its table, so callers fall back to per-table queries.
        """
        grouped: dict[str, list[Any]] = {name: [] for name in table_names}
        for row in rows:
            table_name = (
                row.get("table_name")
                if (type(row) is dict or isinstance(row, Mapping))
                else getattr(row, "table_name", None)
            )
            if not table_name:
                return None
            bucket = grouped.get(str(table_name))
            if bucket is not None:
                bucket.append(row)
        return grouped

    def _catalog_object_identity_result(
        self, name: str, object_type: str, schema: str | None, dialect: str | None
    ) -> "DDLResult":
        """Return an identity-only DDLResult used when only the object's existence matters (drop DDL)."""
        return DDLResult(
            identity=ObjectIdentity(
                name, object_type, schema=schema, dialect=dialect or type(self).dialect, source=MetadataSource.CATALOG
            ),
            status=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.GENERATED,
            source=MetadataSource.CATALOG,
        )

    def _column_reference_text(self, grouped_columns: "Mapping[str, abc.Sequence[Any]]") -> "dict[str, str]":
        """Join each table's column types and defaults into text searched for type and sequence references."""
        texts: dict[str, str] = {}
        for table_name, columns in grouped_columns.items():
            parts: list[str] = []
            for column in columns:
                if type(column) is dict or isinstance(column, Mapping):
                    parts.extend(str(column.get(key) or "") for key in ("data_type", "column_default"))
            texts[table_name] = " ".join(parts)
        return texts

    def _link_schema_references(
        self, items: "list[DDLResult]", reference_text: "Mapping[str, str]"
    ) -> "list[DDLResult]":
        """Add dependency edges from tables to the types and sequences they reference and from views to relations.

        References are found by whole-identifier search in the table DDL plus ``reference_text``
        (column types and defaults) and in the view DDL.
        """
        referenced = [item.identity for item in items if item.identity.object_type.lower() in {"sequence", "type"}]
        relations = [
            item.identity
            for item in items
            if self._is_table_object_type(item.identity.object_type) or "view" in item.identity.object_type.lower()
        ]
        linked: list[DDLResult] = []
        for item in items:
            object_type = item.identity.object_type.lower()
            if self._is_table_object_type(object_type):
                text = f"{item.ddl or ''} {reference_text.get(item.identity.name, '')}"
                candidates = referenced
            elif "view" in object_type:
                text = item.ddl or ""
                candidates = relations
            else:
                linked.append(item)
                continue
            edges = tuple(
                DependencyEdge(
                    item.identity,
                    target,
                    _REFERENCE_EDGE_KINDS.get(target.object_type.lower(), DependencyEdgeKind.VIEW_REFERENCE),
                    source=item.identity.source,
                )
                for target in candidates
                if target != item.identity and self._references_identifier(text, target.name)
            )
            linked.append(self._with_dependencies(item, (*item.dependencies, *edges)) if edges else item)
        return linked

    def _resolve_schema_object_identity(
        self,
        lookup: "Mapping[tuple[str, str, str], ObjectIdentity]",
        object_type: str | None,
        schema: str | None,
        name: str | None,
    ) -> "ObjectIdentity | None":
        """Resolve an object reference to its canonical ObjectIdentity in the schema DDL graph."""
        if not name:
            return None
        t_key = (object_type or "").strip().lower()
        s_key = (schema or "").strip().lower()
        n_key = name.strip().lower()
        for candidate in ((t_key, s_key, n_key), (t_key, "", n_key), ("", s_key, n_key), ("", "", n_key)):
            found = lookup.get(candidate)
            if found is not None:
                return found
        return None

    def _extract_fk_endpoints(self, fk: Any) -> tuple[str | None, str | None, str | None, str | None]:
        """Extract (table_name, schema, referenced_table, referenced_schema) from a foreign key item."""
        if isinstance(fk, ForeignKeyMetadata):
            return (fk.table_name, fk.schema, fk.referenced_table, fk.referenced_schema or fk.schema)
        if type(fk) is dict or isinstance(fk, Mapping):
            t_name = fk.get("table_name")
            s_name = fk.get("schema") or fk.get("schema_name") or fk.get("table_schema")
            r_table = fk.get("referenced_table") or fk.get("references_table") or fk.get("referenced_table_name")
            r_schema = fk.get("referenced_schema") or fk.get("references_schema") or s_name
            return (
                str(t_name) if t_name else None,
                str(s_name) if s_name else None,
                str(r_table) if r_table else None,
                str(r_schema) if r_schema else None,
            )
        return (None, None, None, None)

    def _extract_dependency_endpoints(
        self, dep: Any
    ) -> tuple[str | None, str | None, str | None, str | None, str | None, str | None]:
        """Extract (from_type, from_schema, from_name, to_type, to_schema, to_name) from a dependency item."""
        ident = getattr(dep, "identity", None)
        raw_attrs = getattr(dep, "attributes", None)
        attrs: Mapping[str, Any]
        if type(dep) is dict or isinstance(dep, Mapping):
            attrs = dep
            from_name = (
                attrs.get("object_name")
                or attrs.get("dependent_name")
                or attrs.get("referencing_entity_name")
                or attrs.get("name")
            )
            from_schema = (
                attrs.get("schema_name") or attrs.get("dependent_schema") or attrs.get("referencing_schema_name")
            )
            from_type = attrs.get("object_type") or attrs.get("dependent_type")
        elif isinstance(ident, ObjectIdentity) and (type(raw_attrs) is dict or isinstance(raw_attrs, Mapping)):
            attrs = raw_attrs
            from_name = ident.name
            from_schema = ident.schema
            from_type = ident.object_type
        else:
            return (None, None, None, None, None, None)

        to_name = (
            attrs.get("referenced_name")
            or attrs.get("referenced_object")
            or attrs.get("referenced_object_name")
            or attrs.get("referenced_entity_name")
            or attrs.get("parent_name")
        )
        to_schema = (
            attrs.get("referenced_schema")
            or attrs.get("referenced_schema_name")
            or attrs.get("parent_schema")
            or from_schema
        )
        to_type = attrs.get("referenced_type") or attrs.get("referenced_object_type") or attrs.get("parent_type")
        return (
            str(from_type) if from_type else None,
            str(from_schema) if from_schema else None,
            str(from_name) if from_name else None,
            str(to_type) if to_type else None,
            str(to_schema) if to_schema else None,
            str(to_name) if to_name else None,
        )

    def _schema_ddl_collect_domains(
        self, include_domains: "abc.Sequence[str] | None", exclude_domains: "abc.Sequence[str] | None"
    ) -> "set[str]":
        """Return the synthesizable schema DDL domains selected by include/exclude filters."""
        allowed = {"sequences", "tables", "types", "views"}
        if include_domains is not None:
            allowed &= self._normalize_schema_ddl_domains(include_domains)
        if exclude_domains is not None:
            allowed -= self._normalize_schema_ddl_domains(exclude_domains)
        return allowed

    def _replace_synthesized_table_dependents(
        self, items: "abc.Sequence[DDLResult]", replaced_tables: "set[tuple[str, str]]"
    ) -> "list[DDLResult]":
        """Drop native index items whose parent table was replaced by synthesized DDL.

        Synthesized table DDL already includes the table's indexes, so the native index
        statements for that table would be duplicates.
        """
        kept: list[DDLResult] = []
        for item in items:
            parent = item.context.get(DDL_PARENT_TABLE_CONTEXT_KEY)
            if (
                item.identity.object_type.lower() == "index"
                and parent is not None
                and ((item.identity.schema or "").lower(), str(parent).lower()) in replaced_tables
            ):
                continue
            kept.append(item)
        return kept

    def _finalize_schema_ddl_results(
        self,
        ddl_results: "abc.Sequence[DDLResult]",
        *,
        foreign_keys: "abc.Sequence[Any] | None" = None,
        dependency_items: "abc.Sequence[Any] | None" = None,
        include_domains: "abc.Sequence[str] | None" = None,
        exclude_domains: "abc.Sequence[str] | None" = None,
        exclude_tables: "abc.Sequence[str] | None" = (),
        direction: "Literal['create', 'drop']" = "create",
        target_dialect: str | None = None,
        warnings: tuple[str, ...] = (),
    ) -> "MetadataResult":
        """Filter, attach dependency edges, topologically sort, and wrap schema DDL results.

        ``exclude_tables`` entries are compared as bare, unquoted, case-insensitive names with any
        schema qualification stripped; indexes and triggers of excluded tables are excluded too.
        Objects without usable CREATE DDL are reported in the result warnings instead of being
        dropped silently; drop direction needs only object identities, so every collected object is
        kept. For ``direction="drop"`` each object is converted into ``DROP ... IF EXISTS``
        in reverse dependency order; indexes and triggers are omitted because dropping their
        table removes them. Table-to-table ordering comes from ``foreign_keys``; catalog dependency
        rows whose dependent is a table are ignored because engines such as DuckDB record foreign
        keys there in the opposite direction.
        """
        excluded_names = self._normalize_excluded_table_names(exclude_tables)
        included = self._normalize_schema_ddl_domains(include_domains) if include_domains is not None else None
        excluded_domains = self._normalize_schema_ddl_domains(exclude_domains) if exclude_domains is not None else set()
        result_warnings: list[str] = list(warnings)
        filtered: list[DDLResult] = []
        for item in ddl_results:
            object_type = item.identity.object_type.lower()
            domain = _SCHEMA_DDL_OBJECT_DOMAINS.get(object_type, f"{object_type}s")
            if (included is not None and domain not in included) or domain in excluded_domains:
                continue
            if self._is_excluded_schema_object(item, excluded_names):
                continue
            candidate = item
            if direction == "create":
                if candidate.status == MetadataSupport.SUPPORTED and candidate.ddl:
                    candidate = self._transpile_ddl_result(candidate, target_dialect=target_dialect)
                if candidate.status != MetadataSupport.SUPPORTED or not candidate.ddl:
                    result_warnings.append(self._skipped_schema_object_warning(candidate))
                    continue
            filtered.append(candidate)

        identity_lookup: dict[tuple[str, str, str], ObjectIdentity] = {}
        for item in filtered:
            ident = item.identity
            t_key = ident.object_type.lower()
            s_key = (ident.schema or "").lower()
            n_key = ident.name.lower()
            identity_lookup[t_key, s_key, n_key] = ident
            identity_lookup.setdefault((t_key, "", n_key), ident)
            identity_lookup.setdefault(("", s_key, n_key), ident)
            identity_lookup.setdefault(("", "", n_key), ident)

        edges_by_source: dict[ObjectIdentity, list[DependencyEdge]] = {}
        for item in filtered:
            edges_by_source.setdefault(item.identity, [])
            for edge in item.dependencies:
                target_ident = self._resolve_schema_object_identity(
                    identity_lookup, edge.to_object.object_type, edge.to_object.schema, edge.to_object.name
                )
                if target_ident is not None and target_ident != item.identity:
                    edges_by_source[item.identity].append(
                        DependencyEdge(
                            item.identity,
                            target_ident,
                            edge.kind,
                            strength=edge.strength,
                            confidence=edge.confidence,
                            source=item.identity.source,
                        )
                    )

        for fk in foreign_keys or ():
            fk_table, fk_schema, ref_table, ref_schema = self._extract_fk_endpoints(fk)
            if not fk_table or not ref_table:
                continue
            from_ident = self._resolve_schema_object_identity(identity_lookup, "table", fk_schema, fk_table)
            to_ident = self._resolve_schema_object_identity(
                identity_lookup, "table", ref_schema or fk_schema, ref_table
            )
            if from_ident is not None and to_ident is not None and from_ident != to_ident:
                edges_by_source.setdefault(from_ident, []).append(
                    DependencyEdge(
                        from_ident,
                        to_ident,
                        DependencyEdgeKind.FOREIGN_KEY,
                        strength=DependencyStrength.HARD,
                        source=from_ident.source,
                    )
                )

        for dep in dependency_items or ():
            from_type, from_schema, from_name, to_type, to_schema, to_name = self._extract_dependency_endpoints(dep)
            if not from_name or not to_name:
                continue
            from_ident = self._resolve_schema_object_identity(identity_lookup, from_type, from_schema, from_name)
            to_ident = self._resolve_schema_object_identity(identity_lookup, to_type, to_schema or from_schema, to_name)
            if (
                from_ident is not None
                and to_ident is not None
                and from_ident != to_ident
                and not self._is_table_object_type(from_ident.object_type)
            ):
                edge_kind = (
                    DependencyEdgeKind.MATERIALIZED_VIEW
                    if from_ident.object_type.lower() == "materialized_view"
                    else DependencyEdgeKind.VIEW_REFERENCE
                    if "view" in from_ident.object_type.lower()
                    else DependencyEdgeKind.ROUTINE_REFERENCE
                )
                edges_by_source.setdefault(from_ident, []).append(
                    DependencyEdge(
                        from_ident, to_ident, edge_kind, strength=DependencyStrength.HARD, source=from_ident.source
                    )
                )

        enriched: list[DDLResult] = [
            DDLResult(
                identity=item.identity,
                status=item.status,
                fidelity=item.fidelity,
                source=item.source,
                ddl=item.ddl,
                dependencies=tuple(edges_by_source.get(item.identity, ())),
                redactions=item.redactions,
                context=item.context,
                warnings=item.warnings,
            )
            for item in filtered
        ]

        sort_input = enriched[::-1] if direction == "drop" else enriched
        sorted_results: tuple[DDLResult, ...] = sort_ddl_results(sort_input, order=direction, raise_on_cycles=False)
        if direction == "drop":
            drop_results: list[DDLResult] = []
            for item in sorted_results:
                if item.identity.object_type.lower() in _TABLE_DEPENDENT_OBJECT_TYPES:
                    continue
                drop_result = self._build_drop_ddl_result(item, target_dialect=target_dialect)
                if drop_result.status != MetadataSupport.SUPPORTED:
                    result_warnings.append(self._skipped_schema_object_warning(drop_result))
                    continue
                drop_results.append(drop_result)
            sorted_results = tuple(drop_results)

        for item in sorted_results:
            result_warnings.extend(item.warnings)
        unique_warnings = tuple(dict.fromkeys(result_warnings))
        fidelities = {item.fidelity for item in sorted_results}
        sources = {item.source for item in sorted_results}
        capability = MetadataCapability(
            domain="ddl",
            support=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.NATIVE if fidelities == {MetadataFidelity.NATIVE} else MetadataFidelity.GENERATED,
            source=next(iter(sources)) if len(sources) == 1 else MetadataSource.GENERATED,
            warnings=unique_warnings,
        )
        return MetadataResult("ddl", capability=capability, items=sorted_results, warnings=unique_warnings)

    def _is_table_object_type(self, object_type: str) -> bool:
        """Return True when ``object_type`` names a table."""
        return object_type.lower() in _TABLE_OBJECT_TYPES

    def _uncollected_domain_warning(self, domain: str, dialect: str | None) -> str:
        """Describe a schema DDL domain the data dictionary cannot collect."""
        return f"{dialect or 'generic'} data dictionary does not expose {domain}; {domain} were omitted from schema DDL"

    def _with_dependencies(self, result: "DDLResult", dependencies: "tuple[DependencyEdge, ...]") -> "DDLResult":
        """Return ``result`` with ``dependencies`` re-anchored on its own identity."""
        if not dependencies:
            return result
        return DDLResult(
            identity=result.identity,
            status=result.status,
            fidelity=result.fidelity,
            source=result.source,
            ddl=result.ddl,
            dependencies=tuple(
                DependencyEdge(
                    result.identity,
                    edge.to_object,
                    edge.kind,
                    strength=edge.strength,
                    confidence=edge.confidence,
                    source=edge.source,
                )
                for edge in dependencies
            ),
            redactions=result.redactions,
            context=result.context,
            warnings=result.warnings,
        )

    def _is_excluded_schema_object(self, item: "DDLResult", excluded_names: "set[str]") -> bool:
        """Return True when the object or its parent table matches an excluded table name."""
        if not excluded_names:
            return False
        if item.identity.object_type.lower() in _TABLE_OBJECT_TYPES and item.identity.name.lower() in excluded_names:
            return True
        parent = item.context.get(DDL_PARENT_TABLE_CONTEXT_KEY)
        return parent is not None and str(parent).lower() in excluded_names

    def _skipped_schema_object_warning(self, item: "DDLResult") -> str:
        """Describe a schema object omitted from schema DDL output."""
        qualified = f"{item.identity.schema}.{item.identity.name}" if item.identity.schema else item.identity.name
        reason = "; ".join(item.warnings) if item.warnings else "no DDL is available"
        return f"Omitted {item.identity.object_type} {qualified} from schema DDL: {reason}"

    def _build_table_profile_sql(self, table: str, columns: "abc.Sequence[Any]", schema: str | None = None) -> SQL:
        """Build a single-pass aggregate query for column profile statistics.

        Table, schema, and column identifiers are exact catalog names and are always quoted.
        """
        effective_dialect = _ddl_dialect_or_none(type(self).dialect)
        sqlglot_dialect = _sqlglot_dialect(effective_dialect)
        cast_target = _profile_text_cast_type(sqlglot_dialect)
        projections: list[exp.Expr] = [
            exp.Alias(this=exp.Count(this=exp.Star()), alias=exp.to_identifier("__row_count"))
        ]
        for idx, col_item in enumerate(columns):
            is_col_mapping = type(col_item) is dict or isinstance(col_item, Mapping)
            col_name = (
                str(col_item.get("column_name") or col_item.get("name") or "")
                if is_col_mapping
                else str(getattr(col_item, "column_name", None) or getattr(col_item, "name", None) or "")
            )
            if not col_name:
                continue
            col_type = (
                str(col_item.get("data_type") or col_item.get("type") or "")
                if is_col_mapping
                else str(getattr(col_item, "data_type", None) or getattr(col_item, "type", None) or "")
            )
            col_expr = exp.column(col_name, quoted=True)
            if _is_non_comparable_profile_type(col_type, sqlglot_dialect):
                projections.extend((
                    exp.Alias(this=exp.Count(this=col_expr.copy()), alias=exp.to_identifier(f"__non_null_{idx}")),
                    exp.Alias(
                        this=exp.Cast(this=exp.Null(), to=exp.DataType.build("BIGINT")),
                        alias=exp.to_identifier(f"__distinct_{idx}"),
                    ),
                    exp.Alias(
                        this=exp.Cast(this=exp.Null(), to=exp.DataType.build("BIGINT")),
                        alias=exp.to_identifier(f"__max_len_{idx}"),
                    ),
                ))
            else:
                projections.extend((
                    exp.Alias(this=exp.Count(this=col_expr.copy()), alias=exp.to_identifier(f"__non_null_{idx}")),
                    exp.Alias(
                        this=exp.Count(this=exp.Distinct(expressions=[col_expr.copy()])),
                        alias=exp.to_identifier(f"__distinct_{idx}"),
                    ),
                    exp.Alias(
                        this=exp.Max(
                            this=exp.Length(
                                this=exp.Cast(
                                    this=col_expr.copy(), to=exp.DataType.build(cast_target, dialect=sqlglot_dialect)
                                )
                            )
                        ),
                        alias=exp.to_identifier(f"__max_len_{idx}"),
                    ),
                ))

        select_expr = exp.select(*projections, copy=False).from_(self._quoted_table(table, schema), copy=False)
        return SQL(select_expr.sql(dialect=sqlglot_dialect, copy=False))

    def _build_table_sample_sql(self, table: str, schema: str | None = None, sample_size: int = 1000) -> SQL:
        """Build a query sampling rows from a table, quoting the exact catalog identifiers."""
        effective_dialect = _ddl_dialect_or_none(type(self).dialect)
        select_expr = (
            exp
            .select(exp.Star(), copy=False)
            .from_(self._quoted_table(table, schema), copy=False)
            .limit(max(1, sample_size), copy=False)
        )
        return SQL(select_expr.sql(dialect=_sqlglot_dialect(effective_dialect), copy=False))

    def _infer_column_type_from_sample(
        self, declared_type: str, values: "abc.Sequence[Any]", *, target_dialect: str | None = None
    ) -> str:
        """Infer a refined SQL column type from declared catalog type and sampled non-null values."""
        effective_dialect = target_dialect or type(self).dialect
        config = None
        if _ddl_dialect_or_none(effective_dialect) is not None:
            with contextlib.suppress(ValueError):
                config = get_dialect_config(effective_dialect)

        clean_declared = declared_type.strip()
        base_declared = clean_declared.split("(", 1)[0].strip().upper()
        if base_declared not in _LOOSE_PROFILE_TYPES:
            if target_dialect and target_dialect != type(self).dialect:
                src_dialect = _ddl_dialect_or_none(type(self).dialect)
                with contextlib.suppress(SqlglotError):
                    return exp.DataType.build(clean_declared, dialect=_sqlglot_dialect(src_dialect), copy=False).sql(
                        dialect=_sqlglot_dialect(target_dialect), copy=False
                    )
            return clean_declared or "TEXT"

        non_empty = [val for val in values if val is not None and (not isinstance(val, str) or val.strip() != "")]
        if not non_empty:
            if clean_declared and (target_dialect is None or target_dialect == type(self).dialect):
                return clean_declared
            if config is not None:
                return config.get_optimal_type("text")
            return clean_declared or "TEXT"

        if all(
            isinstance(val, bool) or (isinstance(val, str) and val.strip().lower() in {"true", "false"})
            for val in non_empty
        ):
            return config.get_optimal_type("boolean") if config is not None else "BOOLEAN"

        if all(
            (isinstance(val, int) and not isinstance(val, bool))
            or (isinstance(val, str) and bool(_PROFILE_INT_RE.match(val.strip())))
            for val in non_empty
        ):
            int_vals = [int(val.strip()) if isinstance(val, str) else int(val) for val in non_empty]
            if all(_INT64_MIN <= item <= _INT64_MAX for item in int_vals):
                return config.get_optimal_type("bigint") if config is not None else "BIGINT"
            max_digits = max(len(str(abs(item))) for item in int_vals)
            if max_digits <= _MAX_NUMERIC_PRECISION:
                return f"NUMERIC({max(10, max_digits)}, 0)"
            if config is not None and target_dialect is not None and target_dialect != type(self).dialect:
                return config.get_optimal_type("text")
            return clean_declared or (config.get_optimal_type("text") if config is not None else "TEXT")

        if all(_is_valid_profile_decimal(val) for val in non_empty):
            max_int_digits = 1
            max_frac_digits = 2
            for val in non_empty:
                int_digits, frac_digits = _decimal_digit_counts(val)
                max_int_digits = max(max_int_digits, int_digits)
                max_frac_digits = max(max_frac_digits, frac_digits)
            if max_int_digits + max_frac_digits <= _MAX_NUMERIC_PRECISION:
                precision = max(10, min(_MAX_NUMERIC_PRECISION, max_int_digits + max_frac_digits + 2))
                scale = min(precision - max_int_digits, max(2, max_frac_digits))
                return f"NUMERIC({precision}, {scale})"

        if all(
            isinstance(val, UUID) or (isinstance(val, str) and bool(_PROFILE_UUID_RE.match(val.strip())))
            for val in non_empty
        ):
            return config.get_optimal_type("uuid") if config is not None else "UUID"

        if all(_is_valid_profile_date(val) for val in non_empty):
            return "DATE"

        if all(_is_valid_profile_datetime(val) for val in non_empty):
            return config.get_optimal_type("timestamp") if config is not None else "TIMESTAMP WITH TIME ZONE"

        if all(_is_valid_profile_json(val) for val in non_empty):
            return config.get_optimal_type("json") if config is not None else "JSON"

        if config is not None and target_dialect is not None and target_dialect != type(self).dialect:
            return config.get_optimal_type("text")
        return clean_declared or (config.get_optimal_type("text") if config is not None else "TEXT")

    def _compile_column_profiles(
        self,
        columns: "abc.Sequence[Any]",
        stats_row: "Mapping[str, Any] | None",
        sample_rows: "abc.Sequence[Mapping[str, Any]]",
        *,
        target_dialect: str | None = None,
    ) -> "list[ColumnProfileMetadata]":
        """Compile ColumnProfileMetadata items from catalog columns, aggregate stats, and sampled rows."""
        normalized_stats: dict[str, Any] = {}
        if stats_row is not None:
            for k, v in stats_row.items():
                normalized_stats[str(k).lower()] = v

        row_count_raw = normalized_stats.get("__row_count")
        row_count = int(row_count_raw) if row_count_raw is not None else len(sample_rows)

        profiles: list[ColumnProfileMetadata] = []
        for idx, col_item in enumerate(columns):
            if type(col_item) is dict or isinstance(col_item, Mapping):
                col_name = str(col_item.get("column_name") or col_item.get("name") or "")
                declared_type = str(col_item.get("data_type") or col_item.get("type") or "TEXT")
                is_null_raw = col_item.get("is_nullable")
            else:
                col_name = str(getattr(col_item, "column_name", None) or getattr(col_item, "name", None) or "")
                declared_type = str(getattr(col_item, "data_type", None) or getattr(col_item, "type", None) or "TEXT")
                is_null_raw = getattr(col_item, "is_nullable", None)
            if not col_name:
                continue

            declared_nullable = (
                str(is_null_raw).strip().upper() not in {"NO", "FALSE", "0", "N"} if is_null_raw is not None else True
            )

            col_samples: list[Any] = []
            col_lower = col_name.lower()
            for s_row in sample_rows:
                if col_name in s_row:
                    col_samples.append(s_row[col_name])
                else:
                    for k, v in s_row.items():
                        if str(k).lower() == col_lower:
                            col_samples.append(v)
                            break

            non_null_raw = normalized_stats.get(f"__non_null_{idx}")
            if non_null_raw is not None:
                non_null_count = int(non_null_raw)
            else:
                non_null_count = sum(1 for v in col_samples if v is not None)

            null_count = max(0, row_count - non_null_count)
            distinct_raw = normalized_stats.get(f"__distinct_{idx}")
            if distinct_raw is not None:
                distinct_count = int(distinct_raw)
            else:
                distinct_count = len({repr(v) for v in col_samples if v is not None})

            max_len_raw = normalized_stats.get(f"__max_len_{idx}")
            if max_len_raw is not None:
                max_char_length: int | None = int(max_len_raw)
            else:
                str_lengths = [len(str(v)) for v in col_samples if v is not None]
                max_char_length = max(str_lengths) if str_lengths else None

            nullable = (null_count > 0) if row_count > 0 else declared_nullable
            is_unique_candidate = row_count > 0 and null_count == 0 and distinct_count == row_count
            inferred_type = self._infer_column_type_from_sample(
                declared_type, col_samples, target_dialect=target_dialect
            )

            profiles.append(
                ColumnProfileMetadata(
                    column_name=col_name,
                    declared_type=declared_type,
                    inferred_type=inferred_type,
                    row_count=row_count,
                    null_count=null_count,
                    distinct_count=distinct_count,
                    nullable=nullable,
                    max_char_length=max_char_length,
                    is_unique_candidate=is_unique_candidate,
                )
            )

        return profiles

    def _compile_profiled_table_ddl(
        self,
        table_name: str,
        profiles: "abc.Sequence[ColumnProfileMetadata]",
        *,
        schema: str | None = None,
        target_table: str | None = None,
        target_dialect: str | None = None,
        primary_key: "str | abc.Sequence[str] | None" = None,
    ) -> "DDLResult":
        """Compile a DDLResult from ColumnProfileMetadata items."""
        pk_cols = (
            {primary_key.lower()}
            if isinstance(primary_key, str)
            else {str(c).lower() for c in (primary_key or ()) if c}
        )
        synthesized_columns: list[dict[str, Any]] = []
        for idx, prof in enumerate(profiles, start=1):
            is_pk = prof.column_name.lower() in pk_cols
            synthesized_columns.append({
                "column_name": prof.column_name,
                "data_type": prof.inferred_type,
                "is_nullable": "NO" if (is_pk or not prof.nullable) else "YES",
                "ordinal_position": idx,
                "is_primary": is_pk,
            })

        from sqlspec.builder._ddl import compile_table_ddl_results

        return compile_table_ddl_results(
            target_table or table_name,
            synthesized_columns,
            schema=schema,
            dialect=_ddl_dialect_or_none(target_dialect or type(self).dialect),
        )

    @staticmethod
    def _references_identifier(sql_text: str, name: str) -> bool:
        """Return True when ``name`` appears in ``sql_text`` as a whole identifier."""
        return _identifier_boundary_pattern(name).search(sql_text) is not None

    @staticmethod
    def _normalize_schema_ddl_domains(domains: "abc.Sequence[str]") -> "set[str]":
        """Normalize schema DDL domain names, accepting singular object types or plural domains."""
        normalized: set[str] = set()
        for domain in domains:
            key = domain.strip().lower().replace(" ", "_")
            if key:
                normalized.add(_SCHEMA_DDL_OBJECT_DOMAINS.get(key, key))
        return normalized

    @staticmethod
    def _normalize_excluded_table_names(exclude_tables: "abc.Sequence[str] | None") -> "set[str]":
        """Normalize excluded table names to bare, unquoted, lower-case names without schema qualification."""
        normalized: set[str] = set()
        for name in exclude_tables or ():
            parts = split_qualified_identifier(name) if name else ()
            if parts and parts[-1]:
                normalized.add(parts[-1].lower())
        return normalized

    @staticmethod
    def _quoted_table(name: str, schema: str | None = None, catalog: str | None = None) -> "exp.Table":
        """Build a table expression whose parts are quoted to preserve exact catalog names."""
        return exp.Table(
            this=exp.to_identifier(name, quoted=True),
            db=exp.to_identifier(schema, quoted=True) if schema else None,
            catalog=exp.to_identifier(catalog, quoted=True) if catalog else None,
        )

    @staticmethod
    def _copy_identity(identity: "ObjectIdentity", *, dialect: str | None) -> "ObjectIdentity":
        """Copy an ObjectIdentity with a different dialect."""
        return ObjectIdentity(
            name=identity.name,
            object_type=identity.object_type,
            catalog=identity.catalog,
            schema=identity.schema,
            dialect=dialect,
            quoted_name=identity.quoted_name,
            source=identity.source,
        )

    def _log_version_detected(self, adapter: str, version: VersionInfo) -> None:
        """Log detected database version with db.system context."""
        logger.debug(
            "Detected database version", extra={"db.system": resolve_db_system(adapter), "db.version": str(version)}
        )

    def _log_version_unavailable(self, adapter: str, reason: str) -> None:
        """Log that database version could not be determined."""
        logger.debug("Database version unavailable", extra={"db.system": resolve_db_system(adapter), "reason": reason})

    def _log_schema_introspect(
        self, driver: Any, *, schema_name: "str | None", table_name: "str | None", operation: str
    ) -> None:
        """Log schema-level introspection activity."""
        log_with_context(
            logger,
            logging.DEBUG,
            "schema.introspect",
            db_system=resolve_db_system(type(driver).__name__),
            schema_name=schema_name,
            table_name=table_name,
            operation=operation,
        )

    def _log_table_describe(self, driver: Any, *, schema_name: "str | None", table_name: str, operation: str) -> None:
        """Log table-level introspection activity."""
        log_with_context(
            logger,
            logging.DEBUG,
            "table.describe",
            db_system=resolve_db_system(type(driver).__name__),
            schema_name=schema_name,
            table_name=table_name,
            operation=operation,
        )

    def _default_metadata_capabilities(self, domains: "abc.Sequence[str] | None" = None) -> "MetadataCapabilityProfile":
        """Build the default unsupported metadata capability profile."""
        requested_domains = _DEFAULT_METADATA_DOMAINS if domains is None else tuple(domains)
        return MetadataCapabilityProfile.from_domains(self.dialect, type(self).__name__, requested_domains)

    @staticmethod
    def _default_system_metadata_capabilities(
        domains: "abc.Sequence[str] | None" = None,
    ) -> "tuple[SystemMetadataCapability, ...]":
        """Build default unsupported system metadata capability disclosures."""
        requested_domains = DEFAULT_SYSTEM_METADATA_DOMAINS if domains is None else tuple(domains)
        return system_metadata_capabilities_from_domains(requested_domains)

    @staticmethod
    def _unsupported_system_metadata(
        request: "SystemMetadataRequest | str | None" = None, **kwargs: Any
    ) -> "SystemMetadataResult":
        """Build a gated unsupported system metadata result."""
        metadata_request = ensure_system_metadata_request(request, **kwargs)
        capability = unsupported_system_metadata_capability(metadata_request.domain)
        return system_metadata_gated_result(metadata_request, capability)

    def _unsupported_metadata(self, domain: str) -> "MetadataResult":
        """Return an unsupported-domain metadata result."""
        return MetadataResult.unsupported(domain)

    def _unsupported_ddl(
        self, object_name: str, *, schema: "str | None", object_type: str, warnings: tuple[str, ...] = ()
    ) -> "DDLResult":
        """Return an unsupported DDL result carrying the dialect warning."""
        return DDLResult.unsupported(
            ObjectIdentity(object_name, object_type, schema=schema, dialect=self.dialect),
            warnings=(*warnings, f"{self.dialect} DDL extraction is not implemented"),
        )

    def _unfaithful_native_table_names(self, items: "list[DDLResult]") -> "list[str]":
        """Return table names whose native DDL results are not supported."""
        return [
            item.identity.name
            for item in items
            if self._is_table_object_type(item.identity.object_type) and item.status != MetadataSupport.SUPPORTED
        ]

    def _apply_synthesized_native_tables(
        self,
        schema: "str | None",
        items: "list[DDLResult]",
        catalog: "dict[str, dict[str, list[Any]]]",
        source_dialect: "str | None",
    ) -> "list[DDLResult]":
        """Replace unsupported native table items with synthesized DDL from ``catalog``."""
        resolved: list[DDLResult] = []
        replaced_tables: set[tuple[str, str]] = set()
        for item in items:
            if self._is_table_object_type(item.identity.object_type) and item.status != MetadataSupport.SUPPORTED:
                table_schema = (
                    None
                    if schema is None
                    and item.identity.schema is not None
                    and item.identity.schema.lower() == "main"
                    and _sqlglot_dialect(source_dialect) in {"sqlite", "duckdb"}
                    else item.identity.schema
                )
                synthesized = self._synthesize_table_from_catalog(
                    item.identity.name,
                    table_schema,
                    catalog,
                    source_dialect=source_dialect,
                    target_dialect=None,
                    warnings=item.warnings,
                )
                resolved.append(self._with_dependencies(synthesized, item.dependencies))
                replaced_tables.add(((item.identity.schema or "").lower(), item.identity.name.lower()))
                continue
            resolved.append(item)
        return self._replace_synthesized_table_dependents(resolved, replaced_tables)

    def _append_type_ddl_rows(
        self,
        types: "MetadataResult",
        *,
        default_schema: "str | None",
        source_dialect: "str | None",
        results: "list[DDLResult]",
        warnings: "list[str]",
    ) -> None:
        """Append synthesized user-defined type DDL results or an uncollected-domain warning."""
        if types.capability.support == MetadataSupport.SUPPORTED:
            for row in types.items:
                type_ddl = self._build_type_ddl_from_row(row, default_schema=default_schema, dialect=source_dialect)
                if type_ddl is not None:
                    results.append(type_ddl)
            return
        warnings.append(self._uncollected_domain_warning("types", source_dialect))

    def _append_view_ddl_rows(
        self,
        views: "MetadataResult",
        *,
        default_schema: "str | None",
        source_dialect: "str | None",
        results: "list[DDLResult]",
        warnings: "list[str]",
    ) -> None:
        """Append synthesized view DDL results or warnings for unavailable views."""
        if views.capability.support == MetadataSupport.SUPPORTED:
            for view_row in views.items:
                view_ddl = self._build_view_ddl_from_row(
                    view_row, default_schema=default_schema, dialect=source_dialect
                )
                if view_ddl is None:
                    warnings.append(
                        f"Omitted a view from schema DDL because its definition is unavailable: {view_row!r}"
                    )
                    continue
                results.append(view_ddl)
            return
        warnings.append(self._uncollected_domain_warning("views", source_dialect))

    def _collect_filtered_table_refs(
        self, tables: "abc.Sequence[Any]", *, default_schema: "str | None", excluded_names: "set[str]"
    ) -> "list[tuple[str, str | None]]":
        """Extract non-excluded ``(table_name, table_schema)`` tuples from catalog table rows."""
        table_refs: list[tuple[str, str | None]] = []
        for table_item in tables:
            table_name, table_schema = self._extract_table_name_and_schema(table_item, default_schema=default_schema)
            if table_name and table_name.lower() not in excluded_names:
                table_refs.append((table_name, table_schema))
        return table_refs

    def _assemble_schema_table_ddl_results(
        self,
        table_refs: "list[tuple[str, str | None]]",
        *,
        native_tables: "dict[str, DDLResult]",
        native_warnings: "dict[str, tuple[str, ...]]",
        catalog: "dict[str, dict[str, list[Any]]]",
        source_dialect: "str | None",
        target_dialect: "str | None",
    ) -> "list[DDLResult]":
        """Merge native and synthesized table DDL results in original table order."""
        results: list[DDLResult] = []
        for name, table_schema in table_refs:
            table_result = native_tables.get(name)
            if table_result is None:
                table_result = self._synthesize_table_from_catalog(
                    name,
                    table_schema,
                    catalog,
                    source_dialect=source_dialect,
                    target_dialect=target_dialect,
                    warnings=native_warnings.get(name, ()),
                )
            results.append(table_result)
        return results


@mypyc_attr(allow_interpreted_subclasses=False)
class _ClosedConnection:
    """Sentinel assigned to driver.connection after session exit."""

    __slots__ = ()

    def __bool__(self) -> bool:
        return False

    def __repr__(self) -> str:
        return "<ClosedConnection>"

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__") and name.endswith("__"):
            raise AttributeError(name)
        raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)


_CLOSED_CONNECTION: Final[Any] = _ClosedConnection()


def operation_requires_transaction(operation_type: "OperationType", modifies_rows: bool) -> bool:
    """Return whether a statement must run inside a transaction under lazy write begin."""
    return modifies_rows or operation_type not in _READ_ONLY_OPERATION_TYPES


@mypyc_attr(allow_interpreted_subclasses=True)
class CommonDriverAttributesMixin:
    """Common attributes and methods for driver adapters."""

    __slots__ = (
        "_auto_begin_on_write",
        "_cache_hit_executor",
        "_cache_hit_state",
        "_cache_holder",
        "_dd_engine_version_cache",
        "_dd_version_cache",
        "_dd_version_connection",
        "_execute_many_cache",
        "_execute_many_hit_executor",
        "_has_active_observability",
        "_observability",
        "_observability_generation",
        "_open_streams",
        "_pending_statement_profile",
        "_raw_select_executor",
        "_stmt_cache",
        "_stmt_cache_enabled",
        "_stmt_cache_max_size",
        "_transaction_depth",
        "_uses_default_cache_hit",
        "_uses_default_execute",
        "_uses_default_prepare_params",
        "connection",
        "driver_features",
        "statement_config",
    )
    connection: "Any"
    statement_config: "StatementConfig"
    driver_features: "dict[str, Any]"

    storage_pipeline_factory: "ClassVar[type[SyncStoragePipeline | AsyncStoragePipeline] | None]" = None

    def __init__(
        self,
        connection: "Any",
        statement_config: "StatementConfig",
        driver_features: "dict[str, Any] | None" = None,
        observability: "ObservabilityRuntime | None" = None,
    ) -> None:
        """Initialize driver adapter with connection and configuration.

        Args:
            connection: Database connection instance
            statement_config: Statement configuration for the driver
            driver_features: Driver-specific features like extensions, secrets, and connection callbacks
            observability: Optional runtime handling lifecycle hooks, observers, and spans
        """
        self.connection = connection
        statement_config.freeze()
        self.statement_config = statement_config
        self.driver_features = driver_features or {}
        self._observability = observability
        self._dd_version_cache: Any = _UNFETCHED
        self._dd_version_connection: Any = None
        self._dd_engine_version_cache: Any = _UNFETCHED
        self._pending_statement_profile: dict[str, Any] | None = None
        self._auto_begin_on_write = False
        self._transaction_depth = 0
        self._open_streams: list[Any] | None = None
        self._stmt_cache_max_size = self._statement_cache_size()
        shared_holder = self.driver_features.get("_statement_cache_holder")
        if (
            isinstance(shared_holder, StatementCacheHolder)
            and shared_holder.statement_config is self.statement_config
            and shared_holder.max_size == self._stmt_cache_max_size
        ):
            self._cache_holder = shared_holder
        else:
            self._cache_holder = StatementCacheHolder(self.statement_config, self._stmt_cache_max_size)
        self._stmt_cache: QueryCache = self._cache_holder.query_cache
        self._execute_many_cache: QueryCache = self._cache_holder._execute_many_cache
        self._stmt_cache_enabled = False
        self._cache_hit_executor: (
            Callable[[Any, str, Any, CachedQuery, StatementConfig, Any], SQLResult | Awaitable[SQLResult | None] | None]
            | None
        ) = None
        self._cache_hit_state: Any = None
        self._execute_many_hit_executor: (
            Callable[[Any, str, Any, CachedQuery, StatementConfig, Any], SQLResult | Awaitable[SQLResult | None] | None]
            | None
        ) = None
        self._raw_select_executor: (
            Callable[
                [Any, str, Any, CachedQuery, StatementConfig, Any],
                tuple[list[Any], list[str], RowFormat]
                | Awaitable[tuple[list[Any], list[str], RowFormat] | None]
                | None,
            ]
            | None
        ) = None
        self._has_active_observability = False
        self._observability_generation = -1
        driver_type = type(self)
        class_flags = _DRIVER_CLASS_FLAGS_CACHE.get(driver_type)
        if class_flags is None:
            class_flags = driver_type._resolve_driver_class_flags()
            if len(_DRIVER_CLASS_FLAGS_CACHE) >= _DRIVER_CLASS_FLAGS_MAX_SIZE:
                _DRIVER_CLASS_FLAGS_CACHE.clear()
            _DRIVER_CLASS_FLAGS_CACHE[driver_type] = class_flags
        self._uses_default_execute = class_flags[0]
        self._uses_default_prepare_params = class_flags[1]
        self._uses_default_cache_hit = class_flags[2]
        self._refresh_statement_cache_state()

    @property
    def observability(self) -> "ObservabilityRuntime":
        """Return the observability runtime, creating a disabled instance when absent."""
        if self._observability is None:
            self._observability = ObservabilityRuntime(config_name=type(self).__name__)
        return self._observability

    @property
    def _can_raw_select(self) -> bool:
        """Return whether this driver instance can run the raw-select fast path."""
        return self._uses_default_execute and (
            self._raw_select_executor is not None or (self._cache_hit_executor is None and self._uses_default_cache_hit)
        )

    @property
    def observability_db_system(self) -> str | None:
        """Return a backend identity override for multi-backend adapters."""
        return None

    @property
    def is_async(self) -> bool:
        """Return whether the driver executes asynchronously.

        Returns:
            False for sync drivers.
        """
        return False

    @property
    def stack_native_disabled(self) -> bool:
        """Return True when native stack execution is disabled for this driver."""
        return bool(self.driver_features.get("stack_native_disabled", False))

    @property
    def _statement_cache(self) -> "OrderedDict[str, SQL]":
        return self._cache_holder._statement_cache

    @property
    def _stmt_cache_rebind_processor(self) -> ParameterProcessor:
        return self._cache_holder.rebind_processor

    def resolve_last_inserted_id(self, cursor: Any) -> int | str | None:
        """Resolve the last inserted row identifier for the direct execution path.

        Called on cached ``INSERT`` statements that affect at least one row. The
        default implementation returns ``cursor.lastrowid`` when it is an ``int``
        (excluding ``bool``) or non-empty ``str``, else ``None``. Adapters with
        custom row-identifier semantics may override this method.

        Args:
            cursor: Database cursor with optional ``lastrowid`` metadata.

        Returns:
            Last inserted identifier, or ``None`` when unavailable.
        """
        last_id = getattr(cursor, "lastrowid", None)
        if isinstance(last_id, bool):
            return None
        if isinstance(last_id, str):
            return last_id or None
        if isinstance(last_id, int):
            return last_id
        return None

    def attach_observability(self, runtime: "ObservabilityRuntime") -> None:
        """Attach or replace the observability runtime."""
        self._observability = runtime
        self._has_active_observability = not runtime.is_idle
        self._observability_generation = runtime.hook_generation

    def storage_capabilities(self) -> "StorageCapabilities":
        """Return cached storage capabilities for the active driver.

        Returns:
            StorageCapabilities dict with capability flags.

        Raises:
            StorageCapabilityError: If storage capabilities are not configured.
        """
        capabilities = self.driver_features.get("storage_capabilities")
        if capabilities is None:
            msg = "Storage capabilities are not configured for this driver."
            raise StorageCapabilityError(msg, capability="storage_capabilities")
        return cast("StorageCapabilities", dict(capabilities))

    def stmt_cache_rebind(
        self, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "ConvertedParameters":
        """Rebind parameters for a cached query."""
        config = self.statement_config.parameter_config
        if (
            not cached.input_named_parameters
            and not cached.applied_wrap_types
            and not config.type_coercion_map
            and not cached.needs_style_remap
            and not _is_mapping_parameters(params)
        ):
            return params
        profile = cached.parameter_profile
        rebound_input = (
            _normalize_cached_parameters(
                params, profile, input_named_parameters=cached.input_named_parameters, is_many=False
            )
            if profile is not None and profile.is_positional_only
            else params
        )
        return self._cache_holder.rebind_processor.transform_cached_parameters(
            rebound_input,
            profile,
            config,
            input_named_parameters=cached.input_named_parameters,
            is_many=False,
            apply_wrap_types=cached.applied_wrap_types,
        )

    @staticmethod
    @overload
    def to_schema(
        data: "list[DataT]", *, schema_type: "type[SchemaT]", normalize_nested: bool = True
    ) -> "list[SchemaT]": ...
    @staticmethod
    @overload
    def to_schema(data: "list[DataT]", *, schema_type: None = None, normalize_nested: bool = True) -> "list[DataT]": ...
    @staticmethod
    @overload
    def to_schema(data: "DataT", *, schema_type: "type[SchemaT]", normalize_nested: bool = True) -> "SchemaT": ...
    @staticmethod
    @overload
    def to_schema(data: "DataT", *, schema_type: None = None, normalize_nested: bool = True) -> "DataT": ...
    @staticmethod
    def to_schema(data: Any, *, schema_type: "type[Any] | None" = None, normalize_nested: bool = True) -> Any:
        """Convert data to a specified schema type.

        Supports transformation to various schema types including:
            - TypedDict
            - dataclasses
            - msgspec Structs
            - Pydantic models
            - attrs classes

        Args:
            data: Input data to convert (dict, list of dicts, or other).
            schema_type: Target schema type for conversion. If None, returns data unchanged.
            normalize_nested: Accept Python field names inside nested msgspec Structs.
                Defaults to True for driver-level SQL mapping; pass False to require
                encoded field names in nested structs.

        Returns:
            Converted data in the specified schema type, or original data if schema_type is None.
        """
        return to_schema(data, schema_type=schema_type, normalize_nested=normalize_nested)

    def create_execution_result(
        self,
        cursor_result: Any,
        *,
        rowcount_override: int | None = None,
        special_data: Any = None,
        selected_data: "list[Any] | None" = None,
        column_names: "list[str] | None" = None,
        data_row_count: int | None = None,
        statement_count: int | None = None,
        successful_statements: int | None = None,
        is_script_result: bool = False,
        is_select_result: bool = False,
        is_many_result: bool = False,
        row_format: "RowFormat" = "dict",
        last_inserted_id: int | str | None = None,
        column_types: "dict[str, str] | None" = None,
    ) -> ExecutionResult:
        """Create ExecutionResult with all necessary data for any operation type.

        Args:
            cursor_result: The raw result returned by the database cursor/driver
            rowcount_override: Optional override for the number of affected rows
            special_data: Any special metadata or additional information
            selected_data: For SELECT operations, the extracted row data (raw driver-native format)
            column_names: For SELECT operations, the column names
            data_row_count: For SELECT operations, the number of rows returned
            statement_count: For script operations, total number of statements
            successful_statements: For script operations, number of successful statements
            is_script_result: Whether this result is from script execution
            is_select_result: Whether this result is from a SELECT operation
            is_many_result: Whether this result is from an execute_many operation
            row_format: Format of raw rows - "tuple", "dict", or "record"
            last_inserted_id: The ID of the last inserted row (if applicable)
            column_types: For SELECT operations, a column name to neutral type-token map
                describing declared column types, used to type all-NULL Arrow columns

        Returns:
            ExecutionResult configured for the specified operation type
        """
        return ExecutionResult(
            cursor_result,
            rowcount_override,
            special_data,
            selected_data,
            column_names,
            data_row_count,
            statement_count,
            successful_statements,
            is_script_result,
            is_select_result,
            is_many_result,
            row_format,
            last_inserted_id,
            column_types,
        )

    def build_statement_result(self, statement: "SQL", execution_result: ExecutionResult) -> "SQLResult":
        """Build and return the SQLResult from ExecutionResult data.

        Args:
            statement: SQL statement that was executed
            execution_result: ExecutionResult containing all necessary data

        Returns:
            SQLResult with complete execution data
        """
        statement._pooled = False
        if execution_result.is_script_result:
            return SQLResult(
                statement=statement,
                data=[],
                rows_affected=execution_result.rowcount_override or 0,
                operation_type="SCRIPT",
                total_statements=execution_result.statement_count or 0,
                successful_statements=execution_result.successful_statements or 0,
                metadata=execution_result.special_data or dict(_DEFAULT_DML_METADATA),
                trusted_row_format=True,
            )

        if execution_result.is_select_result:
            select_metadata = execution_result.special_data or {}
            if execution_result.column_types:
                select_metadata = {**select_metadata, "column_types": execution_result.column_types}
            return SQLResult(
                statement=statement,
                data=execution_result.selected_data or [],
                column_names=execution_result.column_names or [],
                rows_affected=execution_result.data_row_count or 0,
                operation_type="SELECT",
                metadata=select_metadata,
                row_format=execution_result.row_format,
                last_inserted_id=execution_result.last_inserted_id,
                trusted_row_format=True,
            )

        return SQLResult(
            statement=statement,
            data=_EMPTY_DML_DATA,
            rows_affected=execution_result.rowcount_override or 0,
            operation_type=statement.operation_type,
            last_inserted_id=execution_result.last_inserted_id,
            metadata=execution_result.special_data or dict(_DEFAULT_DML_METADATA),
            trusted_row_format=True,
        )

    def prepare_statement(
        self,
        statement: "Statement | QueryBuilder",
        parameters: "tuple[StatementParameters | StatementFilter, ...]" = (),
        *,
        statement_config: "StatementConfig | None" = None,
        kwargs: "dict[str, Any] | None" = None,
    ) -> "SQL":
        """Build SQL statement from various input types.

        Ensures dialect is set and preserves existing state when rebuilding SQL objects.

        Args:
            statement: SQL statement or QueryBuilder to prepare
            parameters: Parameters for the SQL statement
            statement_config: Optional statement configuration override.
            kwargs: Additional keyword arguments

        Returns:
            Prepared SQL statement
        """
        if statement_config is None:
            statement_config = self.statement_config
        use_default_cache = statement_config is self.statement_config and bool(
            getattr(self, "_stmt_cache_enabled", False)
        )

        if use_default_cache and isinstance(statement, str) and not kwargs:
            is_batch = len(parameters) == 1 and is_batch_parameters(parameters[0])
            if not is_batch:
                cached_sql = self._cache_holder.get_statement(statement)
                if cached_sql is not None and not any(is_statement_filter(p) for p in parameters):
                    return cached_sql.copy(parameters=parameters)

        kwargs = kwargs or {}
        filters, data_parameters = self._split_parameters(parameters)

        if isinstance(statement, SQL):
            pending_filters = statement.filters
            sql_statement = self._prepare_from_sql(statement, data_parameters, statement_config, kwargs)
            sql_statement, _ = sql_statement._take_pending_filters()
            filters = [*pending_filters, *filters]
        elif isinstance(statement, str):
            sql_statement = self._prepare_from_string(statement, data_parameters, statement_config, kwargs)
            if (
                use_default_cache
                and not filters
                and not kwargs
                and not sql_statement.is_many
                and self._stmt_cache_max_size > 0
            ):
                template = SQL(statement, statement_config=statement_config) if data_parameters else sql_statement
                self._cache_holder.set_statement(statement, template, max_size=self._stmt_cache_max_size)
        else:
            from sqlspec.builder._base import QueryBuilder

            if isinstance(statement, QueryBuilder):
                sql_statement = self._prepare_from_builder(statement, data_parameters, statement_config, kwargs)
            else:
                sql_statement = self._prepare_from_string(statement, data_parameters, statement_config, kwargs)

        if sql_statement._declared_parameters:
            _check_declared_parameters(sql_statement, statement_config.parameter_config.declared_json_coercer)
        return self._apply_filters(sql_statement, filters)

    def split_script_statements(
        self, script: str, statement_config: "StatementConfig", strip_trailing_semicolon: bool = False
    ) -> "list[str]":
        """Split a SQL script into individual statements.

        Uses a lexer-driven state machine to handle multi-statement scripts,
        including complex constructs like PL/SQL blocks, T-SQL batches, and nested blocks.

        Args:
            script: The SQL script to split
            statement_config: Statement configuration containing dialect information
            strip_trailing_semicolon: If True, remove trailing semicolons from statements

        Returns:
            A list of individual SQL statements
        """
        return [
            sql_script.strip()
            for sql_script in split_sql_script(
                script, dialect=str(statement_config.dialect), strip_trailing_terminator=strip_trailing_semicolon
            )
            if sql_script.strip()
        ]

    def prepare_driver_parameters(
        self,
        parameters: "StatementParameters | list[StatementParameters] | tuple[StatementParameters, ...]",
        statement_config: "StatementConfig",
        is_many: bool = False,
        prepared_statement: Any | None = None,
    ) -> "ConvertedParameters":
        """Prepare parameters for database driver consumption.

        Normalizes parameter structure and unwraps TypedParameter objects
        to their underlying values, which database drivers expect.

        Args:
            parameters: Parameters in any format (dict, list, tuple, scalar, TypedParameter)
            statement_config: Statement configuration for parameter style detection
            is_many: If True, handle as executemany parameter sequence
            prepared_statement: Optional prepared statement containing metadata for parameter processing

        Returns:
            Parameters with TypedParameter objects unwrapped to primitive values
        """
        if parameters is None and statement_config.parameter_config.needs_static_script_compilation:
            return None

        if not parameters:
            return []

        if is_many:
            if isinstance(parameters, list):
                type_coercion_map = statement_config.parameter_config.type_coercion_map
                fallback_items = type_coercion_fallbacks(type_coercion_map)
                needs_transform = False
                for param_set in parameters:
                    if isinstance(param_set, dict):
                        for value in param_set.values():
                            if parameter_value_needs_processing(value, type_coercion_map, fallback_items):
                                needs_transform = True
                                break
                    elif isinstance(param_set, (list, tuple)):
                        for value in param_set:
                            if parameter_value_needs_processing(value, type_coercion_map, fallback_items):
                                needs_transform = True
                                break
                    elif parameter_value_needs_processing(param_set, type_coercion_map, fallback_items):
                        needs_transform = True
                    if needs_transform:
                        break

                if not needs_transform:
                    return parameters

                formatted_many: list[Any] | None = None
                for idx, param_set in enumerate(parameters):
                    formatted = self._batch_parameters(param_set, statement_config)
                    if formatted_many is None:
                        if formatted is param_set:
                            continue
                        formatted_many = list(parameters[:idx])
                    formatted_many.append(formatted)
                if formatted_many is None:
                    return parameters
                return formatted_many
            return [self._batch_parameters(parameters, statement_config)]
        return self._driver_parameters(parameters, statement_config, prepared_statement=prepared_statement)

    @staticmethod
    def find_filter(
        filter_type: "type[FilterTypeT]",
        filters: "abc.Sequence[StatementFilter | StatementParameters] | abc.Sequence[StatementFilter]",
    ) -> "FilterTypeT | None":
        """Get the filter specified by filter type from the filters.

        Args:
            filter_type: The type of filter to find.
            filters: filter types to apply to the query

        Returns:
            The match filter instance or None
        """
        from sqlspec.core.filters import find_filter as _find_filter

        return _find_filter(filter_type, filters)

    def build_cached_select_result(
        self,
        sql: str,
        params: "tuple[Any, ...] | list[Any] | dict[str, Any]",
        cached: "CachedQuery",
        *,
        selected_data: "list[Any]",
        column_names: "list[str]",
        data_row_count: int,
        row_format: "RowFormat" = "dict",
        last_inserted_id: int | str | None = None,
        compiled_sql: str | None = None,
        column_types: "dict[str, str] | None" = None,
    ) -> "SQLResult":
        """Build a fast-path SELECT result with deferred statement materialization."""
        return SQLResult.create_cached_select(
            sql=sql,
            config=self.statement_config,
            cached_state=cached.processed_state,
            compiled_sql=cached.compiled_sql if compiled_sql is None else compiled_sql,
            params=params,
            data=selected_data,
            column_names=column_names,
            rows_affected=data_row_count,
            row_format=row_format,
            last_inserted_id=last_inserted_id,
            column_types=column_types,
        )

    @classmethod
    def _resolve_driver_class_flags(cls) -> "tuple[bool, bool, bool]":
        """Resolve class-invariant override flags once per concrete driver class.

        Returns:
            Tuple of ``(uses_default_execute, uses_default_prepare_params, uses_default_cache_hit)``.
        """
        return (
            False,
            getattr(cls, "prepare_driver_parameters", None) is CommonDriverAttributesMixin.prepare_driver_parameters,
            False,
        )

    def _register_open_stream(self, stream: StreamT) -> StreamT:
        """Track a returned row stream so session teardown can close it.

        Args:
            stream: Row stream returned to the caller.

        Returns:
            The same stream, unchanged.
        """
        open_streams = self._open_streams
        if open_streams is None:
            self._open_streams = [stream]
            return stream
        open_streams[:] = [open_stream for open_stream in open_streams if not open_stream._closed]
        open_streams.append(stream)
        return stream

    def _mark_closed(self) -> None:
        """Replace driver.connection with the closed sentinel, then invalidate open streams.

        The sentinel is installed first so a stream closing here sees that the session no longer owns its
        connection and leaves the released connection untouched.
        """
        self.connection = _CLOSED_CONNECTION
        open_streams = self._open_streams
        if open_streams is not None:
            self._open_streams = None
            for open_stream in open_streams:
                if isinstance(open_stream, SyncRowStream):
                    open_stream._close_for_session_exit(error=True)
                else:
                    open_stream._mark_session_closed()
        self._auto_begin_on_write = False
        self._stmt_cache_enabled = False
        self._transaction_depth = 0

    def _consume_statement_profile(self) -> "dict[str, Any] | None":
        """Take the profile produced by an execution callback and clear pending ownership."""
        profile = self._pending_statement_profile
        self._pending_statement_profile = None
        return profile

    def _format_wire_sql(self, sql: str) -> str:
        """Apply wire-level sqlcommenter formatting when enabled on statement_config."""
        if not self.statement_config.enable_sqlcommenter:
            return sql
        return format_wire_sqlcomment(sql, self.statement_config)

    def _statement_cache_size(self) -> int:
        """Return the configured statement-cache capacity."""
        return resolve_statement_cache_size(self.driver_features)

    def _refresh_statement_cache_state(self) -> None:
        runtime = self._observability
        self._has_active_observability = runtime is not None and not runtime.is_idle
        self._observability_generation = runtime.hook_generation if runtime is not None else -1
        self._stmt_cache_enabled = bool(
            self.connection is not _CLOSED_CONNECTION
            and self._stmt_cache_max_size > 0
            and self.statement_config.enable_caching
            and not self.statement_config._has_transformers
            and not self.statement_config._has_output_transformer
            and not self.statement_config._has_uncacheable_transformers
        )

    def _require_capability(self, capability_flag: str) -> None:
        """Check that a storage capability is enabled.

        Args:
            capability_flag: The capability flag to check.

        Raises:
            StorageCapabilityError: If the capability is not available.
        """
        capabilities = self.storage_capabilities()
        if capabilities.get(capability_flag, False):
            return
        from sqlspec.storage.pipeline import CAPABILITY_HINTS

        human_label = CAPABILITY_HINTS.get(capability_flag, capability_flag)
        remediation = "Check adapter supports this capability or stage artifacts via storage pipeline."
        msg = f"{human_label} is not available for this adapter"
        raise StorageCapabilityError(msg, capability=capability_flag, remediation=remediation)

    def _raise_storage_not_implemented(self, capability: str) -> NoReturn:
        """Raise NotImplementedError for storage operations.

        Args:
            capability: The capability that is not implemented.

        Raises:
            StorageCapabilityError: Always raised.
        """
        msg = f"{capability} is not implemented for this driver"
        remediation = "Override storage methods on the adapter to enable this capability."
        raise StorageCapabilityError(msg, capability=capability, remediation=remediation)

    def _get_processed_state_pool(self) -> "ObjectPool[ProcessedState]":
        return get_processed_state_pool()

    def _release_pooled_statement(self, statement: "SQL") -> None:
        if statement._pooled:
            get_sql_pool().release(statement)

    def _build_cached_statement(
        self,
        sql: str,
        _params: "tuple[Any, ...] | list[Any] | dict[str, Any]",
        cached: "CachedQuery",
        execution_parameters: "ConvertedParameters",
        *,
        params_are_simple: bool = False,
        compiled_sql: str | None = None,
    ) -> "SQL":
        if params_are_simple:
            prepared_parameters = execution_parameters
        else:
            prepared_parameters = self.prepare_driver_parameters(
                execution_parameters, self.statement_config, is_many=False
            )
        effective_compiled_sql = cached.compiled_sql if compiled_sql is None else compiled_sql
        cached_state = cached.processed_state
        direct_state = ProcessedState(
            compiled_sql=effective_compiled_sql,
            execution_parameters=prepared_parameters,
            parsed_expression=cached_state.parsed_expression,
            operation_type=cached_state.operation_type,
            input_named_parameters=cached_state.input_named_parameters,
            applied_wrap_types=cached_state.applied_wrap_types,
            filter_hash=cached_state.filter_hash,
            parameter_fingerprint=cached_state.parameter_fingerprint,
            parameter_casts=cached_state.parameter_casts,
            validation_errors=cached_state.validation_errors,
            parameter_profile=cached_state.parameter_profile,
            operation_profile=cached_state.operation_profile,
            is_many=False,
            expression_is_shared=True,
        )
        return SQL._create_cached_direct(sql, self.statement_config, direct_state, pooled=False)

    def _cached_many_statement(
        self,
        sql: str,
        cached: "CachedQuery",
        execution_parameters: "ConvertedParameters",
        *,
        compiled_sql: str | None = None,
    ) -> "SQL":
        effective_compiled_sql = cached.compiled_sql if compiled_sql is None else compiled_sql
        cached_state = cached.processed_state
        direct_state = ProcessedState(
            compiled_sql=effective_compiled_sql,
            execution_parameters=execution_parameters,
            parsed_expression=cached_state.parsed_expression,
            operation_type=cached_state.operation_type,
            input_named_parameters=cached_state.input_named_parameters,
            applied_wrap_types=cached_state.applied_wrap_types,
            filter_hash=cached_state.filter_hash,
            parameter_fingerprint=cached_state.parameter_fingerprint,
            parameter_casts=cached_state.parameter_casts,
            validation_errors=cached_state.validation_errors,
            parameter_profile=cached_state.parameter_profile,
            operation_profile=cached_state.operation_profile,
            is_many=True,
            expression_is_shared=True,
        )
        stmt = SQL._create_cached_direct(sql, self.statement_config, direct_state, pooled=False)
        stmt._is_many = True
        return stmt

    @staticmethod
    def _skip_leading_line_comments(sql: str, dialect: "str | None") -> str:
        """Drop leading dialect-specific line comments that the keyword scanner does not recognize."""
        marker = _LINE_COMMENT_MARKERS.get(dialect or "")
        if marker is None:
            return sql
        text = sql.lstrip()
        while text.startswith(marker):
            newline = text.find("\n")
            if newline < 0:
                return ""
            text = text[newline + 1 :].lstrip()
        return text

    @staticmethod
    def _many_parameters_already_prepared(
        parameters: "list[Any]", statement_config: "StatementConfig", applied_wrap_types: bool
    ) -> bool:
        """Return True when execute_many parameters were already coerced during compile()."""
        if statement_config.parameter_config.type_coercion_map:
            return True
        if applied_wrap_types:
            return False
        if not parameters:
            return True
        first = parameters[0]
        if isinstance(first, (tuple, list)):
            return not any(type(v) is TypedParameter for v in first)
        if isinstance(first, dict):
            return not any(type(v) is TypedParameter for v in first.values())
        return type(first) is not TypedParameter

    def _bound_script_statements(self, statement: "SQL") -> "list[SQL] | None":
        """Split a parameterized script into per-statement ``SQL`` objects.

        Statements whose leading keyword is DML or DQL bind the parameters they use through the
        normal execute path. Every other statement compiles in script mode and receives escaped
        literals. Each returned statement is already compiled.

        Args:
            statement: Script statement carrying the caller's parameters.

        Returns:
            One compiled ``SQL`` per script statement, or ``None`` when the script has no parameters.

        Raises:
            SQLSpecError: When a statement uses a parameter that was not supplied, mixes index and
                sequential placeholders, or the script receives positional values it never uses.
        """
        positional = list(statement.positional_parameters)
        named = statement.named_parameters
        if not positional and not named:
            return None
        config = self.statement_config
        dialect = str(config.dialect) if config.dialect else None
        bind_keywords = (
            _SCRIPT_BIND_KEYWORDS | _ORACLE_SCRIPT_BIND_KEYWORDS if dialect == "oracle" else _SCRIPT_BIND_KEYWORDS
        )
        validator = config.parameter_validator
        pieces = self.split_script_statements(statement.raw_sql, config, strip_trailing_semicolon=True)
        script_config = config._with_script_mode()  # pyright: ignore[reportPrivateUsage]
        statements: list[SQL] = []
        used_positional: set[int] = set()
        sequential_cursor = 0
        for index, piece in enumerate(pieces):
            infos = validator.extract_parameters(piece, dialect=dialect)
            if not infos:
                piece_statement = SQL(piece, statement_config=config)
                piece_statement.compile()
                statements.append(piece_statement)
                continue
            has_index = any(info.style in _SCRIPT_INDEX_STYLES for info in infos)
            if has_index and any(
                info.style not in _SCRIPT_INDEX_STYLES and info.style not in _SCRIPT_NAMED_STYLES for info in infos
            ):
                first_index = next(info for info in infos if info.style in _SCRIPT_INDEX_STYLES)
                raise SQLSpecError(ambiguous_index_message(first_index))
            piece_named: dict[str, Any] = {}
            piece_positional: list[Any] = []
            index_slots: dict[int, int] = {}
            rewrites: list[tuple[int, int, str]] = []
            for info in infos:
                if info.style in _SCRIPT_NAMED_STYLES:
                    name = cast("str", info.name)
                    if name not in named:
                        msg = f"Script statement {index + 1} uses parameter {name!r}, which was not supplied"
                        raise SQLSpecError(msg)
                    piece_named[name] = named[name]
                elif info.style in _SCRIPT_INDEX_STYLES:
                    source_index = int(cast("str", info.name)) - 1
                    if source_index < 0 or source_index >= len(positional):
                        msg = (
                            f"Script statement {index + 1} uses parameter {info.placeholder_text!r}, "
                            "which was not supplied"
                        )
                        raise SQLSpecError(msg)
                    used_positional.add(source_index)
                    slot = index_slots.get(source_index)
                    if slot is None:
                        slot = len(index_slots) + 1
                        index_slots[source_index] = slot
                        piece_positional.append(positional[source_index])
                    prefix = "$" if info.style is ParameterStyle.NUMERIC else ":"
                    rewrites.append((info.position, len(info.placeholder_text), f"{prefix}{slot}"))
                else:
                    if sequential_cursor >= len(positional):
                        msg = f"Script statement {index + 1} uses more positional parameters than were supplied"
                        raise SQLSpecError(msg)
                    used_positional.add(sequential_cursor)
                    piece_positional.append(positional[sequential_cursor])
                    sequential_cursor += 1
            for position, length, replacement in rewrites[::-1]:
                piece = piece[:position] + replacement + piece[position + length :]
            parsed_keyword = _split_leading_keyword(self._skip_leading_line_comments(piece, dialect))
            binds = parsed_keyword is not None and parsed_keyword[0] in bind_keywords
            piece_statement = SQL(
                piece, *piece_positional, statement_config=config if binds else script_config, **piece_named
            )
            piece_statement.compile()
            statements.append(piece_statement)
        if len(used_positional) < len(positional):
            msg = "Script received more parameters than its statements use"
            raise SQLSpecError(msg)
        return statements

    def _sub_statement(self, sql: str, execution_parameters: "ConvertedParameters") -> "SQL":
        direct_state = self._get_processed_state_pool().acquire()
        ProcessedState.__init__(direct_state, compiled_sql=sql, execution_parameters=execution_parameters)
        return SQL._create_cached_direct(sql, self.statement_config, direct_state)

    def _emit_script_statement_event(
        self,
        *,
        sql: str,
        parameters: Any,
        operation: "OperationType",
        rows_affected: int | None,
        duration_s: float,
        started_at: float | None,
        profile: "dict[str, Any] | None",
        script_ordinal: int,
        script_statement_count: int,
    ) -> None:
        """Emit a per-statement StatementEvent during multi-statement script execution."""
        runtime = self._observability
        if runtime is None or not runtime.has_statement_observers:
            return
        observed_sql = (
            redact_sql_literals(sql, dialect=self.observability_db_system)
            if runtime._redaction is not None and runtime._redaction.mask_parameters
            else sql
        )
        runtime.emit_statement_event(
            sql=observed_sql,
            parameters=parameters,
            driver=type(self).__name__,
            operation=operation,
            execution_mode=self.statement_config.execution_mode,
            is_many=False,
            is_script=True,
            rows_affected=rows_affected,
            duration_s=duration_s,
            storage_backend=None,
            started_at=started_at,
            profile=profile,
            script_ordinal=script_ordinal,
            script_statement_index=script_ordinal,
            script_statement_count=script_statement_count,
            db_system=self.observability_db_system,
        )

    def _execute_cached_statement(self, statement: "SQL") -> "SQLResult | Awaitable[SQLResult]":
        raise NotImplementedError

    def _execute_cached_many(
        self, sql: str, parameter_sets: Any, cached: "CachedQuery", compiled_sql: str
    ) -> "SQLResult | Awaitable[SQLResult]":
        raise NotImplementedError

    def _execute_cached_statement_observed(
        self, statement: "SQL", compiled_sql: str, execution_parameters: Any, operation: "OperationType"
    ) -> "SQLResult | Awaitable[SQLResult]":
        return self._execute_cached_statement(statement)

    def _execute_cache_hit(
        self, sql: str, params: "tuple[Any, ...] | list[Any] | dict[str, Any]", cached: "CachedQuery"
    ) -> "SQLResult | Awaitable[SQLResult]":
        """Execute pre-compiled query via ultra-fast path (no rebind needed).

        Default implementation falls back to building a direct SQL object and
        routing through _execute_cached_statement. Subclasses may override with adapter-specific
        implementations that bypass SQL object construction entirely.
        """
        prepared = self._build_cached_statement(
            sql,
            params,
            cached,
            params,
            params_are_simple=self._uses_default_prepare_params,
            compiled_sql=self._format_wire_sql(cached.compiled_sql),
        )
        return self._execute_cached_statement(prepared)

    def _set_cached_statement_executor(
        self,
        executor: "SyncCachedStatementExecutor | AsyncCachedStatementExecutor | None",
        state: Any,
        owner: "type[Any] | None",
    ) -> bool:
        """Install or clear the cached statement executor.

        A mismatched ``owner`` leaves the current executor and state unchanged.
        """
        if executor is None:
            self._cache_hit_executor = None
            self._cache_hit_state = None
            self._execute_many_hit_executor = None
            self._raw_select_executor = None
            return True
        if not callable(executor):
            msg = "Cached statement executor must be callable"
            raise TypeError(msg)
        if owner is not None:
            if not isinstance(owner, type) or not isinstance(self, owner):
                msg = f"Cached statement executor owner {owner!r} must be a class matching {type(self).__name__}"
                raise TypeError(msg)
            if not cache_hit_hooks_unchanged(type(self), owner):
                return False
        self._cache_hit_executor = executor
        self._cache_hit_state = state
        self._execute_many_hit_executor = None
        self._raw_select_executor = None
        return True

    def _execute_cache_hit_observed(
        self,
        sql: str,
        params: "tuple[Any, ...] | list[Any] | dict[str, Any]",
        cached: "CachedQuery",
        *,
        wire_sql: str | None = None,
    ) -> "SQLResult | Awaitable[SQLResult]":
        _ = wire_sql
        return self._execute_cache_hit(sql, params, cached)

    def _cache_statement(self, statement: "SQL") -> None:
        """Store statement in cache if eligible.

        All eligibility validation happens here (executed once per unique query).
        This keeps the hot lookup path (qc_prepare) minimal - just a flag check
        and cache lookup.

        Ineligible queries:
            - QC disabled or config mismatch
            - Scripts (multiple statements)
            - Execute-many with preserve_original_params_for_many enabled
            - Raw expressions (dynamic SQL)
            - Static script compilation (parameters embedded in SQL)
            - Filtered statements (dynamic WHERE clauses)
            - Unprocessed statements (no compiled metadata)
        """
        if not self._stmt_cache_enabled:
            return
        if statement.statement_config is not self.statement_config:
            return
        if statement.is_script:
            return
        if statement._raw_expression is not None:
            return
        if not statement.raw_sql:
            return
        param_config = statement.statement_config.parameter_config
        if param_config.needs_static_script_compilation:
            return
        is_many = statement.is_many
        if is_many and param_config.preserve_original_params_for_many:
            return
        if statement._filters:
            return
        if not statement.is_processed:
            return
        if param_config.ast_transformer is not None:
            return
        target_cache = self._execute_many_cache if is_many else self._stmt_cache
        cache_key = statement.raw_sql
        if target_cache.get(cache_key) is not None:
            return

        processed = cast("ProcessedState", statement.get_processed_state())
        if processed.parsed_expression is None or processed.operation_type in {"COMMAND", "UNKNOWN"}:
            return
        param_profile = processed.parameter_profile
        operation_profile = processed.operation_profile
        if not operation_profile.returns_rows and statement.returns_rows():
            operation_profile = OperationProfile(
                returns_rows=True,
                modifies_rows=operation_profile.modifies_rows,
                is_read_only=operation_profile.is_read_only,
            )
        clean_sql = (
            strip_sqlcomment(processed.compiled_sql)
            if self.statement_config.enable_sqlcommenter
            else processed.compiled_sql
        )
        cached_state = _clone_processed_state(processed, operation_profile, compiled_sql=clean_sql)
        stmt_config = self.statement_config
        cached = CachedQuery(
            compiled_sql=clean_sql,
            parameter_profile=param_profile,
            input_named_parameters=processed.input_named_parameters,
            applied_wrap_types=processed.applied_wrap_types,
            parameter_casts=cached_state.parameter_casts,
            operation_type=processed.operation_type,
            operation_profile=operation_profile,
            param_count=param_profile.total_count,
            processed_state=cached_state,
            simple_wire_fast_path=not stmt_config._has_output_transformer and not stmt_config.enable_sqlcommenter,
        )
        target_cache.set(cache_key, cached)

    def _should_force_select(self, statement: "SQL", cursor: object) -> bool:
        """Determine if a statement with unknown type should be treated as SELECT.

        Uses driver metadata (statement_type, description/schema) as a safety net when
        the compiler cannot classify the operation. This remains conservative by only
        triggering when the operation type is "COMMAND" (generic fallback).

        Args:
            statement: SQL statement being executed.
            cursor: Database cursor/job object that may expose metadata.

        Returns:
            True when cursor metadata indicates a row-returning operation despite a
            generic command operation type; otherwise False.
        """
        if statement.operation_type != "COMMAND":
            return False

        if has_statement_type(cursor) and isinstance(cursor.statement_type, str):
            statement_type = cursor.statement_type
        else:
            statement_type = None
        if isinstance(statement_type, str) and statement_type.upper() == "SELECT":
            return True

        if has_cursor_metadata(cursor):
            return bool(cursor.description)
        return False

    def _split_parameters(
        self, parameters: "tuple[StatementParameters | StatementFilter, ...]"
    ) -> "tuple[list[StatementFilter], list[StatementParameters]]":
        filters: list[StatementFilter] = []
        data_parameters: list[StatementParameters] = []
        for param in parameters:
            if is_statement_filter(param):
                filters.append(param)
            else:
                data_parameters.append(param)
        return filters, data_parameters

    def _prepare_from_builder(
        self,
        builder: "QueryBuilder",
        data_parameters: "list[StatementParameters]",
        statement_config: "StatementConfig",
        kwargs: "dict[str, Any]",
    ) -> "SQL":
        sql_statement = builder.to_statement(statement_config)
        if data_parameters or kwargs:
            return self._prepare_from_sql(sql_statement, data_parameters, statement_config, kwargs)
        return sql_statement

    def _prepare_from_sql(
        self,
        sql_statement: "SQL",
        data_parameters: "list[StatementParameters]",
        statement_config: "StatementConfig",
        kwargs: "dict[str, Any]",
    ) -> "SQL":
        declared = sql_statement.declared_parameters
        if data_parameters or kwargs:
            bound_named = sql_statement.named_parameters
            extra_mapping = data_parameters[0] if len(data_parameters) == 1 else None
            extra_is_mapping = extra_mapping is not None and (
                type(extra_mapping) is dict
                or (
                    type(extra_mapping) is not list
                    and type(extra_mapping) is not tuple
                    and isinstance(extra_mapping, Mapping)
                )
            )
            if bound_named and not sql_statement.positional_parameters and (not data_parameters or extra_is_mapping):
                merged_named = dict(bound_named)
                if extra_is_mapping:
                    merged_named.update(cast("Mapping[str, Any]", extra_mapping))
                return _build_sql_from_statement_seed(
                    sql_statement, (merged_named,), statement_config, declared_parameters=declared, kwargs=kwargs
                )
            merged_parameters = (
                (*sql_statement.positional_parameters, *tuple(data_parameters))
                if data_parameters
                else tuple(sql_statement.positional_parameters)
            )
            merged = _build_sql_from_statement_seed(
                sql_statement, merged_parameters, statement_config, declared_parameters=declared, kwargs=kwargs
            )
            merged._named_parameters.update({
                key: value for key, value in bound_named.items() if key not in merged._named_parameters
            })
            return merged

        needs_rebuild = False
        if statement_config.dialect and (
            not sql_statement.statement_config.dialect
            or sql_statement.statement_config.dialect != statement_config.dialect
        ):
            needs_rebuild = True

        if (
            sql_statement.statement_config.parameter_config.default_execution_parameter_style
            != statement_config.parameter_config.default_execution_parameter_style
        ):
            needs_rebuild = True

        if needs_rebuild:
            if sql_statement.is_many and sql_statement.parameters:
                return _build_sql_from_statement_seed(
                    sql_statement,
                    (sql_statement.parameters,),
                    statement_config,
                    is_many=True,
                    declared_parameters=declared,
                )
            rebuilt = _build_sql_from_statement_seed(
                sql_statement,
                tuple(sql_statement.positional_parameters),
                statement_config,
                declared_parameters=declared,
            )
            rebuilt._named_parameters.update(sql_statement.named_parameters)
            return rebuilt
        if declared:
            return sql_statement.copy()
        return sql_statement

    def _prepare_from_string(
        self,
        statement: "Statement",
        data_parameters: "list[StatementParameters]",
        statement_config: "StatementConfig",
        kwargs: "dict[str, Any]",
    ) -> "SQL":
        return SQL(statement, *tuple(data_parameters), statement_config=statement_config, **kwargs)

    def _apply_filters(self, sql_statement: "SQL", filters: "list[StatementFilter]") -> "SQL":
        if not filters:
            return sql_statement
        if isinstance(sql_statement, SQL):
            return sql_statement._apply_filters(filters)
        for filter_obj in filters:
            sql_statement = filter_obj.append_to_statement(sql_statement)
        return sql_statement

    def _batch_parameters(
        self, parameters: "StatementParameters", statement_config: "StatementConfig"
    ) -> "ConvertedParameters":
        """Prepare a single parameter set for execute_many operations.

        Handles parameter sets without converting the structure to array format,
        applying type coercion to individual values while preserving structure.

        Args:
            parameters: Single parameter set (tuple, list, or dict)
            statement_config: Statement configuration for parameter style detection

        Returns:
            Processed parameter set with individual values coerced but structure preserved
        """
        if not parameters:
            return []

        type_coercion_map = statement_config.parameter_config.type_coercion_map
        fallback_items = type_coercion_fallbacks(type_coercion_map)

        if not isinstance(parameters, (dict, list, tuple)):
            return [apply_type_coercion(parameters, type_coercion_map, fallback_items)]

        if isinstance(parameters, dict):
            result_mapping: dict[str, Any] | None = None
            for key, value in parameters.items():
                coerced_value = apply_type_coercion(value, type_coercion_map, fallback_items)
                if result_mapping is None:
                    if coerced_value is value:
                        continue
                    result_mapping = dict(parameters)
                result_mapping[key] = coerced_value
            if result_mapping is None:
                return parameters
            return result_mapping

        updated_params: list[Any] | None = None
        for idx, value in enumerate(parameters):
            coerced_value = apply_type_coercion(value, type_coercion_map, fallback_items)
            if updated_params is None:
                if coerced_value is value:
                    continue
                updated_params = list(parameters[:idx])
            updated_params.append(coerced_value)

        if updated_params is None:
            return parameters
        return tuple(updated_params) if isinstance(parameters, tuple) else updated_params

    def _driver_parameters(
        self,
        parameters: "StatementParameters",
        statement_config: "StatementConfig",
        *,
        prepared_statement: Any | None = None,
    ) -> "ConvertedParameters":
        """Prepare a single parameter set for database driver consumption.

        Args:
            parameters: Single parameter set in any format
            statement_config: Statement configuration for parameter style detection
            prepared_statement: Optional prepared statement containing parameter metadata

        Returns:
            Processed parameter set with TypedParameter objects unwrapped and type coercion applied
        """
        if not parameters:
            return []

        type_coercion_map = statement_config.parameter_config.type_coercion_map
        fallback_items = type_coercion_fallbacks(type_coercion_map)

        if not isinstance(parameters, (dict, list, tuple)):
            return [_coerce_driver_value(parameters, type_coercion_map, fallback_items)]

        if isinstance(parameters, dict):
            processed_state = (
                prepared_statement._processed_state
                if isinstance(prepared_statement, SQL)
                and isinstance(prepared_statement._processed_state, ProcessedState)
                else None
            )
            if (
                processed_state is not None
                and processed_state.parameter_profile is not None
                and processed_state.parameter_profile.is_positional_only
            ):
                aligned_values = _align_positional_mapping(parameters, processed_state.parameter_profile)
                return [_coerce_driver_value(value, type_coercion_map, fallback_items) for value in aligned_values]

            param_config = statement_config.parameter_config
            if param_config._supports_named_execution and not (
                param_config._positional_default_execution and _has_only_positional_keys(parameters)
            ):
                return _lazy_copy_coerce_dict(parameters, type_coercion_map, fallback_items)
            if (
                param_config.default_parameter_style in _POSITIONAL_DRIVER_STYLES
                or param_config._positional_default_execution
            ):
                sorted_items = sorted(parameters.items(), key=_parameter_sort_key)
                return [_coerce_driver_value(value, type_coercion_map, fallback_items) for _, value in sorted_items]

            return _lazy_copy_coerce_dict(parameters, type_coercion_map, fallback_items)

        updated_params: list[Any] | None = None
        for idx, value in enumerate(parameters):
            coerced_value = _coerce_driver_value(value, type_coercion_map, fallback_items)
            if updated_params is None:
                if coerced_value is value:
                    continue
                updated_params = list(parameters[:idx])
            updated_params.append(coerced_value)

        if updated_params is None:
            if isinstance(parameters, tuple) and statement_config.parameter_config.preserve_parameter_format:
                return parameters
            return list(parameters) if isinstance(parameters, tuple) else parameters

        if statement_config.parameter_config.preserve_parameter_format and isinstance(parameters, tuple):
            return tuple(updated_params)
        return updated_params

    def _compiled_sql(
        self, statement: "SQL", statement_config: "StatementConfig", flatten_single_parameters: bool = False
    ) -> "tuple[str, object]":
        """Get compiled SQL with parameter style conversion and caching.

        Compiles the SQL statement and applies parameter style conversion.
        Results are cached when caching is enabled.

        Args:
            statement: SQL statement to compile
            statement_config: Statement configuration including parameter config and dialect
            flatten_single_parameters: If True, flatten single-element lists for scalar parameters

        Returns:
            Tuple of (compiled_sql, parameters)
        """
        compiled_statement, prepared_parameters = self._compiled_statement(
            statement, statement_config, flatten_single_parameters=flatten_single_parameters
        )
        return compiled_statement.compiled_sql, prepared_parameters

    def _compiled_statement(
        self, statement: "SQL", statement_config: "StatementConfig", flatten_single_parameters: bool = False
    ) -> "tuple[CachedStatement, object]":
        """Compile SQL and return cached statement metadata plus prepared parameters.

        FAST PATH: If the statement is already processed (compiled), we reuse
        its ProcessedState directly. This eliminates redundant compilation when
        dispatch_statement_execution() has already triggered compile().
        """
        if statement.is_processed:
            if statement._compiled_from_cache:
                compiled_sql, execution_parameters = statement.compile()
                processed = statement.get_processed_state()
            else:
                processed = statement.get_processed_state()
                if statement._is_cache_direct:
                    prepared_parameters: Any = processed.execution_parameters
                    cached_statement = CachedStatement(
                        compiled_sql=processed.compiled_sql,
                        parameters=prepared_parameters,
                        expression=processed.parsed_expression,
                        input_named_parameters=processed.input_named_parameters,
                        parameter_profile=processed.parameter_profile,
                        applied_wrap_types=processed.applied_wrap_types,
                    )
                    return cached_statement, prepared_parameters
                compiled_sql = processed.compiled_sql
                execution_parameters = processed.execution_parameters

            if (
                statement.is_many
                and isinstance(execution_parameters, list)
                and self._uses_default_prepare_params
                and self._many_parameters_already_prepared(
                    execution_parameters, statement_config, processed.applied_wrap_types
                )
            ):
                prepared_parameters = execution_parameters
            else:
                prepared_parameters = self.prepare_driver_parameters(
                    execution_parameters, statement_config, is_many=statement.is_many, prepared_statement=statement
                )
            cached_statement = CachedStatement(
                compiled_sql=compiled_sql,
                parameters=cast("tuple[Any, ...] | list[Any] | dict[str, Any] | None", prepared_parameters),
                expression=processed.parsed_expression,
                input_named_parameters=processed.input_named_parameters,
                parameter_profile=processed.parameter_profile,
                applied_wrap_types=processed.applied_wrap_types,
            )
            self._cache_statement(statement)
            return cached_statement, prepared_parameters

        params = statement.parameters
        if params is not None and not isinstance(params, (list, tuple, dict)):
            try:
                materialized = list(params)
                statement = statement.copy(parameters=materialized)
            except TypeError:
                pass

        cache_config = get_cache_config()
        dialect_key = str(statement.dialect) if statement.dialect else None
        cache_key = None
        cache = None
        if (
            cache_config.compiled_cache_enabled
            and statement_config.enable_caching
            and not statement_config._has_transformers
            and not statement_config._has_output_transformer
            and not statement_config._has_uncacheable_transformers
        ):
            cache_key = self._compile_cache_key(statement, statement_config, flatten_single_parameters)
            cache = get_cache()
            cached_result = cache.get_statement(cache_key, dialect_key)
            if cached_result is not None and not isinstance(cached_result, CachedStatement):
                cached_result = None
            if cached_result is not None:
                expected_guard = (
                    statement.raw_sql,
                    statement.is_many,
                    statement.is_script,
                    flatten_single_parameters,
                    statement_config,
                )
                if cached_result._source_guard is not None and cached_result._source_guard != expected_guard:
                    cached_result = None
            if cached_result is not None:
                parameter_profile = cached_result.parameter_profile
                if parameter_profile is not None:
                    rebound_input = (
                        _normalize_cached_parameters(
                            statement.parameters,
                            parameter_profile,
                            input_named_parameters=cached_result.input_named_parameters,
                            is_many=statement.is_many,
                        )
                        if parameter_profile.is_positional_only
                        else statement.parameters
                    )
                    prepared_parameters = self._cache_holder.rebind_processor.transform_cached_parameters(
                        rebound_input,
                        parameter_profile,
                        statement_config.parameter_config,
                        input_named_parameters=cached_result.input_named_parameters,
                        is_many=statement.is_many,
                        apply_wrap_types=cached_result.applied_wrap_types,
                    )
                else:
                    prepared_parameters = self.prepare_driver_parameters(
                        statement.parameters, statement_config, is_many=statement.is_many, prepared_statement=statement
                    )
                wire_sql = (
                    format_wire_sqlcomment(cached_result.compiled_sql, statement_config)
                    if statement_config.enable_sqlcommenter
                    else cached_result.compiled_sql
                )
                updated_cached = CachedStatement(
                    compiled_sql=wire_sql,
                    parameters=cast("tuple[Any, ...] | list[Any] | dict[str, Any] | None", prepared_parameters),
                    expression=cached_result.expression,
                    input_named_parameters=cached_result.input_named_parameters,
                    parameter_profile=parameter_profile,
                    applied_wrap_types=cached_result.applied_wrap_types,
                )
                return updated_cached, prepared_parameters

        compiled_sql, execution_parameters = statement.compile()
        processed = statement.get_processed_state()

        if (
            statement.is_many
            and isinstance(execution_parameters, list)
            and self._uses_default_prepare_params
            and self._many_parameters_already_prepared(
                execution_parameters, statement_config, processed.applied_wrap_types
            )
        ):
            prepared_parameters = execution_parameters
        else:
            prepared_parameters = self.prepare_driver_parameters(
                execution_parameters, statement_config, is_many=statement.is_many, prepared_statement=statement
            )

        cached_parameters = tuple(prepared_parameters) if isinstance(prepared_parameters, list) else prepared_parameters
        stored_sql = strip_sqlcomment(compiled_sql) if statement_config.enable_sqlcommenter else compiled_sql
        cached_statement = CachedStatement(
            compiled_sql=compiled_sql,
            parameters=cast("tuple[Any, ...] | list[Any] | dict[str, Any] | None", cached_parameters),
            expression=statement._get_shared_expression(),
            input_named_parameters=processed.input_named_parameters,
            parameter_profile=processed.parameter_profile,
            applied_wrap_types=processed.applied_wrap_types,
        )

        if cache_key is not None and cache is not None:
            source_guard = (
                statement.raw_sql,
                statement.is_many,
                statement.is_script,
                flatten_single_parameters,
                statement_config,
            )
            stored_statement = CachedStatement(
                compiled_sql=stored_sql,
                parameters=None,
                expression=cached_statement.expression,
                input_named_parameters=cached_statement.input_named_parameters,
                parameter_profile=cached_statement.parameter_profile,
                applied_wrap_types=cached_statement.applied_wrap_types,
                _source_guard=source_guard,
            )
            cache.put_statement(cache_key, stored_statement, dialect_key)

        self._cache_statement(statement)
        return cached_statement, prepared_parameters

    def _compile_cache_key(self, statement: "SQL", config: "StatementConfig", flatten_single_parameters: bool) -> str:
        """Generate cache key that includes all compilation context.

        Creates a deterministic cache key that includes all factors that affect SQL compilation,
        preventing cache contamination between different compilation contexts.
        """
        statement_transformers = (
            tuple(_callable_cache_key(transformer) for transformer in config.statement_transformers)
            if config.statement_transformers
            else ()
        )
        context_hash = hash((
            hash(config.parameter_config),
            config.dialect,
            statement.is_script,
            statement.is_many,
            flatten_single_parameters,
            _callable_cache_key(config.output_transformer),
            statement_transformers,
            _callable_cache_key(config.parameter_config.output_transformer),
            _callable_cache_key(config.parameter_config.ast_transformer),
            bool(config.parameter_config.needs_static_script_compilation),
        ))

        params = statement.parameters

        if params is None or (isinstance(params, (list, tuple, dict)) and not params):
            return f"compiled:{hash(statement.raw_sql)}:{context_hash}"

        if config.parameter_config.needs_static_script_compilation:
            params_fingerprint = value_fingerprint(params)
        else:
            params_fingerprint = structural_fingerprint(params)
        base_hash = hash((statement.raw_sql, params_fingerprint, statement.is_many, statement.is_script))
        return f"compiled:{base_hash}:{context_hash}"

    def _count_query(self, original_sql: "SQL") -> "SQL":
        """Create a COUNT query from the original SQL statement.

        Transforms the original SELECT statement to count total rows while preserving
        WHERE, HAVING, and GROUP BY clauses but removing ORDER BY, LIMIT, OFFSET, and FETCH.
        Copies any existing ``WITH`` clause (sqlglot stores it under ``with_``).
        When GROUP BY, HAVING, DISTINCT, QUALIFY, LATERALs, window/aggregate
        projections, or a WITH clause exist, wraps the payload in a subquery before counting.
        """
        cache_key = _rewrite_cache_key("count", original_sql)
        rewritten = _load_rewritten_sql(cache_key, original_sql)
        if rewritten is None:
            rewritten = self._build_count_query(original_sql)
            _store_rewritten_sql(cache_key, rewritten)
        return rewritten

    def _build_count_query(self, original_sql: "SQL") -> "SQL":
        if not original_sql.expression:
            original_sql.compile()

        if not original_sql.expression:
            msg = "Cannot create COUNT query from empty SQL expression"
            raise ImproperConfigurationError(msg)

        expr = original_sql.expression
        if (
            original_sql._raw_expression is None
            and original_sql.named_parameters
            and original_sql.raw_sql
            and not _has_named_placeholder(expr)
            and _needs_pre_lowered_count_expression(original_sql, expr)
        ):
            pre_lowered = original_sql._parse_raw_sql_expression(original_sql.raw_sql)
            if pre_lowered is not None:
                expr = pre_lowered
        cte: exp.Expr | None = None
        if isinstance(expr, exp.Expression):
            cte = expr.args.get("with_")
            if cte is not None:
                expr = expr.copy()
                expr.set("with_", None)

        positional_only = not _has_named_input_parameters(original_sql)
        cte_placeholders = (
            _count_anonymous_placeholders(cte, count_named_as_positional=positional_only) if cte is not None else 0
        )

        if isinstance(expr, exp.Select):
            from_clause = expr.args.get("from_")
            if from_clause is None:
                msg = (
                    "Cannot create COUNT query: SELECT statement missing FROM clause. "
                    "COUNT queries require a FROM clause to determine which table to count rows from."
                )
                raise ImproperConfigurationError(msg)

            has_group = bool(expr.args.get("group"))
            has_joins = bool(expr.args.get("joins"))
            has_distinct = bool(expr.args.get("distinct"))
            has_qualify = bool(expr.args.get("qualify"))
            has_laterals = bool(expr.args.get("laterals"))
            has_having = bool(expr.args.get("having"))
            has_agg_or_window = any(
                isinstance(node, (exp.AggFunc, exp.Window))
                for select_expr in expr.expressions
                for node in select_expr.walk()
            )
            needs_subquery = (
                has_group
                or cte is not None
                or has_distinct
                or has_qualify
                or has_laterals
                or has_having
                or has_agg_or_window
            )
            limit_clause = expr.args.get("limit")
            has_leading_top = _has_leading_top_limit(expr, original_sql)
            top_placeholders = (
                _count_anonymous_placeholders(limit_clause, count_named_as_positional=positional_only)
                if has_leading_top
                else 0
            )
            select_stripped = (
                0
                if needs_subquery
                else sum(
                    _count_anonymous_placeholders(select_expr, count_named_as_positional=positional_only)
                    for select_expr in expr.expressions
                )
            )
            leading_stripped = top_placeholders + select_stripped
            trailing_clauses = (
                ("order", "offset", "fetch") if has_leading_top else ("order", "limit", "offset", "fetch")
            )
            trailing_stripped = sum(
                _count_anonymous_placeholders(expr.args.get(clause), count_named_as_positional=positional_only)
                for clause in trailing_clauses
            )
            pagination_params = _pagination_names(original_sql, include_select_expressions=not needs_subquery)
            if needs_subquery:
                subquery_expr = expr.copy()
                subquery_expr.set("order", None)
                subquery_expr.set("limit", None)
                subquery_expr.set("offset", None)
                subquery_expr.set("fetch", None)
                subquery_expr.set("locks", None)
                subquery = subquery_expr.subquery(alias="grouped_data", copy=False)
                count_expr = exp.select(exp.Count(this=exp.Star()), copy=False).from_(subquery, copy=False)
            else:
                count_expr = exp.select(exp.Count(this=exp.Star()), copy=False)
                count_expr.set("from_", from_clause.copy())
                if has_joins:
                    count_expr.set("joins", [join.copy() for join in expr.args["joins"]])
                if expr.args.get("where"):
                    count_expr = count_expr.where(cast("exp.Expression", expr.args.get("where")).copy(), copy=False)

            if cte is not None:
                count_expr.set("with_", cte.copy())
            return _build_rewritten_sql(
                count_expr,
                original_sql,
                pagination_params=pagination_params,
                leading_stripped=leading_stripped,
                trailing_stripped=trailing_stripped,
                leading_offset=cte_placeholders if cte_placeholders and leading_stripped else 0,
            )

        leading_stripped = 0
        trailing_stripped = sum(
            _count_anonymous_placeholders(expr.args.get(clause), count_named_as_positional=positional_only)
            for clause in ("order", "limit", "offset", "fetch")
        )
        pagination_params = _pagination_names(original_sql, include_select_expressions=False)
        count_source = cast("exp.Query", expr.copy())
        count_source.set("order", None)
        count_source.set("limit", None)
        count_source.set("offset", None)
        count_source.set("fetch", None)
        count_source.set("locks", None)
        subquery = count_source.subquery(alias="total_query", copy=False)
        count_expr = exp.select(exp.Count(this=exp.Star()), copy=False).from_(subquery, copy=False)
        if cte is not None:
            count_expr.set("with_", cte.copy())
        return _build_rewritten_sql(
            count_expr,
            original_sql,
            pagination_params=pagination_params,
            leading_stripped=leading_stripped,
            trailing_stripped=trailing_stripped,
        )

    def _with_total_count(self, original_sql: "SQL", alias: str = "_total_count") -> "SQL":
        """Add a COUNT(*) OVER() column to the SELECT statement for inline total counts.

        This method modifies the SELECT to include a window function that returns
        the total count of rows matching the WHERE clause, before LIMIT/OFFSET is applied.
        Useful for pagination where both data and total count are needed in a single query.

        Args:
            original_sql: The original SQL statement (must be a SELECT).
            alias: Column alias for the count (default "_total_count").

        Returns:
            New SQL object with the COUNT(*) OVER() column added.

        Raises:
            ImproperConfigurationError: If the SQL is not a SELECT statement.
        """
        cache_key = _rewrite_cache_key(f"window:{alias}", original_sql)
        rewritten = _load_rewritten_sql(cache_key, original_sql)
        if rewritten is None:
            rewritten = self._build_window_total(original_sql, alias)
            _store_rewritten_sql(cache_key, rewritten)
        return rewritten

    def _build_window_total(self, original_sql: "SQL", alias: str) -> "SQL":
        if not original_sql.expression:
            original_sql.compile()

        if not original_sql.expression:
            msg = "Cannot add COUNT OVER to empty SQL expression"
            raise ImproperConfigurationError(msg)

        expr = original_sql.expression
        if isinstance(expr, exp.SetOperation):
            cte = expr.args.get("with_")
            expr_copy = expr.copy()
            if cte:
                expr_copy.set("with_", None)
            page_clauses = {clause: expr_copy.args.get(clause) for clause in ("order", "limit", "offset", "fetch")}
            for clause in page_clauses:
                expr_copy.set(clause, None)
            subquery = expr_copy.subquery(alias="__set_op_subq", copy=False)
            modified_expr = exp.select(exp.Column(this=exp.Star()), copy=False).from_(subquery, copy=False)
            count_window = exp.Window(this=exp.Count(this=exp.Star()))
            aliased_count = exp.alias_(count_window, alias, copy=False)
            modified_expr = modified_expr.select(aliased_count, copy=False)
            for clause, node in page_clauses.items():
                if node is not None:
                    modified_expr.set(clause, node)
            if cte:
                modified_expr.set("with_", cte.copy())
        elif isinstance(expr, exp.Select):
            modified_expr = expr.copy()
            count_window = exp.Window(this=exp.Count(this=exp.Star()))
            aliased_count = exp.alias_(count_window, alias, copy=False)
            modified_expr = modified_expr.select(aliased_count, copy=False)
        else:
            msg = "COUNT(*) OVER() can only be added to SELECT or set operation statements"
            raise ImproperConfigurationError(msg)

        return _build_rewritten_sql(
            modified_expr, original_sql, pagination_params=set(), leading_stripped=0, trailing_stripped=0
        )

    @staticmethod
    def _window_total_is_exact(statement: "SQL") -> bool:
        """Report whether ``COUNT(*) OVER ()`` counts the rows the statement returns.

        The window is evaluated before ``DISTINCT`` and ``QUALIFY`` discard rows, so those
        statements need the separate count query.
        """
        expression = statement._get_shared_expression()
        if expression is None:
            expression = statement.expression
        if expression is None and statement.raw_sql:
            expression = statement._parse_raw_sql_expression(statement.raw_sql)
        return not (
            isinstance(expression, exp.Select) and (expression.args.get("distinct") or expression.args.get("qualify"))
        )

    def _extract_total_from_rows(self, rows: "list[Any]") -> "tuple[list[dict[str, Any]], int]":
        """Extract window-count totals and remove the synthetic total column from rows."""
        if not rows:
            return ([], 0)

        first = rows[0]
        if type(first) is dict:
            key = "_total_count" if "_total_count" in first else ("_TOTAL_COUNT" if "_TOTAL_COUNT" in first else None)
            if key is not None:
                all_dicts = True
                for row in rows:
                    if type(row) is not dict:
                        all_dicts = False
                        break
                if all_dicts:
                    alt_key = "_TOTAL_COUNT" if key == "_total_count" else "_total_count"
                    total = 0
                    total_found = False
                    for row in rows:
                        val = row.pop(key, None)
                        if val is None:
                            val = row.pop(alt_key, None)
                        else:
                            row.pop(alt_key, None)
                        if not total_found and val is not None:
                            total = int(val)
                            total_found = True
                    return (rows, total)

        clean_rows: list[dict[str, Any]] = []
        total = 0
        total_found = False
        for row in rows:
            if is_dict_row(row):
                row_dict: dict[str, Any] = row
            elif is_mapping_like(row):
                row_dict = dict(row)
            elif has_asdict_method(row):
                row_dict = row._asdict()
            else:
                clean_rows.append({})
                continue
            if not total_found:
                total_val = row_dict.get("_total_count")
                if total_val is None:
                    total_val = row_dict.get("_TOTAL_COUNT")
                if total_val is not None:
                    total = int(total_val)
                    total_found = True
            clean_rows.append({k: v for k, v in row_dict.items() if k not in {"_total_count", "_TOTAL_COUNT"}})
        return (clean_rows, total)

    def _coerce_arrow_table(self, source: "ArrowResult | Any") -> "ArrowTable":
        """Coerce various sources to a PyArrow Table."""
        return coerce_arrow_table(source)

    @staticmethod
    def _coerce_arrow_batches(
        source: "ArrowResult | Any", *, batch_size: int = 65_536
    ) -> "tuple[list[str], abc.Iterator[ArrowRecordBatch]]":
        """Coerce an Arrow source into column names and a lazy RecordBatch iterator."""
        return coerce_arrow_batches(source, batch_size=batch_size)

    @staticmethod
    def _arrow_batch_to_rows(batch: "ArrowRecordBatch", columns: "list[str] | None" = None) -> "list[tuple[Any, ...]]":
        """Convert a single Arrow RecordBatch into row tuples."""
        return arrow_batch_to_rows(batch, columns)

    @staticmethod
    def _arrow_table_to_rows(
        table: "ArrowTable", columns: "list[str] | None" = None
    ) -> "tuple[list[str], list[tuple[Any, ...]]]":
        """Convert Arrow table to column names and row tuples."""
        return arrow_table_to_rows(table, columns)

    @staticmethod
    def _arrow_rows_need_preparation(table: "ArrowTable | ArrowRecordBatch") -> bool:
        """Return whether Arrow rows may contain nested values needing preparation."""
        return arrow_table_needs_parameter_preparation(table)

    def _prepare_records_for_arrow(
        self, records: "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]"
    ) -> "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]":
        """Prepare records before Arrow schema inference."""
        return records

    @staticmethod
    def _ingest_telemetry(table: "ArrowTable", *, format_label: str = "arrow") -> "StorageTelemetry":
        """Build telemetry dict from Arrow table statistics."""
        return build_ingest_telemetry(table, format_label=format_label)

    @staticmethod
    def _ingest_telemetry_from_batches(
        rows_processed: int,
        bytes_processed: int,
        *,
        duration_s: float | None = None,
        format_label: str = "arrow",
        read_duration_s: float | None = None,
        encode_duration_s: float | None = None,
        write_duration_s: float | None = None,
        commit_duration_s: float | None = None,
        shards_processed: int | None = None,
        shards_skipped: int | None = None,
        wal_bytes: int | None = None,
    ) -> "StorageTelemetry":
        """Build telemetry dict from accumulated batch metrics."""
        from sqlspec.storage.pipeline import ingest_telemetry_from_batches

        return ingest_telemetry_from_batches(
            rows_processed,
            bytes_processed,
            duration_s=duration_s,
            format_label=format_label,
            read_duration_s=read_duration_s,
            encode_duration_s=encode_duration_s,
            write_duration_s=write_duration_s,
            commit_duration_s=commit_duration_s,
            shards_processed=shards_processed,
            shards_skipped=shards_skipped,
            wal_bytes=wal_bytes,
        )

    @staticmethod
    def _records_to_arrow_table(
        records: "abc.Sequence[abc.Mapping[str, Any]] | abc.Sequence[abc.Sequence[Any]]", columns: "list[str] | None"
    ) -> "ArrowTable":
        """Normalize dict or positional records into a PyArrow table for ingest."""
        return records_to_arrow_table(records, columns)

    def _attach_partition_telemetry(
        self, telemetry: "StorageTelemetry", partitioner: "dict[str, object] | None"
    ) -> None:
        """Attach partitioner info to telemetry dict."""
        from sqlspec.storage.pipeline import attach_partition_telemetry

        attach_partition_telemetry(telemetry, partitioner)

    def _storage_job(
        self, produced: "StorageTelemetry", provided: "StorageTelemetry | None" = None, *, status: str = "completed"
    ) -> "StorageBridgeJob":
        """Create a StorageBridgeJob from telemetry data."""
        from sqlspec.storage.pipeline import create_storage_job

        return create_storage_job(produced, provided, status=status)

    def _requires_regular_stage_table(self) -> bool:
        """Return whether staged loads through ``load_from_arrow`` need a regular stage table.

        Returns:
            False. ``load_from_arrow`` reaches a session TEMP table by its unqualified name.
        """
        return False

    def _execute_staged_load_sync(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        raw_loader: "abc.Callable[..., StorageBridgeJob]",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "abc.Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "abc.Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "abc.Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Execute a staged or index-free bulk load synchronously."""
        from sqlspec.storage._ingest import execute_staged_load_sync

        return execute_staged_load_sync(
            self,
            table,
            source,
            raw_loader=raw_loader,
            partitioner=partitioner,
            overwrite=overwrite,
            telemetry=telemetry,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            type_casts=type_casts,
        )

    async def _execute_staged_load_async(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        raw_loader: "abc.Callable[..., Any]",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "abc.Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "abc.Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "abc.Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Execute a staged or index-free bulk load asynchronously."""
        from sqlspec.storage._ingest import execute_staged_load_async

        return await execute_staged_load_async(
            self,
            table,
            source,
            raw_loader=raw_loader,
            partitioner=partitioner,
            overwrite=overwrite,
            telemetry=telemetry,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            type_casts=type_casts,
        )

    @staticmethod
    def _raw_row_to_dict(row: Any, column_names: "list[str]", row_format: "RowFormat") -> "dict[str, Any]":
        """Materialize a single raw row into a dict without allocating a row list."""
        if row_format == "dict":
            return cast("dict[str, Any]", row)
        if row_format == "tuple":
            col_count = len(column_names) if column_names else 0
            if col_count == 0 or not column_names:
                return {}
            if col_count == 1:
                return {column_names[0]: row[0]}
            if col_count == _TWO_COLUMN_THRESHOLD:
                return {column_names[0]: row[0], column_names[1]: row[1]}
            if col_count == _THREE_COLUMN_THRESHOLD:
                return {column_names[0]: row[0], column_names[1]: row[1], column_names[2]: row[2]}
            if col_count == _FOUR_COLUMN_THRESHOLD:
                return {
                    column_names[0]: row[0],
                    column_names[1]: row[1],
                    column_names[2]: row[2],
                    column_names[3]: row[3],
                }
            if col_count == _FIVE_COLUMN_THRESHOLD:
                return {
                    column_names[0]: row[0],
                    column_names[1]: row[1],
                    column_names[2]: row[2],
                    column_names[3]: row[3],
                    column_names[4]: row[4],
                }
            return dict(zip(column_names, row, strict=False))
        return dict(row)

    def _hydrate_raw_rows(
        self, data: "list[Any]", column_names: "list[str]", row_format: "RowFormat", schema_type: "type[SchemaT] | None"
    ) -> "list[SchemaT] | list[dict[str, Any]]":
        """Materialize raw rows directly into target schemas when eligible."""
        if schema_type is None:
            return self._extract_raw_rows(data, column_names, row_format)
        if row_format == "tuple" and column_names:
            hydrated = try_hydrate_tuple_rows(data, column_names, schema_type)
            if hydrated is not None:
                return cast("list[SchemaT]", hydrated)
        return self.to_schema(self._extract_raw_rows(data, column_names, row_format), schema_type=schema_type)

    def _hydrate_raw_one(
        self, data: "list[Any]", column_names: "list[str]", row_format: "RowFormat", schema_type: "type[SchemaT] | None"
    ) -> "SchemaT | dict[str, Any]":
        """Materialize exactly one raw row directly into the target schema when eligible."""
        if schema_type is None:
            return self._extract_raw_one(data, column_names, row_format)
        if not data or (row_format == "tuple" and not column_names):
            handle_single_row_error(ValueError("No result found, exactly one row expected"))
        data_len = len(data)
        if data_len > 1:
            handle_single_row_error(ValueError(f"Multiple results found ({data_len}), exactly one row expected"))
        if row_format == "tuple":
            hydrated = try_hydrate_tuple_row(data[0], column_names, schema_type)
            if hydrated is not _TUPLE_HYDRATE_FALLBACK:
                return cast("SchemaT", hydrated)
        return self.to_schema(self._raw_row_to_dict(data[0], column_names, row_format), schema_type=schema_type)

    def _hydrate_raw_one_or_none(
        self, data: "list[Any]", column_names: "list[str]", row_format: "RowFormat", schema_type: "type[SchemaT] | None"
    ) -> "SchemaT | dict[str, Any] | None":
        """Materialize at most one raw row directly into the target schema when eligible."""
        if schema_type is None:
            return self._extract_raw_one_or_none(data, column_names, row_format)
        if not data or (row_format == "tuple" and not column_names):
            return None
        data_len = len(data)
        if data_len > 1:
            msg = f"Multiple results found ({data_len}), at most one row expected"
            raise MultipleResultsFoundError(msg)
        if row_format == "tuple":
            hydrated = try_hydrate_tuple_row(data[0], column_names, schema_type)
            if hydrated is not _TUPLE_HYDRATE_FALLBACK:
                return cast("SchemaT", hydrated)
        return self.to_schema(self._raw_row_to_dict(data[0], column_names, row_format), schema_type=schema_type)

    @staticmethod
    def _extract_raw_rows(
        data: "list[Any]", column_names: "list[str]", row_format: "RowFormat"
    ) -> "list[dict[str, Any]]":
        """Materialize raw rows into a list of dicts."""
        if not data:
            return []
        if row_format == "dict":
            return cast("list[dict[str, Any]]", data)
        if row_format == "tuple":
            col_count = len(column_names) if column_names else 0
            if col_count == 0 or not column_names:
                rows: list[dict[str, Any]] = []
            elif col_count == 1:
                key = column_names[0]
                rows = [{key: row[0]} for row in data]
            elif col_count == _TWO_COLUMN_THRESHOLD:
                key0, key1 = column_names
                rows = [{key0: row[0], key1: row[1]} for row in data]
            elif col_count == _THREE_COLUMN_THRESHOLD:
                key0, key1, key2 = column_names
                rows = [{key0: row[0], key1: row[1], key2: row[2]} for row in data]
            elif col_count == _FOUR_COLUMN_THRESHOLD:
                key0, key1, key2, key3 = column_names
                rows = [{key0: row[0], key1: row[1], key2: row[2], key3: row[3]} for row in data]
            elif col_count == _FIVE_COLUMN_THRESHOLD:
                key0, key1, key2, key3, key4 = column_names
                rows = [{key0: row[0], key1: row[1], key2: row[2], key3: row[3], key4: row[4]} for row in data]
            else:
                rows = [dict(zip(column_names, row, strict=False)) for row in data]
            return rows
        return [dict(record) for record in data]

    @staticmethod
    def _extract_raw_one(data: "list[Any]", column_names: "list[str]", row_format: "RowFormat") -> "dict[str, Any]":
        """Extract exactly one row as a dict, preserving select_one error parity."""
        if not data or (row_format == "tuple" and not column_names):
            handle_single_row_error(ValueError("No result found, exactly one row expected"))
        data_len = len(data)
        if data_len > 1:
            handle_single_row_error(ValueError(f"Multiple results found ({data_len}), exactly one row expected"))
        return CommonDriverAttributesMixin._raw_row_to_dict(data[0], column_names, row_format)

    @staticmethod
    def _extract_raw_one_or_none(
        data: "list[Any]", column_names: "list[str]", row_format: "RowFormat"
    ) -> "dict[str, Any] | None":
        """Extract at most one row as a dict, preserving select_one_or_none error parity."""
        if not data or (row_format == "tuple" and not column_names):
            return None
        data_len = len(data)
        if data_len > 1:
            msg = f"Multiple results found ({data_len}), at most one row expected"
            raise MultipleResultsFoundError(msg)
        return CommonDriverAttributesMixin._raw_row_to_dict(data[0], column_names, row_format)

    @staticmethod
    def _extract_raw_scalar(
        data: "list[Any]", column_names: "list[str]", row_format: "RowFormat", value_type: "type[ValueT] | None"
    ) -> Any:
        """Extract a single scalar value directly from raw rows without dict allocation."""
        if not data or (row_format == "tuple" and not column_names):
            handle_single_row_error(ValueError("No result found, exactly one row expected"))
        data_len = len(data)
        if data_len > 1:
            handle_single_row_error(ValueError(f"Multiple results found ({data_len}), exactly one row expected"))
        first_row = data[0]
        value = next(iter(cast("dict[str, Any]", first_row).values())) if row_format == "dict" else first_row[0]
        if value_type is not None:
            return to_value_type(value, value_type)
        return value

    @staticmethod
    def _extract_raw_scalar_or_none(
        data: "list[Any]", column_names: "list[str]", row_format: "RowFormat", value_type: "type[ValueT] | None"
    ) -> Any:
        """Extract at most one scalar value directly from raw rows without dict allocation."""
        if not data or (row_format == "tuple" and not column_names):
            return None
        data_len = len(data)
        if data_len > 1:
            msg = f"Multiple results found ({data_len}), at most one row expected"
            raise MultipleResultsFoundError(msg)
        first_row = data[0]
        value = next(iter(cast("dict[str, Any]", first_row).values())) if row_format == "dict" else first_row[0]
        if value is None:
            return None
        if value_type is not None:
            return to_value_type(value, value_type)
        return value


_PASSTHROUGH_TYPES_MAX_SIZE: Final[int] = 256
_PASSTHROUGH_TYPES_LOCK: Final = _Lock()
_PASSTHROUGH_TYPES_CACHE: "dict[int, tuple[dict[type, Any], int | tuple[tuple[type, Any], ...], frozenset[type]]]" = {}
_DRIVER_CLASS_FLAGS_MAX_SIZE: Final[int] = 256
_DRIVER_CLASS_FLAGS_CACHE: Final["dict[type, tuple[bool, bool, bool]]"] = {}


def clear_passthrough_types_cache() -> None:
    """Clear the cached passthrough type snapshots keyed by coercion map."""
    global _PASSTHROUGH_TYPES_CACHE
    with _PASSTHROUGH_TYPES_LOCK:
        _PASSTHROUGH_TYPES_CACHE = {}


_CACHE_HIT_HOOKS: Final[tuple[str, ...]] = (
    "_execute_cache_hit",
    "_execute_cache_hit_with_cursor",
    "build_cached_select_result",
    "collect_rows",
    "handle_database_exceptions",
    "prepare_driver_parameters",
    "resolve_last_inserted_id",
    "resolve_rowcount",
    "with_cursor",
)


def cache_hit_hooks_unchanged(driver_type: type, owner: type) -> bool:
    """Report whether ``driver_type`` runs cached statements exactly as ``owner`` does.

    A cache-hit executor replaces the driver methods a cached statement passes through, so a
    subclass that overrides any of them keeps its overrides only on the method path.

    Args:
        driver_type: Concrete driver class being constructed.
        owner: Adapter driver class the executor was written for.

    Returns:
        True when ``driver_type`` is ``owner`` or a subclass inheriting every cache-hit
        hook from ``owner`` unchanged.
    """
    if not isinstance(driver_type, type) or not isinstance(owner, type):
        return False
    if driver_type is owner:
        return True
    if not issubclass(driver_type, owner):
        return False
    return all(getattr(driver_type, name, None) is getattr(owner, name, None) for name in _CACHE_HIT_HOOKS)


def run_cached_execution(
    driver: "CommonDriverAttributesMixin",
    statement: str,
    params: "tuple[Any, ...] | list[Any] | dict[str, Any]",
    cached: "CachedQuery | None" = None,
) -> "SQLResult | Awaitable[SQLResult | None] | None":
    """Execute a raw SQL string through the driver's compiled-statement cache.

    A driver that registers a cache-hit executor has it called with the connection, the raw SQL,
    the parameters, the cached query, the statement configuration, and the driver's executor state.
    An executor that returns ``None`` declines the call, which then runs through the driver's
    ``_execute_cache_hit`` method.

    Args:
        driver: Driver owning the statement cache and connection.
        statement: Raw SQL string.
        params: Query parameters.
        cached: Optional pre-fetched ``CachedQuery`` entry to avoid a redundant cache lookup.

    Returns:
        SQLResult (sync) or Awaitable[SQLResult] (async) if cache hit, None if cache miss.
    """
    if not driver._stmt_cache_enabled:
        return None
    if cached is None:
        cached = driver._stmt_cache.get(statement)
    if cached is None or cached.param_count != len(params):
        return None

    param_count = cached.param_count
    config = driver.statement_config
    param_config = config.parameter_config
    params_type = type(params)
    is_seq_params = params_type is tuple or params_type is list
    if cached.simple_wire_fast_path:
        is_mapping = False if is_seq_params else _is_mapping_parameters(params)
        if not is_mapping:
            needs_rebind = False
            if param_count:
                seq_params = cast("tuple[Any, ...] | list[Any]", params)
                passthrough = driver._cache_holder.passthrough_types
                if param_count != 1 or type(seq_params[0]) not in passthrough:
                    needs_rebind = parameter_values_need_processing(
                        seq_params, param_config.type_coercion_map, passthrough_types=passthrough
                    )
            if not needs_rebind:
                runtime = driver._observability
                if runtime is not None:
                    if runtime.hook_generation != driver._observability_generation:
                        driver._has_active_observability = not runtime.is_idle
                        driver._observability_generation = runtime.hook_generation
                    if driver._has_active_observability:
                        return driver._execute_cache_hit_observed(statement, params, cached)
                return _dispatch_cached_executor(driver, statement, params, cached, config)
    elif param_config.ast_transformer is not None:
        return None

    needs_rebind = (not cached.positional_passthrough) or (False if is_seq_params else _is_mapping_parameters(params))
    if not needs_rebind and param_count:
        passthrough = driver._cache_holder.passthrough_types
        needs_rebind = parameter_values_need_processing(
            cast("tuple[Any, ...] | list[Any]", params), param_config.type_coercion_map, passthrough_types=passthrough
        )

    if not needs_rebind and not config._has_output_transformer:
        if config.enable_sqlcommenter:
            wire_sql = driver._format_wire_sql(cached.compiled_sql)
            if wire_sql != cached.compiled_sql:
                return _run_cached_sqlcommenter_hit(driver, statement, params, cached, wire_sql)
        if _has_active_observability(driver):
            return driver._execute_cache_hit_observed(statement, params, cached)
        return _dispatch_cached_executor(driver, statement, params, cached, config)

    if needs_rebind:
        rebound_params = driver.stmt_cache_rebind(params, cached)
        params_are_simple = False
    else:
        rebound_params = params
        params_are_simple = True

    compiled_sql = driver._format_wire_sql(cached.compiled_sql)
    output_transformer = config.output_transformer
    executor = driver._cache_hit_executor
    if (
        executor is not None
        and output_transformer is None
        and driver._uses_default_prepare_params
        and compiled_sql == cached.compiled_sql
        and not _has_active_observability(driver)
    ):
        exec_params = (
            driver.prepare_driver_parameters(rebound_params, config, is_many=False)
            if needs_rebind
            and (cached.applied_wrap_types or _has_typed_parameter(rebound_params) or _has_typed_parameter(params))
            else rebound_params
        )
        outcome = executor(driver.connection, statement, exec_params, cached, config, driver._cache_hit_state)
        if outcome is not None:
            if type(outcome) is DMLResult:
                outcome._bind_source(statement, config, cached.processed_state, exec_params)
                return outcome
            if needs_rebind and not isinstance(outcome, SQLResult):
                return _await_rebound_cache_hit(
                    outcome, driver, statement, params, rebound_params, exec_params, cached, config, compiled_sql
                )
            return outcome
    if output_transformer is not None:
        compiled_sql, rebound_params = output_transformer(compiled_sql, rebound_params)
        params_are_simple = False

    prepared = driver._build_cached_statement(
        statement,
        params,
        cached,
        rebound_params,
        params_are_simple=params_are_simple and driver._uses_default_prepare_params,
        compiled_sql=compiled_sql,
    )
    if _has_active_observability(driver):
        return driver._execute_cached_statement_observed(prepared, compiled_sql, rebound_params, cached.operation_type)
    return driver._execute_cached_statement(prepared)


def run_cached_execute_many(
    driver: "CommonDriverAttributesMixin", statement: str, parameter_sets: Any
) -> "SQLResult | Awaitable[SQLResult | None] | None":
    """Execute a raw ``execute_many`` batch through the driver's L1 statement cache.

    Validates every row's shape and length in a single pass, normalizes outer tuple
    batches to ``list`` before dispatch, and bypasses throwaway ``SQL`` allocations
    when observability and custom parameter hooks are inactive.

    Args:
        driver: Driver owning the statement cache and connection.
        statement: Raw SQL string.
        parameter_sets: Sequence of positional or mapping parameter rows.

    Returns:
        SQLResult (sync) or Awaitable[SQLResult | None] (async) on cache hit, else None.
    """
    if not driver._stmt_cache_enabled or not parameter_sets:
        return None
    sets_type = type(parameter_sets)
    if sets_type is not list and sets_type is not tuple:
        return None
    config = driver.statement_config
    param_config = config.parameter_config
    uses_default_prepare_params = driver._uses_default_prepare_params
    many_executor = None if config.enable_sqlcommenter else driver._execute_many_hit_executor
    if (
        param_config.ast_transformer is not None
        or config._has_output_transformer
        or (not uses_default_prepare_params and many_executor is None)
    ):
        return None
    runtime = driver._observability
    if runtime is not None:
        if runtime.hook_generation != driver._observability_generation:
            driver._has_active_observability = not runtime.is_idle
            driver._observability_generation = runtime.hook_generation
        if driver._has_active_observability:
            return None

    cached = driver._execute_many_cache.get(statement)
    if cached is None:
        return None

    first_row = parameter_sets[0]
    first_type = type(first_row)
    param_count = cached.param_count
    coercion_map = param_config.type_coercion_map
    can_positional = cached.positional_passthrough or (
        cached.applied_wrap_types
        and not cached.needs_style_remap
        and not cached.input_named_parameters
        and bool(coercion_map)
    )
    if can_positional and (first_type is tuple or first_type is list) and len(first_row) == param_count:
        validation = _validate_many_positional_batch(
            parameter_sets,
            param_count,
            coercion_map,
            driver._cache_holder.passthrough_types,
            force_rebind=not cached.positional_passthrough,
        )
        if validation < 0:
            return None
        if validation == 1:
            prepared_sets: Any = driver._cache_holder.rebind_processor.transform_cached_parameters(
                parameter_sets,
                cached.parameter_profile,
                param_config,
                input_named_parameters=cached.input_named_parameters,
                is_many=True,
                apply_wrap_types=cached.applied_wrap_types,
            )
        else:
            prepared_sets = parameter_sets
    elif first_type is dict and cached.input_named_parameters:
        input_names = cached.input_named_parameters
        if not _validate_many_mapping_batch(parameter_sets, input_names, bool(coercion_map)):
            return None
        prepared_sets = driver._cache_holder.rebind_processor.transform_cached_parameters(
            parameter_sets,
            cached.parameter_profile,
            param_config,
            input_named_parameters=input_names,
            is_many=True,
            apply_wrap_types=cached.applied_wrap_types,
        )
    else:
        return None

    if type(prepared_sets) is tuple:
        prepared_sets = list(prepared_sets)

    if many_executor is not None:
        outcome = many_executor(driver.connection, statement, prepared_sets, cached, config, driver._cache_hit_state)
        if outcome is not None:
            return outcome

    if not uses_default_prepare_params:
        return None

    wire_sql = driver._format_wire_sql(cached.compiled_sql)
    return driver._execute_cached_many(statement, prepared_sets, cached, wire_sql)


def parameter_values_need_processing(
    values: "tuple[Any, ...] | list[Any]",
    type_coercion_map: "dict[type, Any] | None",
    fallback_items: "tuple[tuple[type, Any], ...] | None" = None,
    passthrough_types: "set[type] | None" = None,
) -> bool:
    if not values:
        return False
    if not type_coercion_map:
        if len(values) == 1:
            return type(values[0]) is TypedParameter
        return any(type(value) is TypedParameter for value in values)
    if fallback_items is not None:
        dispatcher = type_coercion_dispatcher(fallback_items)
        for value in values:
            value_type = type(value)
            if value_type is TypedParameter or value_type in type_coercion_map:
                return True
            if dispatcher.resolve_type(value_type) is not None:
                return True
        return False
    if passthrough_types is not None:
        for value in values:
            value_type = type(value)
            if value_type in passthrough_types:
                continue
            if value_type is TypedParameter or value_type in type_coercion_map:
                return True
            if (
                type_coercion_dispatcher(type_coercion_fallbacks(type_coercion_map)).resolve_type(value_type)
                is not None
            ):
                return True
            if len(passthrough_types) < _PASSTHROUGH_TYPES_MAX_SIZE:
                passthrough_types.add(value_type)
        return False

    cached_passthrough = _passthrough_types(type_coercion_map)
    discovered: list[type] | None = None
    for value in values:
        value_type = type(value)
        if value_type in cached_passthrough:
            continue
        if value_type is TypedParameter or value_type in type_coercion_map:
            return True
        if type_coercion_dispatcher(type_coercion_fallbacks(type_coercion_map)).resolve_type(value_type) is not None:
            return True
        if len(cached_passthrough) < _PASSTHROUGH_TYPES_MAX_SIZE:
            if discovered is None:
                discovered = [value_type]
            else:
                discovered.append(value_type)
    if discovered is not None:
        _record_passthrough_types(type_coercion_map, discovered)
    return False


def parameter_value_needs_processing(
    value: object,
    type_coercion_map: "dict[type, Any] | None",
    fallback_items: "tuple[tuple[type, Any], ...] | None" = None,
) -> bool:
    if type(value) is TypedParameter:
        return True
    if not type_coercion_map:
        return False

    value_type = type(value)
    if value_type in type_coercion_map:
        return True
    if fallback_items is None:
        fallback_items = type_coercion_fallbacks(type_coercion_map)
    return type_coercion_dispatcher(fallback_items).resolve_type(value_type) is not None


def validate_load_from_storage_kwargs(kwargs: "dict[str, Any]") -> None:
    """Validate optional keyword arguments forwarded to ``load_from_storage``."""
    if not kwargs:
        return
    unknown = sorted(set(kwargs) - _LOAD_FROM_STORAGE_KWARGS)
    if unknown:
        msg = f"load_from_storage() got unexpected keyword argument '{unknown[0]}'"
        raise TypeError(msg)


def _build_sql_from_statement_seed(
    source: "SQL",
    parameters: "tuple[Any, ...]",
    statement_config: "StatementConfig",
    *,
    is_many: bool | None = None,
    declared_parameters: "tuple[ParameterDeclaration, ...]" = (),
    kwargs: "dict[str, Any] | None" = None,
) -> "SQL":
    """Construct a new SQL from ``source`` without cloning a shared raw expression."""
    raw_expr = source._raw_expression
    statement_seed: str | exp.Expr = raw_expr if raw_expr is not None else source.raw_sql
    if kwargs:
        rebuilt = SQL(
            statement_seed,
            *parameters,
            statement_config=statement_config,
            is_many=is_many,
            declared_parameters=declared_parameters,
            **kwargs,
        )
    else:
        rebuilt = SQL(
            statement_seed,
            *parameters,
            statement_config=statement_config,
            is_many=is_many,
            declared_parameters=declared_parameters,
        )
    if raw_expr is not None and rebuilt._raw_expression is raw_expr:
        source._raw_expression_is_shared = True
        rebuilt._raw_expression_is_shared = True
    return rebuilt


def _build_many_sql_from_base(
    base_statement: "SQL",
    parameters: "abc.Sequence[StatementParameters]",
    statement_config: "StatementConfig",
    *,
    kwargs: "dict[str, Any] | None" = None,
) -> "SQL":
    """Build an execute_many ``SQL`` while preserving filter/base named parameters across batch rows."""
    base_named = base_statement.named_parameters
    if not base_named or not parameters:
        return _build_sql_from_statement_seed(
            base_statement,
            (parameters,),
            statement_config,
            is_many=True,
            declared_parameters=base_statement.declared_parameters,
            kwargs=kwargs,
        )

    if all(isinstance(row, Mapping) for row in parameters):
        merged_rows: list[Any] = [{**base_named, **cast("Mapping[str, Any]", row)} for row in parameters]
        return _build_sql_from_statement_seed(
            base_statement,
            (merged_rows,),
            statement_config,
            is_many=True,
            declared_parameters=base_statement.declared_parameters,
            kwargs=kwargs,
        )

    raw_sql = base_statement.raw_sql
    infos = statement_config.parameter_validator.extract_parameters(raw_sql, dialect=base_statement.dialect)
    ordinal_styles = {ParameterStyle.QMARK, ParameterStyle.POSITIONAL_PYFORMAT}
    index_styles = {ParameterStyle.NUMERIC, ParameterStyle.POSITIONAL_COLON}
    positional_styles = ordinal_styles | index_styles
    positional_infos = [info for info in infos if info.style in positional_styles]
    if positional_infos and all(isinstance(row, (tuple, list)) for row in parameters):
        used_names = set(base_named) | {info.name for info in infos if info.name}
        slot_names: dict[int, str] = {}
        rewrites: list[tuple[int, int, str]] = []
        ordinal_counter = 0
        for info in positional_infos:
            if info.style in index_styles:
                idx = int(info.name or "1") - 1
            else:
                idx = ordinal_counter
                ordinal_counter += 1
            name = slot_names.get(idx)
            if name is None:
                candidate = f"param_{idx}"
                while candidate in used_names:
                    candidate += "_p"
                slot_names[idx] = candidate
                used_names.add(candidate)
                name = candidate
            rewrites.append((info.position, len(info.placeholder_text), f":{name}"))
        rewritten_sql = raw_sql
        for pos, length, replacement in rewrites[::-1]:
            rewritten_sql = rewritten_sql[:pos] + replacement + rewritten_sql[pos + length :]
        dict_rows: list[dict[str, Any]] = []
        for row in parameters:
            seq_row = cast("tuple[Any, ...] | list[Any]", row)
            row_dict = dict(base_named)
            for idx, name in slot_names.items():
                if 0 <= idx < len(seq_row):
                    row_dict[name] = seq_row[idx]
            dict_rows.append(row_dict)
        return SQL(
            rewritten_sql,
            dict_rows,
            statement_config=statement_config,
            is_many=True,
            declared_parameters=base_statement.declared_parameters,
            **(kwargs or {}),
        )

    return _build_sql_from_statement_seed(
        base_statement,
        (parameters,),
        statement_config,
        is_many=True,
        declared_parameters=base_statement.declared_parameters,
        kwargs=kwargs,
    )


def _dispatch_cached_executor(
    driver: "CommonDriverAttributesMixin",
    statement: str,
    params: "tuple[Any, ...] | list[Any] | dict[str, Any]",
    cached: "CachedQuery",
    config: "StatementConfig",
) -> "SQLResult | Awaitable[SQLResult | None]":
    """Run the compiled cache-hit executor or fall back to ``_execute_cache_hit``."""
    executor = driver._cache_hit_executor
    if executor is None:
        return driver._execute_cache_hit(statement, params, cached)
    outcome = executor(driver.connection, statement, params, cached, config, driver._cache_hit_state)
    if outcome is None:
        return driver._execute_cache_hit(statement, params, cached)
    return outcome


def _run_cached_sqlcommenter_hit(
    driver: "CommonDriverAttributesMixin",
    statement: str,
    params: "tuple[Any, ...] | list[Any] | dict[str, Any]",
    cached: "CachedQuery",
    wire_sql: str,
) -> "SQLResult | Awaitable[SQLResult | None]":
    """Execute a cache hit with wire-level sqlcommenter formatting without cloning CachedQuery."""
    param_config = driver.statement_config.parameter_config
    if "%" in wire_sql and param_config.default_execution_parameter_style in _PYFORMAT_EXECUTION_STYLES:
        prepared = driver._build_cached_statement(
            statement, params, cached, params, params_are_simple=True, compiled_sql=wire_sql
        )
        if _has_active_observability(driver):
            return driver._execute_cached_statement_observed(prepared, wire_sql, params, cached.operation_type)
        return driver._execute_cached_statement(prepared)
    if _has_active_observability(driver):
        return driver._execute_cache_hit_observed(statement, params, cached, wire_sql=wire_sql)
    return driver._execute_cache_hit(statement, params, cached)


def _has_active_observability(driver: "CommonDriverAttributesMixin") -> bool:
    """Return whether the driver's runtime has hooks, observers, or spans to notify.

    The driver caches the answer and recomputes it when a lifecycle hook is registered on the runtime.
    """
    runtime = driver._observability
    if runtime is None:
        return False
    if runtime.hook_generation != driver._observability_generation:
        driver._has_active_observability = not runtime.is_idle
        driver._observability_generation = runtime.hook_generation
    return driver._has_active_observability


def _validate_many_positional_batch(
    parameter_sets: "list[Any] | tuple[Any, ...]",
    param_count: int,
    coercion_map: "dict[type, Any] | None",
    passthrough: "set[type]",
    *,
    force_rebind: bool = False,
) -> int:
    """Validate positional execute_many rows in one pass.

    Returns ``-1`` when any row has an unsupported type or wrong length (or requires
    unwrapping ``TypedParameter`` without a coercion map), ``0`` when all rows pass
    through without processing, and ``1`` when type coercion or rebinding is needed.
    """
    if force_rebind:
        for row in parameter_sets:
            row_type = type(row)
            if (row_type is not tuple and row_type is not list) or len(row) != param_count:
                return -1
        return 1

    if not coercion_map:
        for row in parameter_sets:
            row_type = type(row)
            if (row_type is not tuple and row_type is not list) or len(row) != param_count:
                return -1
            for value in row:
                if type(value) is TypedParameter:
                    return -1
        return 0

    needs_processing = False
    for row in parameter_sets:
        row_type = type(row)
        if (row_type is not tuple and row_type is not list) or len(row) != param_count:
            return -1
        if not needs_processing:
            for value in row:
                value_type = type(value)
                if value_type not in passthrough:
                    if value_type is TypedParameter or value_type in coercion_map:
                        needs_processing = True
                        break
                    if (
                        type_coercion_dispatcher(type_coercion_fallbacks(coercion_map)).resolve_type(value_type)
                        is not None
                    ):
                        needs_processing = True
                        break
                    if len(passthrough) < _PASSTHROUGH_TYPES_MAX_SIZE:
                        passthrough.add(value_type)
    return 1 if needs_processing else 0


def _validate_many_mapping_batch(
    parameter_sets: "list[Any] | tuple[Any, ...]", input_names: "tuple[str, ...]", has_coercion_map: bool
) -> bool:
    """Return True when every execute_many row is a dict containing all expected named keys."""
    for row in parameter_sets:
        if type(row) is not dict:
            return False
        for name in input_names:
            if name not in row:
                return False
        if not has_coercion_map:
            for value in row.values():
                if type(value) is TypedParameter:
                    return False
    return True


def _coercion_map_token(type_coercion_map: "dict[type, Any]") -> "int | tuple[tuple[type, Any], ...]":
    """Return an O(1) version token for ``_CoercionMap`` or an item-identity snapshot for plain dicts."""
    if type(type_coercion_map) is _CoercionMap:
        return type_coercion_map._version
    return tuple(type_coercion_map.items())


def _coercion_map_matches(type_coercion_map: "dict[type, Any]", token: "int | tuple[tuple[type, Any], ...]") -> bool:
    """Return True when ``type_coercion_map`` still matches a cached version token."""
    if type(type_coercion_map) is _CoercionMap:
        return isinstance(token, int) and type_coercion_map._version == token
    if isinstance(token, int) or len(type_coercion_map) != len(token):
        return False
    for (cached_key, cached_value), (cur_key, cur_value) in zip(token, type_coercion_map.items(), strict=True):
        if cached_key is not cur_key or cached_value is not cur_value:
            return False
    return True


def _passthrough_types(type_coercion_map: "dict[type, Any]") -> "frozenset[type]":
    """Return the immutable snapshot of value types proven to need no coercion under ``type_coercion_map``."""
    map_id = id(type_coercion_map)
    cached = _PASSTHROUGH_TYPES_CACHE.get(map_id)
    if cached is not None and cached[0] is type_coercion_map and _coercion_map_matches(type_coercion_map, cached[1]):
        return cached[2]
    return frozenset()


def _record_passthrough_types(type_coercion_map: "dict[type, Any]", discovered: "list[type]") -> None:
    """Swap a copy-on-write passthrough frozenset snapshot under the cold write lock."""
    global _PASSTHROUGH_TYPES_CACHE
    map_id = id(type_coercion_map)
    token = _coercion_map_token(type_coercion_map)
    with _PASSTHROUGH_TYPES_LOCK:
        current_cache = _PASSTHROUGH_TYPES_CACHE
        cached = current_cache.get(map_id)
        if (
            cached is not None
            and cached[0] is type_coercion_map
            and _coercion_map_matches(type_coercion_map, cached[1])
        ):
            base = cached[2]
        else:
            base = frozenset()
        if len(base) >= _PASSTHROUGH_TYPES_MAX_SIZE:
            return
        merged = base.union(discovered)
        if merged is base or len(merged) == len(base):
            return
        updated = {} if len(current_cache) >= _PASSTHROUGH_TYPES_MAX_SIZE else dict(current_cache)
        updated[map_id] = (type_coercion_map, token, merged)
        _PASSTHROUGH_TYPES_CACHE = updated


def _resolve_fast_params(
    parameters: "tuple[Any, ...]", kwargs: "dict[str, Any]"
) -> "tuple[Any, ...] | list[Any] | dict[str, Any] | None":
    """Normalize execute(*parameters, **kwargs) arguments for fast-path cache lookup."""
    if kwargs:
        if not parameters:
            return kwargs
        return None
    param_len = len(parameters)
    if param_len == 0:
        return ()
    if param_len == 1:
        first = parameters[0]
        if is_batch_parameters(first):
            return None
        if isinstance(first, (tuple, list, dict)):
            return first
        if is_statement_filter(first):
            return None
        return parameters
    for item in parameters:
        if is_statement_filter(item) or isinstance(item, (tuple, list, dict)):
            return None
    return parameters


def _raise_database_exception(
    exc_handler: "AsyncExceptionHandler | SyncExceptionHandler", exc: Exception | None
) -> None:
    """Raise any mapped database exception captured by a deferred exception handler."""
    pending_exception = exc_handler.pending_exception
    if pending_exception is not None:
        if exc is not None and pending_exception is not exc:
            pending_exception.__cause__ = exc
            raise pending_exception from exc
        if pending_exception.__cause__ is not None:
            raise pending_exception
        raise pending_exception from None
    if exc is not None:
        raise exc


def _parameter_sort_key(item: "tuple[str, object]") -> float:
    key = item[0]
    if key.isdigit():
        return float(int(key))
    if len(key) > 1 and key[0] in {"$", ":", "?"} and key[1:].isdigit():
        return float(int(key[1:]))
    if key.startswith("param_"):
        suffix = key[6:]
        if suffix.isdigit():
            return float(int(suffix))
    return float("inf")


def _is_mapping_parameters(params: Any) -> bool:
    return type(params) is dict or (type(params) not in (tuple, list) and isinstance(params, Mapping))


def _is_positional_parameter_key(key: str) -> bool:
    if key.isdigit():
        return True
    if len(key) > 1 and key[0] in {"$", ":", "?"} and key[1:].isdigit():
        return True
    return key.startswith("param_") and key[6:].isdigit()


def _has_only_positional_keys(parameters: "dict[str, Any]") -> bool:
    for key in parameters:  # noqa: SIM110
        if not _is_positional_parameter_key(key):
            return False
    return True


def _take_mapping_value(
    param: Any, mapping: "Mapping[str, Any]", positional_keys: "list[str]", consumed: "set[str]"
) -> "tuple[Any, bool]":
    for candidate in (param.name, param.placeholder_text, f"param_{param.ordinal}", str(param.ordinal + 1)):
        if candidate and candidate in mapping:
            consumed.add(candidate)
            return mapping[candidate], True
    for key in positional_keys:
        if key not in consumed:
            consumed.add(key)
            return mapping[key], True
    return None, False


def _align_positional_mapping(mapping: "Mapping[str, Any]", parameter_profile: Any) -> "tuple[Any, ...]":
    positional_keys = list(mapping.keys())
    consumed: set[str] = set()
    values: list[Any] = []
    for param in parameter_profile.parameters:
        value, found = _take_mapping_value(param, mapping, positional_keys, consumed)
        if not found:
            return tuple(mapping.values())
        values.append(value)
    return tuple(values)


def _mapping_row_to_profile_names(mapping: "Mapping[str, Any]", parameter_profile: Any) -> "dict[str, Any]":
    positional_keys = list(mapping.keys())
    consumed: set[str] = set()
    remapped: dict[str, Any] = {}
    for param in parameter_profile.parameters:
        target_key = param.name or f"param_{param.ordinal}"
        if target_key in remapped:
            continue
        value, found = _take_mapping_value(param, mapping, positional_keys, consumed)
        if found:
            remapped[target_key] = value
    return remapped


def _normalize_cached_mapping_row(
    mapping: "Mapping[str, Any]", parameter_profile: Any, input_named_parameters: "tuple[str, ...]"
) -> Any:
    if input_named_parameters:
        if input_named_parameters[0].isdigit() and all(name.isdigit() for name in input_named_parameters):
            return mapping
        for name in input_named_parameters:
            if name not in mapping:
                return _mapping_row_to_profile_names(mapping, parameter_profile)
        return mapping
    return _align_positional_mapping(mapping, parameter_profile)


def _normalize_cached_parameters(
    params: Any, parameter_profile: Any, *, input_named_parameters: "tuple[str, ...]", is_many: bool
) -> Any:
    if params is None or parameter_profile is None or not parameter_profile.is_positional_only:
        return params
    if not is_many:
        if _is_mapping_parameters(params):
            return _normalize_cached_mapping_row(params, parameter_profile, input_named_parameters)
        return params
    if isinstance(params, (list, tuple)) and params:
        has_mapping = False
        for row in params:
            if _is_mapping_parameters(row):
                has_mapping = True
                break
        if not has_mapping:
            return params
        updated_rows = [
            _normalize_cached_mapping_row(row, parameter_profile, input_named_parameters)
            if _is_mapping_parameters(row)
            else row
            for row in params
        ]
        return tuple(updated_rows) if isinstance(params, tuple) else updated_rows
    return params


def _has_leading_top_limit(expr: "exp.Select", original_sql: "SQL") -> bool:
    limit_clause = expr.args.get("limit")
    if not isinstance(limit_clause, exp.Limit):
        return False
    dialect = str(original_sql.statement_config.dialect) if original_sql.statement_config.dialect else None
    normalized_dialect = dialect.lower() if dialect else ""
    sql_text = original_sql.raw_sql or expr.sql(dialect=dialect)
    if not sql_text:
        return normalized_dialect in _TOP_LIMIT_DIALECTS
    try:
        tokens = sqlglot.tokenize(sql_text, read=dialect)
    except SqlglotError:
        return normalized_dialect in _TOP_LIMIT_DIALECTS
    depth = 0
    saw_top = False
    saw_limit = False
    for token in tokens:
        if token.token_type is TokenType.L_PAREN:
            depth += 1
        elif token.token_type is TokenType.R_PAREN:
            if depth > 0:
                depth -= 1
        elif depth == 0:
            if token.token_type is TokenType.TOP:
                saw_top = True
            elif token.token_type is TokenType.LIMIT:
                saw_limit = True
    if saw_top and not saw_limit:
        return True
    if saw_limit:
        return False
    return normalized_dialect in _TOP_LIMIT_DIALECTS


def _lazy_copy_coerce_dict(
    parameters: "dict[str, Any]", type_coercion_map: Any, fallback_items: "tuple[tuple[type, Any], ...]"
) -> "dict[str, Any]":
    result: dict[str, Any] | None = None
    for key, value in parameters.items():
        coerced_value = _coerce_driver_value(value, type_coercion_map, fallback_items)
        if result is None:
            if coerced_value is value:
                continue
            result = dict(parameters)
        result[key] = coerced_value
    if result is None:
        return parameters
    return result


def _clone_processed_state(
    processed: "ProcessedState", operation_profile: "OperationProfile | None" = None, compiled_sql: str | None = None
) -> "ProcessedState":
    return ProcessedState(
        compiled_sql=processed.compiled_sql if compiled_sql is None else compiled_sql,
        execution_parameters=(),
        parsed_expression=processed.parsed_expression,
        operation_type=processed.operation_type,
        input_named_parameters=processed.input_named_parameters,
        applied_wrap_types=processed.applied_wrap_types,
        filter_hash=processed.filter_hash,
        parameter_fingerprint=processed.parameter_fingerprint,
        parameter_casts=dict(processed.parameter_casts),
        validation_errors=processed.validation_errors.copy(),
        parameter_profile=processed.parameter_profile,
        operation_profile=operation_profile if operation_profile is not None else processed.operation_profile,
        is_many=processed.is_many,
    )


def _named_placeholder_name(node: "exp.Expr") -> "str | None":
    if isinstance(node, exp.Placeholder):
        return str(node.this) if node.this is not None else None
    if isinstance(node, exp.Parameter):
        inner = node.this
        if isinstance(inner, (exp.Var, exp.Identifier)) and inner.name and not inner.name.isdigit():
            return inner.name
    return None


def _numeric_parameter_ordinal(node: "exp.Expr") -> "int | None":
    if isinstance(node, exp.Placeholder):
        name = node.this
        if isinstance(name, str) and name.isdigit():
            return int(name)
        return None
    if isinstance(node, exp.Parameter):
        inner = node.this
        if isinstance(inner, exp.Literal) and inner.name.isdigit():
            return int(inner.name)
    return None


def _is_positional_placeholder(node: "exp.Expr", *, count_named_as_positional: bool = False) -> bool:
    if isinstance(node, exp.Placeholder):
        return count_named_as_positional or node.this is None
    return _numeric_parameter_ordinal(node) is not None


def _count_anonymous_placeholders(node: "exp.Expr | None", *, count_named_as_positional: bool = False) -> int:
    """Count anonymous positional placeholders within a SQLGlot expression subtree."""
    if node is None:
        return 0
    count = 0
    for child in node.walk():
        if _is_positional_placeholder(child, count_named_as_positional=count_named_as_positional):
            count += 1
    return count


def _pagination_names_in_expression(expression: "exp.Expr", *, include_select_expressions: bool = False) -> "set[str]":
    """Extract named placeholder names from stripped clauses of an expression that do not appear in retained clauses.

    Args:
        expression: A SQLGlot expression to scan.
        include_select_expressions: Whether top-level SELECT expressions are also stripped.

    Returns:
        Set of placeholder names that only appear in stripped clauses.
    """
    stripped_placeholders: set[str] = set()
    stripped_nodes: list[exp.Expr] = []

    if include_select_expressions and isinstance(expression, exp.Select):
        stripped_nodes.extend(expression.expressions)

    for clause_name in ("order", "limit", "offset", "fetch"):
        clause = expression.args.get(clause_name)
        if isinstance(clause, exp.Expr):
            stripped_nodes.append(clause)

    for clause_node in stripped_nodes:
        for node in clause_node.walk():
            name = _named_placeholder_name(node)
            if name is not None:
                stripped_placeholders.add(name)

    if not stripped_placeholders:
        return set()

    retained_expr = expression.copy()
    if include_select_expressions and isinstance(retained_expr, exp.Select):
        retained_expr.set("expressions", [])
    for clause_name in ("order", "limit", "offset", "fetch"):
        retained_expr.set(clause_name, None)

    retained_placeholders: set[str] = set()
    for node in retained_expr.walk():
        name = _named_placeholder_name(node)
        if name is not None:
            retained_placeholders.add(name)
    return stripped_placeholders - retained_placeholders


def _has_stripped_placeholder(stmt_expr: "exp.Expr", *, include_select_expressions: bool) -> bool:
    for clause_name in ("order", "limit", "offset", "fetch"):
        clause = stmt_expr.args.get(clause_name)
        if isinstance(clause, exp.Expr):
            for node in clause.walk():
                if isinstance(node, (exp.Placeholder, exp.Parameter)):
                    return True
    if include_select_expressions and isinstance(stmt_expr, exp.Select):
        for select_expr in stmt_expr.expressions:
            for node in select_expr.walk():
                if isinstance(node, (exp.Placeholder, exp.Parameter)):
                    return True
    return False


def _has_named_placeholder(stmt_expr: "exp.Expr") -> bool:
    return any(_named_placeholder_name(node) is not None for node in stmt_expr.walk())


def _needs_pre_lowered_count_expression(original_sql: "SQL", compiled_expr: "exp.Expr") -> bool:
    """Return True when anonymous lowering hid repeated named parameters across stripped clauses."""
    processed_state = original_sql._processed_state  # pyright: ignore[reportPrivateUsage]
    if not isinstance(processed_state, ProcessedState):
        return False
    input_names = processed_state.input_named_parameters
    if not input_names or len(input_names) == len(set(input_names)):
        return False
    has_anonymous = False
    for node in compiled_expr.walk():
        if _numeric_parameter_ordinal(node) is not None:
            return False
        if isinstance(node, exp.Placeholder) and node.this is None:
            has_anonymous = True
    return has_anonymous and _has_stripped_placeholder(compiled_expr, include_select_expressions=True)


def _has_named_input_parameters(original_sql: "SQL") -> bool:
    if original_sql.named_parameters:
        return True
    processed_state = original_sql._processed_state  # pyright: ignore[reportPrivateUsage]
    if not isinstance(processed_state, ProcessedState) or not processed_state.input_named_parameters:
        return False
    return any(not name.isdigit() for name in processed_state.input_named_parameters)


def _realign_numeric_parameters(
    rewritten_expr: "exp.Expr", positional: "list[Any] | tuple[Any, ...]"
) -> "tuple[Any, ...] | None":
    numeric_nodes: list[tuple[exp.Parameter | exp.Placeholder, int]] = []
    ordinals: set[int] = set()
    for node in rewritten_expr.walk():
        ordinal = _numeric_parameter_ordinal(node)
        if ordinal is not None:
            if ordinal < 1 or ordinal > len(positional):
                return None
            numeric_nodes.append((cast("exp.Parameter | exp.Placeholder", node), ordinal))
            ordinals.add(ordinal)
    if not numeric_nodes:
        return None
    ordered = sorted(ordinals)
    mapping = {old_index: new_index for new_index, old_index in enumerate(ordered, start=1)}
    for node, old_index in numeric_nodes:
        new_index = mapping[old_index]
        if new_index != old_index:
            node.set("this", str(new_index) if isinstance(node, exp.Placeholder) else exp.Literal.number(new_index))
    return tuple(positional[old_index - 1] for old_index in ordered)


def _pagination_names(original_sql: "SQL", *, include_select_expressions: bool = False) -> "set[str]":
    """Extract placeholder names from stripped pagination/projection clauses.

    Args:
        original_sql: The SQL object to extract pagination placeholders from.
        include_select_expressions: Whether top-level SELECT expressions are also stripped.

    Returns:
        Set of placeholder names found exclusively in stripped clauses.
    """
    has_input_named = _has_named_input_parameters(original_sql)
    stmt_expr = original_sql._get_shared_expression()
    if stmt_expr is not None:
        placeholders = _pagination_names_in_expression(stmt_expr, include_select_expressions=include_select_expressions)
        if placeholders:
            return placeholders
        if _has_named_placeholder(stmt_expr) or not has_input_named:
            return set()
        if not _has_stripped_placeholder(stmt_expr, include_select_expressions=include_select_expressions):
            return set()

    raw_sql = original_sql.raw_sql
    if not raw_sql:
        return set()

    try:
        dialect = str(original_sql.statement_config.dialect) if original_sql.statement_config.dialect else None
        try:
            parsed = sqlglot.parse_one(raw_sql, read=dialect)
        except ParseError:
            parsed = sqlglot.parse_one(raw_sql)
        return _pagination_names_in_expression(parsed, include_select_expressions=include_select_expressions)
    except Exception:
        return set()


def _parameters_for_repeated_names(original_sql: "SQL", excluded_names: "set[str]") -> "tuple[Any, ...] | None":
    """Return occurrence-ordered parameters when a rewritten expression uses repeated named parameters."""
    processed_state = original_sql._processed_state  # pyright: ignore[reportPrivateUsage]
    if not isinstance(processed_state, ProcessedState):
        return None

    input_names = processed_state.input_named_parameters
    if not input_names:
        return None

    retained_names = tuple(name for name in input_names if name not in excluded_names)
    if len(retained_names) == len(set(retained_names)):
        return None

    execution_parameters = processed_state.execution_parameters
    if not isinstance(execution_parameters, (list, tuple)) or len(execution_parameters) != len(input_names):
        return None

    return tuple(
        value for name, value in zip(input_names, execution_parameters, strict=False) if name not in excluded_names
    )


def _build_rewritten_sql(
    rewritten_expr: "exp.Expr",
    original_sql: "SQL",
    *,
    pagination_params: "set[str]",
    leading_stripped: int,
    trailing_stripped: int,
    leading_offset: int = 0,
) -> "SQL":
    """Construct a rewritten SQL object with stripped positional or named parameters."""
    positional = original_sql.positional_parameters
    processed_state = original_sql._processed_state  # pyright: ignore[reportPrivateUsage]
    exec_params = processed_state.execution_parameters if isinstance(processed_state, ProcessedState) else None
    numeric_source = positional or (exec_params if isinstance(exec_params, (list, tuple)) else None)
    if numeric_source:
        realigned = _realign_numeric_parameters(rewritten_expr, numeric_source)
        if realigned is not None:
            return SQL(rewritten_expr, *realigned, statement_config=original_sql.statement_config)

    retained_positional: Any = positional
    if positional and (leading_stripped or trailing_stripped):
        end_idx = len(positional) - trailing_stripped if trailing_stripped else len(positional)
        if leading_offset:
            retained_positional = (
                *positional[:leading_offset],
                *positional[leading_offset + leading_stripped : end_idx],
            )
        else:
            retained_positional = positional[leading_stripped:end_idx]

    if original_sql.named_parameters:
        materialized_parameters = (
            None
            if _has_named_placeholder(rewritten_expr)
            else _parameters_for_repeated_names(original_sql, pagination_params)
        )
        if materialized_parameters is not None:
            return SQL(rewritten_expr, *materialized_parameters, statement_config=original_sql.statement_config)
        input_names = processed_state.input_named_parameters if isinstance(processed_state, ProcessedState) else ()
        filtered_named_params: dict[str, Any] = {}
        for name in input_names:
            if (
                name not in pagination_params
                and name in original_sql.named_parameters
                and name not in filtered_named_params
            ):
                filtered_named_params[name] = original_sql.named_parameters[name]
        for key, value in original_sql.named_parameters.items():
            if key not in pagination_params and key not in filtered_named_params:
                filtered_named_params[key] = value
        return SQL(
            rewritten_expr,
            *retained_positional,
            statement_config=original_sql.statement_config,
            **filtered_named_params,
        )

    return SQL(rewritten_expr, *retained_positional, statement_config=original_sql.statement_config)


def _rewrite_cache_key(kind: str, original_sql: "SQL") -> "tuple[Any, ...] | None":
    """Return the cache key for a derived statement, or None when it depends on bound values."""
    config = original_sql.statement_config
    if (
        original_sql._positional_parameters
        or original_sql._is_many
        or original_sql._is_cache_direct
        or original_sql._filters
        or not config.enable_caching
        or config._has_transformers
        or config._has_uncacheable_transformers
        or config._has_output_transformer
        or config.parameter_config.output_transformer is not None
        or config.enable_sqlcommenter
        or bool(config.statement_transformers)
        or config.parameter_config.ast_transformer is not None
        or config.parameter_config.needs_static_script_compilation
    ):
        return None
    raw_sql = original_sql.raw_sql
    if not raw_sql:
        return None
    return (
        kind,
        raw_sql,
        original_sql._dialect,
        config._normalized_dialect,
        hash(config.parameter_config),
        config.enable_parsing,
        config.enable_transformations,
        config.enable_expression_simplification,
        config.enable_column_pruning,
        tuple(original_sql._named_parameters),
    )


def _load_rewritten_sql(cache_key: "tuple[Any, ...] | None", original_sql: "SQL") -> "SQL | None":
    """Return the cached derived statement bound to the values of ``original_sql``."""
    if cache_key is None:
        return None
    cached = get_cache().get_builder(cache_key)
    if cached is None:
        return None
    sql_text, expression, names = cached
    named = original_sql._named_parameters
    rewritten = SQL("", {name: named[name] for name in names}, statement_config=original_sql.statement_config)
    rewritten._raw_expression = expression
    rewritten._raw_expression_is_shared = True
    rewritten._raw_sql = sql_text
    rewritten._dialect = original_sql._dialect
    return rewritten


def _store_rewritten_sql(cache_key: "tuple[Any, ...] | None", rewritten: "SQL") -> None:
    """Cache a derived statement whose bound values are all named."""
    expression = rewritten._raw_expression
    if cache_key is None or expression is None or rewritten._positional_parameters:
        return
    sql_text = rewritten.raw_sql
    rewritten._raw_expression_is_shared = True
    get_cache().put_builder(cache_key, (sql_text, expression, tuple(rewritten._named_parameters)))


def _callable_cache_key(func: Any) -> Any:
    """Return a stable cache key component for callables.

    Args:
        func: Callable or None.

    Returns:
        Tuple identifying the callable, or None for missing callables.
    """
    if func is None:
        return None
    module = getattr(func, "__module__", None)
    qualname = getattr(func, "__qualname__", type(func).__name__)
    if _is_uncacheable_callable(func):
        return (module, qualname, "dynamic", next(_DYNAMIC_CALLABLE_COUNTER))
    if isinstance(func, (FunctionType, BuiltinFunctionType)):
        return (module, qualname, id(func))
    return (module, qualname, hash(func))


_PLAIN_JSON_COERCE_TYPES: Final[frozenset[type]] = frozenset((dict, list, tuple, int, float, bool))


def _validate_declared_row(
    declared: "tuple[ParameterDeclaration, ...]",
    row: "Mapping[str, Any]",
    declared_json_coercer: "Callable[[Any, str], Any] | None" = None,
) -> "dict[str, Any] | None":
    """Validate one named-parameter row and lazily copy when binding defaults or JSON coercions.

    Required parameters must be present. Missing optional parameters trigger a single
    shallow copy of ``row`` and are bound as ``None`` without mutating the caller mapping.
    Non-``None`` values whose declared type resolves via the registry must satisfy that
    matcher; unresolved types are documentation-only and extra keys are ignored.
    When ``declared_json_coercer`` is supplied, non-string, non-wrapped values declared
    as ``json`` or ``jsonb`` are passed through the coercer on the shallow copy.

    Returns:
        A shallow copy with missing optional defaults or coerced JSON values, or ``None``
        when the original mapping can be kept directly.
    """
    copied: dict[str, Any] | None = None
    for declaration in declared:
        name = declaration.name
        if name not in row:
            if declaration.required:
                msg = f"Missing required parameter '{name}' for declared SQL statement."
                raise SQLSpecError(msg)
            if copied is None:
                copied = dict(row)
            copied[name] = None
            continue
        value = row[name]
        if value is None:
            continue
        if not matches_param_type(declaration._normalized_type, value):
            msg = f"Parameter '{name}' expected type '{declaration.type_str}' but got {type(value).__name__}."
            raise SQLSpecError(msg)
        if declared_json_coercer is not None:
            norm = declaration._json_type
            if norm is not None:
                value_type = type(value)
                if value_type is not str and (
                    value_type in _PLAIN_JSON_COERCE_TYPES
                    or (not isinstance(value, (str, TypedParameter)) and not is_registered_json_wrapper(value))
                ):
                    coerced = declared_json_coercer(value, norm)
                    if coerced is not value:
                        if copied is None:
                            copied = dict(row)
                        copied[name] = coerced
    return copied


def _check_declared_parameters(
    sql_statement: "SQL", declared_json_coercer: "Callable[[Any, str], Any] | None" = None
) -> None:
    """Enforce declared-parameter contracts on a copy of the user params.

    No-op unless the statement carries declarations and is not a script. Runs before
    driver style conversion, so declared names and raw values are intact. Named binding
    is validated for presence and type across all mapping rows without mutating caller
    mappings; positional binding is skipped (arity is validated at load time).
    """
    declared = sql_statement._declared_parameters
    if not declared or sql_statement._is_script:
        return
    if sql_statement._is_many:
        rows = sql_statement._positional_parameters
        if rows:
            copied_rows: list[Any] | None = None
            for idx, row in enumerate(rows):
                if type(row) is dict or isinstance(row, Mapping):
                    row_copy = _validate_declared_row(declared, row, declared_json_coercer)
                    if row_copy is not None:
                        if copied_rows is None:
                            copied_rows = list(rows[:idx])
                        copied_rows.append(row_copy)
                        continue
                if copied_rows is not None:
                    copied_rows.append(row)
            if copied_rows is not None:
                sql_statement._positional_parameters = copied_rows
        return
    if sql_statement._positional_parameters:
        return
    named_copy = _validate_declared_row(declared, sql_statement._named_parameters, declared_json_coercer)
    if named_copy is not None:
        sql_statement._named_parameters = named_copy


_GENERIC_DDL_DIALECTS: Final = frozenset({"", "generic", "unknown"})
_TABLE_OBJECT_TYPES: Final = frozenset({"table", "temporary_table", "base table"})
_TABLE_DEPENDENT_OBJECT_TYPES: Final = frozenset({"index", "trigger"})
_SCHEMA_DDL_OBJECT_DOMAINS: Final[dict[str, str]] = {
    "table": "tables",
    "temporary_table": "tables",
    "base table": "tables",
    "index": "tables",
    "trigger": "tables",
    "view": "views",
    "materialized_view": "views",
    "materialized view": "views",
    "sequence": "sequences",
    "type": "types",
    "routine": "routines",
    "function": "routines",
    "procedure": "routines",
    "table function": "routines",
}
_DROP_OBJECT_KINDS: Final[dict[str, tuple[str, bool]]] = {
    "table": ("TABLE", False),
    "temporary_table": ("TABLE", False),
    "base table": ("TABLE", False),
    "view": ("VIEW", False),
    "materialized_view": ("VIEW", True),
    "materialized view": ("VIEW", True),
    "sequence": ("SEQUENCE", False),
    "type": ("TYPE", False),
    "index": ("INDEX", False),
    "function": ("FUNCTION", False),
    "procedure": ("PROCEDURE", False),
    "table function": ("TABLE FUNCTION", False),
}
_SEQUENCE_SYNTHESIS_UNSUPPORTED_DIALECTS: Final = frozenset({"spanner"})
_REFERENCE_EDGE_KINDS: Final[dict[str, DependencyEdgeKind]] = {
    "sequence": DependencyEdgeKind.SEQUENCE_USE,
    "type": DependencyEdgeKind.DEFAULT_EXPRESSION,
}
_SEQUENCE_NUMERIC_PROPERTIES: Final[tuple[tuple[str, tuple[str, ...]], ...]] = (
    ("start", ("start_value", "start_with", "start")),
    ("increment", ("increment_by", "increment_value", "increment")),
    ("minvalue", ("min_value", "minimum_value")),
    ("maxvalue", ("max_value", "maximum_value")),
)


def _ddl_dialect_or_none(dialect: str | None) -> str | None:
    """Return ``dialect`` or None when it names generic SQL."""
    if dialect is None or dialect in _GENERIC_DDL_DIALECTS:
        return None
    return dialect


def _sqlglot_dialect(dialect: str | None) -> str | None:
    """Map a data dictionary dialect name to the SQLGlot dialect used to parse and render it."""
    from sqlspec.builder._parsing_utils import _normalize_dialect

    return _normalize_dialect(_ddl_dialect_or_none(dialect))


_LOOSE_PROFILE_TYPES: Final = frozenset({
    "",
    "TEXT",
    "VARCHAR",
    "CHARACTER VARYING",
    "NVARCHAR",
    "CHAR",
    "NCHAR",
    "CHARACTER",
    "STRING",
    "CLOB",
    "NCLOB",
    "LONGTEXT",
    "MEDIUMTEXT",
    "TINYTEXT",
    "BPCHAR",
    "ANY",
    "VARIANT",
    "OBJECT",
})
_NON_COMPARABLE_PROFILE_TYPES: Final = frozenset({
    "JSON",
    "JSONB",
    "XML",
    "BLOB",
    "CLOB",
    "NCLOB",
    "BFILE",
    "LONG",
    "RAW",
    "LONG RAW",
    "BYTEA",
    "VARBINARY",
    "BINARY",
    "IMAGE",
    "STRUCT",
    "ARRAY",
    "MAP",
    "GEOMETRY",
    "GEOGRAPHY",
    "SUPER",
    "VARIANT",
})
_PROFILE_INT_RE: Final = re.compile(r"^[+-]?(?:0|[1-9]\d*)$")
_PROFILE_NUM_RE: Final = re.compile(r"^[+-]?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?$")
_PROFILE_UUID_RE: Final = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_PROFILE_DATE_RE: Final = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_PROFILE_DATETIME_RE: Final = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}")


def _profile_text_cast_type(sqlglot_dialect: str | None) -> str:
    """Return a dialect-valid text cast target for ``LENGTH(CAST(col AS ...))``."""
    if sqlglot_dialect == "oracle":
        return "VARCHAR2(4000)"
    if sqlglot_dialect == "db2":
        return "VARCHAR(32672)"
    if sqlglot_dialect == "tsql":
        return "NVARCHAR(MAX)"
    if sqlglot_dialect in {"bigquery", "spanner"}:
        return "STRING"
    if sqlglot_dialect == "mysql":
        return "CHAR"
    return "VARCHAR"


_WHITESPACE_COLLAPSE_RE: Final[re.Pattern[str]] = re.compile(r"\s+")


@lru_cache(maxsize=512)
def _identifier_boundary_pattern(name: str) -> "re.Pattern[str]":
    """Compile and cache a whole-identifier boundary regex for ``name``."""
    return re.compile(rf"(?<![\w$]){re.escape(name)}(?![\w$])", re.IGNORECASE)


def _is_non_comparable_profile_type(data_type: str, sqlglot_dialect: str | None) -> bool:
    """Return True when a column type cannot participate in ``COUNT(DISTINCT)`` or ``CAST(... AS VARCHAR)``."""
    base_type = _WHITESPACE_COLLAPSE_RE.sub(" ", data_type.split("(", 1)[0].split("<", 1)[0].strip().upper())
    if not base_type:
        return False
    if base_type in _NON_COMPARABLE_PROFILE_TYPES or base_type.endswith("[]"):
        return True
    return sqlglot_dialect == "tsql" and base_type in {"TEXT", "NTEXT"}


def _is_valid_profile_decimal(value: Any) -> bool:
    """Return True when ``value`` is a finite numeric value or decimal string."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    if isinstance(value, (float, Decimal)):
        try:
            return Decimal(str(value)).is_finite()
        except Exception:
            return False
    if isinstance(value, str) and bool(_PROFILE_NUM_RE.match(value.strip())):
        try:
            return Decimal(value.strip()).is_finite()
        except Exception:
            return False
    return False


def _decimal_digit_counts(value: Any) -> tuple[int, int]:
    """Return ``(integer_digits, fractional_digits)`` for a finite numeric sample value."""
    dec = Decimal(str(value).strip())
    _, digits, exponent = dec.as_tuple()
    exp_int = int(exponent) if isinstance(exponent, int) else 0
    total_sig = len(digits)
    if exp_int >= 0:
        return (max(1, total_sig + exp_int), 0)
    frac_digits = -exp_int
    int_digits = max(1, total_sig - frac_digits)
    return (int_digits, frac_digits)


def _is_valid_profile_date(value: Any) -> bool:
    if isinstance(value, date) and not isinstance(value, datetime):
        return True
    if not isinstance(value, str) or not _PROFILE_DATE_RE.match(value.strip()):
        return False
    try:
        date.fromisoformat(value.strip())
    except ValueError:
        return False
    return True


def _is_valid_profile_datetime(value: Any) -> bool:
    if isinstance(value, datetime):
        return True
    if not isinstance(value, str) or not _PROFILE_DATETIME_RE.match(value.strip()):
        return False
    normalized = value.strip()
    if normalized.endswith(("Z", "z")):
        normalized = f"{normalized[:-1]}+00:00"
    try:
        datetime.fromisoformat(normalized)
    except ValueError:
        return False
    return True


def _is_valid_profile_json(value: Any) -> bool:
    value_type = type(value)
    if value_type is dict or value_type is list or isinstance(value, (Mapping, list)):
        return True
    if not isinstance(value, str):
        return False
    stripped = value.strip()
    if not (
        (stripped.startswith("{") and stripped.endswith("}")) or (stripped.startswith("[") and stripped.endswith("]"))
    ):
        return False
    try:
        parsed = from_json(stripped)
    except ValueError:
        return False
    parsed_type = type(parsed)
    return parsed_type is dict or parsed_type is list or isinstance(parsed, (Mapping, list))


def _coerce_driver_value(
    value: object, type_coercion_map: "dict[type, Any]", fallback_items: "tuple[tuple[type, Any], ...]"
) -> object:
    """Unwrap ``TypedParameter`` values when not overridden and apply type coercion."""
    if type(value) is TypedParameter and TypedParameter not in type_coercion_map:
        return apply_type_coercion(value.value, type_coercion_map, fallback_items)
    return apply_type_coercion(value, type_coercion_map, fallback_items)


def _has_typed_parameter(params: Any) -> bool:
    """Return True when ``params`` is or directly contains a ``TypedParameter``."""
    params_type = type(params)
    if params_type is TypedParameter:
        return True
    if params_type is tuple or params_type is list:
        return any(type(value) is TypedParameter for value in params)
    if params_type is dict:
        return any(type(value) is TypedParameter for value in params.values())
    if isinstance(params, Mapping):
        return any(type(value) is TypedParameter for value in params.values())
    if isinstance(params, (tuple, list)):
        return any(type(value) is TypedParameter for value in params)
    return False


async def _await_rebound_cache_hit(
    awaitable: "Awaitable[SQLResult | None]",
    driver: "CommonDriverAttributesMixin",
    statement: str,
    params: "tuple[Any, ...] | list[Any] | dict[str, Any]",
    rebound_params: Any,
    exec_params: Any,
    cached: "CachedQuery",
    config: "StatementConfig",
    compiled_sql: str,
) -> "SQLResult":
    """Await a rebound async cache-hit executor, falling back without raw params on decline."""
    result = await awaitable
    if result is None:
        prepared = driver._build_cached_statement(
            statement, params, cached, rebound_params, params_are_simple=False, compiled_sql=compiled_sql
        )
        if _has_active_observability(driver):
            return await cast(
                "Awaitable[SQLResult]",
                driver._execute_cached_statement_observed(
                    prepared, compiled_sql, rebound_params, cached.operation_type
                ),
            )
        return await cast("Awaitable[SQLResult]", driver._execute_cached_statement(prepared))
    if type(result) is DMLResult:
        result._bind_source(statement, config, cached.processed_state, exec_params)
    return result
