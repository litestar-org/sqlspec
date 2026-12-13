"""Lazy sync and async session routing with explicit driver method contracts."""

import sys
from collections.abc import Generator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager, AsyncExitStack, ExitStack, contextmanager
from types import TracebackType
from typing import TYPE_CHECKING, Any, Final, Generic, Literal, Self, cast, final, overload
from uuid import UUID

from mypy_extensions import mypyc_attr
from typing_extensions import TypeVar

from sqlspec.core.cache import StatementCacheHolder
from sqlspec.core.result._base import ArrowResult, SQLResult, StackResult
from sqlspec.core.stack import StatementStack
from sqlspec.core.statement import SQL, Statement, StatementConfig
from sqlspec.driver._async import AsyncDriverAdapterBase
from sqlspec.driver._common import CommonDriverAttributesMixin
from sqlspec.driver._sql_helpers import DEFAULT_PRETTY
from sqlspec.driver._sql_helpers import convert_to_dialect as _convert_to_dialect
from sqlspec.driver._stream import _CLOSED_CONNECTION_MESSAGE, AsyncRowStream, SyncRowStream
from sqlspec.driver._sync import SyncDataDictionaryBase, SyncDriverAdapterBase
from sqlspec.exceptions import ImproperConfigurationError, RoutingContextError, SQLSpecError, TransactionError
from sqlspec.utils.routing import RoutingContext
from sqlspec.utils.tenant._context import TenantContextPayload
from sqlspec.utils.type_guards import is_statement_filter

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.builder._base import QueryBuilder
    from sqlspec.config import AsyncDatabaseConfig, NoPoolAsyncConfig, NoPoolSyncConfig, SyncDatabaseConfig
    from sqlspec.core.filters import StatementFilter
    from sqlspec.data_dictionary._types import (
        ColumnMetadata,
        ColumnProfileMetadata,
        DDLResult,
        ForeignKeyMetadata,
        IndexMetadata,
        MetadataCapabilityProfile,
        MetadataResult,
        SystemMetadataCapability,
        SystemMetadataRequest,
        SystemMetadataResult,
        TableMetadata,
        VersionInfo,
    )
    from sqlspec.observability._runtime import ObservabilityRuntime
    from sqlspec.storage.pipeline import (
        StorageBridgeJob,
        StorageCapabilities,
        StorageDestination,
        StorageFormat,
        StorageTelemetry,
    )
    from sqlspec.typing import ArrowReturnFormat, SchemaT, StatementParameters
    from sqlspec.utils.schema import DataT, ValueT

__all__ = ("AsyncRoutingSession", "SyncRoutingSession")

SyncDriverT = TypeVar("SyncDriverT", bound=SyncDriverAdapterBase, default=SyncDriverAdapterBase)
AsyncDriverT = TypeVar("AsyncDriverT", bound=AsyncDriverAdapterBase, default=AsyncDriverAdapterBase)
_ARROW_STACK_OPTIONS: Final[tuple[str, ...]] = ("return_format", "native_only", "batch_size", "arrow_schema")


@mypyc_attr(allow_interpreted_subclasses=True)
class _RoutingSessionState:
    __slots__ = (
        "_active_replica_group",
        "_bypass_tenant",
        "_closed",
        "_config",
        "_pinned_primary",
        "_preparer",
        "_primary_driver",
        "_registry_lifecycle",
        "_replica_causal_token",
        "_replica_driver",
        "_replica_group",
        "_replica_max_staleness",
        "_replica_streams",
        "_replica_strict",
        "_statement_config",
        "_tenant",
    )

    @property
    def pinned_to_primary(self) -> bool:
        """Return whether a write or transaction has pinned this facade to primary."""
        return self._pinned_primary

    @property
    def statement_config(self) -> StatementConfig:
        """Return the configuration used to prepare and classify statements."""
        return self._statement_config

    @property
    def driver_features(self) -> dict[str, Any]:
        """Return the primary configuration's driver features."""
        return cast("dict[str, Any]", self._config.driver_features)

    @property
    def observability(self) -> "ObservabilityRuntime":
        """Return the primary configuration's observability runtime."""
        return cast("ObservabilityRuntime", self._config.get_observability_runtime())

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
        """Map records to a public schema without checking out a connection."""
        return CommonDriverAttributesMixin.to_schema(data, schema_type=schema_type, normalize_nested=normalize_nested)

    def storage_capabilities(self) -> "StorageCapabilities":
        """Return primary driver storage capabilities without acquiring a connection."""
        return self._get_preparer().storage_capabilities()

    def in_transaction(self) -> bool:
        """Return whether the acquired primary owns a transaction."""
        primary = self._primary_driver
        return primary is not None and bool(primary._transaction_depth or primary._connection_in_transaction())

    def prepare_statement(
        self,
        statement: "Statement | QueryBuilder",
        parameters: "tuple[StatementParameters | StatementFilter, ...]" = (),
        *,
        statement_config: StatementConfig | None = None,
        kwargs: dict[str, Any] | None = None,
    ) -> SQL:
        """Prepare SQL through the shared driver pipeline without a physical checkout."""
        return self._prepare(statement, parameters, statement_config, kwargs or {})

    def split_script_statements(
        self, script: str, statement_config: StatementConfig, strip_trailing_semicolon: bool = False
    ) -> list[str]:
        """Split a script using the same dialect-aware rules as native drivers."""
        return self._get_preparer().split_script_statements(script, statement_config, strip_trailing_semicolon)

    def convert_to_dialect(
        self, statement: Statement, to_dialect: "DialectType | None" = None, pretty: bool = DEFAULT_PRETTY
    ) -> str:
        """Convert SQL to a target dialect without acquiring a connection."""
        return _convert_to_dialect(statement, self.statement_config.dialect, to_dialect, pretty)

    def _initialize(
        self,
        config: Any,
        replica_group: str | None,
        statement_config: StatementConfig | None,
        tenant: str | UUID | TenantContextPayload | None,
        bypass_tenant: bool,
    ) -> None:
        if bypass_tenant and tenant is not None:
            msg = "provide_routing_session() cannot combine tenant with bypass_tenant=True"
            raise ImproperConfigurationError(msg)
        self._config = config
        self._replica_group = replica_group
        self._statement_config = statement_config or config.statement_config
        self._tenant = tenant
        self._bypass_tenant = bypass_tenant
        self._closed = False
        self._pinned_primary = False
        self._registry_lifecycle = False
        self._primary_driver: Any = None
        self._replica_driver: Any = None
        self._active_replica_group: str | None = None
        self._replica_causal_token: str | None = None
        self._replica_max_staleness: float | None = None
        self._replica_strict = False
        self._replica_streams = 0
        self._preparer: CommonDriverAttributesMixin | None = None

    def _get_preparer(self) -> CommonDriverAttributesMixin:
        preparer = self._preparer
        if preparer is None:
            preparer = CommonDriverAttributesMixin(None, self._statement_config, self._config.driver_features)
            self._preparer = preparer
        return preparer

    def _cached_raw_read_only(
        self,
        statement: Any,
        parameters: "tuple[Any, ...]",
        statement_config: "StatementConfig | None",
        kwargs: "dict[str, Any]",
    ) -> bool | None:
        if type(statement) is not str:
            return None
        if statement_config is not None and statement_config is not self._statement_config:
            return None
        if kwargs and (
            "is_many" in kwargs or "is_script" in kwargs or "dialect" in kwargs or "declared_parameters" in kwargs
        ):
            return None
        if parameters:
            if (
                len(parameters) == 1
                and isinstance(parameters[0], list)
                and len(parameters[0]) > 1
                and isinstance(parameters[0][0], (tuple, list, dict))
            ):
                return None
            if any(is_statement_filter(param) for param in parameters):
                return None
        holder = self._config.driver_features.get("_statement_cache_holder")
        if not isinstance(holder, StatementCacheHolder) or holder.statement_config is not self._statement_config:
            return None
        cached = holder.query_cache.get(statement)
        if cached is None:
            return None
        return cached.operation_profile.is_read_only

    def _open_drivers(self) -> "tuple[Any, ...]":
        drivers = []
        for driver in (self._primary_driver, self._replica_driver):
            if driver is not None and driver not in drivers:
                drivers.append(driver)
        return tuple(drivers)

    def _mark_closed(self) -> None:
        """Close underlying driver connections and mark the routing session closed."""
        for driver in (self._primary_driver, self._replica_driver):
            if driver is not None:
                driver._mark_closed()
        self._primary_driver = None
        self._replica_driver = None
        self._closed = True

    def _ensure_open(self) -> None:
        if self._closed:
            msg = "Routing session is closed"
            raise SQLSpecError(msg)

    def _pin_primary(self) -> None:
        self._pinned_primary = True
        RoutingContext.mark_write(self._config.bind_key)

    def _primary_only(self) -> None:
        self._ensure_open()
        entry = RoutingContext.get_entry(self._config.bind_key)
        if entry is not None and entry.mode == "replica":
            msg = "Cannot execute a primary-only operation while RoutingContext.replica() is active"
            raise RoutingContextError(msg)
        self._pin_primary()

    def _prepare(
        self,
        statement: "SQL | Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> SQL:
        self._ensure_open()
        return self._get_preparer().prepare_statement(
            statement, parameters, statement_config=statement_config, kwargs=kwargs
        )

    def _choose_replica(self, read_only: bool) -> bool:
        entry = RoutingContext.get_entry(self._config.bind_key)
        if self.in_transaction():
            if entry is not None and entry.mode == "replica":
                msg = "Cannot route to a replica while a primary transaction is active"
                raise RoutingContextError(msg)
            if not read_only:
                self._pin_primary()
            return False
        if entry is not None and entry.mode == "replica":
            if not read_only:
                msg = "Cannot execute a non-read-only statement while RoutingContext.replica() is active"
                raise RoutingContextError(msg)
            return True
        if self._pinned_primary or (entry is not None and (entry.mode == "primary" or entry.pinned_by_write)):
            if not read_only:
                self._pin_primary()
            return False
        if not read_only:
            self._pin_primary()
            return False
        return bool(
            self._config.supports_read_routing
            or self._replica_group is not None
            or (entry is not None and entry.replica_group is not None)
        )

    @staticmethod
    def _validate_stack(stack: Any) -> None:
        if not isinstance(stack, StatementStack):
            msg = "execute_stack expects a StatementStack instance"
            raise TypeError(msg)
        if not stack:
            msg = "Cannot execute an empty StatementStack"
            raise ValueError(msg)

    def _is_stack_read_only(self, stack: StatementStack) -> bool:
        for operation in stack:
            if operation.method not in {"execute", "execute_arrow"}:
                return False
            kwargs = dict(operation.keyword_arguments or {})
            statement_config = kwargs.pop("statement_config", None)
            if operation.method == "execute_arrow":
                for option_name in _ARROW_STACK_OPTIONS:
                    kwargs.pop(option_name, None)
            if not self._prepare(operation.statement, operation.arguments, statement_config, kwargs).is_read_only():
                return False
        return True

    def _can_reuse_primary_session(self, *, strict_replica: bool) -> bool:
        if self._primary_driver is None or strict_replica:
            return False
        config_features = self._config.driver_features
        primary_features = self._primary_driver.driver_features
        return not (
            config_features.get("read_only_session")
            or config_features.get("enable_follower_reads")
            or primary_features.get("read_only_session")
            or primary_features.get("enable_follower_reads")
        )


@mypyc_attr(allow_interpreted_subclasses=True)
class SyncRoutingSession(_RoutingSessionState, Generic[SyncDriverT]):
    """Lazy synchronous session selecting replicas for provably safe reads."""

    __slots__ = ("_primary_read_stack", "_replica_stack", "_stack")

    def __init__(
        self,
        config: "SyncDatabaseConfig[Any, Any, SyncDriverT] | NoPoolSyncConfig[Any, SyncDriverT]",
        *,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | TenantContextPayload | None = None,
        bypass_tenant: bool = False,
    ) -> None:
        """Configure lazy physical checkouts and optional tenant identity."""
        self._initialize(config, replica_group, statement_config, tenant, bypass_tenant)
        self._stack = ExitStack()
        self._primary_read_stack: ExitStack | None = None
        self._replica_stack: ExitStack | None = None

    @property
    def primary_session(self) -> "SyncDriverT | None":
        """Return the acquired primary session, if one exists."""
        return cast("SyncDriverT | None", self._primary_driver)

    @property
    def replica_session(self) -> "SyncDriverT | None":
        """Return the most recently acquired replica session, if one exists."""
        return cast("SyncDriverT | None", self._replica_driver)

    @property
    def is_async(self) -> Literal[False]:
        """Return whether this facade executes asynchronously."""
        return False

    @property
    def data_dictionary(self) -> SyncDataDictionaryBase:
        """Return the primary data dictionary for explicit metadata operations."""
        self._primary_only()
        return self._acquire_primary().data_dictionary

    def __enter__(self) -> Self:
        self._ensure_open()
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> None:
        try:
            self._stack.__exit__(exc_type, exc_val, exc_tb)
        finally:
            self._mark_closed()

    def close(self) -> None:
        """Release all physical checkouts and prevent further execution."""
        self.__exit__(None, None, None)

    def begin(self) -> None:
        """Pin to primary and begin an explicit transaction."""
        self._primary_only()
        driver = self._acquire_primary()
        driver.begin()

    def commit(self) -> None:
        """Commit the acquired primary, or do nothing before primary checkout."""
        self._ensure_open()
        if self._primary_driver is not None:
            self._primary_driver.commit()

    def rollback(self) -> None:
        """Roll back the acquired primary without opening a new connection."""
        self._ensure_open()
        if self._primary_driver is not None:
            self._primary_driver.rollback()

    def create_savepoint(self, name: str) -> None:
        """Create a savepoint on primary and pin subsequent automatic reads."""
        self._primary_only()
        driver = self._acquire_primary()
        driver.create_savepoint(name)

    def release_savepoint(self, name: str) -> None:
        """Release a savepoint on an already acquired primary."""
        self._ensure_open()
        if self._primary_driver is None:
            msg = "No active primary transaction for savepoint operation"
            raise TransactionError(msg)
        self._primary_driver.release_savepoint(name)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a savepoint on an already acquired primary."""
        self._ensure_open()
        if self._primary_driver is None:
            msg = "No active primary transaction for savepoint operation"
            raise TransactionError(msg)
        self._primary_driver.rollback_to_savepoint(name)

    @contextmanager
    def transaction(self) -> Generator[Self, None, None]:
        """Own a primary transaction while preserving nested savepoint behavior.

        Yields:
            This routing facade with its primary transaction active.
        """
        self._primary_only()
        driver = self._acquire_primary()
        with driver.transaction():
            yield self

    @contextmanager
    def without_indexes(
        self, table: str, *, schema: str | None = None, concurrent: bool = False
    ) -> Generator[Any, None, None]:
        """Temporarily remove indexes using the primary's native context.

        Yields:
            The primary driver's index restoration context.
        """
        self._primary_only()
        driver = self._acquire_primary()
        with driver.without_indexes(table, schema=schema, concurrent=concurrent) as context:
            yield context

    def execute_stack(self, stack: StatementStack, *, continue_on_error: bool = False) -> tuple[StackResult, ...]:
        """Execute a stack on one connection, pinning any mixed or write stack."""
        self._ensure_open()
        self._validate_stack(stack)
        driver = (
            self._acquire_replica()
            if self._choose_replica(self._is_stack_read_only(stack))
            else self._acquire_primary()
        )
        return driver.execute_stack(stack, continue_on_error=continue_on_error)

    def execute(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SQLResult":
        """Execute a statement with parameter handling."""
        if type(statement) is str:
            raw_driver = self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return raw_driver.execute(statement, *parameters, statement_config=statement_config, **kwargs)
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.execute(sql)

    def execute_many(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        parameters: "Sequence[StatementParameters]",
        *filters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SQLResult":
        """Execute statement multiple times with different parameters."""
        self._primary_only()
        driver = self._acquire_primary()
        return driver.execute_many(statement, parameters, *filters, statement_config=statement_config, **kwargs)

    def execute_script(
        self,
        statement: "str | SQL",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SQLResult":
        """Execute a multi-statement script."""
        self._primary_only()
        driver = self._acquire_primary()
        return driver.execute_script(statement, *parameters, statement_config=statement_config, **kwargs)

    @overload
    def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT]": ...

    @overload
    def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[dict[str, Any]]": ...

    def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT] | list[dict[str, Any]]":
        """Execute a select statement and return all rows."""
        if type(statement) is str:
            raw_driver = self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return raw_driver.select(
                    statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
                )
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.select(sql, schema_type=schema_type)

    @overload
    def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT": ...

    @overload
    def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any]": ...

    def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]":
        """Execute a select statement and return exactly one row."""
        if type(statement) is str:
            raw_driver = self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return raw_driver.select_one(
                    statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
                )
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.select_one(sql, schema_type=schema_type)

    @overload
    def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | None": ...

    @overload
    def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any] | None": ...

    def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any] | None":
        """Execute a select statement and return at most one row."""
        if type(statement) is str:
            raw_driver = self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return raw_driver.select_one_or_none(
                    statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
                )
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.select_one_or_none(sql, schema_type=schema_type)

    @overload
    def select_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT": ...

    @overload
    def select_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    def select_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any":
        """Execute a select statement and return a single scalar value."""
        if type(statement) is str:
            raw_driver = self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return raw_driver.select_value(
                    statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
                )
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.select_value(sql, value_type=value_type)

    @overload
    def select_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | None": ...

    @overload
    def select_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    def select_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any | None":
        """Execute a select statement and return a single scalar value or None."""
        if type(statement) is str:
            raw_driver = self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return raw_driver.select_value_or_none(
                    statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
                )
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.select_value_or_none(sql, value_type=value_type)

    @overload
    def select_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT], int]": ...

    @overload
    def select_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[dict[str, Any]], int]": ...

    def select_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT] | list[dict[str, Any]], int]":
        """Execute a select statement and return both the data and total count."""
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.select_with_total(sql, schema_type=schema_type, count_with_window=count_with_window)

    def select_to_arrow(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: "ArrowReturnFormat" = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> "ArrowResult":
        """Execute query and return results as Apache Arrow format."""
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        return driver.select_to_arrow(
            sql, return_format=return_format, native_only=native_only, batch_size=batch_size, arrow_schema=arrow_schema
        )

    @overload
    def select_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "SyncRowStream[SchemaT]": ...

    @overload
    def select_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "SyncRowStream[dict[str, Any]]": ...

    def select_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "SyncRowStream[SchemaT] | SyncRowStream[dict[str, Any]]":
        """Execute a query and stream rows in chunks."""
        self._ensure_open()
        if chunk_size < 1:
            msg = "chunk_size must be positive"
            raise ValueError(msg)
        driver, sql = self._resolve_driver(statement, parameters, statement_config, kwargs)
        inner = driver.select_stream(sql, chunk_size=chunk_size, native_only=native_only)
        return SyncRowStream(_SyncRoutingRowSource(self, inner, driver), schema_type=schema_type)

    def select_to_storage(
        self,
        statement: "SQL | str",
        destination: "StorageDestination",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        partitioner: "dict[str, object] | None" = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
    ) -> "StorageBridgeJob":
        """Stream a SELECT statement directly into storage."""
        driver, sql = self._resolve_driver(statement, parameters, statement_config, {})
        return driver.select_to_storage(
            sql, destination, partitioner=partitioner, format_hint=format_hint, telemetry=telemetry
        )

    def load_from_arrow(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into the target table."""
        self._primary_only()
        driver = self._acquire_primary()
        return driver.load_from_arrow(
            table,
            source,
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

    def load_from_storage(
        self,
        table: str,
        source: "StorageDestination",
        *,
        file_format: "StorageFormat",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        storage_options: "dict[str, Any] | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        checkpoint_table: str | None = None,
        checkpoint_phase: str = "default",
        max_workers: int = 1,
        executor: Literal["thread", "process"] = "thread",
        arrow_schema: Any = None,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load artifacts from storage into the target table."""
        self._primary_only()
        driver = self._acquire_primary()
        return driver.load_from_storage(
            table,
            source,
            file_format=file_format,
            partitioner=partitioner,
            overwrite=overwrite,
            storage_options=storage_options,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            checkpoint_table=checkpoint_table,
            checkpoint_phase=checkpoint_phase,
            max_workers=max_workers,
            executor=executor,
            arrow_schema=arrow_schema,
            type_casts=type_casts,
        )

    def load_from_records(
        self,
        table: str,
        records: "Sequence[Mapping[str, Any]] | Sequence[Sequence[Any]]",
        *,
        columns: "list[str] | None" = None,
        overwrite: bool = False,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load in-memory dict or positional records into the target table."""
        self._primary_only()
        driver = self._acquire_primary()
        return driver.load_from_records(
            table,
            records,
            columns=columns,
            overwrite=overwrite,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            type_casts=type_casts,
        )

    @overload
    def fetch(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT]": ...

    @overload
    def fetch(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[dict[str, Any]]": ...

    def fetch(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT] | list[dict[str, Any]]":
        """Execute a select statement and return all rows."""
        return self.select(statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs)

    @overload
    def fetch_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT": ...

    @overload
    def fetch_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any]": ...

    def fetch_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]":
        """Execute a select statement and return exactly one row."""
        return self.select_one(
            statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
        )

    @overload
    def fetch_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | None": ...

    @overload
    def fetch_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any] | None": ...

    def fetch_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any] | None":
        """Execute a select statement and return at most one row."""
        return self.select_one_or_none(
            statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
        )

    @overload
    def fetch_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT": ...

    @overload
    def fetch_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    def fetch_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any":
        """Execute a select statement and return a single scalar value."""
        return self.select_value(
            statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
        )

    @overload
    def fetch_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | None": ...

    @overload
    def fetch_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    def fetch_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any | None":
        """Execute a select statement and return a single scalar value or None."""
        return self.select_value_or_none(
            statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
        )

    @overload
    def fetch_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT], int]": ...

    @overload
    def fetch_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[dict[str, Any]], int]": ...

    def fetch_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT] | list[dict[str, Any]], int]":
        """Execute a select statement and return both the data and total count."""
        return self.select_with_total(
            statement,
            *parameters,
            schema_type=schema_type,
            statement_config=statement_config,
            count_with_window=count_with_window,
            **kwargs,
        )

    def fetch_to_arrow(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: "ArrowReturnFormat" = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> "ArrowResult":
        """Execute query and return results as Apache Arrow format."""
        return self.select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=return_format,
            native_only=native_only,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    @overload
    def fetch_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "SyncRowStream[SchemaT]": ...

    @overload
    def fetch_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "SyncRowStream[dict[str, Any]]": ...

    def fetch_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "SyncRowStream[SchemaT] | SyncRowStream[dict[str, Any]]":
        """Execute a query and stream rows in chunks."""
        return self.select_stream(
            statement,
            *parameters,
            schema_type=schema_type,
            statement_config=statement_config,
            chunk_size=chunk_size,
            native_only=native_only,
            **kwargs,
        )

    def _close_open_streams(self, *, error: bool = False) -> None:
        """Close row streams held by the primary and replica sessions.

        Args:
            error: Whether the session is ending because of an error.
        """
        first_error: BaseException | None = None
        for driver in self._open_drivers():
            try:
                driver._close_open_streams(error=error)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def _release_replica(self) -> None:
        if self._replica_stack is not None or self._replica_driver is not None:
            if self._replica_streams:
                msg = "Cannot change replica policy or acquire a writer while a replica stream is open"
                raise RoutingContextError(msg)
            if self._replica_stack is None or (
                self._replica_driver is self._primary_driver and (self._pinned_primary or self.in_transaction())
            ):
                self._primary_read_stack = None
                self._replica_stack = None
                self._replica_driver = None
                return
            try:
                self._replica_stack.close()
            finally:
                if self._replica_driver is self._primary_driver:
                    self._primary_driver = None
                self._primary_read_stack = None
                self._replica_stack = None
                self._replica_driver = None

    def _release_primary_read(self) -> None:
        if self._primary_read_stack is not None:
            self._release_replica()

    def _acquire_primary(self) -> SyncDriverT:
        self._ensure_open()
        if self._primary_driver is None:
            self._release_primary_read()
            with RoutingContext.primary(self._config.bind_key):
                context = self._config.provide_session(
                    statement_config=self._statement_config, tenant=self._tenant, bypass_tenant=self._bypass_tenant
                )
                if self._registry_lifecycle:
                    from sqlspec.base import _RuntimeSyncContext

                    context = _RuntimeSyncContext(context, self._config.get_observability_runtime(), self._config)
                self._primary_driver = self._stack.enter_context(context)
        elif self._replica_streams and self._primary_driver is self._replica_driver:
            msg = "Cannot change replica policy or acquire a writer while a replica stream is open"
            raise RoutingContextError(msg)
        return cast("SyncDriverT", self._primary_driver)

    def _acquire_replica(self) -> SyncDriverT:
        self._ensure_open()
        entry = RoutingContext.get_entry(self._config.bind_key)
        replica_group = (
            entry.replica_group if entry is not None and entry.replica_group is not None else self._replica_group
        )
        causal_token = entry.causal_token if entry is not None else None
        max_staleness = entry.max_staleness_seconds if entry is not None else None
        strict_replica = entry is not None and entry.mode == "replica"
        if (
            self._replica_driver is None
            or replica_group != self._active_replica_group
            or causal_token != self._replica_causal_token
            or max_staleness != self._replica_max_staleness
            or strict_replica != self._replica_strict
        ):
            context = self._config.provide_replica_session(
                replica_group=replica_group,
                statement_config=self._statement_config,
                tenant=self._tenant,
                bypass_tenant=self._bypass_tenant,
            )
            selection_receipt = getattr(context, "_selection_receipt", None)
            self._release_replica()
            entered_context: _EnteredReadSyncContext | None = None
            if self._can_reuse_primary_session(strict_replica=strict_replica):
                token = RoutingContext._set_reusable_primary_session(self._config, self._primary_driver)
                try:
                    driver = context.__enter__()
                finally:
                    RoutingContext._reset_reusable_primary_session(token)
                if driver is self._primary_driver:
                    context.__exit__(None, None, None)
                    self._replica_driver = self._primary_driver
                    self._active_replica_group = replica_group
                    self._replica_causal_token = causal_token
                    self._replica_max_staleness = max_staleness
                    self._replica_strict = strict_replica
                    return cast("SyncDriverT", self._replica_driver)
                entered_context = _EnteredReadSyncContext(context, driver, selection_receipt)
                context = entered_context
            if self._registry_lifecycle:
                from sqlspec.base import _RuntimeReadSyncContext

                context = _RuntimeReadSyncContext(context, session=True)
            lease_stack = ExitStack()
            try:
                driver = lease_stack.enter_context(context)
            except BaseException:
                try:
                    if entered_context is not None:
                        entered_context.__exit__(*sys.exc_info())
                finally:
                    lease_stack.close()
                raise
            self._stack.enter_context(lease_stack)
            self._replica_driver = driver
            self._replica_stack = lease_stack
            managed_replicas = self._config.has_replicas
            if getattr(selection_receipt, "config", None) is self._config:
                features = self._replica_driver.driver_features
                if features.get("read_only_session") or features.get("enable_follower_reads"):
                    self._primary_read_stack = lease_stack
                elif managed_replicas and self._primary_driver is None:
                    self._primary_driver = self._replica_driver
            self._active_replica_group = replica_group
            self._replica_causal_token = causal_token
            self._replica_max_staleness = max_staleness
            self._replica_strict = strict_replica
        return cast("SyncDriverT", self._replica_driver)

    def _resolve_raw_driver(
        self,
        statement: str,
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> SyncDriverT | None:
        self._ensure_open()
        read_only = self._cached_raw_read_only(statement, parameters, statement_config, kwargs)
        if read_only is None:
            return None
        return self._acquire_replica() if self._choose_replica(read_only) else self._acquire_primary()

    def _resolve_driver(
        self,
        statement: "SQL | Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> tuple[SyncDriverT, SQL]:
        sql = self._prepare(statement, parameters, statement_config, kwargs)
        read_only = sql.is_read_only()
        if (
            type(statement) is str
            and (statement_config is None or statement_config is self._statement_config)
            and (not kwargs or "dialect" not in kwargs)
            and (not parameters or not any(is_statement_filter(param) for param in parameters))
        ):
            self._get_preparer()._cache_statement(sql)
        driver = self._acquire_replica() if self._choose_replica(read_only) else self._acquire_primary()
        return driver, sql


@mypyc_attr(allow_interpreted_subclasses=True)
class AsyncRoutingSession(_RoutingSessionState, Generic[AsyncDriverT]):
    """Lazy asynchronous session selecting replicas for provably safe reads."""

    __slots__ = ("_primary_read_stack", "_replica_stack", "_stack")

    def __init__(
        self,
        config: "AsyncDatabaseConfig[Any, Any, AsyncDriverT] | NoPoolAsyncConfig[Any, AsyncDriverT]",
        *,
        replica_group: str | None = None,
        statement_config: StatementConfig | None = None,
        tenant: str | UUID | TenantContextPayload | None = None,
        bypass_tenant: bool = False,
    ) -> None:
        """Configure lazy physical checkouts and optional tenant identity."""
        self._initialize(config, replica_group, statement_config, tenant, bypass_tenant)
        self._stack = AsyncExitStack()
        self._primary_read_stack: AsyncExitStack | None = None
        self._replica_stack: AsyncExitStack | None = None

    @property
    def primary_session(self) -> "AsyncDriverT | None":
        """Return the acquired primary session, if one exists."""
        return cast("AsyncDriverT | None", self._primary_driver)

    @property
    def replica_session(self) -> "AsyncDriverT | None":
        """Return the most recently acquired replica session, if one exists."""
        return cast("AsyncDriverT | None", self._replica_driver)

    @property
    def is_async(self) -> Literal[True]:
        """Return whether this facade executes asynchronously."""
        return True

    @property
    def data_dictionary(self) -> "_AsyncRoutingDataDictionary[AsyncDriverT]":
        """Return a lazy dictionary facade whose awaited operations use primary."""
        return _AsyncRoutingDataDictionary(self)

    async def __aenter__(self) -> Self:
        self._ensure_open()
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> None:
        try:
            await self._stack.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            self._mark_closed()

    async def aclose(self) -> None:
        """Release all physical checkouts and prevent further execution."""
        await self.__aexit__(None, None, None)

    async def begin(self) -> None:
        """Pin to primary and begin an explicit transaction."""
        self._primary_only()
        driver = await self._acquire_primary()
        await driver.begin()

    async def commit(self) -> None:
        """Commit the acquired primary, or do nothing before primary checkout."""
        self._ensure_open()
        if self._primary_driver is not None:
            await self._primary_driver.commit()

    async def rollback(self) -> None:
        """Roll back the acquired primary without opening a new connection."""
        self._ensure_open()
        if self._primary_driver is not None:
            await self._primary_driver.rollback()

    async def create_savepoint(self, name: str) -> None:
        """Create a savepoint on primary and pin subsequent automatic reads."""
        self._primary_only()
        driver = await self._acquire_primary()
        await driver.create_savepoint(name)

    async def release_savepoint(self, name: str) -> None:
        """Release a savepoint on an already acquired primary."""
        self._ensure_open()
        if self._primary_driver is None:
            msg = "No active primary transaction for savepoint operation"
            raise TransactionError(msg)
        await self._primary_driver.release_savepoint(name)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a savepoint on an already acquired primary."""
        self._ensure_open()
        if self._primary_driver is None:
            msg = "No active primary transaction for savepoint operation"
            raise TransactionError(msg)
        await self._primary_driver.rollback_to_savepoint(name)

    def transaction(self) -> AbstractAsyncContextManager[Self]:
        """Own a primary transaction while preserving nested savepoint behavior.

        Returns:
            Async context manager yielding this routing facade with its primary transaction active.
        """
        return cast("AbstractAsyncContextManager[Self]", _AsyncRoutingTransactionContext(self))

    def without_indexes(
        self, table: str, *, schema: str | None = None, concurrent: bool = False
    ) -> AbstractAsyncContextManager[Any]:
        """Temporarily remove indexes using the primary's native context.

        Returns:
            Async context manager wrapping the primary driver's index restoration context.
        """
        return cast(
            "AbstractAsyncContextManager[Any]", _AsyncRoutingWithoutIndexesContext(self, table, schema, concurrent)
        )

    async def execute_stack(self, stack: StatementStack, *, continue_on_error: bool = False) -> tuple[StackResult, ...]:
        """Execute a stack on one connection, pinning any mixed or write stack."""
        self._ensure_open()
        self._validate_stack(stack)
        driver = (
            await self._acquire_replica()
            if self._choose_replica(self._is_stack_read_only(stack))
            else await self._acquire_primary()
        )
        return await driver.execute_stack(stack, continue_on_error=continue_on_error)

    async def execute(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SQLResult":
        """Execute a statement with parameter handling."""
        if type(statement) is str:
            raw_driver = await self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return await raw_driver.execute(statement, *parameters, statement_config=statement_config, **kwargs)
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.execute(sql)

    async def execute_many(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        parameters: "Sequence[StatementParameters]",
        *filters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SQLResult":
        """Execute statement multiple times with different parameters."""
        self._primary_only()
        driver = await self._acquire_primary()
        return await driver.execute_many(statement, parameters, *filters, statement_config=statement_config, **kwargs)

    async def execute_script(
        self,
        statement: "str | SQL",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SQLResult":
        """Execute a multi-statement script."""
        self._primary_only()
        driver = await self._acquire_primary()
        return await driver.execute_script(statement, *parameters, statement_config=statement_config, **kwargs)

    @overload
    async def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT]": ...

    @overload
    async def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[dict[str, Any]]": ...

    async def select(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT] | list[dict[str, Any]]":
        """Execute a select statement and return all rows."""
        if type(statement) is str:
            raw_driver = await self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return await raw_driver.select(
                    statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
                )
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.select(sql, schema_type=schema_type)

    @overload
    async def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT": ...

    @overload
    async def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any]": ...

    async def select_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]":
        """Execute a select statement and return exactly one row."""
        if type(statement) is str:
            raw_driver = await self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return await raw_driver.select_one(
                    statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
                )
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.select_one(sql, schema_type=schema_type)

    @overload
    async def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | None": ...

    @overload
    async def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any] | None": ...

    async def select_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any] | None":
        """Execute a select statement and return at most one row."""
        if type(statement) is str:
            raw_driver = await self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return await raw_driver.select_one_or_none(
                    statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
                )
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.select_one_or_none(sql, schema_type=schema_type)

    @overload
    async def select_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT": ...

    @overload
    async def select_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    async def select_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any":
        """Execute a select statement and return a single scalar value."""
        if type(statement) is str:
            raw_driver = await self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return await raw_driver.select_value(
                    statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
                )
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.select_value(sql, value_type=value_type)

    @overload
    async def select_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | None": ...

    @overload
    async def select_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    async def select_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any | None":
        """Execute a select statement and return a single scalar value or None."""
        if type(statement) is str:
            raw_driver = await self._resolve_raw_driver(statement, parameters, statement_config, kwargs)
            if raw_driver is not None:
                return await raw_driver.select_value_or_none(
                    statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
                )
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.select_value_or_none(sql, value_type=value_type)

    @overload
    async def select_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT], int]": ...

    @overload
    async def select_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[dict[str, Any]], int]": ...

    async def select_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT] | list[dict[str, Any]], int]":
        """Execute a select statement and return both the data and total count."""
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.select_with_total(sql, schema_type=schema_type, count_with_window=count_with_window)

    async def select_to_arrow(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: "ArrowReturnFormat" = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> "ArrowResult":
        """Execute query and return results as Apache Arrow format (async)."""
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, kwargs)
        return await driver.select_to_arrow(
            sql, return_format=return_format, native_only=native_only, batch_size=batch_size, arrow_schema=arrow_schema
        )

    @overload
    def select_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "AsyncRowStream[SchemaT]": ...

    @overload
    def select_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "AsyncRowStream[dict[str, Any]]": ...

    def select_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "AsyncRowStream[SchemaT] | AsyncRowStream[dict[str, Any]]":
        """Execute a query and stream rows in chunks."""
        self._ensure_open()
        if chunk_size < 1:
            msg = "chunk_size must be positive"
            raise ValueError(msg)
        source = _AsyncRoutingRowSource(self, statement, parameters, statement_config, kwargs, chunk_size, native_only)
        return AsyncRowStream(source, schema_type=schema_type)

    async def select_to_storage(
        self,
        statement: "SQL | str",
        destination: "StorageDestination",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        partitioner: "dict[str, object] | None" = None,
        format_hint: "StorageFormat | None" = None,
        telemetry: "StorageTelemetry | None" = None,
    ) -> "StorageBridgeJob":
        """Stream a SELECT statement directly into storage."""
        driver, sql = await self._resolve_driver(statement, parameters, statement_config, {})
        return await driver.select_to_storage(
            sql, destination, partitioner=partitioner, format_hint=format_hint, telemetry=telemetry
        )

    async def load_from_arrow(
        self,
        table: str,
        source: "ArrowResult | Any",
        *,
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        telemetry: "StorageTelemetry | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load Arrow data into the target table."""
        self._primary_only()
        driver = await self._acquire_primary()
        return await driver.load_from_arrow(
            table,
            source,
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

    async def load_from_storage(
        self,
        table: str,
        source: "StorageDestination",
        *,
        file_format: "StorageFormat",
        partitioner: "dict[str, object] | None" = None,
        overwrite: bool = False,
        storage_options: "dict[str, Any] | None" = None,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        checkpoint_table: str | None = None,
        checkpoint_phase: str = "default",
        max_workers: int = 1,
        executor: Literal["thread", "process"] = "thread",
        arrow_schema: Any = None,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load artifacts from storage into the target table."""
        self._primary_only()
        driver = await self._acquire_primary()
        return await driver.load_from_storage(
            table,
            source,
            file_format=file_format,
            partitioner=partitioner,
            overwrite=overwrite,
            storage_options=storage_options,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            checkpoint_table=checkpoint_table,
            checkpoint_phase=checkpoint_phase,
            max_workers=max_workers,
            executor=executor,
            arrow_schema=arrow_schema,
            type_casts=type_casts,
        )

    async def load_from_records(
        self,
        table: str,
        records: "Sequence[Mapping[str, Any]] | Sequence[Sequence[Any]]",
        *,
        columns: "list[str] | None" = None,
        overwrite: bool = False,
        stage_table: "bool | str | None" = None,
        conflict_keys: "Sequence[str] | None" = None,
        on_conflict: Literal["update", "nothing"] = "update",
        exclude_update_columns: "Sequence[str] | None" = None,
        drop_stage_table: bool = True,
        drop_indexes: bool = False,
        concurrent_indexes: bool = False,
        type_casts: "Mapping[str, str] | None" = None,
    ) -> "StorageBridgeJob":
        """Load in-memory dict or positional records into the target table."""
        self._primary_only()
        driver = await self._acquire_primary()
        return await driver.load_from_records(
            table,
            records,
            columns=columns,
            overwrite=overwrite,
            stage_table=stage_table,
            conflict_keys=conflict_keys,
            on_conflict=on_conflict,
            exclude_update_columns=exclude_update_columns,
            drop_stage_table=drop_stage_table,
            drop_indexes=drop_indexes,
            concurrent_indexes=concurrent_indexes,
            type_casts=type_casts,
        )

    @overload
    async def fetch(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT]": ...

    @overload
    async def fetch(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[dict[str, Any]]": ...

    async def fetch(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "list[SchemaT] | list[dict[str, Any]]":
        """Execute a select statement and return all rows."""
        return await self.select(
            statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
        )

    @overload
    async def fetch_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT": ...

    @overload
    async def fetch_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any]": ...

    async def fetch_one(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any]":
        """Execute a select statement and return exactly one row."""
        return await self.select_one(
            statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
        )

    @overload
    async def fetch_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | None": ...

    @overload
    async def fetch_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "dict[str, Any] | None": ...

    async def fetch_one_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "SchemaT | dict[str, Any] | None":
        """Execute a select statement and return at most one row."""
        return await self.select_one_or_none(
            statement, *parameters, schema_type=schema_type, statement_config=statement_config, **kwargs
        )

    @overload
    async def fetch_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT": ...

    @overload
    async def fetch_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    async def fetch_value(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any":
        """Execute a select statement and return a single scalar value."""
        return await self.select_value(
            statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
        )

    @overload
    async def fetch_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT]",
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | None": ...

    @overload
    async def fetch_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: None = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> Any: ...

    async def fetch_value_or_none(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        value_type: "type[ValueT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> "ValueT | Any | None":
        """Execute a select statement and return a single scalar value or None."""
        return await self.select_value_or_none(
            statement, *parameters, value_type=value_type, statement_config=statement_config, **kwargs
        )

    @overload
    async def fetch_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT], int]": ...

    @overload
    async def fetch_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[dict[str, Any]], int]": ...

    async def fetch_with_total(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> "tuple[list[SchemaT] | list[dict[str, Any]], int]":
        """Execute a select statement and return both the data and total count."""
        return await self.select_with_total(
            statement,
            *parameters,
            schema_type=schema_type,
            statement_config=statement_config,
            count_with_window=count_with_window,
            **kwargs,
        )

    async def fetch_to_arrow(
        self,
        statement: "Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        statement_config: "StatementConfig | None" = None,
        return_format: "ArrowReturnFormat" = "table",
        native_only: bool = False,
        batch_size: int | None = None,
        arrow_schema: Any = None,
        **kwargs: Any,
    ) -> "ArrowResult":
        """Execute query and return results as Apache Arrow format (async)."""
        return await self.select_to_arrow(
            statement,
            *parameters,
            statement_config=statement_config,
            return_format=return_format,
            native_only=native_only,
            batch_size=batch_size,
            arrow_schema=arrow_schema,
            **kwargs,
        )

    @overload
    def fetch_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT]",
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "AsyncRowStream[SchemaT]": ...

    @overload
    def fetch_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: None = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "AsyncRowStream[dict[str, Any]]": ...

    def fetch_stream(
        self,
        statement: "SQL | Statement | QueryBuilder",
        /,
        *parameters: "StatementParameters | StatementFilter",
        schema_type: "type[SchemaT] | None" = None,
        statement_config: "StatementConfig | None" = None,
        chunk_size: int = 1000,
        native_only: bool = False,
        **kwargs: Any,
    ) -> "AsyncRowStream[SchemaT] | AsyncRowStream[dict[str, Any]]":
        """Execute a query and stream rows in chunks."""
        return self.select_stream(
            statement,
            *parameters,
            schema_type=schema_type,
            statement_config=statement_config,
            chunk_size=chunk_size,
            native_only=native_only,
            **kwargs,
        )

    async def _close_open_streams(self, *, error: bool = False) -> None:
        """Close row streams held by the primary and replica sessions.

        Args:
            error: Whether the session is ending because of an error.
        """
        first_error: BaseException | None = None
        for driver in self._open_drivers():
            try:
                await driver._close_open_streams(error=error)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    async def _release_replica(self) -> None:
        if self._replica_stack is not None or self._replica_driver is not None:
            if self._replica_streams:
                msg = "Cannot change replica policy or acquire a writer while a replica stream is open"
                raise RoutingContextError(msg)
            if self._replica_stack is None or (
                self._replica_driver is self._primary_driver and (self._pinned_primary or self.in_transaction())
            ):
                self._primary_read_stack = None
                self._replica_stack = None
                self._replica_driver = None
                return
            try:
                await self._replica_stack.aclose()
            finally:
                if self._replica_driver is self._primary_driver:
                    self._primary_driver = None
                self._primary_read_stack = None
                self._replica_stack = None
                self._replica_driver = None

    async def _release_primary_read(self) -> None:
        if self._primary_read_stack is not None:
            await self._release_replica()

    async def _acquire_primary(self) -> AsyncDriverT:
        self._ensure_open()
        if self._primary_driver is None:
            await self._release_primary_read()
            with RoutingContext.primary(self._config.bind_key):
                context = self._config.provide_session(
                    statement_config=self._statement_config, tenant=self._tenant, bypass_tenant=self._bypass_tenant
                )
                if self._registry_lifecycle:
                    from sqlspec.base import _RuntimeAsyncContext

                    context = _RuntimeAsyncContext(context, self._config.get_observability_runtime(), self._config)
                self._primary_driver = await self._stack.enter_async_context(context)
        elif self._replica_streams and self._primary_driver is self._replica_driver:
            msg = "Cannot change replica policy or acquire a writer while a replica stream is open"
            raise RoutingContextError(msg)
        return cast("AsyncDriverT", self._primary_driver)

    async def _acquire_replica(self) -> AsyncDriverT:
        self._ensure_open()
        entry = RoutingContext.get_entry(self._config.bind_key)
        replica_group = (
            entry.replica_group if entry is not None and entry.replica_group is not None else self._replica_group
        )
        causal_token = entry.causal_token if entry is not None else None
        max_staleness = entry.max_staleness_seconds if entry is not None else None
        strict_replica = entry is not None and entry.mode == "replica"
        if (
            self._replica_driver is None
            or replica_group != self._active_replica_group
            or causal_token != self._replica_causal_token
            or max_staleness != self._replica_max_staleness
            or strict_replica != self._replica_strict
        ):
            context = self._config.provide_replica_session(
                replica_group=replica_group,
                statement_config=self._statement_config,
                tenant=self._tenant,
                bypass_tenant=self._bypass_tenant,
            )
            selection_receipt = getattr(context, "_selection_receipt", None)
            await self._release_replica()
            entered_context: _EnteredReadAsyncContext | None = None
            if self._can_reuse_primary_session(strict_replica=strict_replica):
                token = RoutingContext._set_reusable_primary_session(self._config, self._primary_driver)
                try:
                    driver = await context.__aenter__()
                finally:
                    RoutingContext._reset_reusable_primary_session(token)
                if driver is self._primary_driver:
                    await context.__aexit__(None, None, None)
                    self._replica_driver = self._primary_driver
                    self._active_replica_group = replica_group
                    self._replica_causal_token = causal_token
                    self._replica_max_staleness = max_staleness
                    self._replica_strict = strict_replica
                    return cast("AsyncDriverT", self._replica_driver)
                entered_context = _EnteredReadAsyncContext(context, driver, selection_receipt)
                context = entered_context
            if self._registry_lifecycle:
                from sqlspec.base import _RuntimeReadAsyncContext

                context = _RuntimeReadAsyncContext(context, session=True)
            lease_stack = AsyncExitStack()
            enter_exc_info: tuple[type[BaseException] | None, BaseException | None, TracebackType | None] | None = None
            driver = None
            try:
                driver = await lease_stack.enter_async_context(context)
            except BaseException:
                enter_exc_info = sys.exc_info()
            if enter_exc_info is not None:
                close_error: BaseException | None = None
                if entered_context is not None:
                    try:
                        await entered_context.__aexit__(*enter_exc_info)
                    except BaseException as exc:
                        close_error = exc
                await lease_stack.aclose()
                if close_error is not None:
                    raise close_error
                if enter_exc_info[1] is not None:
                    raise enter_exc_info[1]
            await self._stack.enter_async_context(lease_stack)
            self._replica_driver = driver
            self._replica_stack = lease_stack
            managed_replicas = self._config.has_replicas
            if getattr(selection_receipt, "config", None) is self._config:
                features = self._replica_driver.driver_features
                if features.get("read_only_session") or features.get("enable_follower_reads"):
                    self._primary_read_stack = lease_stack
                elif managed_replicas and self._primary_driver is None:
                    self._primary_driver = self._replica_driver
            self._active_replica_group = replica_group
            self._replica_causal_token = causal_token
            self._replica_max_staleness = max_staleness
            self._replica_strict = strict_replica
        return cast("AsyncDriverT", self._replica_driver)

    async def _resolve_raw_driver(
        self,
        statement: str,
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> AsyncDriverT | None:
        self._ensure_open()
        read_only = self._cached_raw_read_only(statement, parameters, statement_config, kwargs)
        if read_only is None:
            return None
        return await self._acquire_replica() if self._choose_replica(read_only) else await self._acquire_primary()

    async def _resolve_driver(
        self,
        statement: "SQL | Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
    ) -> tuple[AsyncDriverT, SQL]:
        sql = self._prepare(statement, parameters, statement_config, kwargs)
        read_only = sql.is_read_only()
        if (
            type(statement) is str
            and (statement_config is None or statement_config is self._statement_config)
            and (not kwargs or "dialect" not in kwargs)
            and (not parameters or not any(is_statement_filter(param) for param in parameters))
        ):
            self._get_preparer()._cache_statement(sql)
        driver = await self._acquire_replica() if self._choose_replica(read_only) else await self._acquire_primary()
        return driver, sql


@final
class _SyncRoutingRowSource:
    """Retain the current replica lease until the native stream closes."""

    __slots__ = ("_inner_stream", "_routing_session", "_tracked")

    def __init__(self, session: SyncRoutingSession[Any], inner: SyncRowStream[dict[str, Any]], driver: Any) -> None:
        self._routing_session = session
        self._inner_stream = inner
        self._tracked = driver is session._replica_driver
        if self._tracked:
            session._replica_streams += 1

    @property
    def column_types(self) -> dict[str, str] | None:
        """Expose native stream type metadata."""
        return self._inner_stream.column_types

    def start(self) -> None:
        self._require_open_inner()
        self._inner_stream._source.start()

    def fetch_chunk(self) -> list[dict[str, Any]]:
        self._require_open_inner()
        return self._inner_stream._source.fetch_chunk()

    def close(self, error: bool = False) -> None:
        try:
            self._inner_stream._source.close(error=error)
        finally:
            if self._tracked:
                self._routing_session._replica_streams -= 1
                self._tracked = False

    def _require_open_inner(self) -> None:
        if self._inner_stream._session_closed:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)


@final
class _AsyncRoutingRowSource:
    """Acquire the selected session only when an async stream starts consuming."""

    __slots__ = (
        "_chunk_size",
        "_inner_stream",
        "_kwargs",
        "_native_only",
        "_parameters",
        "_routing_session",
        "_statement",
        "_statement_config",
        "_tracked",
    )

    def __init__(
        self,
        session: AsyncRoutingSession[Any],
        statement: "SQL | Statement | QueryBuilder",
        parameters: tuple[Any, ...],
        statement_config: StatementConfig | None,
        kwargs: dict[str, Any],
        chunk_size: int,
        native_only: bool,
    ) -> None:
        self._routing_session = session
        self._statement = statement
        self._parameters = parameters
        self._statement_config = statement_config
        self._kwargs = kwargs
        self._chunk_size = chunk_size
        self._native_only = native_only
        self._inner_stream: AsyncRowStream[dict[str, Any]] | None = None
        self._tracked = False

    @property
    def column_types(self) -> dict[str, str] | None:
        """Expose native stream type metadata after lazy acquisition."""
        return self._inner_stream.column_types if self._inner_stream is not None else None

    async def start(self) -> None:
        driver, sql = await self._routing_session._resolve_driver(
            self._statement, self._parameters, self._statement_config, self._kwargs
        )
        inner = driver.select_stream(sql, chunk_size=self._chunk_size, native_only=self._native_only)
        self._inner_stream = inner
        self._tracked = driver is self._routing_session._replica_driver
        if self._tracked:
            self._routing_session._replica_streams += 1
        await inner._source.start()

    async def fetch_chunk(self) -> list[dict[str, Any]]:
        if self._inner_stream is None:
            return []
        if self._inner_stream._session_closed:
            raise ImproperConfigurationError(_CLOSED_CONNECTION_MESSAGE)
        return await self._inner_stream._source.fetch_chunk()

    async def close(self, error: bool = False) -> None:
        if self._inner_stream is not None:
            try:
                await self._inner_stream._source.close(error=error)
            finally:
                self._inner_stream = None
                if self._tracked:
                    self._routing_session._replica_streams -= 1
                    self._tracked = False


@final
class _AsyncRoutingDataDictionary(Generic[AsyncDriverT]):
    """Resolve primary lazily for asynchronous dictionary operations."""

    __slots__ = ("_routing_session",)

    def __init__(self, session: AsyncRoutingSession[AsyncDriverT]) -> None:
        self._routing_session = session

    async def get_metadata_capabilities(
        self, driver: Any, domains: "Sequence[str] | None" = None
    ) -> "MetadataCapabilityProfile":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_metadata_capabilities(primary, domains)

    async def get_system_metadata_capabilities(
        self, driver: Any, domains: "Sequence[str] | None" = None
    ) -> "tuple[SystemMetadataCapability, ...]":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_system_metadata_capabilities(primary, domains)

    async def get_schemas(self, driver: Any) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_schemas(primary)

    async def get_objects(self, driver: Any, schema: "str | None" = None) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_objects(primary, schema)

    async def get_table_details(self, driver: Any, table: str, schema: "str | None" = None) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_table_details(primary, table, schema)

    async def get_constraints(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_constraints(primary, table, schema)

    async def get_views(self, driver: Any, schema: "str | None" = None) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_views(primary, schema)

    async def get_routines(self, driver: Any, schema: "str | None" = None) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_routines(primary, schema)

    async def get_privileges(
        self, driver: Any, object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_privileges(primary, object_name, schema)

    async def get_dependencies(
        self, driver: Any, object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_dependencies(primary, object_name, schema)

    async def get_sequences(self, driver: Any, schema: "str | None" = None) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_sequences(primary, schema)

    async def get_types(self, driver: Any, schema: "str | None" = None) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_types(primary, schema)

    async def get_ddl(
        self,
        driver: Any,
        object_name: str,
        schema: "str | None" = None,
        *,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_ddl(
            primary,
            object_name,
            schema,
            object_type=object_type,
            include_dependencies=include_dependencies,
            prefer_native=prefer_native,
            redact=redact,
            target_dialect=target_dialect,
        )

    async def get_object_ddl(
        self,
        driver: Any,
        object_name: str,
        *,
        schema: "str | None" = None,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_object_ddl(
            primary,
            object_name,
            schema=schema,
            object_type=object_type,
            include_dependencies=include_dependencies,
            prefer_native=prefer_native,
            redact=redact,
            target_dialect=target_dialect,
        )

    async def get_schema_ddl(
        self,
        driver: Any,
        schema: "str | None" = None,
        *,
        include_domains: "Sequence[str] | None" = None,
        exclude_domains: "Sequence[str] | None" = None,
        exclude_tables: "Sequence[str] | None" = (),
        direction: "Literal['create', 'drop']" = "create",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "MetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_schema_ddl(
            primary,
            schema,
            include_domains=include_domains,
            exclude_domains=exclude_domains,
            exclude_tables=exclude_tables,
            direction=direction,
            include_dependencies=include_dependencies,
            prefer_native=prefer_native,
            redact=redact,
            target_dialect=target_dialect,
        )

    async def get_table_profile(
        self,
        driver: Any,
        table: str,
        schema: "str | None" = None,
        *,
        sample_size: int = 1000,
        target_dialect: "str | None" = None,
    ) -> "list[ColumnProfileMetadata]":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_table_profile(
            primary, table, schema, sample_size=sample_size, target_dialect=target_dialect
        )

    async def infer_table_ddl_from_data(
        self,
        driver: Any,
        table: str,
        schema: "str | None" = None,
        *,
        target_table: "str | None" = None,
        target_dialect: "str | None" = None,
        sample_size: int = 1000,
        primary_key: "str | Sequence[str] | None" = None,
    ) -> "DDLResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.infer_table_ddl_from_data(
            primary,
            table,
            schema,
            target_table=target_table,
            target_dialect=target_dialect,
            sample_size=sample_size,
            primary_key=primary_key,
        )

    async def get_system_metadata(
        self, driver: Any, request: "SystemMetadataRequest | str | None" = None, **kwargs: Any
    ) -> "SystemMetadataResult":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_system_metadata(primary, request, **kwargs)

    async def get_version(self, driver: Any) -> "VersionInfo | None":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_version(primary)

    async def get_feature_flag(self, driver: Any, feature: str) -> bool:
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_feature_flag(primary, feature)

    async def get_optimal_type(self, driver: Any, type_category: str) -> str:
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_optimal_type(primary, type_category)

    async def get_tables(self, driver: Any, schema: "str | None" = None) -> "list[TableMetadata]":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_tables(primary, schema)

    async def get_columns(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ColumnMetadata]":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_columns(primary, table, schema)

    async def get_indexes(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[IndexMetadata]":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_indexes(primary, table, schema)

    async def get_foreign_keys(
        self, driver: Any, table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ForeignKeyMetadata]":
        """Delegate metadata lookup to the primary native dictionary."""
        self._routing_session._primary_only()
        primary = await self._routing_session._acquire_primary()
        return await primary.data_dictionary.get_foreign_keys(primary, table, schema)


@final
class _EnteredReadSyncContext:
    """Adapt an already-entered sync read context onto a lifetime stack."""

    __slots__ = ("_closed", "_context", "_driver", "_selection_receipt")

    def __init__(self, context: AbstractContextManager[Any], driver: Any, selection_receipt: Any) -> None:
        self._context = context
        self._driver = driver
        self._selection_receipt = selection_receipt
        self._closed = False

    def __enter__(self) -> Any:
        return self._driver

    def __exit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> bool | None:
        if self._closed:
            return None
        self._closed = True
        return self._context.__exit__(exc_type, exc_val, exc_tb)


@final
class _EnteredReadAsyncContext:
    """Adapt an already-entered async read context onto a lifetime stack."""

    __slots__ = ("_closed", "_context", "_driver", "_selection_receipt")

    def __init__(self, context: AbstractAsyncContextManager[Any], driver: Any, selection_receipt: Any) -> None:
        self._context = context
        self._driver = driver
        self._selection_receipt = selection_receipt
        self._closed = False

    async def __aenter__(self) -> Any:
        return self._driver

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> bool | None:
        if self._closed:
            return None
        self._closed = True
        return await self._context.__aexit__(exc_type, exc_val, exc_tb)


@final
class _AsyncRoutingTransactionContext:
    """Async context manager owning a primary transaction for AsyncRoutingSession."""

    __slots__ = ("_inner", "_session")

    def __init__(self, session: AsyncRoutingSession[Any]) -> None:
        self._session = session
        self._inner: AbstractAsyncContextManager[Any] | None = None

    async def __aenter__(self) -> AsyncRoutingSession[Any]:
        self._session._primary_only()
        driver = await self._session._acquire_primary()
        inner = driver.transaction()
        await inner.__aenter__()
        self._inner = inner
        return self._session

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> bool | None:
        inner = self._inner
        self._inner = None
        if inner is None:
            return None
        return await inner.__aexit__(exc_type, exc_val, exc_tb)


@final
class _AsyncRoutingWithoutIndexesContext:
    """Async context manager delegating index teardown to the primary driver."""

    __slots__ = ("_concurrent", "_inner", "_schema", "_session", "_table")

    def __init__(self, session: AsyncRoutingSession[Any], table: str, schema: str | None, concurrent: bool) -> None:
        self._session = session
        self._table = table
        self._schema = schema
        self._concurrent = concurrent
        self._inner: AbstractAsyncContextManager[Any] | None = None

    async def __aenter__(self) -> Any:
        self._session._primary_only()
        driver = await self._session._acquire_primary()
        inner = driver.without_indexes(self._table, schema=self._schema, concurrent=self._concurrent)
        result = await inner.__aenter__()
        self._inner = inner
        return result

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> bool | None:
        inner = self._inner
        self._inner = None
        if inner is None:
            return None
        return await inner.__aexit__(exc_type, exc_val, exc_tb)
