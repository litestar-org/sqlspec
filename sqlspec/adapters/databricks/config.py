"""Databricks SQL Warehouse database configuration with bounded connection pooling."""

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, TypedDict, cast
from urllib.parse import parse_qsl, unquote, urlsplit

from sqlspec.adapters.databricks._typing import (
    DatabricksConnection,
    DatabricksCursor,
    DatabricksRawCursor,
    DatabricksSessionContext,
)
from sqlspec.adapters.databricks.core import (
    POOL_CONFIG_KEYS,
    apply_driver_features,
    create_mapped_exception,
    default_statement_config,
    is_databricks_error,
    merge_databricks_derive_overrides,
    normalize_connection_params,
    resolve_paramstyle,
)
from sqlspec.adapters.databricks.data_dictionary import DatabricksSyncDataDictionary
from sqlspec.adapters.databricks.driver import DatabricksDriver, DatabricksExceptionHandler
from sqlspec.adapters.databricks.migrations import DatabricksSyncMigrationTracker
from sqlspec.adapters.databricks.pool import DatabricksConnectionPool
from sqlspec.adapters.databricks.tenant import DatabricksCatalogSchemaStrategy, DatabricksTenantLease
from sqlspec.adapters.databricks.type_converter import DatabricksOutputConverter
from sqlspec.config import ExtensionConfigs, MigrationConfig, SyncDatabaseConfig
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.tenant import SyncTenantStrategy, TenantStrategyShorthand
from sqlspec.driver import SyncPoolConnectionContext, SyncPoolSessionFactory
from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.typing import import_optional

if TYPE_CHECKING:
    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig

__all__ = (
    "DatabricksConfig",
    "DatabricksConnectionParams",
    "DatabricksDriverFeatures",
    "DatabricksPoolConnectionContext",
    "DatabricksPoolParams",
)

_MAX_REPLICA_PATH_SEGMENTS: Final[int] = 2
_REPLICA_BOOL_KEYS: Final[frozenset[str]] = frozenset({"ignore_transactions", "_use_arrow_native_complex_types"})


class DatabricksConnectionParams(TypedDict):
    """Connection options forwarded to the Databricks SQL Connector for Python."""

    server_hostname: NotRequired[str]
    """Databricks workspace host name, such as ``adb-12345.12.azuredatabricks.net``."""
    http_path: NotRequired[str]
    """SQL Warehouse HTTP path, such as ``/sql/1.0/warehouses/<id>``."""
    access_token: NotRequired[str]
    """Personal access token or bearer token for Databricks authentication."""
    auth_type: NotRequired[Literal["databricks-oauth", "oauth-m2m", "pat"]]
    """Authentication mode shorthand: ``databricks-oauth``, ``oauth-m2m``, or ``pat``."""
    client_id: NotRequired[str]
    """Service principal OAuth client identifier for ``oauth-m2m`` authentication."""
    client_secret: NotRequired[str]
    """Service principal OAuth client secret for ``oauth-m2m`` authentication."""
    credentials_provider: NotRequired[Callable[[], Any]]
    """Zero-argument callback compatible with ``databricks-sdk`` ``Config.authenticate``."""
    catalog: NotRequired[str]
    """Initial Unity Catalog name selected for the session."""
    schema: NotRequired[str]
    """Initial schema name selected for the session."""
    http_headers: NotRequired[Sequence[tuple[str, str]]]
    """Additional HTTP headers sent with SQL Warehouse Thrift requests."""
    session_configuration: NotRequired[Mapping[str, Any]]
    """Spark SQL session configuration parameters applied when opening the session."""
    query_tags: NotRequired[Mapping[str, str]]
    """Key-value query tags forwarded to Databricks query history."""
    ignore_transactions: NotRequired[bool]
    """Ignore DB-API transaction calls on standard Delta tables; defaults to ``True``."""
    _use_arrow_native_complex_types: NotRequired[bool]
    """Decode Arrow complex types natively in Cloud Fetch results; defaults to ``True``."""
    staging_allowed_local_path: NotRequired[str | Path | Sequence[str | Path]]
    """Allowed local filesystem path or paths for Unity Catalog Volumes ``PUT INTO`` staging."""
    _user_agent_entry: NotRequired[str]
    """Custom user-agent product entry reported to Databricks SQL Warehouses."""
    paramstyle: NotRequired[Literal["qmark", "named"]]
    """Connector parameter binding style (``qmark`` or ``named``); defaults to ``qmark``."""
    dsn: NotRequired[str]
    """Optional ``databricks://`` connection URL parsed with explicit options taking precedence."""
    extra: NotRequired[Mapping[str, Any]]
    """Additional connector keyword arguments, with explicit modeled options taking precedence."""


class DatabricksPoolParams(DatabricksConnectionParams):
    """Databricks connection options and bounded pool settings."""

    pool_min_size: NotRequired[int]
    """Number of physical sessions opened when constructing the pool; defaults to ``0``."""
    pool_max_size: NotRequired[int]
    """Maximum number of simultaneously owned sessions; defaults to ``5``."""
    pool_timeout: NotRequired[float]
    """Maximum seconds waiting for an available pool slot; defaults to ``30.0``."""
    pool_recycle_seconds: NotRequired[int]
    """Maximum connection lifetime in seconds; ``0`` disables recycling; defaults to ``3600``."""
    health_check_interval: NotRequired[float]
    """Idle seconds between connection health checks; defaults to ``60.0``."""


class DatabricksDriverFeatures(TypedDict):
    """Databricks codec, staging, correlation, and event settings."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Serialize structured parameters to JSON text."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Decode Databricks semi-structured result values."""
    on_connection_create: NotRequired[Callable[[DatabricksConnection], None]]
    """Callback invoked for each newly opened physical connection."""
    enable_lowercase_column_names: NotRequired[bool]
    """Lowercase implicitly uppercase result names while preserving mixed-case aliases; defaults to ``True``."""
    enable_json_deserialization: NotRequired[bool]
    """Decode VARIANT, STRUCT, ARRAY, MAP, and JSON result values with ``json_deserializer``; defaults to ``True``."""
    enable_query_tag_correlation: NotRequired[bool]
    """Attach statement correlation metadata to Databricks query tags; defaults to ``False``."""
    enable_volume_staging: NotRequired[bool]
    """Enable Unity Catalog Volumes Parquet staging for large bulk loads; defaults to ``False``."""
    staging_volume_path: NotRequired[str | None]
    """Unity Catalog Volumes prefix starting with ``/Volumes/`` used for staged Parquet loads; defaults to ``None``."""
    stage_parquet_threshold_rows: NotRequired[int]
    """Minimum row count selecting Volumes Parquet staging; defaults to ``1000``."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec table-backed event channels; defaults to ``True``."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event backend used for Databricks table queues (``'poll_queue'``)."""
    tenant_strategy: NotRequired[SyncTenantStrategy | TenantStrategyShorthand | None]
    """Opt-in tenant strategy, or shorthand, applied to every session and connection lease."""


class DatabricksPoolConnectionContext(SyncPoolConnectionContext):
    """Acquire a pooled Databricks connection for a context block."""

    __slots__ = ()


class _DatabricksPoolSessionFactory(SyncPoolSessionFactory):
    """Acquire and release a pooled connection for a Databricks driver session."""

    __slots__ = ()


class DatabricksConfig(SyncDatabaseConfig[DatabricksConnection, DatabricksConnectionPool, DatabricksDriver]):
    """Configure Databricks SQL Warehouse sessions, authentication, and bounded pooling."""

    adapter_name: ClassVar[str | None] = "databricks"
    connection_type: "ClassVar[type[DatabricksConnection]]" = DatabricksConnection
    driver_type: ClassVar[type[DatabricksDriver]] = DatabricksDriver
    migration_tracker_type: ClassVar[type[Any]] = DatabricksSyncMigrationTracker
    supports_tenant_strategy: ClassVar[bool] = True
    tenant_strategy_shorthands: ClassVar[frozenset[str]] = frozenset({"default", "catalog_schema"})
    tenant_strategy_type: ClassVar[type[Any] | None] = DatabricksCatalogSchemaStrategy
    tenant_lease_type: ClassVar[type[Any] | None] = DatabricksTenantLease
    supports_transactions: ClassVar[bool] = False
    supports_transactional_ddl: ClassVar[bool] = False
    supports_migration_schemas: ClassVar[bool] = True
    supports_native_arrow_export: ClassVar[bool] = True
    supports_native_arrow_import: ClassVar[bool] = True
    supports_arrow_streaming: ClassVar[bool] = True
    supports_native_parquet_export: ClassVar[bool] = True
    supports_native_parquet_import: ClassVar[bool] = True
    storage_partition_strategies: ClassVar[tuple[str, ...]] = ("fixed", "rows_per_chunk")
    type_coercion_capabilities: ClassVar[TypeCoercionCapabilities] = TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="text"
    )
    _connection_context_class: ClassVar[type[DatabricksPoolConnectionContext]] = DatabricksPoolConnectionContext
    _session_factory_class: ClassVar[type[_DatabricksPoolSessionFactory]] = _DatabricksPoolSessionFactory
    _session_context_class: ClassVar[type[DatabricksSessionContext]] = DatabricksSessionContext
    _default_statement_config = default_statement_config

    def __init__(
        self,
        *,
        connection_config: DatabricksPoolParams | dict[str, Any] | None = None,
        connection_instance: DatabricksConnectionPool | None = None,
        migration_config: dict[str, Any] | MigrationConfig | None = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: DatabricksDriverFeatures | dict[str, Any] | None = None,
        bind_key: str | None = None,
        extension_config: ExtensionConfigs | None = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize independent Databricks connection and statement settings."""
        raw = dict(connection_config or {})
        extra = raw.get("extra")
        provider = raw.get(
            "credentials_provider", extra.get("credentials_provider") if isinstance(extra, Mapping) else None
        )
        if provider is not None and not callable(provider):
            msg = "Databricks credentials_provider must be callable"
            raise ImproperConfigurationError(msg)
        normalize_connection_params(raw, require_endpoint=False)
        paramstyle = resolve_paramstyle(raw)
        processed_statement, features = apply_driver_features(statement_config, driver_features, paramstyle=paramstyle)
        super().__init__(
            connection_config=raw,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=processed_statement,
            driver_features=features,
            bind_key=bind_key,
            extension_config=extension_config,
            observability_config=observability_config,
            **kwargs,
        )

    def create_connection(self) -> "DatabricksConnection":
        """Open a standalone connection whose lifecycle belongs to the caller."""
        self._require_leased_tenant_connection()
        connector = import_optional("databricks.sql")
        if connector is None:
            raise MissingDependencyError(package="databricks-sql-connector", install_package="databricks")
        params = normalize_connection_params(self.connection_config, require_endpoint=True)
        try:
            connection = cast("DatabricksConnection", connector.connect(**params))
        except Exception as exc:
            if is_databricks_error(exc):
                raise create_mapped_exception(exc) from exc
            raise
        try:
            self.get_observability_runtime().emit_connection_create_sync(connection)
        except BaseException:
            connection.close()
            raise
        return connection

    def get_event_runtime_hints(self) -> EventRuntimeHints:
        """Return polling and lease defaults suitable for Databricks SQL Warehouses."""
        return EventRuntimeHints(
            poll_interval=2.0, lease_seconds=60, retention_seconds=172_800, select_for_update=False, skip_locked=False
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return Databricks public types used by framework dependency injection."""
        namespace = super().get_signature_namespace()
        namespace.update({
            "DatabricksCatalogSchemaStrategy": DatabricksCatalogSchemaStrategy,
            "DatabricksConfig": DatabricksConfig,
            "DatabricksConnection": DatabricksConnection,
            "DatabricksConnectionParams": DatabricksConnectionParams,
            "DatabricksConnectionPool": DatabricksConnectionPool,
            "DatabricksCursor": DatabricksCursor,
            "DatabricksDriver": DatabricksDriver,
            "DatabricksDriverFeatures": DatabricksDriverFeatures,
            "DatabricksExceptionHandler": DatabricksExceptionHandler,
            "DatabricksOutputConverter": DatabricksOutputConverter,
            "DatabricksPoolConnectionContext": DatabricksPoolConnectionContext,
            "DatabricksPoolParams": DatabricksPoolParams,
            "DatabricksRawCursor": DatabricksRawCursor,
            "DatabricksSessionContext": DatabricksSessionContext,
            "DatabricksSyncDataDictionary": DatabricksSyncDataDictionary,
            "DatabricksSyncMigrationTracker": DatabricksSyncMigrationTracker,
            "DatabricksTenantLease": DatabricksTenantLease,
        })
        return namespace

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: Mapping[str, Any]
    ) -> dict[str, Any]:
        base = dict(config)
        for mapping_key in ("session_configuration", "query_tags"):
            if (
                mapping_key in overrides
                and mapping_key in self.connection_config
                and config.get(mapping_key) is overrides[mapping_key]
            ):
                base[mapping_key] = self.connection_config[mapping_key]
        return merge_databricks_derive_overrides(base, overrides)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(spec_input, str):
            return super()._build_replica_spec_overrides(spec_input)
        stripped = spec_input.strip()
        if not stripped:
            msg = "Databricks replicas require a SQL Warehouse http_path or databricks:// URL"
            raise ImproperConfigurationError(msg)
        if stripped.lower().startswith("databricks://"):
            options = _parse_replica_url(stripped)
        else:
            if (
                "://" in stripped
                or not stripped.startswith("/")
                or len(stripped) <= 1
                or any(char.isspace() for char in stripped)
            ):
                msg = "Databricks replicas require a SQL Warehouse http_path starting with '/' or databricks:// URL"
                raise ImproperConfigurationError(msg)
            options = {"http_path": stripped}
        return {"connection_config_overrides": options}

    def _create_pool(self) -> DatabricksConnectionPool:
        return DatabricksConnectionPool(
            self.connection_config,
            min_size=self.connection_config.get("pool_min_size", 0),
            max_size=self.connection_config.get("pool_max_size", 5),
            timeout=self.connection_config.get("pool_timeout", 30.0),
            recycle_seconds=self.connection_config.get("pool_recycle_seconds", 3600),
            health_check_interval=self.connection_config.get("health_check_interval", 60.0),
            observability_runtime=self.get_observability_runtime(),
        )

    def _close_pool(self) -> None:
        if self.connection_instance is not None:
            self.connection_instance.close()


def _parse_bool_query_value(key: str, value: str) -> bool:
    lowered = value.strip().lower()
    if lowered in {"1", "true", "yes"}:
        return True
    if lowered in {"0", "false", "no"}:
        return False
    msg = f"Databricks replica query parameter {key!r} must be a boolean, got {value!r}"
    raise ImproperConfigurationError(msg)


def _parse_replica_url(url: str) -> dict[str, Any]:
    parsed = urlsplit(url)
    if parsed.scheme.lower() != "databricks":
        msg = f"Databricks replica URL must use the databricks:// scheme, got {parsed.scheme!r}"
        raise ImproperConfigurationError(msg)
    if not parsed.hostname:
        msg = "Databricks replica URLs require a non-empty server hostname"
        raise ImproperConfigurationError(msg)
    options: dict[str, Any] = {"server_hostname": parsed.hostname}
    if parsed.password is not None and parsed.password != "":
        options["access_token"] = unquote(parsed.password)
    raw_path = parsed.path.strip("/")
    if raw_path:
        raw_segments = raw_path.split("/")
        if any(not segment for segment in raw_segments):
            msg = f"Databricks replica URL path contains empty segments: {url!r}"
            raise ImproperConfigurationError(msg)
        if len(raw_segments) > _MAX_REPLICA_PATH_SEGMENTS:
            msg = "Databricks replica URLs support at most catalog and schema path segments"
            raise ImproperConfigurationError(msg)
        options["catalog"] = unquote(raw_segments[0])
        if len(raw_segments) == _MAX_REPLICA_PATH_SEGMENTS:
            options["schema"] = unquote(raw_segments[1])
    for key, value in parse_qsl(parsed.query, keep_blank_values=True):
        if key in POOL_CONFIG_KEYS or key == "dsn":
            continue
        if key in _REPLICA_BOOL_KEYS:
            options[key] = _parse_bool_query_value(key, value)
        elif value != "" or key == "paramstyle":
            options[key] = value
    return options
