"""arrow-odbc database configuration."""

import contextlib
import threading
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, NotRequired, Self, TypedDict, cast

from sqlspec.adapters.arrow_odbc._typing import (
    ArrowOdbcConnection,
    ArrowOdbcError,
    ArrowOdbcSessionContext,
    TextEncoding,
    arrow_odbc_connect,
    enable_odbc_connection_pooling,
)
from sqlspec.adapters.arrow_odbc.core import (
    apply_driver_features,
    build_connection_config,
    build_statement_config,
    create_mapped_exception,
    default_statement_config,
    resolve_dialect_from_dbms_name,
)
from sqlspec.adapters.arrow_odbc.driver import ArrowOdbcDriver
from sqlspec.config import ExtensionConfigs, NoPoolSyncConfig
from sqlspec.core.cache import StatementCacheHolder, resolve_statement_cache_size
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.core.config_runtime import seed_runtime_driver_features
from sqlspec.driver import SyncPoolConnectionContext, SyncPoolSessionFactory
from sqlspec.exceptions import ImproperConfigurationError, redact_connection_secrets
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.utils.config_tools import parse_odbc_connection_string
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.type_guards import supports_close

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType
    from uuid import UUID

    from sqlspec.core import StatementConfig
    from sqlspec.observability import ObservabilityConfig
    from sqlspec.utils.tenant import TenantContextPayload

__all__ = ("ArrowOdbcConfig", "ArrowOdbcConnectionParams", "ArrowOdbcDriverFeatures")


_DRIVER_POOLING_ENABLED = False
_DRIVER_POOLING_LOCK: Final = threading.Lock()


class ArrowOdbcConnectionParams(TypedDict):
    """ODBC connection parameters compiled into an ``arrow-odbc`` connection string."""

    connection_string: NotRequired[str]
    """Full ODBC ``KEY=VALUE;...`` connection string overridden by explicit keyword fields."""
    dsn: NotRequired[str]
    """Registered ODBC Data Source Name (``DSN=...``)."""
    driver: NotRequired[str]
    """Installed ODBC driver name or library path (``Driver={...}``)."""
    server: NotRequired[str]
    """Target database server address or ``host,port`` endpoint."""
    host: NotRequired[str]
    """Hostname alias used when ``server`` is not specified."""
    port: NotRequired[int]
    """Target server TCP port (combined as ``Server=host,port`` for SQL Server or emitted as ``Port=...`` otherwise)."""
    database: NotRequired[str]
    """Target catalog or database name (``Database=...``)."""
    application_intent: NotRequired[str]
    """SQL Server availability group routing intent (``ReadWrite`` or ``ReadOnly``)."""
    uid: NotRequired[str]
    """ODBC authentication user identifier forwarded as ``arrow_odbc.connect(user=...)`` and stripped from the ODBC connection string."""
    pwd: NotRequired[str]
    """ODBC authentication password forwarded as ``arrow_odbc.connect(password=...)`` and stripped from the ODBC connection string."""
    user: NotRequired[str]
    """Alias forwarded as ``arrow_odbc.connect(user=...)`` and stripped from the ODBC connection string."""
    password: NotRequired[str]
    """Alias forwarded as ``arrow_odbc.connect(password=...)`` and stripped from the ODBC connection string."""
    trusted_connection: NotRequired[bool | str]
    """Use integrated OS or Kerberos authentication (``Trusted_Connection``)."""
    trust_server_certificate: NotRequired[bool | str]
    """Trust self-signed server TLS certificates without CA chain validation."""
    encrypt: NotRequired[bool | str]
    """Require or configure TLS encryption on the ODBC connection."""
    login_timeout: NotRequired[int]
    """Connection login timeout in seconds forwarded to ``arrow_odbc.connect``."""
    login_timeout_sec: NotRequired[int]
    """Alias for ``login_timeout`` in seconds."""
    packet_size: NotRequired[int]
    """Network packet size in bytes negotiated by the ODBC driver."""
    entra_id: NotRequired[str]
    """Microsoft Entra ID bearer token forwarded to ``arrow_odbc.connect``."""
    autocommit: NotRequired[bool]
    """Initial connection autocommit state (defaults to ``True``)."""
    extra: NotRequired[dict[str, Any]]
    """Additional ODBC connection-string attributes merged verbatim. Explicit options take precedence."""


class ArrowOdbcDriverFeatures(TypedDict):
    """``arrow-odbc`` driver feature flags controlling Arrow batch sizing, dialect hints, and codecs."""

    chunk_size: NotRequired[int]
    """Maximum rows per Arrow ``RecordBatch`` fetched from ODBC cursors (defaults to ``65536``)."""
    max_bytes_per_batch: NotRequired[int]
    """Upper memory budget in bytes per Arrow ``RecordBatch`` buffer."""
    max_text_size: NotRequired[int]
    """Maximum byte length allocated for unbounded ``VARCHAR(MAX)`` / ``TEXT`` columns."""
    max_binary_size: NotRequired[int]
    """Maximum byte length allocated for unbounded ``VARBINARY(MAX)`` / ``BLOB`` columns."""
    fetch_concurrently: NotRequired[bool]
    """Prefetch the next ODBC batch on a background Rust thread while Arrow batches are consumed."""
    query_timeout_sec: NotRequired[int]
    """Per-statement ODBC query execution timeout in seconds."""
    payload_text_encoding: NotRequired["TextEncoding"]
    """Wire text encoding enum (``TextEncoding.AUTO``, ``TextEncoding.UTF8``, or ``TextEncoding.UTF16``) passed to ``arrow-odbc``."""
    enable_pooling: NotRequired[bool]
    """Enable process-global ODBC driver-manager connection pooling prior to first connect (defaults to ``False``)."""
    connection_string: NotRequired[str]
    """Resolved connection string inspected for SQL dialect auto-detection."""
    dbms_name: NotRequired[str]
    """Database engine hint (such as ``'PostgreSQL'``, ``'Microsoft SQL Server'``, ``'Db2'``, or ``'SQLite'``) selecting the SQLGlot dialect."""
    connection_autocommit: NotRequired[bool]
    """Effective autocommit baseline derived from ``connection_config['autocommit']``."""
    enable_lowercase_column_names: NotRequired[bool]
    """Normalize unquoted uppercase column names to lowercase (defaults to ``True`` on Db2 and ``False`` elsewhere)."""
    json_serializer: "NotRequired[Callable[[Any], str]]"
    """Serializer converting dict/list parameters to JSON text (defaults to ``sqlspec.utils.serializers.to_json``)."""
    json_deserializer: "NotRequired[Callable[[str], Any]]"
    """Deserializer parsing JSON text payloads (defaults to ``sqlspec.utils.serializers.from_json``)."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec table-backed event channel support."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event queue backend name (``'poll_queue'``)."""
    on_connection_create: "NotRequired[Callable[[ArrowOdbcConnection], None]]"
    """Callback invoked with the raw ``arrow_odbc.Connection`` immediately after connect."""


_ARROW_ODBC_FEATURE_KEYS: Final[frozenset[str]] = frozenset(ArrowOdbcDriverFeatures.__annotations__) - {
    "connection_string"
}
_DERIVED_ALIAS_GROUPS: Final[tuple[frozenset[str], ...]] = (
    frozenset({"login_timeout", "login_timeout_sec"}),
    frozenset({"user", "uid", "username"}),
    frozenset({"password", "pwd"}),
    frozenset({"server", "host", "hostname", "address", "addr"}),
    frozenset({"database", "db"}),
)
_DERIVED_CONNECTION_STRING_RESET_KEYS: Final[frozenset[str]] = frozenset({
    "dsn",
    "driver",
    "server",
    "host",
    "hostname",
    "address",
    "addr",
    "port",
    "protocol",
    "database",
    "db",
    "uid",
    "user",
    "username",
    "pwd",
    "password",
    "trusted_connection",
    "trust_server_certificate",
    "trustservercertificate",
    "encrypt",
    "application_intent",
    "applicationintent",
    "app",
    "wsid",
})


class ArrowOdbcConnectionContext(SyncPoolConnectionContext):
    """Context manager for arrow-odbc connections."""

    __slots__ = ("_connection",)

    def __init__(self, config: "ArrowOdbcConfig") -> None:
        super().__init__(config)
        self._connection: ArrowOdbcConnection | None = None

    def __enter__(self) -> "ArrowOdbcConnection":
        self._connection = self._config.create_connection()
        return cast("ArrowOdbcConnection", self._connection)

    def __exit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "bool | None":
        if self._connection is not None:
            connection = self._connection
            self._connection = None
            _release_arrow_odbc_connection(self._config, connection, exc_type)
        return None


class _ArrowOdbcSessionConnectionHandler(SyncPoolSessionFactory):
    """Session connection handler for no-pool arrow-odbc sessions."""

    __slots__ = ("_connection",)

    def __init__(self, config: "ArrowOdbcConfig") -> None:
        super().__init__(config)
        self._connection: ArrowOdbcConnection | None = None

    def acquire_connection(self) -> "ArrowOdbcConnection":
        self._connection = self._config.create_connection()
        return cast("ArrowOdbcConnection", self._connection)

    def release_connection(self, _conn: "ArrowOdbcConnection", **kwargs: Any) -> None:
        if self._connection is None:
            return
        connection = self._connection
        self._connection = None
        _release_arrow_odbc_connection(
            self._config,
            connection,
            kwargs.get("exc_type"),
            already_rolled_back=bool(kwargs.get("already_rolled_back", False)),
        )


class ArrowOdbcConfig(NoPoolSyncConfig[ArrowOdbcConnection, ArrowOdbcDriver]):
    """Configuration for synchronous arrow-odbc connections."""

    driver_type: "ClassVar[type[ArrowOdbcDriver]]" = ArrowOdbcDriver
    connection_type: "ClassVar[type[ArrowOdbcConnection]]" = ArrowOdbcConnection
    supports_transactional_ddl: "ClassVar[bool]" = False
    supports_native_arrow_export: "ClassVar[bool]" = True
    supports_native_arrow_import: "ClassVar[bool]" = True
    supports_arrow_streaming: "ClassVar[bool]" = True
    supports_native_row_streaming: "ClassVar[bool]" = True
    supports_native_parquet_export: "ClassVar[bool]" = False
    supports_native_parquet_import: "ClassVar[bool]" = False
    supports_reliable_rowcount: "ClassVar[bool]" = False
    type_coercion_capabilities: "ClassVar[TypeCoercionCapabilities]" = TypeCoercionCapabilities(
        datetime_binding="iso_text", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    _connection_context_class: "ClassVar[type[ArrowOdbcConnectionContext]]" = ArrowOdbcConnectionContext
    _session_factory_class: "ClassVar[type[_ArrowOdbcSessionConnectionHandler]]" = _ArrowOdbcSessionConnectionHandler
    _session_context_class: "ClassVar[type[ArrowOdbcSessionContext]]" = ArrowOdbcSessionContext
    _default_statement_config = default_statement_config
    __slots__ = ("_explicit_driver_features", "_explicit_statement_config", "_user_connection_hook")

    def __init__(
        self,
        *,
        connection_config: "ArrowOdbcConnectionParams | dict[str, Any] | None" = None,
        connection_instance: "ArrowOdbcConnection | None" = None,
        migration_config: "dict[str, Any] | None" = None,
        statement_config: "StatementConfig | None" = None,
        driver_features: "ArrowOdbcDriverFeatures | dict[str, Any] | None" = None,
        bind_key: str | None = None,
        extension_config: "ExtensionConfigs | None" = None,
        observability_config: "ObservabilityConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Initialize arrow-odbc configuration."""
        normalized = dict(connection_config) if connection_config else {}
        extra = normalized.get("extra")
        if extra is not None and not isinstance(extra, Mapping):
            msg = "The 'extra' field in connection_config must be a mapping."
            raise ImproperConfigurationError(msg)
        if isinstance(extra, Mapping):
            normalized["extra"] = dict(extra)
        self._explicit_driver_features = dict(driver_features or {})
        self._explicit_statement_config = statement_config
        statement_config, features = _prepare_arrow_odbc_features(normalized, statement_config, driver_features)
        self._user_connection_hook = cast(
            "Callable[[ArrowOdbcConnection], None] | None", features.pop("on_connection_create", None)
        )

        super().__init__(
            connection_config=normalized,
            connection_instance=connection_instance,
            migration_config=migration_config,
            statement_config=statement_config,
            driver_features=features,
            bind_key=bind_key,
            extension_config=extension_config,
            observability_config=observability_config,
            **kwargs,
        )

    def derive_pool(self, **overrides: Any) -> Self:
        """Derive a reader while recomputing generated endpoint and dialect settings."""
        super_overrides = dict(overrides)
        conn_overrides = dict(super_overrides.get("connection_config_overrides") or {})
        feat_overrides = dict(super_overrides.get("driver_features_overrides") or {})
        explicit_features = dict(self._explicit_driver_features)
        explicit_features.update(feat_overrides)
        has_conn_overrides = "connection_config_overrides" in super_overrides
        has_feat_overrides = "driver_features_overrides" in super_overrides
        for key in tuple(super_overrides):
            if key in {"connection_config_overrides", "driver_features_overrides"}:
                continue
            if key == "connection_string":
                conn_overrides[key] = super_overrides.pop(key)
                has_conn_overrides = True
            elif key in _ARROW_ODBC_FEATURE_KEYS:
                val = super_overrides.pop(key)
                feat_overrides[key] = val
                explicit_features[key] = val
                has_feat_overrides = True
        if has_conn_overrides:
            super_overrides["connection_config_overrides"] = conn_overrides
        if has_feat_overrides:
            super_overrides["driver_features_overrides"] = feat_overrides
        derived = super().derive_pool(**super_overrides)
        explicit_statement = overrides.get("statement_config") or self._explicit_statement_config
        derived._explicit_driver_features = explicit_features
        derived._explicit_statement_config = explicit_statement
        derived.statement_config, features = _prepare_arrow_odbc_features(
            derived.connection_config, explicit_statement, explicit_features
        )
        derived._user_connection_hook = features.pop("on_connection_create", self._user_connection_hook)
        derived_features = seed_runtime_driver_features(features, derived.storage_capabilities())
        derived_features["_statement_cache_holder"] = StatementCacheHolder(
            derived.statement_config, resolve_statement_cache_size(derived_features)
        )
        derived.driver_features = derived_features
        return derived

    def create_connection(self) -> "ArrowOdbcConnection":
        """Create and return a new arrow-odbc connection."""
        if self.connection_instance is not None:
            return cast("ArrowOdbcConnection", self.connection_instance)
        try:
            _apply_driver_pooling(bool(self.driver_features.get("enable_pooling", False)))
            dialect = _resolve_connection_dialect_hint(self.driver_features)
            connection_string, connect_kwargs = build_connection_config(self.connection_config, dialect=dialect)
            connection = cast("ArrowOdbcConnection", arrow_odbc_connect(connection_string, **connect_kwargs))
            if self._user_connection_hook is not None:
                try:
                    self._user_connection_hook(connection)
                except BaseException:
                    with contextlib.suppress(Exception):
                        _close_arrow_odbc_connection(connection)
                    raise
            return cast("ArrowOdbcConnection", connection)
        except ImproperConfigurationError:
            raise
        except ArrowOdbcError as exc:
            raise create_mapped_exception(exc) from exc
        except Exception as exc:
            msg = f"Could not configure arrow-odbc connection. Error: {redact_connection_secrets(str(exc))}"
            raise ImproperConfigurationError(msg) from exc

    def provide_connection(self, *args: Any, **kwargs: Any) -> "ArrowOdbcConnectionContext":
        """Provide a connection context manager."""
        return ArrowOdbcConnectionContext(self)

    def provide_session(
        self,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        tenant: "str | UUID | TenantContextPayload | None" = None,
        bypass_tenant: bool = False,
        **kwargs: Any,
    ) -> "ArrowOdbcSessionContext":
        """Provide a driver session context manager."""
        if tenant is not None or bypass_tenant:
            msg = "This adapter does not support tenant_strategy or explicit tenant sessions"
            raise ImproperConfigurationError(msg)
        handler = _ArrowOdbcSessionConnectionHandler(self)
        return ArrowOdbcSessionContext(
            acquire_connection=handler.acquire_connection,
            release_connection=handler.release_connection,
            statement_config=statement_config or self.statement_config,
            driver_features=self.driver_features,
            prepare_driver=self._prepare_driver,
        )

    def get_signature_namespace(self) -> "dict[str, Any]":
        """Get the signature namespace for ArrowOdbcConfig types."""
        namespace = super().get_signature_namespace()
        namespace.update({
            "ArrowOdbcConfig": ArrowOdbcConfig,
            "ArrowOdbcConnection": ArrowOdbcConnection,
            "ArrowOdbcConnectionContext": ArrowOdbcConnectionContext,
            "ArrowOdbcConnectionParams": ArrowOdbcConnectionParams,
            "ArrowOdbcDriver": ArrowOdbcDriver,
            "ArrowOdbcDriverFeatures": ArrowOdbcDriverFeatures,
            "ArrowOdbcSessionContext": ArrowOdbcSessionContext,
        })
        return namespace

    def get_event_runtime_hints(self) -> "EventRuntimeHints":
        """Return polling defaults suitable for generic ODBC sources."""
        return EventRuntimeHints(poll_interval=2.0, lease_seconds=60, retention_seconds=172_800)

    def _prepare_derived_connection_config(
        self, config: dict[str, Any], overrides: "Mapping[str, Any]"
    ) -> dict[str, Any]:
        overrides_lower = {str(key).lower() for key in overrides}
        has_extra_override = "extra" in overrides_lower
        extra_overrides = overrides.get("extra")
        overrides_all_lower = set(overrides_lower)
        if isinstance(extra_overrides, Mapping):
            overrides_all_lower.update(str(key).lower() for key in extra_overrides)
        has_explicit_conn_str = any(
            value is not None for key, value in overrides.items() if str(key).lower() == "connection_string"
        )
        existing_extra = dict(config["extra"]) if isinstance(config.get("extra"), Mapping) else None
        if "connection_string" in overrides_lower:
            for key in tuple(config):
                lowered = str(key).lower()
                if lowered in _DERIVED_CONNECTION_STRING_RESET_KEYS and lowered not in overrides_lower:
                    config.pop(key, None)
            if not has_extra_override:
                config.pop("extra", None)
                existing_extra = None
            elif has_explicit_conn_str and existing_extra is not None:
                existing_extra = {
                    k: v
                    for k, v in existing_extra.items()
                    if str(k).lower() not in _DERIVED_CONNECTION_STRING_RESET_KEYS or str(k).lower() in overrides_lower
                }
        for group in _DERIVED_ALIAS_GROUPS:
            if overrides_all_lower & group:
                for key in tuple(config):
                    lowered = str(key).lower()
                    if lowered in group and lowered not in overrides_lower:
                        config.pop(key, None)
                if existing_extra is not None and (not has_extra_override or bool(overrides_lower & group)):
                    existing_extra = {k: v for k, v in existing_extra.items() if str(k).lower() not in group}
        if existing_extra is not None:
            if existing_extra:
                config["extra"] = existing_extra
            else:
                config.pop("extra", None)
        return config

    def _build_replica_spec_overrides(self, spec_input: "str | bool | Mapping[str, Any]") -> dict[str, Any]:
        if isinstance(spec_input, str):
            return {"connection_config_overrides": {"connection_string": spec_input}}
        if spec_input is True:
            connection_string, _ = build_connection_config(self.connection_config)
            database = {key.lower(): value for key, value in parse_odbc_connection_string(connection_string)}.get(
                "database"
            )
            if (
                _resolve_connection_dialect_hint(self.driver_features) != "mssql"
                or not database
                or not database.strip()
            ):
                msg = "ODBC read-only intent requires a SQL Server connection with a target database"
                raise ImproperConfigurationError(msg)
            return {"connection_config_overrides": {"application_intent": "ReadOnly"}}
        return super()._build_replica_spec_overrides(spec_input)


def _apply_driver_pooling(requested: bool) -> None:
    """Apply the ODBC driver manager's process-global connection pooling switch.

    The upstream switch can only be turned on once, before the first connection
    in the process. Declining it is therefore not a decision that can be latched:
    only an opt-in is recorded, and a later configuration that does not ask for
    pooling simply inherits it.

    Args:
        requested: Whether this configuration asks for driver-level pooling.
    """
    global _DRIVER_POOLING_ENABLED
    if not requested:
        return
    with _DRIVER_POOLING_LOCK:
        if _DRIVER_POOLING_ENABLED:
            return
        enable_odbc_connection_pooling()
        _DRIVER_POOLING_ENABLED = True


def _apply_json_serializer_override(statement_config: "StatementConfig", features: dict[str, Any]) -> "StatementConfig":
    serializer = cast("Callable[[Any], str] | None", features.get("json_serializer"))
    deserializer = cast("Callable[[str], Any] | None", features.get("json_deserializer"))
    if serializer is to_json and deserializer is from_json:
        return statement_config
    return statement_config.replace(
        parameter_config=statement_config.parameter_config.with_json_serializers(
            serializer or to_json, deserializer=deserializer
        )
    )


def _close_arrow_odbc_connection(connection: "ArrowOdbcConnection") -> None:
    """Close connection objects from compatible wrappers when they expose close()."""
    if supports_close(connection):
        connection.close()


def _release_arrow_odbc_connection(
    config: "ArrowOdbcConfig",
    connection: "ArrowOdbcConnection",
    exc_type: "type[BaseException] | None",
    *,
    already_rolled_back: bool = False,
) -> None:
    """Close an owned connection, or roll back and preserve a caller-supplied connection_instance."""
    if config.connection_instance is None or connection is not config.connection_instance:
        _close_arrow_odbc_connection(connection)
        return
    if connection is None:
        msg = "Expected active arrow_odbc connection_instance"
        raise RuntimeError(msg)
    if already_rolled_back or config.driver_features.get("connection_autocommit", True):
        return
    try:
        connection.rollback()
    except BaseException:
        if exc_type is None:
            raise


def _resolve_connection_dialect_hint(features: "Mapping[str, Any]") -> str | None:
    for key in ("dbms_name", "connection_string"):
        value = features.get(key)
        if not value:
            continue
        resolved = resolve_dialect_from_dbms_name(str(value))
        if resolved != "sqlite" or "sqlite" in str(value).lower():
            return resolved
    return None


def _resolve_driver_or_dsn(effective: "Mapping[str, Any]") -> str | None:
    """Return the winning ``driver`` or ``dsn`` hint honoring top-level over ``extra`` precedence."""
    extra = effective.get("extra")
    extra_map = extra if isinstance(extra, Mapping) else {}
    for wanted in ("driver", "dsn"):
        for source in (effective, extra_map):
            for key, value in source.items():
                if str(key).lower() == wanted and value is not None:
                    return str(value)
    return None


def _prepare_arrow_odbc_features(
    normalized: dict[str, Any], statement_config: "StatementConfig | None", driver_features: "Mapping[str, Any] | None"
) -> tuple["StatementConfig", dict[str, Any]]:
    effective = dict(normalized)
    configured, features = apply_driver_features(statement_config or default_statement_config, driver_features)
    dialect_hint = _resolve_connection_dialect_hint(features)
    if effective:
        connection_string, connect_kwargs = build_connection_config(effective, dialect=dialect_hint)
        features.setdefault("connection_string", redact_connection_secrets(connection_string))
        features["connection_autocommit"] = bool(connect_kwargs.get("autocommit", True))
    else:
        features["connection_autocommit"] = True
    driver_or_dsn = _resolve_driver_or_dsn(effective)
    if driver_or_dsn is not None:
        features.setdefault("dbms_name", driver_or_dsn)
    return (configured if statement_config is not None else _resolve_statement_config(features)), features


def _resolve_statement_config(features: dict[str, Any]) -> "StatementConfig":
    dialect = _resolve_connection_dialect_hint(features) or "sqlite"
    if dialect == "sqlite":
        return _apply_json_serializer_override(default_statement_config, features)
    if dialect == "mssql":
        return _apply_json_serializer_override(build_statement_config(dialect="tsql"), features)
    return _apply_json_serializer_override(build_statement_config(dialect=dialect), features)
