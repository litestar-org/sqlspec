"""Databricks connection normalization, parameter profiles, exception mapping, and result helpers."""

import math
import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final, Literal, final
from urllib.parse import parse_qsl, unquote, urlsplit

from mypy_extensions import mypyc_attr

from sqlspec.adapters.databricks.type_converter import DatabricksOutputConverter
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.statement import StatementConfig
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    MissingDependencyError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.typing import import_optional
from sqlspec.utils._config_aliases import parse_bool_option
from sqlspec.utils.arrow_helpers import build_empty_arrow_table
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.uuids import uuid4

__all__ = (
    "DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS",
    "IMPLICIT_UPPER_COLUMN_PATTERN",
    "POOL_CONFIG_KEYS",
    "apply_driver_features",
    "build_copy_into_volume_sql",
    "build_empty_arrow_table_from_description",
    "build_profile",
    "build_put_volume_sql",
    "build_remove_volume_sql",
    "build_statement_config",
    "build_volume_stage_path",
    "collect_rows",
    "create_mapped_exception",
    "databricks_type_code_to_arrow_type",
    "default_statement_config",
    "descriptor_column_name",
    "descriptor_type_code",
    "driver_profile",
    "extract_session_query_tags",
    "format_databricks_identifier",
    "has_explicit_paramstyle",
    "is_databricks_error",
    "is_local_path_allowed",
    "merge_databricks_derive_overrides",
    "normalize_column_names",
    "normalize_connection_params",
    "normalize_execute_parameters",
    "normalize_many_parameters",
    "parse_databricks_dsn",
    "resolve_column_names",
    "resolve_paramstyle",
    "resolve_rowcount",
    "validate_staging_volume_path",
)

DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS: Final[int] = 1000
IMPLICIT_UPPER_COLUMN_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A(?!\d)[A-Z0-9_]+\Z")
POOL_CONFIG_KEYS: Final[frozenset[str]] = frozenset({
    "pool_min_size",
    "pool_max_size",
    "pool_timeout",
    "pool_recycle_seconds",
    "health_check_interval",
})
_COLUMN_CACHE_MAX_SIZE: Final[int] = 256
_MIN_VOLUME_PATH_SEGMENTS: Final[int] = 3
_ASCII_SPACE: Final[int] = 0x20
_ASCII_DEL: Final[int] = 0x7F
_DEFAULT_DECIMAL_PRECISION: Final[int] = 38
_DEFAULT_DECIMAL_SCALE: Final[int] = 9
_DECIMAL_ARGS_PATTERN: Final[re.Pattern[str]] = re.compile(r"\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)")
_TYPE_TOKEN_SPLIT_PATTERN: Final[re.Pattern[str]] = re.compile(r"[<\(\s]+")
_DESC_TYPE_CODE_INDEX: Final[int] = 1
_DESC_PRECISION_INDEX: Final[int] = 4
_DESC_SCALE_INDEX: Final[int] = 5
_DESC_NULLABLE_INDEX: Final[int] = 6
_VALID_AUTH_TYPES: Final[frozenset[str]] = frozenset({
    "azure-oauth",
    "azure-sp-m2m",
    "databricks-oauth",
    "oauth-m2m",
    "pat",
})
_VALID_PARAMSTYLES: Final[frozenset[str]] = frozenset({"qmark", "named"})
_MAX_IDENTIFIER_PARTS: Final[int] = 3
_MAX_DSN_PATH_SEGMENTS: Final[int] = 2
_MIN_PORT: Final[int] = 1
_MAX_PORT: Final[int] = 65535
_HEADER_PAIR_LEN: Final[int] = 2
_QUALIFIED_IDENTIFIER_PART: Final[re.Pattern[str]] = re.compile(
    r"[ \t]*(`(?:[^`]|``)+`|[A-Za-z_][A-Za-z0-9_$]*)[ \t]*(\.|\Z)"
)
_DSN_BOOL_KEYS: Final[frozenset[str]] = frozenset({
    "_disable_pandas",
    "_enable_ssl",
    "_respect_server_retry_after_header",
    "_telemetry_circuit_breaker_enabled",
    "_tls_no_verify",
    "_tls_verify_hostname",
    "_use_arrow_native_complex_types",
    "enable_geospatial_support",
    "enable_metric_view_metadata",
    "enable_query_result_lz4_compression",
    "enable_telemetry",
    "escape_catalog_name",
    "fetch_autocommit_from_server",
    "force_enable_telemetry",
    "ignore_transactions",
    "oauth_token_cache_enabled",
    "use_cloud_fetch",
    "use_hybrid_disposition",
    "use_kernel",
    "use_sea",
})
_DSN_INT_KEYS: Final[frozenset[str]] = frozenset({
    "_pool_connections",
    "_pool_maxsize",
    "_port",
    "_retry_max_redirects",
    "_retry_stop_after_attempts_count",
    "max_download_threads",
    "oauth_redirect_port",
    "pool_maxsize",
    "telemetry_batch_size",
})
_DSN_PORT_KEYS: Final[frozenset[str]] = frozenset({"_port", "oauth_redirect_port"})
_DSN_FLOAT_KEYS: Final[frozenset[str]] = frozenset({
    "_retry_delay_default",
    "_retry_delay_max",
    "_retry_delay_min",
    "_retry_stop_after_attempts_duration",
    "_socket_timeout",
})
_DSN_EXPAND_TRIGGER_KEYS: Final[frozenset[str]] = frozenset({
    "server_hostname",
    "http_path",
    "auth_type",
    "access_token",
    "credentials_provider",
    "client_id",
    "client_secret",
})
_HTTP_RATE_LIMIT: Final[int] = 429
_HTTP_UNAUTHORIZED: Final[int] = 401
_HTTP_FORBIDDEN: Final[int] = 403
_CONNECTION_ERROR_CLASSES: Final[tuple[str, ...]] = (
    "INVALID_SESSION",
    "SESSION_CLOSED",
    "SESSION_EXPIRED",
    "CONNECTION_CLOSED",
)
_CONNECTION_MESSAGE_MARKERS: Final[tuple[str, ...]] = (
    "session already closed",
    "session is closed",
    "invalid session",
    "session handle",
    "connection closed",
    "connection is closed",
    "connection refused",
    "connection reset",
    "broken pipe",
)
_RATE_LIMIT_CLASSES: Final[tuple[str, ...]] = ("TOO_MANY_REQUESTS", "REQUEST_LIMIT_EXCEEDED")
_PERMISSION_CLASSES: Final[tuple[str, ...]] = ("PERMISSION_DENIED", "UNAUTHORIZED", "INSUFFICIENT_PERMISSIONS")
_TIMEOUT_CLASSES: Final[tuple[str, ...]] = ("QUERY_CANCELED", "QUERY_CANCELLED", "STATEMENT_TIMEOUT")
_TIMEOUT_MESSAGE_MARKERS: Final[tuple[str, ...]] = (
    "timed out",
    "timeout",
    "query canceled",
    "query cancelled",
    "operation canceled",
    "operation cancelled",
    "statement canceled",
    "statement cancelled",
)
_NOT_FOUND_SQLSTATES: Final[frozenset[str]] = frozenset({"42P01", "42704"})
_NOT_FOUND_CLASSES: Final[tuple[str, ...]] = (
    "TABLE_OR_VIEW_NOT_FOUND",
    "SCHEMA_NOT_FOUND",
    "CATALOG_NOT_FOUND",
    "VOLUME_NOT_FOUND",
    "UNRESOLVED_COLUMN",
)
_DATA_ERROR_CLASSES: Final[tuple[str, ...]] = ("CAST_INVALID_INPUT", "NUMERIC_VALUE_OUT_OF_RANGE")


def format_databricks_identifier(identifier: str) -> str:
    """Validate a 1- to 3-part Databricks SQL identifier and quote each segment with backticks.

    Supports bare identifiers and backtick-quoted segments using doubled backtick
    (`` `` ``) escaping. Rejects empty strings, NUL bytes, malformed dot sequences,
    unclosed quotes, or identifiers with more than three parts.

    Args:
        identifier: Table, schema-qualified table, or catalog-qualified table identifier.

    Returns:
        Dot-joined identifier with every part wrapped in backticks.

    Raises:
        ImproperConfigurationError: If the identifier is empty, invalid, or exceeds 3 parts.
    """
    if not isinstance(identifier, str) or not identifier.strip() or "\x00" in identifier:
        msg = "Databricks identifier must be a non-empty string without NUL bytes"
        raise ImproperConfigurationError(msg)
    position = 0
    length = len(identifier)
    parts: list[str] = []
    while position < length:
        matched = _QUALIFIED_IDENTIFIER_PART.match(identifier, position)
        if matched is None:
            msg = f"Invalid Databricks identifier: {identifier!r}"
            raise ImproperConfigurationError(msg)
        token = matched.group(1)
        if token.startswith("`") and token.endswith("`"):
            unwrapped = token[1:-1].replace("``", "`")
            if not unwrapped or not unwrapped.strip():
                msg = f"Invalid Databricks identifier: {identifier!r}"
                raise ImproperConfigurationError(msg)
            parts.append("`" + unwrapped.replace("`", "``") + "`")
        else:
            parts.append(f"`{token}`")
        position = matched.end()
        if matched.group(2) == "." and position == length:
            msg = f"Invalid Databricks identifier: {identifier!r}"
            raise ImproperConfigurationError(msg)
    if not parts or len(parts) > _MAX_IDENTIFIER_PARTS:
        msg = f"Databricks identifier must contain between 1 and {_MAX_IDENTIFIER_PARTS} parts: {identifier!r}"
        raise ImproperConfigurationError(msg)
    return ".".join(parts)


def resolve_paramstyle(connection_config: Mapping[str, Any] | None) -> Literal["qmark", "named"]:
    """Resolve Databricks execution paramstyle from explicit config, DSN query, or extra mapping.

    Checks ``connection_config["paramstyle"]``, then ``connection_config["extra"]["paramstyle"]``,
    then the ``paramstyle`` query parameter on ``connection_config["dsn"]``,
    defaulting to ``"qmark"``.

    Args:
        connection_config: Optional Databricks connection configuration mapping.

    Returns:
        Normalized ``"qmark"`` or ``"named"`` parameter style.

    Raises:
        ImproperConfigurationError: If the resolved parameter style is unsupported.
    """
    if connection_config is None:
        return "qmark"
    raw: Any = connection_config.get("paramstyle")
    if raw is None:
        extra = connection_config.get("extra")
        if type(extra) is dict or isinstance(extra, Mapping):
            raw = extra.get("paramstyle")
    if raw is None:
        dsn = connection_config.get("dsn")
        if isinstance(dsn, str) and dsn.strip():
            raw = _extract_dsn_query_param(dsn, "paramstyle")
    if raw is None:
        return "qmark"
    if not isinstance(raw, str):
        msg = f"Databricks paramstyle must be 'qmark' or 'named', got {raw!r}"
        raise ImproperConfigurationError(msg)
    normalized = raw.strip().lower()
    if normalized not in _VALID_PARAMSTYLES:
        msg = f"Databricks paramstyle must be 'qmark' or 'named', got {raw!r}"
        raise ImproperConfigurationError(msg)
    return "named" if normalized == "named" else "qmark"


def has_explicit_paramstyle(connection_config: Mapping[str, Any] | None) -> bool:
    """Return whether ``paramstyle`` is explicitly provided via config, DSN, or extra.

    Args:
        connection_config: Optional Databricks connection configuration mapping.

    Returns:
        ``True`` if ``paramstyle`` is explicitly set at top level, in ``dsn``, or in ``extra``.
    """
    if connection_config is None:
        return False
    if connection_config.get("paramstyle") is not None:
        return True
    dsn = connection_config.get("dsn")
    if isinstance(dsn, str) and dsn.strip() and _extract_dsn_query_param(dsn, "paramstyle") is not None:
        return True
    extra = connection_config.get("extra")
    return (type(extra) is dict or isinstance(extra, Mapping)) and extra.get("paramstyle") is not None


def extract_session_query_tags(source: Mapping[str, Any] | None, *, base_tags: Any = None) -> dict[str, str | None]:
    """Extract normalized session query tags from connection, session, or feature mappings.

    Args:
        source: Mapping potentially containing ``session_configuration`` or ``query_tags``.
        base_tags: Optional fallback tag mapping or ``k1:v1,k2:v2`` string (e.g. ``connection._query_tags``).

    Returns:
        Merged dictionary of string query tag keys and optional string values.
    """
    tags = _parse_query_tags_value(base_tags)
    if type(source) is not dict and not isinstance(source, Mapping):
        return tags
    session_cfg = source.get("session_configuration")
    if type(session_cfg) is dict or isinstance(session_cfg, Mapping):
        for cfg_key, cfg_value in session_cfg.items():
            if str(cfg_key).upper() == "QUERY_TAGS":
                tags.update(_parse_query_tags_value(cfg_value))
    if "query_tags" in source:
        tags.update(_parse_query_tags_value(source.get("query_tags")))
    return tags


def parse_databricks_dsn(dsn: Any, *, label: str = "Databricks dsn") -> dict[str, Any]:
    """Parse a ``databricks://`` DSN or replica URL into connector keyword arguments.

    Args:
        dsn: Candidate ``databricks://`` connection or replica URL string.
        label: Descriptive prefix used in configuration error messages.

    Returns:
        Dictionary of parsed connection parameters.

    Raises:
        ImproperConfigurationError: If ``dsn`` is empty, malformed, or uses an invalid scheme or path.
    """
    if not isinstance(dsn, str) or not dsn.strip():
        msg = f"{label} must be a non-empty databricks:// URL"
        raise ImproperConfigurationError(msg)
    try:
        parsed = urlsplit(dsn.strip())
    except ValueError:
        msg = f"{label} is not a valid URL"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if parsed.scheme.lower() != "databricks":
        msg = f"{label} must use the databricks:// scheme, got {parsed.scheme!r}"
        raise ImproperConfigurationError(msg)
    result = _parse_dsn_authority_and_path(parsed, label=label)
    _apply_dsn_query_params(result, parsed.query, server_hostname=result["server_hostname"], label=label)
    return result


def normalize_connection_params(
    connection_config: Mapping[str, Any], *, require_endpoint: bool = False
) -> dict[str, Any]:
    """Normalize Databricks connection parameters for ``databricks.sql.connect``.

    Strips pool-only keys, ``None`` values, and ``paramstyle``; parses optional
    ``databricks://`` DSNs with explicit configuration taking precedence; merges
    ``extra`` mappings; validates authentication modes and ``credentials_provider``;
    normalizes ``session_configuration``, ``query_tags``, and
    ``staging_allowed_local_path``; and applies connector defaults.

    Args:
        connection_config: Raw Databricks connection or pool parameter mapping.
        require_endpoint: Require non-empty ``server_hostname`` and ``http_path`` when ``True``.

    Returns:
        Dictionary of keyword arguments safe to pass to ``databricks.sql.connect``.

    Raises:
        ImproperConfigurationError: If any parameter, DSN, or auth combination is invalid.
        MissingDependencyError: If ``oauth-m2m`` needs ``databricks-sdk`` and it is absent.
    """
    params: dict[str, Any] = {
        key: value for key, value in connection_config.items() if value is not None and key not in POOL_CONFIG_KEYS
    }
    dsn = params.pop("dsn", None)
    extra = params.pop("extra", None)
    if extra is not None:
        if type(extra) is not dict and not isinstance(extra, Mapping):
            msg = "Databricks extra must be a mapping"
            raise ImproperConfigurationError(msg)
        for key, value in extra.items():
            if value is not None and key not in POOL_CONFIG_KEYS and key != "dsn":
                params.setdefault(key, value)
    if dsn is not None:
        dsn_params = parse_databricks_dsn(dsn)
        for key, value in dsn_params.items():
            if key not in POOL_CONFIG_KEYS and key != "dsn":
                params.setdefault(key, value)
    resolve_paramstyle(connection_config)
    params.pop("paramstyle", None)
    _normalize_authentication(params)
    _normalize_mappings(params)
    _normalize_staging_allowed_local_path(params)
    params.setdefault("ignore_transactions", True)
    params.setdefault("_use_arrow_native_complex_types", True)
    if require_endpoint:
        server_hostname = params.get("server_hostname")
        http_path = params.get("http_path")
        if not isinstance(server_hostname, str) or not server_hostname.strip():
            msg = "Databricks connection requires a non-empty server_hostname"
            raise ImproperConfigurationError(msg)
        if not isinstance(http_path, str) or not http_path.strip():
            msg = "Databricks connection requires a non-empty http_path"
            raise ImproperConfigurationError(msg)
    return params


def merge_databricks_derive_overrides(base_config: Mapping[str, Any], overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Merge derived config overrides onto a base Databricks configuration cleanly.

    Clears shadowed ``dsn``, ``auth_type``, ``access_token``, ``credentials_provider``,
    ``client_id``, and ``client_secret`` keys when endpoint or authentication settings
    change, and merges ``session_configuration`` and ``query_tags`` dictionaries
    without mutating ``base_config``.

    Args:
        base_config: Inherited Databricks connection configuration mapping.
        overrides: Explicit overrides applied to the derived configuration.

    Returns:
        Fresh merged Databricks configuration dictionary.
    """
    result: dict[str, Any] = dict(base_config)
    shadowed: set[str] = set()
    parsed_override: dict[str, Any] = {}
    if "dsn" in overrides:
        for key in ("server_hostname", "http_path"):
            if key not in overrides:
                result.pop(key, None)
                shadowed.add(key)
        override_dsn = overrides["dsn"]
        if isinstance(override_dsn, str) and override_dsn.strip():
            try:
                parsed_override = parse_databricks_dsn(override_dsn)
            except ImproperConfigurationError:
                parsed_override = {}
            for key in parsed_override:
                if key not in overrides:
                    result.pop(key, None)
                    shadowed.add(key)
            if "access_token" in parsed_override:
                for key in ("auth_type", "credentials_provider", "client_id", "client_secret"):
                    if key not in overrides:
                        result.pop(key, None)
                        shadowed.add(key)
    elif "dsn" in result and (_DSN_EXPAND_TRIGGER_KEYS & set(overrides)):
        base_dsn = result.pop("dsn", None)
        shadowed.add("dsn")
        if isinstance(base_dsn, str) and base_dsn.strip():
            try:
                parsed_base = parse_databricks_dsn(base_dsn)
            except ImproperConfigurationError:
                parsed_base = {}
            for key, value in parsed_base.items():
                result.setdefault(key, value)
    result.update(overrides)
    effective_overrides: Mapping[str, Any] = {**parsed_override, **overrides} if parsed_override else overrides
    _clear_shadowed_auth_keys(result, effective_overrides, shadowed)
    extra = result.get("extra")
    if type(extra) is dict or isinstance(extra, Mapping):
        cleaned_extra = {key: value for key, value in extra.items() if key not in shadowed}
        if cleaned_extra:
            result["extra"] = cleaned_extra
        else:
            result.pop("extra", None)
    for mapping_key in ("session_configuration", "query_tags"):
        if mapping_key in overrides:
            override_value = overrides[mapping_key]
            if override_value is None:
                result.pop(mapping_key, None)
            elif type(override_value) is dict or isinstance(override_value, Mapping):
                base_value = base_config.get(mapping_key)
                merged_mapping = (
                    dict(base_value) if (type(base_value) is dict or isinstance(base_value, Mapping)) else {}
                )
                merged_mapping.update(override_value)
                result[mapping_key] = merged_mapping
            else:
                result[mapping_key] = override_value
        elif isinstance(result.get(mapping_key), Mapping):
            result[mapping_key] = dict(result[mapping_key])
    return result


def is_databricks_error(error: BaseException) -> bool:
    """Recognize ``databricks.sql.exc`` exceptions without eager top-level SDK imports.

    Checks ``import_optional("databricks.sql.exc")`` for ``isinstance(error, Error)``
    and falls back to inspecting the exception MRO module prefix so offline test fakes
    and subclasses are recognized when the SDK is absent.

    Args:
        error: Exception instance to inspect.

    Returns:
        ``True`` if the exception originates from ``databricks.sql``, else ``False``.
    """
    exc_mod = import_optional("databricks.sql.exc")
    error_type = getattr(exc_mod, "Error", None)
    if isinstance(error_type, type) and isinstance(error, error_type):
        return True
    return any(cls.__module__.startswith("databricks.sql") for cls in type(error).__mro__)


def create_mapped_exception(error: BaseException, *, logger: Any = None) -> SQLSpecError:
    """Map Databricks SQL connector exceptions to the SQLSpec exception hierarchy.

    Inspects exception class hierarchy, SQLSTATE codes, ``context`` metadata
    (``error-class``, ``http-status``, ``status_code``, ``query-id``), HTTP status
    attributes, and message text in strict priority order, appending
    ``[query_id=<id>]`` when available and preserving ``__cause__``.

    Args:
        error: Native Databricks or transport exception to translate.
        logger: Optional logger receiving a debug entry describing the mapping.

    Returns:
        Mapped ``SQLSpecError`` instance with ``__cause__`` set to ``error``.
    """
    class_names = {cls.__name__ for cls in type(error).__mro__}
    raw_context = getattr(error, "context", None)
    context: Mapping[str, Any] = raw_context if (type(raw_context) is dict or isinstance(raw_context, Mapping)) else {}
    sqlstate = _extract_sqlstate(error, context)
    error_class = _extract_error_class(error, context)
    http_status = _extract_http_status(error, context)
    query_id = _extract_query_id(error, context)
    raw_message = getattr(error, "message", None)
    message = str(raw_message) if raw_message else str(error)
    if not message:
        message = type(error).__name__

    exception_type = _classify_databricks_error(
        error,
        class_names=class_names,
        sqlstate=sqlstate,
        error_class=error_class,
        http_status=http_status,
        message=message,
    )
    if query_id and f"[query_id={query_id}]" not in message:
        message = f"{message} [query_id={query_id}]"
    mapped = exception_type(redact_connection_secrets(message))
    mapped.__cause__ = error
    if logger is not None:
        logger.debug(
            "Mapped Databricks error %s (sqlstate=%s, http_status=%s, error_class=%s) -> %s",
            type(error).__name__,
            sqlstate or None,
            http_status,
            error_class or None,
            exception_type.__name__,
        )
    return mapped


def build_profile(*, paramstyle: str = "qmark") -> DriverParameterProfile:
    """Build a Databricks parameter profile for the selected connector binding mode.

    Args:
        paramstyle: Execution parameter style, either ``"qmark"`` or ``"named"``.

    Returns:
        Configured ``DriverParameterProfile`` for Databricks SQL Warehouses.

    Raises:
        ImproperConfigurationError: If ``paramstyle`` is not ``"qmark"`` or ``"named"``.
    """
    if not isinstance(paramstyle, str):
        msg = f"Databricks paramstyle must be 'qmark' or 'named', got {paramstyle!r}"
        raise ImproperConfigurationError(msg)
    normalized = paramstyle.strip().lower()
    if normalized == "qmark":
        execution_style = ParameterStyle.QMARK
        execution_styles = {ParameterStyle.QMARK}
    elif normalized == "named":
        execution_style = ParameterStyle.NAMED_COLON
        execution_styles = {ParameterStyle.NAMED_COLON}
    else:
        msg = f"Databricks paramstyle must be 'qmark' or 'named', got {paramstyle!r}"
        raise ImproperConfigurationError(msg)
    return DriverParameterProfile(
        name="Databricks",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_style=execution_style,
        supported_execution_styles=execution_styles,
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=build_uuid_coercions(),
        default_dialect="databricks",
    )


def build_statement_config(
    *,
    paramstyle: str = "qmark",
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Construct Databricks statement settings with dialect and JSON codecs.

    Args:
        paramstyle: Execution parameter style (``"qmark"`` or ``"named"``).
        json_serializer: Optional JSON serializer callback defaulting to ``to_json``.
        json_deserializer: Optional JSON deserializer callback defaulting to ``from_json``.

    Returns:
        Configured ``StatementConfig`` targeting the ``databricks`` dialect.
    """
    return build_statement_config_from_profile(
        build_profile(paramstyle=paramstyle),
        statement_overrides={"dialect": "databricks"},
        json_serializer=json_serializer or to_json,
        json_deserializer=json_deserializer or from_json,
    )


def validate_staging_volume_path(path: str) -> str:
    """Validate and normalize a Unity Catalog Volumes staging path.

    Requires a string starting with ``"/Volumes/"`` containing at least three path
    segments (``/Volumes/<catalog>/<schema>/<volume>``) and rejects single quotes,
    backslashes, NUL bytes, ``".."``, and whitespace or control characters.

    Args:
        path: Raw Unity Catalog Volumes staging path.

    Returns:
        Normalized volume path without a trailing slash.

    Raises:
        ImproperConfigurationError: If the volume path is malformed or unsafe.
    """
    if not isinstance(path, str) or not path:
        msg = "Databricks staging_volume_path must be a non-empty string starting with '/Volumes/'"
        raise ImproperConfigurationError(msg)
    if (
        "\x00" in path
        or "'" in path
        or "\\" in path
        or ".." in path
        or any(char.isspace() or ord(char) < _ASCII_SPACE or ord(char) == _ASCII_DEL for char in path)
    ):
        msg = f"Invalid Databricks staging_volume_path: {path!r}"
        raise ImproperConfigurationError(msg)
    if not path.startswith("/Volumes/"):
        msg = f"Databricks staging_volume_path must start with '/Volumes/', got {path!r}"
        raise ImproperConfigurationError(msg)
    normalized = path.removesuffix("/")
    remainder = normalized[len("/Volumes/") :]
    segments = remainder.split("/") if remainder else []
    if len(segments) < _MIN_VOLUME_PATH_SEGMENTS or any(not segment or segment == "." for segment in segments):
        msg = (
            f"Databricks staging_volume_path must include at least '/Volumes/<catalog>/<schema>/<volume>', got {path!r}"
        )
        raise ImproperConfigurationError(msg)
    return normalized


def build_volume_stage_path(volume_path: str, file_name: str | None = None) -> str:
    """Build a validated Unity Catalog Volumes Parquet staging file path.

    Args:
        volume_path: Unity Catalog Volumes directory prefix starting with ``/Volumes/``.
        file_name: Optional file name appended to the normalized volume path. Defaults
            to ``sqlspec_<uuid>.parquet``.

    Returns:
        Validated full Unity Catalog Volumes file path.

    Raises:
        ImproperConfigurationError: If ``volume_path`` or the resulting path is invalid.
    """
    normalized = validate_staging_volume_path(volume_path)
    resolved_name = file_name or f"sqlspec_{uuid4().hex}.parquet"
    return validate_staging_volume_path(f"{normalized}/{resolved_name}")


def is_local_path_allowed(local_path: Path, allowed_paths: str | Path | Sequence[str | Path] | None) -> bool:
    """Return whether ``local_path`` resolves inside one of the configured allowed staging directories.

    Args:
        local_path: Candidate local filesystem path to check.
        allowed_paths: Configured ``staging_allowed_local_path`` string, ``Path``, or sequence.

    Returns:
        ``True`` if ``local_path`` resolves within an allowed directory, else ``False``.
    """
    if allowed_paths is None:
        return False
    entries: Sequence[str | Path]
    if isinstance(allowed_paths, (str, Path)):
        entries = (allowed_paths,)
    elif (
        type(allowed_paths) is list
        or type(allowed_paths) is tuple
        or (isinstance(allowed_paths, Sequence) and not isinstance(allowed_paths, (bytes, bytearray)))
    ):
        entries = allowed_paths
    else:
        return False
    try:
        resolved = local_path.resolve()
    except OSError:
        return False
    for entry in entries:
        if not isinstance(entry, (str, Path)):
            continue
        if isinstance(entry, str) and not entry.strip():
            continue
        try:
            allowed_root = Path(entry).resolve()
        except OSError:
            continue
        if resolved.is_relative_to(allowed_root):
            return True
    return False


def build_put_volume_sql(local_source: str, volume_file_path: str) -> str:
    """Build a Databricks ``PUT ... INTO ... OVERWRITE`` Unity Catalog Volumes statement.

    Args:
        local_source: Local file path or ``"__input_stream__"`` sentinel.
        volume_file_path: Target file path inside a Unity Catalog Volume.

    Returns:
        SQL ``PUT`` statement with Spark SQL string literal escapes applied.
    """
    escaped_source = _escape_spark_sql_string(local_source)
    escaped_volume = _escape_spark_sql_string(volume_file_path)
    return f"PUT '{escaped_source}' INTO '{escaped_volume}' OVERWRITE"


def build_copy_into_volume_sql(table: str, volume_file_path: str) -> str:
    """Build a Databricks ``COPY INTO ... FROM ... FILEFORMAT = PARQUET`` statement.

    Args:
        table: Formatted target table identifier.
        volume_file_path: Source Parquet file path inside a Unity Catalog Volume.

    Returns:
        SQL ``COPY INTO`` statement with Spark SQL string literal escapes applied.
    """
    escaped_volume = _escape_spark_sql_string(volume_file_path)
    return f"COPY INTO {table} FROM '{escaped_volume}' FILEFORMAT = PARQUET"


def build_remove_volume_sql(volume_file_path: str) -> str:
    """Build a Databricks ``REMOVE`` statement to clean up a staged Unity Catalog Volume file.

    Args:
        volume_file_path: Staged file path inside a Unity Catalog Volume.

    Returns:
        SQL ``REMOVE`` statement with Spark SQL string literal escapes applied.
    """
    escaped_volume = _escape_spark_sql_string(volume_file_path)
    return f"REMOVE '{escaped_volume}'"


def apply_driver_features(
    statement_config: StatementConfig | None,
    driver_features: Mapping[str, Any] | None,
    *,
    paramstyle: str = "qmark",
    override_paramstyle: bool = False,
) -> tuple[StatementConfig, dict[str, Any]]:
    """Apply Databricks feature defaults, validate staging options, and wire JSON codecs.

    Args:
        statement_config: Optional existing ``StatementConfig`` to update.
        driver_features: Optional mapping of Databricks driver feature flags.
        paramstyle: Execution parameter style used when building or overriding ``StatementConfig``.
        override_paramstyle: When ``True``, update an existing ``statement_config`` to use ``paramstyle``.

    Returns:
        Tuple of updated ``StatementConfig`` and normalized driver feature dictionary.

    Raises:
        ImproperConfigurationError: If ``stage_parquet_threshold_rows`` or ``staging_volume_path`` is invalid.
    """
    features: dict[str, Any] = dict(driver_features or {})
    serializer = features.setdefault("json_serializer", to_json)
    deserializer = features.setdefault("json_deserializer", from_json)
    for key, default in (
        ("enable_lowercase_column_names", True),
        ("enable_json_deserialization", True),
        ("enable_query_tag_correlation", False),
        ("enable_volume_staging", False),
        ("staging_volume_path", None),
        ("stage_parquet_threshold_rows", DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS),
        ("enable_events", True),
        ("events_backend", "poll_queue"),
    ):
        features.setdefault(key, default)
    threshold = features["stage_parquet_threshold_rows"]
    if isinstance(threshold, bool) or not isinstance(threshold, int) or threshold <= 0:
        msg = "Databricks stage_parquet_threshold_rows must be a positive integer"
        raise ImproperConfigurationError(msg)
    staging_volume_path = features["staging_volume_path"]
    if staging_volume_path is not None:
        features["staging_volume_path"] = validate_staging_volume_path(staging_volume_path)
    if statement_config is None:
        return build_statement_config(
            paramstyle=paramstyle, json_serializer=serializer, json_deserializer=deserializer
        ), features
    parameter_config = statement_config.parameter_config.with_json_serializers(serializer, deserializer=deserializer)
    if override_paramstyle:
        profile = build_profile(paramstyle=paramstyle)
        if (
            parameter_config.default_execution_parameter_style != profile.default_execution_style
            or parameter_config.supported_execution_parameter_styles != profile.supported_execution_styles
        ):
            parameter_config = parameter_config.replace(
                default_execution_parameter_style=profile.default_execution_style,
                supported_execution_parameter_styles=set(profile.supported_execution_styles or ()),
            )
    updated_config = statement_config.replace(parameter_config=parameter_config)
    return updated_config, features


def normalize_column_names(column_names: Sequence[str], *, enable_lowercase_column_names: bool = True) -> list[str]:
    """Fold implicit all-uppercase ASCII column names while preserving mixed-case aliases.

    Args:
        column_names: Raw column names from DB-API metadata or Arrow tables.
        enable_lowercase_column_names: Whether implicit uppercase identifiers fold to lowercase.

    Returns:
        List of normalized column names.
    """
    return [
        name.lower() if enable_lowercase_column_names and IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch(name) else name
        for name in column_names
    ]


def descriptor_column_name(column: Any) -> str:
    """Extract the raw column name from a DB-API 7-tuple or descriptor object.

    Args:
        column: DB-API description tuple or object exposing a ``name`` attribute.

    Returns:
        Column name string.
    """
    return str(column.name if hasattr(column, "name") else column[0])


def descriptor_type_code(column: Any) -> str | None:
    """Extract a normalized Databricks type code from a DB-API 7-tuple or descriptor object.

    Args:
        column: DB-API description tuple or object exposing a ``type_code`` attribute.

    Returns:
        Stripped uppercase type code string, or ``None`` if absent or blank.
    """
    raw = column.type_code if hasattr(column, "type_code") else column[1]
    if raw is None:
        return None
    text = str(raw).strip().upper()
    return text or None


def resolve_column_names(
    description: Sequence[Any] | None,
    cache: dict[tuple[tuple[str, ...], bool], list[str]],
    *,
    enable_lowercase_column_names: bool = True,
) -> list[str]:
    """Resolve result column names with a bounded descriptor-tuple cache.

    Args:
        description: DB-API cursor description sequence.
        cache: Bounded per-driver column name cache storing up to 256 descriptor keys.
        enable_lowercase_column_names: Whether implicit uppercase identifiers fold to lowercase.

    Returns:
        Normalized list of column names.
    """
    if not description:
        return []
    raw_names = tuple(descriptor_column_name(column) for column in description)
    cache_key = (raw_names, enable_lowercase_column_names)
    cached = cache.get(cache_key)
    if cached is not None:
        return cached
    names = normalize_column_names(raw_names, enable_lowercase_column_names=enable_lowercase_column_names)
    if len(cache) >= _COLUMN_CACHE_MAX_SIZE:
        cache.pop(next(iter(cache)))
    cache[cache_key] = names
    return names


def collect_rows(
    fetched_data: Sequence[Any] | None,
    description: Sequence[Any] | None,
    cache: dict[tuple[tuple[str, ...], bool], list[str]],
    *,
    converter: DatabricksOutputConverter | None = None,
    enable_lowercase_column_names: bool = True,
) -> tuple[list[tuple[Any, ...]], list[str], Literal["tuple"]]:
    """Collect normalized positional rows and decode semi-structured values via cursor metadata.

    Args:
        fetched_data: Sequence of fetched mappings, sequences, or named-row objects.
        description: DB-API cursor description sequence.
        cache: Bounded per-driver column name cache.
        converter: Optional ``DatabricksOutputConverter`` for semi-structured columns.
        enable_lowercase_column_names: Whether implicit uppercase identifiers fold to lowercase.

    Returns:
        Tuple of normalized row tuples, resolved column names, and ``"tuple"`` format tag.
    """
    names = resolve_column_names(description, cache, enable_lowercase_column_names=enable_lowercase_column_names)
    rows = list(fetched_data or [])
    if not rows:
        return [], names, "tuple"
    raw_names = tuple(descriptor_column_name(column) for column in description) if description else ()
    tuple_rows: list[tuple[Any, ...]] = []
    for row in rows:
        row_type = type(row)
        if row_type is tuple:
            tuple_rows.append(row)
        elif row_type is list:
            tuple_rows.append(tuple(row))
        elif row_type is dict or isinstance(row, Mapping):
            tuple_rows.append(_extract_mapping_tuple(row, raw_names, names))
        elif isinstance(row, (tuple, list)) or (
            isinstance(row, Sequence) and not isinstance(row, (str, bytes, bytearray))
        ):
            tuple_rows.append(tuple(row))
        elif callable(as_dict := getattr(row, "asDict", None)):
            row_dict: Any = as_dict()
            tuple_rows.append(
                _extract_mapping_tuple(row_dict, raw_names, names)
                if (type(row_dict) is dict or isinstance(row_dict, Mapping))
                else tuple(row_dict)
            )
        elif (
            raw_names
            and not isinstance(row, (str, bytes, bytearray))
            and any(
                hasattr(row, raw_name) or hasattr(row, name) for raw_name, name in zip(raw_names, names, strict=True)
            )
        ):
            tuple_rows.append(
                tuple(
                    getattr(row, raw_name) if hasattr(row, raw_name) else getattr(row, name, None)
                    for raw_name, name in zip(raw_names, names, strict=True)
                )
            )
        else:
            tuple_rows.append(tuple(row))
    if converter is None or not description:
        return tuple_rows, names, "tuple"
    type_codes = tuple(descriptor_type_code(column) for column in description)
    converted = [
        tuple(
            converter.convert_value(value, type_code=type_code)
            for value, type_code in zip(row, type_codes, strict=True)
        )
        for row in tuple_rows
    ]
    return converted, names, "tuple"


def resolve_rowcount(cursor: Any) -> int:
    """Return a known nonnegative cursor row count, or minus one.

    Args:
        cursor: DB-API cursor exposing an optional ``rowcount`` attribute.

    Returns:
        Nonnegative integer row count when known, otherwise ``-1``.
    """
    count = getattr(cursor, "rowcount", None)
    if count is None or isinstance(count, bool):
        return -1
    return int(count) if count >= 0 else -1


def normalize_execute_parameters(parameters: Any) -> Any:
    """Omit empty parameter containers and forward non-empty payloads directly.

    Args:
        parameters: Raw compiled parameter payload or ``None``.

    Returns:
        ``None`` for empty containers, otherwise ``parameters`` unchanged.
    """
    if parameters is None:
        return None
    param_type = type(parameters)
    if param_type is list or param_type is tuple or param_type is dict:
        return parameters or None
    if not parameters and (
        isinstance(parameters, Mapping)
        or (isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes, bytearray)))
    ):
        return None
    return parameters


def normalize_many_parameters(parameters: Any) -> list[Any]:
    """Materialize batch parameter sequences for ``executemany``.

    Args:
        parameters: Iterable of parameter rows or ``None``.

    Returns:
        Materialized list of parameter rows.
    """
    if parameters is None:
        return []
    return list(parameters)


def databricks_type_code_to_arrow_type(
    type_code: str | int | None, precision: int | None = None, scale: int | None = None
) -> Any:
    """Map Databricks result type metadata to a PyArrow scalar or decimal type.

    Args:
        type_code: Databricks DB-API type code string, integer, or ``None``.
        precision: Optional decimal precision override.
        scale: Optional decimal scale override.

    Returns:
        PyArrow ``DataType`` corresponding to ``type_code``.

    Raises:
        MissingDependencyError: If ``pyarrow`` is not installed.
    """
    pa = import_optional("pyarrow")
    if pa is None:
        raise MissingDependencyError(package="pyarrow", install_package="databricks")
    if not isinstance(type_code, str) or not type_code.strip():
        return pa.string()
    cleaned = type_code.strip().upper()
    base_type = _TYPE_TOKEN_SPLIT_PATTERN.split(cleaned, maxsplit=1)[0]
    if base_type in {"DECIMAL", "NUMERIC"}:
        resolved_precision, resolved_scale = _resolve_decimal_precision_scale(cleaned, precision, scale)
        return pa.decimal128(resolved_precision, resolved_scale)
    if base_type == "TIMESTAMP":
        return pa.timestamp("us", tz="UTC")
    if base_type == "TIMESTAMP_NTZ":
        return pa.timestamp("us")
    scalar_factories: dict[str, Callable[[], Any]] = {
        "BOOLEAN": pa.bool_,
        "TINYINT": pa.int8,
        "BYTE": pa.int8,
        "SMALLINT": pa.int16,
        "SHORT": pa.int16,
        "INT": pa.int32,
        "INTEGER": pa.int32,
        "BIGINT": pa.int64,
        "LONG": pa.int64,
        "FLOAT": pa.float32,
        "DOUBLE": pa.float64,
        "DATE": pa.date32,
        "BINARY": pa.binary,
    }
    factory = scalar_factories.get(base_type)
    if factory is not None:
        return factory()
    return pa.string()


def build_empty_arrow_table_from_description(
    description: Sequence[Any] | None, driver_features: Mapping[str, Any]
) -> Any:
    """Build an empty PyArrow table preserving normalized names, types, and nullability.

    Args:
        description: DB-API cursor description sequence.
        driver_features: Normalized Databricks driver feature mapping.

    Returns:
        Zero-row PyArrow ``Table`` with schema derived from ``description``.

    Raises:
        MissingDependencyError: If ``pyarrow`` is not installed.
    """
    pa = import_optional("pyarrow")
    if pa is None:
        raise MissingDependencyError(package="pyarrow", install_package="databricks")
    columns = description or []
    names = normalize_column_names(
        [descriptor_column_name(column) for column in columns],
        enable_lowercase_column_names=bool(driver_features.get("enable_lowercase_column_names", True)),
    )
    fields: list[tuple[str, Any, bool]] = []
    for name, column in zip(names, columns, strict=True):
        if hasattr(column, "type_code"):
            type_code = column.type_code
            precision = getattr(column, "precision", None)
            scale = getattr(column, "scale", None)
            nullable = getattr(column, "is_nullable", getattr(column, "null_ok", None))
        else:
            column_len = len(column)
            type_code = column[_DESC_TYPE_CODE_INDEX] if column_len > _DESC_TYPE_CODE_INDEX else None
            precision = column[_DESC_PRECISION_INDEX] if column_len > _DESC_PRECISION_INDEX else None
            scale = column[_DESC_SCALE_INDEX] if column_len > _DESC_SCALE_INDEX else None
            nullable = column[_DESC_NULLABLE_INDEX] if column_len > _DESC_NULLABLE_INDEX else None
        fields.append((
            name,
            databricks_type_code_to_arrow_type(type_code, precision, scale),
            bool(nullable) if nullable is not None else True,
        ))
    return build_empty_arrow_table(fields, pa_module=pa)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _DatabricksM2MCredentialsProvider:
    """Callable OAuth M2M credentials provider backed by ``databricks.sdk.core``."""

    __slots__ = ("_client_id", "_client_secret", "_config_cls", "_host", "_oauth_fn")

    def __init__(
        self, config_cls: Any, oauth_fn: Callable[[Any], Any], *, host: str | None, client_id: str, client_secret: str
    ) -> None:
        self._config_cls = config_cls
        self._oauth_fn = oauth_fn
        self._host = host
        self._client_id = client_id
        self._client_secret = client_secret

    def __call__(self) -> Any:
        config_kwargs: dict[str, Any] = {"client_id": self._client_id, "client_secret": self._client_secret}
        if self._host:
            config_kwargs["host"] = self._host
        sdk_config = self._config_cls(**config_kwargs)
        return self._oauth_fn(sdk_config)


def _parse_dsn_authority_and_path(parsed: Any, *, label: str) -> dict[str, Any]:
    hostname = parsed.hostname
    if not hostname:
        msg = f"{label} must include a non-empty server hostname"
        raise ImproperConfigurationError(msg)
    server_hostname = f"[{hostname}]" if ":" in hostname and not hostname.startswith("[") else hostname
    try:
        port = parsed.port
    except ValueError:
        msg = f"{label} port must be a valid integer"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if port is not None and not (_MIN_PORT <= port <= _MAX_PORT):
        msg = f"{label} port must be between {_MIN_PORT} and {_MAX_PORT}"
        raise ImproperConfigurationError(msg)
    result: dict[str, Any] = {"server_hostname": server_hostname}
    if port is not None:
        result["_port"] = port
    if parsed.password is not None and parsed.password != "":
        result["access_token"] = unquote(parsed.password)
    raw_path = parsed.path.strip("/")
    if raw_path:
        raw_segments = raw_path.split("/")
        if any(not segment for segment in raw_segments):
            msg = f"{label} path contains empty segments"
            raise ImproperConfigurationError(msg)
        if len(raw_segments) > _MAX_DSN_PATH_SEGMENTS:
            msg = f"{label} path supports at most catalog and schema segments"
            raise ImproperConfigurationError(msg)
        result["catalog"] = unquote(raw_segments[0])
        if len(raw_segments) == _MAX_DSN_PATH_SEGMENTS:
            result["schema"] = unquote(raw_segments[1])
    return result


def _apply_dsn_query_params(result: dict[str, Any], query: str, *, server_hostname: str, label: str) -> None:
    warehouse_id: str | None = None
    for key, value in parse_qsl(query, keep_blank_values=True):
        if key in POOL_CONFIG_KEYS or key == "dsn":
            continue
        if key == "server_hostname":
            candidate = value.strip()
            normalized_candidate = f"[{candidate}]" if ":" in candidate and not candidate.startswith("[") else candidate
            if normalized_candidate.lower() != server_hostname.lower():
                msg = f"{label} query parameter 'server_hostname' conflicts with URL host"
                raise ImproperConfigurationError(msg)
            continue
        if key == "warehouse_id":
            warehouse_id = value
            continue
        if key == "use_inline_params":
            result[key] = (
                "silent" if value.strip().lower() == "silent" else _parse_bool_query_value(key, value, label=label)
            )
        elif key in _DSN_BOOL_KEYS:
            result[key] = _parse_bool_query_value(key, value, label=label)
        elif key in _DSN_INT_KEYS:
            result[key] = _parse_int_query_value(key, value, label=label)
        elif key in _DSN_FLOAT_KEYS:
            result[key] = _parse_float_query_value(key, value, label=label)
        elif value != "" or key == "paramstyle":
            result[key] = value
    if warehouse_id is not None:
        cleaned_warehouse = warehouse_id.strip()
        if (
            not cleaned_warehouse
            or any(ch in cleaned_warehouse for ch in "/\\?#")
            or any(ch.isspace() for ch in cleaned_warehouse)
        ):
            msg = f"{label} query parameter 'warehouse_id' must be a non-empty warehouse identifier"
            raise ImproperConfigurationError(msg)
        derived_http_path = f"/sql/1.0/warehouses/{cleaned_warehouse}"
        existing_http_path = result.get("http_path")
        if existing_http_path is None:
            result["http_path"] = derived_http_path
        elif str(existing_http_path).split("?", 1)[0].rstrip("/") != derived_http_path:
            msg = f"{label} query parameter 'warehouse_id' conflicts with 'http_path'"
            raise ImproperConfigurationError(msg)


def _extract_dsn_query_param(dsn: str, key: str) -> str | None:
    try:
        parsed = urlsplit(dsn.strip())
    except ValueError:
        msg = "Databricks dsn is not a valid URL"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    found: str | None = None
    for query_key, query_value in parse_qsl(parsed.query, keep_blank_values=True):
        if query_key == key:
            found = query_value
    return found


def _parse_bool_query_value(key: str, value: str, *, label: str = "Databricks DSN") -> bool:
    return parse_bool_option(key, value, error_message=f"{label} query parameter {key!r} must be a boolean")


def _parse_int_query_value(key: str, value: str, *, label: str = "Databricks DSN") -> int:
    try:
        parsed = int(value.strip(), 10)
    except ValueError:
        msg = f"{label} query parameter {key!r} must be an integer"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if key in _DSN_PORT_KEYS and not (_MIN_PORT <= parsed <= _MAX_PORT):
        msg = f"{label} query parameter {key!r} must be between {_MIN_PORT} and {_MAX_PORT}"
        raise ImproperConfigurationError(msg)
    return parsed


def _parse_float_query_value(key: str, value: str, *, label: str = "Databricks DSN") -> float:
    try:
        parsed = float(value.strip())
    except ValueError:
        msg = f"{label} query parameter {key!r} must be a number"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if not math.isfinite(parsed):
        msg = f"{label} query parameter {key!r} must be a finite number"
        raise ImproperConfigurationError(msg)
    return parsed


def _parse_query_tags_value(raw: Any) -> dict[str, str | None]:
    if type(raw) is dict or isinstance(raw, Mapping):
        return {str(key): (None if value is None else str(value)) for key, value in raw.items()}
    if isinstance(raw, str):
        tags: dict[str, str | None] = {}
        for part in raw.split(","):
            stripped = part.strip()
            if not stripped or ":" not in stripped:
                continue
            key, value = stripped.split(":", 1)
            cleaned_key = key.strip()
            if cleaned_key:
                tags[cleaned_key] = value.strip()
        return tags
    return {}


def _build_m2m_credentials_provider(*, server_hostname: Any, client_id: str, client_secret: str) -> Callable[[], Any]:
    sdk_core = import_optional("databricks.sdk.core")
    config_cls = getattr(sdk_core, "Config", None)
    oauth_fn = getattr(sdk_core, "oauth_service_principal", None)
    if sdk_core is None or config_cls is None or not callable(oauth_fn):
        raise MissingDependencyError(package="databricks-sdk", install_package="databricks-sdk")
    host: str | None = None
    if isinstance(server_hostname, str) and server_hostname.strip():
        cleaned = server_hostname.strip()
        host = cleaned if cleaned.startswith(("http://", "https://")) else f"https://{cleaned}"
    return _DatabricksM2MCredentialsProvider(
        config_cls, oauth_fn, host=host, client_id=client_id, client_secret=client_secret
    )


def _normalize_authentication(params: dict[str, Any]) -> None:
    credentials_provider = params.get("credentials_provider")
    if credentials_provider is not None and not callable(credentials_provider):
        msg = "Databricks credentials_provider must be callable"
        raise ImproperConfigurationError(msg)
    raw_auth_type = params.get("auth_type")
    if raw_auth_type is None:
        if "client_id" in params or "client_secret" in params:
            client_id = params.pop("client_id", None)
            client_secret = params.pop("client_secret", None)
            if credentials_provider is not None:
                return
            if (
                not isinstance(client_id, str)
                or not client_id.strip()
                or not isinstance(client_secret, str)
                or not client_secret.strip()
            ):
                msg = (
                    "Databricks oauth-m2m authentication requires credentials_provider "
                    "or both client_id and client_secret"
                )
                raise ImproperConfigurationError(msg)
            params["credentials_provider"] = _build_m2m_credentials_provider(
                server_hostname=params.get("server_hostname"), client_id=client_id, client_secret=client_secret
            )
        return
    if not isinstance(raw_auth_type, str):
        msg = f"Databricks auth_type must be one of {sorted(_VALID_AUTH_TYPES)}, got {raw_auth_type!r}"
        raise ImproperConfigurationError(msg)
    auth_type = raw_auth_type.strip().lower()
    if auth_type not in _VALID_AUTH_TYPES:
        msg = f"Databricks auth_type must be one of {sorted(_VALID_AUTH_TYPES)}, got {raw_auth_type!r}"
        raise ImproperConfigurationError(msg)
    if auth_type == "pat":
        params.pop("auth_type", None)
        params.pop("client_id", None)
        params.pop("client_secret", None)
        return
    if auth_type in {"databricks-oauth", "azure-oauth"}:
        params["auth_type"] = auth_type
        params.pop("access_token", None)
        params.pop("client_id", None)
        params.pop("client_secret", None)
        return
    if auth_type == "azure-sp-m2m":
        params["auth_type"] = auth_type
        client_id = params.pop("client_id", None)
        client_secret = params.pop("client_secret", None)
        if client_id is not None:
            params.setdefault("azure_client_id", client_id)
        if client_secret is not None:
            params.setdefault("azure_client_secret", client_secret)
        return
    params.pop("auth_type", None)
    client_id = params.pop("client_id", None)
    client_secret = params.pop("client_secret", None)
    if credentials_provider is not None:
        return
    if (
        not isinstance(client_id, str)
        or not client_id.strip()
        or not isinstance(client_secret, str)
        or not client_secret.strip()
    ):
        msg = "Databricks oauth-m2m authentication requires credentials_provider or both client_id and client_secret"
        raise ImproperConfigurationError(msg)
    params["credentials_provider"] = _build_m2m_credentials_provider(
        server_hostname=params.get("server_hostname"), client_id=client_id, client_secret=client_secret
    )


def _normalize_mappings(params: dict[str, Any]) -> None:
    if "http_headers" in params:
        raw_headers = params["http_headers"]
        if isinstance(raw_headers, (str, bytes, bytearray)) or not isinstance(raw_headers, Sequence):
            msg = "Databricks http_headers must be a sequence of (name, value) pairs"
            raise ImproperConfigurationError(msg)
        normalized_headers: list[tuple[str, str]] = []
        for entry in raw_headers:
            if (
                isinstance(entry, (str, bytes, bytearray))
                or not isinstance(entry, Sequence)
                or len(entry) != _HEADER_PAIR_LEN
            ):
                msg = "Databricks http_headers entries must be (name, value) pairs"
                raise ImproperConfigurationError(msg)
            normalized_headers.append((str(entry[0]), str(entry[1])))
        params["http_headers"] = normalized_headers
    if "session_configuration" in params:
        raw_session = params["session_configuration"]
        if type(raw_session) is not dict and not isinstance(raw_session, Mapping):
            msg = "Databricks session_configuration must be a mapping"
            raise ImproperConfigurationError(msg)
        params["session_configuration"] = dict(raw_session)
    if "query_tags" in params:
        raw_tags = params["query_tags"]
        if type(raw_tags) is not dict and not isinstance(raw_tags, Mapping):
            msg = "Databricks query_tags must be a mapping"
            raise ImproperConfigurationError(msg)
        params["query_tags"] = {str(key): (None if value is None else str(value)) for key, value in raw_tags.items()}


def _normalize_staging_allowed_local_path(params: dict[str, Any]) -> None:
    if "staging_allowed_local_path" not in params:
        return
    raw_value = params["staging_allowed_local_path"]
    if isinstance(raw_value, Path):
        params["staging_allowed_local_path"] = str(raw_value)
        return
    if isinstance(raw_value, str):
        return
    if (
        type(raw_value) is list
        or type(raw_value) is tuple
        or (isinstance(raw_value, Sequence) and not isinstance(raw_value, (bytes, bytearray)))
    ):
        normalized_paths: list[str] = []
        for entry in raw_value:
            if not isinstance(entry, (str, Path)):
                msg = "Databricks staging_allowed_local_path entries must be str or Path"
                raise ImproperConfigurationError(msg)
            normalized_paths.append(str(entry))
        params["staging_allowed_local_path"] = normalized_paths
        return
    msg = "Databricks staging_allowed_local_path must be a str, Path, or sequence of str/Path"
    raise ImproperConfigurationError(msg)


def _clear_shadowed_auth_keys(result: dict[str, Any], overrides: Mapping[str, Any], shadowed: set[str]) -> None:
    if "auth_type" in overrides:
        raw_auth = overrides["auth_type"]
        auth_mode = str(raw_auth).strip().lower() if raw_auth is not None else ""
        keys_to_clear: tuple[str, ...] = ()
        if auth_mode == "pat":
            keys_to_clear = ("credentials_provider", "client_id", "client_secret")
        elif auth_mode in {"databricks-oauth", "azure-oauth", "azure-sp-m2m"}:
            keys_to_clear = ("access_token", "credentials_provider", "client_id", "client_secret")
        elif auth_mode == "oauth-m2m":
            clear_list = ["access_token"]
            if "client_id" in overrides or "client_secret" in overrides:
                clear_list.append("credentials_provider")
            if "credentials_provider" in overrides:
                clear_list.extend(("client_id", "client_secret"))
            keys_to_clear = tuple(clear_list)
        for key in keys_to_clear:
            if key not in overrides:
                result.pop(key, None)
                shadowed.add(key)
    elif "credentials_provider" in overrides:
        for key in ("auth_type", "access_token", "client_id", "client_secret"):
            if key not in overrides:
                result.pop(key, None)
                shadowed.add(key)
    elif "access_token" in overrides:
        for key in ("auth_type", "credentials_provider", "client_id", "client_secret"):
            if key not in overrides:
                result.pop(key, None)
                shadowed.add(key)
    elif "client_id" in overrides or "client_secret" in overrides:
        for key in ("auth_type", "access_token", "credentials_provider"):
            if key not in overrides:
                result.pop(key, None)
                shadowed.add(key)


def _extract_sqlstate(error: BaseException, context: Mapping[str, Any]) -> str:
    raw = getattr(error, "sqlstate", None) or context.get("sqlstate") or context.get("sql-state")
    return str(raw).strip().upper() if raw else ""


def _extract_error_class(error: BaseException, context: Mapping[str, Any]) -> str:
    raw = context.get("error-class") or context.get("error_class") or getattr(error, "error_class", None)
    return str(raw).strip().upper() if raw else ""


def _extract_http_status(error: BaseException, context: Mapping[str, Any]) -> int | None:
    candidates = (
        getattr(error, "http_status", None),
        getattr(error, "status_code", None),
        context.get("http-status"),
        context.get("http_status"),
        context.get("status_code"),
        context.get("status-code"),
    )
    for raw in candidates:
        if raw is None or isinstance(raw, bool):
            continue
        if isinstance(raw, int):
            return raw
        if isinstance(raw, str):
            stripped = raw.strip()
            if stripped.isdigit():
                return int(stripped)
    return None


def _extract_query_id(error: BaseException, context: Mapping[str, Any]) -> str | None:
    raw = context.get("query-id") or context.get("query_id") or getattr(error, "query_id", None)
    if raw is None:
        return None
    text = str(raw).strip()
    return text or None


def _contains_any(text: str, tokens: tuple[str, ...]) -> bool:
    return any(token in text for token in tokens)


def _classify_databricks_error(
    error: BaseException,
    *,
    class_names: set[str],
    sqlstate: str,
    error_class: str,
    http_status: int | None,
    message: str,
) -> type[SQLSpecError]:
    message_lower = message.lower()
    message_upper = message.upper()
    if (
        "SessionAlreadyClosedError" in class_names
        or "InterfaceError" in class_names
        or sqlstate.startswith("08")
        or _contains_any(error_class, _CONNECTION_ERROR_CLASSES)
        or _contains_any(message_lower, _CONNECTION_MESSAGE_MARKERS)
    ):
        return DatabaseConnectionError
    if (
        http_status == _HTTP_RATE_LIMIT
        or _contains_any(error_class, _RATE_LIMIT_CLASSES)
        or _contains_any(message_upper, _RATE_LIMIT_CLASSES)
        or "queue overflow" in message_lower
    ):
        return OperationalError
    if (
        http_status in {_HTTP_UNAUTHORIZED, _HTTP_FORBIDDEN}
        or sqlstate == "42501"
        or sqlstate.startswith("28")
        or _contains_any(error_class, _PERMISSION_CLASSES)
        or _contains_any(message_upper, _PERMISSION_CLASSES)
        or "permission denied" in message_lower
    ):
        return PermissionDeniedError
    is_read_only = sqlstate == "25006" or "read-only" in message_lower or "read only" in message_lower
    if "TransactionError" in class_names or is_read_only:
        return ReadOnlyTransactionError if is_read_only else TransactionError
    if (
        sqlstate == "57014"
        or isinstance(error, TimeoutError)
        or "TimeoutError" in class_names
        or _contains_any(error_class, _TIMEOUT_CLASSES)
        or _contains_any(message_upper, _TIMEOUT_CLASSES)
        or _contains_any(message_lower, _TIMEOUT_MESSAGE_MARKERS)
    ):
        return QueryTimeoutError
    if (
        sqlstate in _NOT_FOUND_SQLSTATES
        or _contains_any(error_class, _NOT_FOUND_CLASSES)
        or _contains_any(message_upper, _NOT_FOUND_CLASSES)
    ):
        return NotFoundError
    if sqlstate == "23505":
        return UniqueViolationError
    if sqlstate == "23503":
        return ForeignKeyViolationError
    if (
        sqlstate == "23502"
        or "NOT_NULL_CONSTRAINT_VIOLATION" in error_class
        or "NOT_NULL_CONSTRAINT_VIOLATION" in message_upper
    ):
        return NotNullViolationError
    if (
        sqlstate == "23514"
        or "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES" in error_class
        or "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES" in message_upper
    ):
        return CheckViolationError
    if sqlstate.startswith("23") or "IntegrityError" in class_names:
        return IntegrityError
    if (
        sqlstate == "42601"
        or sqlstate.startswith("42")
        or "PARSE_SYNTAX_ERROR" in error_class
        or "PARSE_SYNTAX_ERROR" in message_upper
        or "ProgrammingError" in class_names
    ):
        return SQLParsingError
    if (
        sqlstate.startswith("22")
        or _contains_any(error_class, _DATA_ERROR_CLASSES)
        or _contains_any(message_upper, _DATA_ERROR_CLASSES)
        or "DataError" in class_names
    ):
        return DataError
    return OperationalError


def _extract_mapping_tuple(row: Mapping[str, Any], raw_names: tuple[str, ...], names: list[str]) -> tuple[Any, ...]:
    if raw_names:
        return tuple(
            row[raw_name] if raw_name in row else row.get(name) for raw_name, name in zip(raw_names, names, strict=True)
        )
    return tuple(row.values())


def _resolve_decimal_precision_scale(cleaned_type: str, precision: int | None, scale: int | None) -> tuple[int, int]:
    inline_precision: int | None = None
    inline_scale: int | None = None
    matched = _DECIMAL_ARGS_PATTERN.search(cleaned_type)
    if matched is not None:
        inline_precision = int(matched.group(1))
        inline_scale = int(matched.group(2)) if matched.group(2) is not None else 0
    raw_precision = precision if precision is not None else inline_precision
    raw_scale = scale if scale is not None else inline_scale
    if raw_precision is None and raw_scale is None:
        return _DEFAULT_DECIMAL_PRECISION, _DEFAULT_DECIMAL_SCALE
    resolved_precision = (
        _DEFAULT_DECIMAL_PRECISION
        if raw_precision is None
        else max(1, min(_DEFAULT_DECIMAL_PRECISION, int(raw_precision)))
    )
    resolved_scale = 0 if raw_scale is None else max(0, min(resolved_precision, int(raw_scale)))
    return resolved_precision, resolved_scale


def _escape_spark_sql_string(value: str) -> str:
    """Escape backslashes and single quotes for Spark SQL single-quoted string literals."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


driver_profile: Final = build_profile()
default_statement_config: Final = build_statement_config()
