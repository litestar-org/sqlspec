"""Compiled Teradata statement, connection, and error helpers."""

import re
from collections.abc import Callable, Mapping, Sequence, Sized
from logging import Logger
from typing import Any, Final, Literal
from urllib.parse import unquote, urlsplit

from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.statement import StatementConfig
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.dialects.teradata import Vantage as _VantageDialect
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.utils._config_aliases import parse_bool_option, pop_alias
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import split_qualified_identifier

__all__ = (
    "DEFAULT_TERADATA_PORT",
    "SCHEMA_EXISTS_SQL",
    "TABLE_EXISTS_SQL",
    "apply_driver_features",
    "build_connection_config",
    "build_insert_statement",
    "build_profile",
    "build_set_query_band_sql",
    "build_statement_config",
    "collect_rows",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "extract_error_code",
    "format_identifier",
    "format_query_band",
    "format_table_ref",
    "is_ddl_or_session_band_sql",
    "maybe_prefix_fastexport",
    "render_query_band_sql",
    "resolve_column_names",
    "resolve_many_rowcount",
    "resolve_rowcount",
    "resolve_sconnect_autocommit",
    "split_schema_and_table",
)


_MAX_PORT: Final = 65535
_IDENTIFIER_PARTS: Final = 2
_TERADATA_RAW_PART_PATTERN: Final[re.Pattern[str]] = re.compile(r'"(?:[^"]|"")*"|\[(?:[^\]]|\]\])*\]|[^.\s]+')
_COLUMN_CACHE_SIZE: Final = 256
_LEADING_COMMENT_PATTERN: Final = re.compile(r"\A\s*(?:(?:/\*.*?\*/|--[^\n]*(?:\n|$))\s*)*", re.DOTALL)
_DDL_PREFIX_PATTERN: Final = re.compile(
    r"(?:CREATE|ALTER|DROP|RENAME|REPLACE|DATABASE|MODIFY|GIVE|GRANT|REVOKE)\b|COMMENT\s+ON\b|COLLECT\s+STATISTICS\b"
)
_QUERY_BAND_KEY_PATTERN: Final = re.compile(r"[A-Za-z0-9_.-]+")
_ERROR_CODE_PATTERN: Final = re.compile(r"\[Error\s+(\d+)\]", re.IGNORECASE)
_READ_ONLY_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?:\[25006\]|\bSQLSTATE[=:\s]+['\"]?25006\b)", re.IGNORECASE
)
_ERROR_CODE_MAPPING: Final[dict[int, type[SQLSpecError]]] = {
    **dict.fromkeys((2801, 2802, 2803), UniqueViolationError),
    **dict.fromkeys((2700, 2701, 5312, 5313), ForeignKeyViolationError),
    **dict.fromkeys((3604, 3811), NotNullViolationError),
    5317: CheckViolationError,
    2631: DeadlockError,
    **dict.fromkeys((3110, 3156), QueryTimeoutError),
    **dict.fromkeys((3523, 3524, 8017), PermissionDeniedError),
    **dict.fromkeys((3706, 3707), SQLParsingError),
    **dict.fromkeys((3802, 3807, 5628), NotFoundError),
    **dict.fromkeys((2616, 2620, 2621, 2665, 6706, 6758, 6760), DataError),
    **dict.fromkeys((2644, 2646, 2843, 3932), OperationalError),
}
_CONNECTION_ERROR_MARKERS: Final = (
    "unable to connect",
    "connection refused",
    "connection reset",
    "hostname lookup failed",
    "dial tcp",
    "tls",
    "closed connection",
)

DEFAULT_TERADATA_PORT: Final = "1025"
IMPLICIT_UPPER_COLUMN_PATTERN: Final = re.compile(r"\A(?!\d)[A-Z0-9_]+\Z")
TABLE_EXISTS_SQL: Final = (
    "LOCKING ROW FOR ACCESS SELECT 1 FROM DBC.TablesV "
    "WHERE UPPER(TRIM(DatabaseName)) = UPPER(TRIM(COALESCE(CAST(? AS VARCHAR(128)), DATABASE))) "
    "AND UPPER(TRIM(TableName)) = UPPER(TRIM(?)) "
    "AND TableKind IN ('T', 'O')"
)
SCHEMA_EXISTS_SQL: Final = (
    "LOCKING ROW FOR ACCESS SELECT 1 FROM DBC.DatabasesV WHERE UPPER(TRIM(DatabaseName)) = UPPER(TRIM(?))"
)


def build_profile() -> DriverParameterProfile:
    """Build the native QMARK parameter profile."""
    return DriverParameterProfile(
        name="teradata",
        default_style=ParameterStyle.QMARK,
        supported_styles={
            ParameterStyle.QMARK,
            ParameterStyle.NUMERIC,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_PYFORMAT,
            ParameterStyle.POSITIONAL_PYFORMAT,
        },
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions={bool: int, bytearray: bytes, memoryview: bytes, **build_uuid_coercions()},
        default_dialect="vantage",
    )


def build_statement_config(
    *, json_serializer: Callable[[Any], str] | None = None, json_deserializer: Callable[[str], Any] | None = None
) -> StatementConfig:
    """Build the Teradata statement configuration."""
    return build_statement_config_from_profile(
        driver_profile,
        statement_overrides={"dialect": "vantage"},
        json_serializer=json_serializer or to_json,
        json_deserializer=json_deserializer or from_json,
    )


def apply_driver_features(
    statement_config: StatementConfig, driver_features: Mapping[str, Any] | None
) -> tuple[StatementConfig, dict[str, Any]]:
    """Validate and apply native feature defaults."""
    features = dict(driver_features or {})
    features.setdefault("enable_lowercase_column_names", True)
    features.setdefault("arraysize", 2048)
    features.setdefault("enable_fastexport", False)
    features.setdefault("enable_fastload", False)
    size = features["arraysize"]
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        msg = "arraysize must be an integer >= 1"
        raise ImproperConfigurationError(msg)
    if features.get("query_band") is not None:
        format_query_band(features["query_band"])
    serializer = features.setdefault("json_serializer", to_json)
    deserializer = features.setdefault("json_deserializer", from_json)
    if serializer is not None:
        statement_config = statement_config.replace(
            parameter_config=statement_config.parameter_config.with_json_serializers(
                serializer, deserializer=deserializer
            )
        )
    return statement_config, features


def build_connection_config(connection_config: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize friendly connection options without changing caller mappings."""
    result = dict(connection_config)
    extra = result.pop("extra", None)
    top_user = pop_alias(result, ("user", "username"))
    if top_user is not None:
        result["user"] = top_user
    if extra is not None:
        if not isinstance(extra, Mapping):
            msg = "Teradata connection parameter 'extra' must be a mapping"
            raise ImproperConfigurationError(msg)
        extra_dict = dict(extra)
        extra_user = pop_alias(extra_dict, ("user", "username"))
        if extra_user is not None:
            result.setdefault("user", extra_user)
        for key, value in extra_dict.items():
            if key not in result or result[key] is None:
                result[key] = value
    for key in ("pool_min_size", "pool_max_size", "pool_timeout", "pool_recycle_seconds", "health_check_interval"):
        result.pop(key, None)
    has_explicit_port = "port" in result and result["port"] is not None
    raw_port = result.pop("port", None)
    if raw_port is None:
        raw_port = result.get("dbs_port")
    if raw_port is not None:
        parsed_port = _parse_teradata_port(raw_port)
        if has_explicit_port:
            result["dbs_port"] = str(parsed_port)
        else:
            result.setdefault("dbs_port", str(parsed_port))
    if result.get("https_port") is not None:
        _parse_teradata_port(result["https_port"])
    if (
        "sConnectParams" in result
        and isinstance(result["sConnectParams"], str)
        and not result["sConnectParams"].strip()
    ):
        msg = "Teradata sConnectParams must be a non-empty JSON string"
        raise ImproperConfigurationError(msg)
    if result.get("sConnectParams") is None:
        if result.get("host"):
            result.setdefault("dbs_port", DEFAULT_TERADATA_PORT)
        result.setdefault("charset", "UTF8")
        result.setdefault("encryptdata", "true")
    for key in ("encryptdata", "lob_support", "column_name", "teradata_values", "cop", "coplast"):
        if isinstance(result.get(key), bool):
            result[key] = str(result[key]).lower()
    return {k: v for k, v in result.items() if v is not None}


def resolve_sconnect_autocommit(s_connect_params: Any) -> bool:
    """Resolve the autocommit baseline from an ``sConnectParams`` JSON payload.

    Args:
        s_connect_params: Raw ``sConnectParams`` JSON string or ``None``.

    Returns:
        Parsed boolean autocommit value, defaulting to ``True`` when absent.

    Raises:
        ImproperConfigurationError: If ``s_connect_params`` is empty or invalid JSON.
    """
    if s_connect_params is None:
        return True
    if not isinstance(s_connect_params, str) or not s_connect_params.strip():
        msg = "Teradata sConnectParams must be a non-empty JSON string"
        raise ImproperConfigurationError(msg)
    try:
        parsed = from_json(s_connect_params)
    except Exception as exc:
        msg = "Teradata sConnectParams must be valid JSON"
        raise with_cause(ImproperConfigurationError(msg), exc) from exc
    if not isinstance(parsed, Mapping):
        msg = "Teradata sConnectParams JSON payload must be an object"
        raise ImproperConfigurationError(msg)
    for key, value in parsed.items():
        if str(key).lower() == "autocommit":
            if isinstance(value, bool):
                return value
            if isinstance(value, str):
                return parse_bool_option(
                    "autocommit", value, error_message="Teradata sConnectParams autocommit must be a boolean"
                )
            msg = "Teradata sConnectParams autocommit must be a boolean"
            raise ImproperConfigurationError(msg)
    return True


def format_query_band(query_band: Mapping[str, str] | str) -> str:
    """Validate query-band values and escape SQL literals."""
    if isinstance(query_band, str):
        body = query_band.strip().removesuffix(";")
        if body.strip().upper() == "NONE":
            return ""
        segments = body.split(";")
        formatted: list[str] = []
        for segment in segments:
            if not segment or "=" not in segment:
                msg = "Invalid query band key or value"
                raise ImproperConfigurationError(msg)
            key, value = segment.split("=", 1)
            formatted.append(_validate_query_band_pair(key, value))
        return ";".join(formatted) + ";"
    if not query_band:
        msg = "Query band must contain key=value pairs"
        raise ImproperConfigurationError(msg)
    return ";".join(_validate_query_band_pair(str(k), str(v)) for k, v in query_band.items()) + ";"


def build_set_query_band_sql(query_band: Mapping[str, str] | str, *, transaction: bool = False) -> str:
    """Render a validated QUERY_BAND command."""
    return render_query_band_sql(format_query_band(query_band), transaction=transaction)


def render_query_band_sql(formatted_band: str, *, transaction: bool = False) -> str:
    """Render a QUERY_BAND command from a band already returned by ``format_query_band``."""
    value = f"'{formatted_band}'" if formatted_band else "NONE"
    return f"SET QUERY_BAND = {value} FOR {'TRANSACTION' if transaction else 'SESSION'};"


def is_ddl_or_session_band_sql(sql_text: str) -> bool:
    """Recognize DDL and session band requests requiring immediate commit."""
    sql = _LEADING_COMMENT_PATTERN.sub("", sql_text).upper()
    return bool(_DDL_PREFIX_PATTERN.match(sql)) or (sql.startswith("SET QUERY_BAND") and "FOR SESSION" in sql)


def maybe_prefix_fastexport(sql: str, *, enable_fastexport: bool, in_transaction: bool) -> str:
    """Prefix eligible read requests with the opt-in native FastExport escape."""
    if not enable_fastexport or in_transaction:
        return sql
    stripped = _LEADING_COMMENT_PATTERN.sub("", sql).upper()
    if stripped.startswith(("SELECT", "WITH", "LOCKING")) and "TERADATA_TRY_FASTEXPORT" not in stripped:
        return f"{{fn teradata_try_fastexport}} {sql}"
    return sql


def split_schema_and_table(identifier: str) -> tuple[str | None, str]:
    """Split a quoted database and table reference."""
    parts = split_qualified_identifier(identifier.strip(), quote_chars='"', allow_bracket_quotes=True)
    if not parts or len(parts) > _IDENTIFIER_PARTS:
        msg = "Expected a table or database.table identifier"
        raise SQLSpecError(msg)
    raw_parts = _TERADATA_RAW_PART_PATTERN.findall(identifier.strip())
    normalized = [
        part if raw.startswith(('"', "[")) else part.upper() for part, raw in zip(parts, raw_parts, strict=True)
    ]
    return (normalized[0], normalized[1]) if len(normalized) == _IDENTIFIER_PARTS else (None, normalized[0])


def format_identifier(identifier: str) -> str:
    """Quote database-qualified identifiers."""
    parts = split_qualified_identifier(identifier.strip(), quote_chars='"', allow_bracket_quotes=True)
    if not parts or len(parts) > _IDENTIFIER_PARTS:
        msg = "Expected a table or database.table identifier"
        raise SQLSpecError(msg)
    return ".".join('"' + p.replace('"', '""') + '"' for p in parts)


def format_table_ref(table_name: str, *, allow_schema: bool = True) -> str:
    """Quote a Teradata table or database.table reference preserving catalog case rules."""
    schema_name, bare_table_name = split_schema_and_table(table_name)
    if schema_name is not None and not allow_schema:
        msg = "Schema-qualified table name is not allowed"
        raise SQLSpecError(msg)
    quoted_table = '"' + bare_table_name.replace('"', '""') + '"'
    if schema_name is not None:
        quoted_schema = '"' + schema_name.replace('"', '""') + '"'
        return f"{quoted_schema}.{quoted_table}"
    return quoted_table


def build_insert_statement(table: str, columns: list[str]) -> str:
    """Build a native parameterized INSERT."""
    names = ", ".join(format_identifier(col) for col in columns)
    marks = ", ".join("?" for _ in columns)
    return f"INSERT INTO {format_identifier(table)} ({names}) VALUES ({marks})"


def resolve_column_names(
    description: Sequence[Any] | None,
    cache: dict[tuple[int, bool], tuple[Any, list[str]]],
    *,
    enable_lowercase_column_names: bool = True,
) -> list[str]:
    """Resolve column labels, folding only implicit uppercase names."""
    if not description:
        return []
    cache_key = (id(description), enable_lowercase_column_names)
    cached = cache.get(cache_key)
    if cached is not None and cached[0] is description:
        return cached[1]
    names = [
        c[0].lower() if enable_lowercase_column_names and IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch(c[0]) else c[0]
        for c in description
    ]
    if len(cache) >= _COLUMN_CACHE_SIZE:
        cache.pop(next(iter(cache)))
    cache[cache_key] = description, names
    return names


def collect_rows(
    fetched_data: Sequence[Any] | None,
    description: Sequence[Any] | None,
    cache: dict[tuple[int, bool], tuple[Any, list[str]]],
    *,
    enable_lowercase_column_names: bool = True,
) -> tuple[list[Any], list[str], Literal["dict", "tuple"]]:
    """Collect DB-API rows and retained zero-row metadata."""
    rows = list(fetched_data or ())
    return (
        rows,
        resolve_column_names(description, cache, enable_lowercase_column_names=enable_lowercase_column_names),
        "dict" if rows and isinstance(rows[0], dict) else "tuple",
    )


def resolve_rowcount(cursor: Any) -> int:
    """Resolve a nonnegative DB-API affected-row count."""
    value = getattr(cursor, "rowcount", 0)
    return max(value, 0) if isinstance(value, int) else 0


def resolve_many_rowcount(cursor: Any, parameters: Any, *, fallback_count: int | None = None) -> int:
    """Resolve bulk affected rows with payload fallback."""
    return resolve_rowcount(cursor) or (
        fallback_count if fallback_count is not None else len(parameters) if isinstance(parameters, Sized) else 0
    )


def extract_error_code(error: BaseException) -> int | None:
    """Extract the vendor database error number."""
    match = _ERROR_CODE_PATTERN.search(str(error))
    return int(match[1]) if match else None


def create_mapped_exception(error: BaseException, *, logger: Logger | None = None) -> SQLSpecError:
    """Map native database codes, retaining the original cause."""
    raw_sqlstate = getattr(error, "sqlstate", None)
    sqlstate = raw_sqlstate.strip().upper() if isinstance(raw_sqlstate, str) else None
    raw_message = str(error)
    if (
        sqlstate == "25006"
        or _READ_ONLY_SQLSTATE_PATTERN.search(raw_message) is not None
        or "read-only transaction" in raw_message.lower()
    ):
        mapped_readonly = ReadOnlyTransactionError(redact_connection_secrets(raw_message))
        mapped_readonly.__cause__ = error
        return mapped_readonly
    code = extract_error_code(error)
    cls: type[SQLSpecError] = SQLSpecError
    mapped_cls = _ERROR_CODE_MAPPING.get(code) if code is not None else None
    if mapped_cls is not None:
        cls = mapped_cls
    else:
        if code is not None and logger is not None:
            logger.debug("Unmapped Teradata error number: %s", code)
        message = raw_message.lower()
        if any(marker in message for marker in _CONNECTION_ERROR_MARKERS):
            cls = DatabaseConnectionError
        elif type(error).__name__ == "OperationalError":
            cls = OperationalError
    mapped = cls(redact_connection_secrets(raw_message))
    mapped.__cause__ = error
    return mapped


driver_profile: Final = build_profile()
_ = _VantageDialect
default_statement_config: Final = build_statement_config()


def merge_teradata_derive_overrides(base_config: Mapping[str, Any], overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve explicit endpoint aliases in a fresh derivation mapping."""
    config = dict(base_config)
    config.update(overrides)
    explicit = dict(overrides)
    if "url" in explicit:
        explicit.update(parse_teradata_replica_endpoint(str(explicit.pop("url"))))
        config.update(explicit)
        config.pop("url", None)
    for canonical, alias in (("user", "username"), ("database", "db")):
        if alias in explicit and canonical not in explicit:
            config[canonical] = explicit[alias]
            config.pop(alias, None)
    if "sConnectParams" in explicit:
        pool_keys = ("pool_min_size", "pool_max_size", "pool_timeout", "pool_recycle_seconds", "health_check_interval")
        config = {key: config[key] for key in pool_keys if key in config}
        config["sConnectParams"] = explicit["sConnectParams"]
        if "extra" in explicit:
            config["extra"] = explicit["extra"]
    elif "host" in explicit:
        config.pop("sConnectParams", None)
    if "port" in explicit and "dbs_port" not in explicit:
        config.pop("dbs_port", None)
    return config


def parse_teradata_replica_endpoint(endpoint: str) -> dict[str, Any]:
    """Parse a reader URL or host endpoint without connecting."""
    if any(ch in endpoint for ch in ("\x00", "\r", "\n")):
        msg = "Invalid teradata replica endpoint"
        raise ImproperConfigurationError(msg)
    if "://" in endpoint:
        candidate = endpoint
    elif not endpoint.startswith("[") and endpoint.count(":") > 1 and not any(ch in endpoint for ch in "/?#@"):
        candidate = f"//[{endpoint}]"
    else:
        candidate = "//" + endpoint
    try:
        parsed = urlsplit(candidate)
        hostname, port = parsed.hostname, parsed.port
    except ValueError:
        msg = "Invalid teradata replica endpoint"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if not hostname or (parsed.scheme and parsed.scheme != "teradata"):
        msg = "Invalid teradata replica endpoint"
        raise ImproperConfigurationError(msg)
    if port is not None and not (1 <= port <= _MAX_PORT):
        msg = "Invalid teradata replica endpoint"
        raise ImproperConfigurationError(msg)
    if parsed.fragment:
        msg = "Teradata replica endpoint must not contain a URL fragment"
        raise ImproperConfigurationError(msg)
    if parsed.query:
        msg = "Teradata replica endpoint must not contain query parameters"
        raise ImproperConfigurationError(msg)
    raw_path = parsed.path.lstrip("/")
    if "/" in raw_path:
        msg = "Teradata replica endpoint path must contain only a single database name"
        raise ImproperConfigurationError(msg)
    config: dict[str, Any] = {"host": hostname}
    if port is not None:
        config["port"] = port
    if parsed.username is not None:
        username = unquote(parsed.username)
        if any(ch in username for ch in ("\x00", "\r", "\n")):
            msg = "Invalid teradata replica endpoint"
            raise ImproperConfigurationError(msg)
        config["user"] = username
    if parsed.password is not None:
        password = unquote(parsed.password)
        if any(ch in password for ch in ("\x00", "\r", "\n")):
            msg = "Invalid teradata replica endpoint"
            raise ImproperConfigurationError(msg)
        config["password"] = password
    if raw_path:
        database = unquote(raw_path)
        if any(ch in database for ch in ("\x00", "\r", "\n")):
            msg = "Invalid teradata replica endpoint"
            raise ImproperConfigurationError(msg)
        config["database"] = database
    return config


def _parse_teradata_port(value: Any) -> int:
    """Validate and parse a Teradata TCP port integer or ASCII decimal string."""
    if isinstance(value, bool):
        msg = "Teradata port must be between 1 and 65535"
        raise ImproperConfigurationError(msg)
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and value.isascii() and value.isdigit():
        parsed = int(value)
    else:
        msg = "Teradata port must be between 1 and 65535"
        raise ImproperConfigurationError(msg)
    if not 1 <= parsed <= _MAX_PORT:
        msg = "Teradata port must be between 1 and 65535"
        raise ImproperConfigurationError(msg)
    return parsed


def _validate_query_band_pair(key: str, value: str) -> str:
    """Validate a single query-band key/value pair and escape SQL single quotes."""
    if not _QUERY_BAND_KEY_PATTERN.fullmatch(key) or any(c in value for c in ";\r\n\x00"):
        msg = "Invalid query band key or value"
        raise ImproperConfigurationError(msg)
    return f"{key}={value.replace(chr(39), chr(39) * 2)}"
