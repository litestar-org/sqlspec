"""IBM Db2 DRDA (pydrda) adapter compiled helpers."""

import contextlib
import datetime as dt
import inspect
import math
import re
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import parse_qsl, unquote, urlsplit

from sqlspec.adapters.pydrda._typing import PYDRDA_DRIVER_ERRORS, PydrdaDisconnectByPeer
from sqlspec.adapters.pydrda.type_converter import (
    coerce_pydrda_row,
    extract_arrow_column_types,
    prepare_pydrda_parameter,
    to_db_timestamp,
)
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.statement import StatementConfig
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    NotNullViolationError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.utils._config_aliases import parse_bool_option
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import normalize_identifier, quote_identifier
from sqlspec.utils.type_guards import has_rowcount

if TYPE_CHECKING:
    from logging import Logger

    from sqlspec.core.cache import CachedQuery

__all__ = (
    "INDEX_EXISTS_SQL",
    "TABLE_EXISTS_SQL",
    "apply_driver_features",
    "build_connect_kwargs",
    "build_connection_config",
    "build_profile",
    "build_set_schema_sql",
    "build_statement_config",
    "collect_rows",
    "create_mapped_exception",
    "default_statement_config",
    "driver_profile",
    "execute_cache_hit",
    "execute_cache_hit_async",
    "extract_sqlstate",
    "force_close_async_connection",
    "force_close_sync_connection",
    "normalize_execute_many_parameters",
    "normalize_execute_parameters",
    "resolve_column_names",
    "resolve_connection_overrides",
    "resolve_many_rowcount",
    "resolve_rowcount",
    "should_autocommit_statement",
    "split_db2_table_name",
    "validate_async_pool_options",
)

logger: Final = get_logger("sqlspec.adapters.pydrda")

TABLE_EXISTS_SQL: Final[str] = (
    "SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA = COALESCE(CAST(? AS VARCHAR(128)), CURRENT SCHEMA) AND TABNAME = ?"
)
INDEX_EXISTS_SQL: Final[str] = (
    "SELECT 1 FROM SYSCAT.INDEXES WHERE INDSCHEMA = COALESCE(CAST(? AS VARCHAR(128)), CURRENT SCHEMA) AND INDNAME = ?"
)

_COLUMN_CACHE_MAX_SIZE: Final[int] = 256
_IMPLICIT_UPPER_COLUMN_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A(?!\d)(?:[A-Z0-9_]+)\Z")
_LEADING_KEYWORD_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A([A-Za-z_][A-Za-z0-9_]*)")
_NON_AUTOCOMMIT_KEYWORDS: Final[frozenset[str]] = frozenset({"SAVEPOINT", "RELEASE", "ROLLBACK", "COMMIT", "BEGIN"})

_SUPPORTED_CONNECTION_KEYS: Final[frozenset[str]] = frozenset({
    "host",
    "port",
    "database",
    "user",
    "password",
    "use_ssl",
    "ssl_client_cert_path",
    "timeout",
    "current_schema",
    "autocommit",
    "dsn",
    "pool_recycle_seconds",
    "health_check_interval",
})
_ASYNC_POOL_KEYS: Final[tuple[str, ...]] = ("max_size", "acquire_timeout")
_OPTIONAL_CONNECT_KEYS: Final[tuple[str, ...]] = ("user", "password", "ssl_client_cert_path", "timeout")
_DSN_OVERRIDE_RESET_KEYS: Final[tuple[str, ...]] = (
    "host",
    "port",
    "database",
    "user",
    "password",
    "use_ssl",
    "ssl_client_cert_path",
    "timeout",
    "current_schema",
)
_ENDPOINT_OVERRIDE_KEYS: Final[tuple[str, ...]] = ("host", "port", "database")
_ALLOWED_DSN_SCHEMES: Final[frozenset[str]] = frozenset({"db2", "pydrda"})
_SUPPORTED_DSN_QUERY_KEYS: Final[frozenset[str]] = frozenset({
    "use_ssl",
    "ssl_client_cert_path",
    "timeout",
    "current_schema",
    "autocommit",
})
_FORBIDDEN_CONTROL_CHARS: Final[tuple[str, ...]] = ("\x00", "\r", "\n")
_BRACED_MIN_LENGTH: Final[int] = 2
_DEFAULT_PORT: Final[int] = 50000
_MIN_PORT: Final[int] = 1
_MAX_PORT: Final[int] = 65535
_SQLSTATE_LENGTH: Final[int] = 5

_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?:SQLSTATE[=:\s]+|state[:=\s]+)([0-9A-Z]{5})\b", re.IGNORECASE
)
_LEADING_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A([0-9A-Z]{5}):")
_SQLCODE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bSQL(?:CODE[=:\s]*)?(-?\d{3,5})[NCW]?\b", re.IGNORECASE)
_REASON_CODE_PATTERN: Final[re.Pattern[str]] = re.compile(r"Reason code\s*\"?(\d+)\"?", re.IGNORECASE)
_INTEGER_TEXT_PATTERN: Final[re.Pattern[str]] = re.compile(r"-?\d+")
_LOCK_TIMEOUT_REASON_CODE: Final[int] = 68
_READ_ONLY_SQLSTATE: Final[str] = "25006"
_READ_ONLY_SQLCODES: Final[frozenset[int]] = frozenset({817, 1773, 1776})
_STATEMENT_ROLLBACK_SQLSTATE: Final[str] = "57033"
_STATEMENT_ROLLBACK_SQLCODE: Final[int] = 913
_ROLLBACK_SQLSTATES: Final[frozenset[str]] = frozenset({"40001", _STATEMENT_ROLLBACK_SQLSTATE})
_ROLLBACK_SQLCODES: Final[frozenset[int]] = frozenset({911, _STATEMENT_ROLLBACK_SQLCODE})
_UNDEFINED_OBJECT_SQLSTATE: Final[str] = "42704"
_UNDEFINED_OBJECT_SQLCODE: Final[int] = 204

_SQLSTATE_MAP: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "23505": (UniqueViolationError, "unique constraint violation"),
    "23503": (ForeignKeyViolationError, "foreign key constraint violation"),
    "23502": (NotNullViolationError, "not-null constraint violation"),
    "23513": (CheckViolationError, "check constraint violation"),
    "42501": (PermissionDeniedError, "permission denied"),
    "08001": (DatabaseConnectionError, "database connection unavailable"),
    "08003": (DatabaseConnectionError, "database connection does not exist"),
    "08004": (DatabaseConnectionError, "server rejected connection"),
    "57014": (QueryTimeoutError, "statement execution canceled or timed out"),
    "22001": (DataError, "character data right truncation"),
    "22003": (DataError, "numeric value out of range"),
    "22007": (DataError, "invalid datetime format"),
    "22012": (DataError, "division by zero"),
    "42601": (SQLParsingError, "sql syntax error"),
    "42703": (SQLParsingError, "undefined column"),
    "42710": (SQLParsingError, "duplicate object"),
    "42884": (SQLParsingError, "routine not found"),
}

_SQLCODE_MAP: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    803: (UniqueViolationError, "unique constraint violation"),
    530: (ForeignKeyViolationError, "foreign key constraint violation"),
    532: (ForeignKeyViolationError, "foreign key constraint violation"),
    407: (NotNullViolationError, "not-null constraint violation"),
    545: (CheckViolationError, "check constraint violation"),
    551: (PermissionDeniedError, "permission denied"),
    552: (PermissionDeniedError, "authorization error"),
    900: (DatabaseConnectionError, "connection does not exist or was severed"),
    1042: (DatabaseConnectionError, "unexpected system error occurred"),
    30081: (DatabaseConnectionError, "communication failure"),
    104: (SQLParsingError, "sql syntax error"),
    206: (SQLParsingError, "undefined column"),
    440: (SQLParsingError, "routine not found"),
    601: (SQLParsingError, "duplicate object"),
    302: (DataError, "numeric or string value out of range"),
    433: (DataError, "value is too long"),
    952: (QueryTimeoutError, "statement execution interrupted or timed out"),
    30082: (PermissionDeniedError, "security processing failed"),
}


def extract_sqlstate(error: BaseException) -> str | None:
    """Extract the five-character SQLSTATE from an exception or its cause chain.

    Inspects ``sqlstate`` and ``state`` attributes first (matching ``drda.Error.sqlstate``), then
    searches ``str(error)`` for the last ``SQLSTATE`` / ``state`` token. When the outer exception
    carries no SQLSTATE, walks ``__cause__`` so downstream callers do not duplicate cause traversal.

    Args:
        error: Driver error or mapped SQLSpec exception.

    Returns:
        str | None: Uppercase five-character SQLSTATE, or ``None`` when none is present.
    """
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        explicit_state = getattr(current, "sqlstate", None) or getattr(current, "state", None)
        if isinstance(explicit_state, str) and len(explicit_state.strip()) == _SQLSTATE_LENGTH:
            return explicit_state.strip().upper()
        message = str(current)
        matches = _SQLSTATE_PATTERN.findall(message)
        if matches:
            return str(matches[-1]).upper()
        leading = _LEADING_SQLSTATE_PATTERN.match(message)
        if leading is not None:
            return leading.group(1)
        current = current.__cause__
    return None


def create_mapped_exception(error: BaseException, *, logger: "Logger | None" = None) -> SQLSpecError:
    """Map a pydrda driver error to the SQLSpec exception its diagnostics describe.

    ``DisconnectByPeer`` and ``OSError`` map directly to ``DatabaseConnectionError``. For Db2
    diagnostic errors, precedence is: read-only standby (SQLSTATE ``25006`` or SQLCODE
    ``817``/``1773``/``1776``) -> ``ReadOnlyTransactionError``; rollback codes (SQLSTATE
    ``40001``/``57033`` or SQLCODE ``911``/``913``) -> ``QueryTimeoutError`` on reason code ``68``
    and ``DeadlockError`` otherwise; undefined object (SQLSTATE ``42704`` or SQLCODE ``204``) ->
    ``SQLParsingError``; then the SQLSTATE table, then the SQLCODE table, and finally
    ``SQLSpecError``.

    Args:
        error: Caught pydrda or socket exception.
        logger: Optional logger for unmapped diagnostic messages.

    Returns:
        SQLSpecError: Mapped domain exception with ``__cause__`` set to ``error``.
    """
    if isinstance(error, (PydrdaDisconnectByPeer, OSError)):
        mapped_disconnect = DatabaseConnectionError(
            f"Db2 DRDA connection lost. Original error: {redact_connection_secrets(str(error))}"
        )
        mapped_disconnect.__cause__ = error
        return mapped_disconnect

    sqlstate = extract_sqlstate(error)
    sqlcode = _extract_sqlcode(error)

    if sqlstate == _READ_ONLY_SQLSTATE or sqlcode in _READ_ONLY_SQLCODES:
        return _build_mapped_exception(
            ReadOnlyTransactionError, "read-only standby transaction", sqlstate, sqlcode, error
        )

    if sqlstate in _ROLLBACK_SQLSTATES or sqlcode in _ROLLBACK_SQLCODES:
        if _extract_reason_code(error) == _LOCK_TIMEOUT_REASON_CODE:
            return _build_mapped_exception(QueryTimeoutError, "lock timeout", sqlstate, sqlcode, error)
        statement_only = sqlstate == _STATEMENT_ROLLBACK_SQLSTATE or sqlcode == _STATEMENT_ROLLBACK_SQLCODE
        rolled_back = "statement" if statement_only else "transaction"
        description = f"deadlock; the {rolled_back} was rolled back"
        return _build_mapped_exception(DeadlockError, description, sqlstate, sqlcode, error)

    if sqlstate == _UNDEFINED_OBJECT_SQLSTATE or sqlcode == _UNDEFINED_OBJECT_SQLCODE:
        return _build_mapped_exception(SQLParsingError, "undefined object", sqlstate, sqlcode, error)

    if sqlstate is not None and sqlstate in _SQLSTATE_MAP:
        error_cls, description = _SQLSTATE_MAP[sqlstate]
        return _build_mapped_exception(error_cls, description, sqlstate, sqlcode, error)

    if sqlcode is not None and sqlcode in _SQLCODE_MAP:
        error_cls, description = _SQLCODE_MAP[sqlcode]
        return _build_mapped_exception(error_cls, description, sqlstate, sqlcode, error)

    if logger is not None and (sqlstate or sqlcode):
        logger.debug("Unmapped Db2 DRDA SQLSTATE: %s, SQLCODE: %s", sqlstate, sqlcode)
    mapped_error = SQLSpecError(f"Db2 database error. Original error: {redact_connection_secrets(str(error))}")
    mapped_error.__cause__ = error
    return mapped_error


def build_connection_config(connection_config: "Mapping[str, Any]") -> dict[str, Any]:
    """Normalize and validate a pydrda connection configuration mapping.

    Strips ``None`` values, removes async pool sizing keys (``max_size``, ``acquire_timeout``),
    rejects unsupported keys (including IBM CLI keys such as ``hostname`` and ``protocol``),
    parses ``db2://`` or ``pydrda://`` DSN URLs with explicit keys winning over DSN fields, and
    applies defaults and range validation.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        dict[str, Any]: Normalized connection configuration ready for pool or connect helpers.

    Raises:
        ImproperConfigurationError: When unknown keys, invalid DSNs, missing required fields, or
            invalid field types/ranges are supplied.
    """
    unknown_keys = sorted(
        key for key in connection_config if key not in _SUPPORTED_CONNECTION_KEYS and key not in _ASYNC_POOL_KEYS
    )
    if unknown_keys:
        joined = ", ".join(unknown_keys)
        msg = f"Unsupported pydrda connection configuration key(s): {joined}"
        raise ImproperConfigurationError(msg)

    raw = {key: value for key, value in connection_config.items() if value is not None}
    for pool_key in _ASYNC_POOL_KEYS:
        raw.pop(pool_key, None)

    merged: dict[str, Any] = {}
    dsn_params: dict[str, Any] = {}
    if "dsn" in raw:
        dsn_value = raw.pop("dsn")
        dsn_params = _parse_drda_dsn(dsn_value)
        merged.update(dsn_params)
    merged.update(raw)

    host = merged.get("host")
    if not isinstance(host, str) or not host.strip():
        msg = "pydrda connection requires a non-empty 'host'"
        raise ImproperConfigurationError(msg)
    _reject_control_chars(host, "host")
    merged["host"] = host.strip()

    database = merged.get("database")
    if not isinstance(database, str) or not database.strip():
        msg = "pydrda connection requires a non-empty 'database'"
        raise ImproperConfigurationError(msg)
    _reject_control_chars(database, "database")
    merged["database"] = database.strip()

    port = merged.get("port", _DEFAULT_PORT)
    if isinstance(port, bool) or not isinstance(port, int) or not (_MIN_PORT <= port <= _MAX_PORT):
        msg = f"pydrda 'port' must be an integer between {_MIN_PORT} and {_MAX_PORT}"
        raise ImproperConfigurationError(msg)
    merged["port"] = port

    use_ssl = merged.get("use_ssl", False)
    if not isinstance(use_ssl, bool):
        msg = "pydrda 'use_ssl' must be a boolean"
        raise ImproperConfigurationError(msg)
    merged["use_ssl"] = use_ssl

    autocommit = merged.get("autocommit", True)
    if not isinstance(autocommit, bool):
        msg = "pydrda 'autocommit' must be a boolean"
        raise ImproperConfigurationError(msg)
    merged["autocommit"] = autocommit

    if "timeout" in merged:
        timeout = merged["timeout"]
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            msg = "pydrda 'timeout' must be a positive number"
            raise ImproperConfigurationError(msg)
        timeout_float = float(timeout)
        if not math.isfinite(timeout_float) or timeout_float <= 0:
            msg = "pydrda 'timeout' must be a positive finite number"
            raise ImproperConfigurationError(msg)
        merged["timeout"] = timeout_float

    for string_key in ("user", "password", "ssl_client_cert_path"):
        if string_key in merged:
            string_value = merged[string_key]
            if not isinstance(string_value, str):
                msg = f"pydrda {string_key!r} must be a string"
                raise ImproperConfigurationError(msg)
            _reject_control_chars(string_value, string_key)

    if "ssl_client_cert_path" in merged and not merged["ssl_client_cert_path"].strip():
        msg = "pydrda 'ssl_client_cert_path' must not be empty"
        raise ImproperConfigurationError(msg)

    if use_ssl and "ssl_client_cert_path" not in merged:
        msg = (
            "pydrda 'use_ssl=True' requires 'ssl_client_cert_path' because drda does not load "
            "default system CA certificates"
        )
        raise ImproperConfigurationError(msg)

    if not use_ssl and "ssl_client_cert_path" in merged:
        if "ssl_client_cert_path" in dsn_params and "ssl_client_cert_path" not in raw and raw.get("use_ssl") is False:
            merged.pop("ssl_client_cert_path", None)
        else:
            msg = "pydrda 'ssl_client_cert_path' cannot be set when 'use_ssl' is False"
            raise ImproperConfigurationError(msg)

    if "current_schema" in merged:
        current_schema = merged["current_schema"]
        if not isinstance(current_schema, str):
            msg = "pydrda 'current_schema' must be a string"
            raise ImproperConfigurationError(msg)
        _reject_control_chars(current_schema, "current_schema")
        if not normalize_identifier(current_schema, "db2").strip():
            msg = "pydrda 'current_schema' must not be empty"
            raise ImproperConfigurationError(msg)

    for numeric_key in ("pool_recycle_seconds", "health_check_interval"):
        if numeric_key in merged:
            numeric_value = merged[numeric_key]
            if (
                isinstance(numeric_value, bool)
                or not isinstance(numeric_value, (int, float))
                or not math.isfinite(float(numeric_value))
                or float(numeric_value) < 0
            ):
                msg = f"pydrda {numeric_key!r} must be a non-negative finite number"
                raise ImproperConfigurationError(msg)

    return merged


def validate_async_pool_options(max_size: Any = 10, acquire_timeout: Any = 30.0) -> tuple[int, float]:
    """Validate bounded async pool sizing and acquisition timeout parameters.

    Args:
        max_size: Maximum number of concurrent connections (must be an ``int >= 1``, not ``bool``).
        acquire_timeout: Seconds to wait for a free connection (must be a positive finite number,
            not ``bool``).

    Returns:
        tuple[int, float]: Validated ``(max_size, float(acquire_timeout))`` pair.

    Raises:
        ImproperConfigurationError: When either parameter has an invalid type or range.
    """
    if isinstance(max_size, bool) or not isinstance(max_size, int) or max_size < 1:
        msg = "pydrda 'max_size' must be an integer >= 1"
        raise ImproperConfigurationError(msg)
    if isinstance(acquire_timeout, bool) or not isinstance(acquire_timeout, (int, float)):
        msg = "pydrda 'acquire_timeout' must be a positive finite number"
        raise ImproperConfigurationError(msg)
    timeout_float = float(acquire_timeout)
    if not math.isfinite(timeout_float) or timeout_float <= 0:
        msg = "pydrda 'acquire_timeout' must be a positive finite number"
        raise ImproperConfigurationError(msg)
    return max_size, timeout_float


_FORCE_CLOSE_TIMEOUT_SECONDS: Final[float] = 2.0


def force_close_sync_connection(connection: Any, *, suppress_errors: bool = True) -> None:
    """Close a synchronous pyDRDA connection and guarantee its underlying socket is closed.

    ``pydrda`` sends ``RDBRLLBCK`` inside ``Connection.close()`` before closing ``self.sock``
    without a ``try...finally`` guard or socket timeout. Setting a short socket timeout prevents
    teardown from blocking indefinitely on a wedged DRDA connection, and this helper still closes
    ``connection.sock`` and suppresses secondary transport errors during teardown.

    Args:
        connection: Synchronous pyDRDA connection instance.
        suppress_errors: When ``True`` (default), suppress ``Exception`` raised by
            ``connection.close()`` after closing the socket.
    """
    sock = getattr(connection, "sock", None)
    if sock is not None:
        settimeout = getattr(sock, "settimeout", None)
        if callable(settimeout):
            with contextlib.suppress(Exception):
                settimeout(_FORCE_CLOSE_TIMEOUT_SECONDS)
    close_error: BaseException | None = None
    try:
        close_fn = getattr(connection, "close", None)
        if callable(close_fn):
            close_fn()
    except BaseException as exc:
        close_error = exc
    sock = getattr(connection, "sock", None) or sock
    if sock is not None:
        sock_close = getattr(sock, "close", None)
        if callable(sock_close):
            with contextlib.suppress(Exception):
                sock_close()
    if close_error is not None and (not suppress_errors or not isinstance(close_error, Exception)):
        raise close_error


async def force_close_async_connection(connection: Any, *, suppress_errors: bool = True) -> None:
    """Close an asynchronous pyDRDA connection and guarantee its underlying transport is closed.

    ``pydrda`` sends ``RDBRLLBCK`` inside ``AsyncConnection.close()`` before closing ``self.sock``
    without a ``try...finally`` guard. Bounding the protocol close with a short timeout prevents
    teardown from hanging indefinitely on a wedged transport, and this helper closes
    ``connection.sock`` and any still-open stream writers outside ``except`` blocks while
    suppressing secondary transport errors.

    Args:
        connection: Asynchronous pyDRDA connection instance.
        suppress_errors: When ``True`` (default), suppress ``Exception`` raised by
            ``connection.close()`` after closing the transport.
    """
    import asyncio

    close_error: BaseException | None = None
    try:
        close_fn = getattr(connection, "close", None)
        if callable(close_fn):
            close_result = close_fn()
            if inspect.isawaitable(close_result):
                await asyncio.wait_for(close_result, timeout=_FORCE_CLOSE_TIMEOUT_SECONDS)
    except BaseException as exc:
        close_error = exc
    sock = getattr(connection, "sock", None)
    if sock is not None:
        sock_close = getattr(sock, "close", None)
        if callable(sock_close):
            with contextlib.suppress(Exception):
                sock_result = sock_close()
                if inspect.isawaitable(sock_result):
                    await sock_result
    for writer in (
        getattr(connection, "writer", None),
        getattr(sock, "writer", None) if sock is not None else None,
        getattr(sock, "_writer", None) if sock is not None else None,
    ):
        if writer is None:
            continue
        is_closing = getattr(writer, "is_closing", None)
        if callable(is_closing) and bool(is_closing()):
            continue
        writer_close = getattr(writer, "close", None)
        if callable(writer_close):
            with contextlib.suppress(Exception):
                writer_result = writer_close()
                if inspect.isawaitable(writer_result):
                    await writer_result
    if close_error is not None and (not suppress_errors or not isinstance(close_error, Exception)):
        raise close_error


def build_connect_kwargs(config: "Mapping[str, Any]") -> dict[str, Any]:
    """Build keyword arguments accepted by ``drda.connect`` and ``drda.aio.connect``.

    Normalizes ``config`` and returns only the transport arguments accepted by pydrda: ``host``,
    ``database``, ``port``, ``use_ssl``, and optional ``user``, ``password``,
    ``ssl_client_cert_path``, and ``timeout`` when present.

    Args:
        config: Raw or normalized pydrda connection configuration mapping.

    Returns:
        dict[str, Any]: Keyword arguments safe to pass to ``drda.connect`` / ``drda.aio.connect``.
    """
    normalized = build_connection_config(config)
    kwargs: dict[str, Any] = {
        "host": normalized["host"],
        "database": normalized["database"],
        "port": normalized["port"],
        "use_ssl": normalized["use_ssl"],
    }
    for key in _OPTIONAL_CONNECT_KEYS:
        if key in normalized:
            kwargs[key] = normalized[key]
    return kwargs


def resolve_connection_overrides(base_config: "Mapping[str, Any]", overrides: "Mapping[str, Any]") -> dict[str, Any]:
    """Merge override connection fields onto a base configuration without leaking stale endpoints.

    When ``overrides`` supplies a replacement ``dsn``, inherited endpoint and DSN-derived keys not
    present in ``overrides`` are dropped (and ``autocommit`` is dropped when the replacement DSN
    sets it). When ``overrides`` supplies any explicit endpoint field (``host``, ``port``,
    ``database``), an inherited ``dsn`` is dropped.

    Args:
        base_config: Primary connection configuration mapping.
        overrides: Override fields (for example, from a read-replica or role configuration).

    Returns:
        dict[str, Any]: Merged raw configuration mapping.
    """
    result = dict(base_config)
    if "dsn" in overrides and overrides["dsn"] is not None:
        for key in _DSN_OVERRIDE_RESET_KEYS:
            if key not in overrides:
                result.pop(key, None)
        parsed = _parse_drda_dsn(overrides["dsn"])
        if "autocommit" in parsed and "autocommit" not in overrides:
            result.pop("autocommit", None)
    elif any(key in overrides and overrides[key] is not None for key in _ENDPOINT_OVERRIDE_KEYS):
        result.pop("dsn", None)
    result.update(overrides)
    return result


def build_set_schema_sql(schema: str) -> str:
    """Build a ``SET CURRENT SCHEMA`` statement for a Db2 schema identifier.

    Unquoted names are folded to uppercase via ``normalize_identifier(..., "db2")`` while
    double-quoted names preserve case. The result is always emitted as a delimited identifier.

    Args:
        schema: Target Db2 schema name.

    Returns:
        str: Validated ``SET CURRENT SCHEMA "<name>"`` statement.

    Raises:
        ImproperConfigurationError: When ``schema`` is empty or blank.
    """
    name = normalize_identifier(schema, "db2")
    if not name.strip():
        msg = "Db2 schema name must not be empty"
        raise ImproperConfigurationError(msg)
    return f"SET CURRENT SCHEMA {quote_identifier(name)}"


def split_db2_table_name(name: str) -> tuple[str | None, str]:
    """Split a possibly schema-qualified table name into catalog-folded parts.

    Unquoted parts fold to uppercase while double-quoted parts preserve their exact case via
    ``normalize_identifier(..., "db2")``.

    Args:
        name: Table name, optionally qualified as ``schema.table``.

    Returns:
        tuple[str | None, str]: Schema name (or ``None`` when unqualified) and table name.
    """
    parts = [
        normalize_identifier(part, "db2")
        if len(part) >= _BRACED_MIN_LENGTH and part[0] == part[-1] == '"'
        else normalize_identifier(part.upper(), "db2")
        for part in _split_db2_raw_parts(name)
    ]
    if not parts:
        return None, name
    if len(parts) == 1:
        return None, parts[0]
    return parts[-2], parts[-1]


def normalize_execute_parameters(parameters: Any) -> Any:
    """Normalize query parameters for pyDRDA cursor execution.

    Returns ``None`` unchanged. Sequence inputs (excluding ``str``, ``bytes``, ``bytearray``, and
    ``memoryview``) are converted to a ``tuple`` with each element coerced through
    ``prepare_pydrda_parameter``.

    Args:
        parameters: Parameter sequence, mapping, or ``None``.

    Returns:
        Any: Normalized parameters ready for ``cursor.execute``.
    """
    if parameters is None:
        return None
    if isinstance(parameters, (list, tuple)) or (
        isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes, bytearray, memoryview))
    ):
        return tuple(prepare_pydrda_parameter(value) for value in parameters)
    return parameters


def normalize_execute_many_parameters(parameters: Any) -> Any:
    """Normalize batch execution parameters for pyDRDA ``executemany``.

    Returns ``None`` unchanged. Sequence inputs of parameter sequences are normalized to
    ``tuple[tuple[Any, ...], ...]`` with each element coerced through ``prepare_pydrda_parameter``.

    Args:
        parameters: Sequence of parameter sequences, or ``None``.

    Returns:
        Any: Normalized batch parameter tuples.
    """
    if parameters is None:
        return None
    if isinstance(parameters, (list, tuple)) or (
        isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes, bytearray, memoryview))
    ):
        return tuple(
            tuple(prepare_pydrda_parameter(value) for value in item)
            if isinstance(item, (list, tuple))
            or (isinstance(item, Sequence) and not isinstance(item, (str, bytes, bytearray, memoryview)))
            else item
            for item in parameters
        )
    return parameters


def resolve_column_names(
    description: Sequence[Any] | None,
    column_name_cache: dict[tuple[tuple[str, ...], bool], list[str]] | None = None,
    *,
    lowercase: bool,
) -> list[str]:
    """Extract ordered column names from pyDRDA cursor description metadata.

    Args:
        description: DB-API cursor description sequence.
        column_name_cache: Optional cache keyed by column names and lowercase flag storing up to 256 entries.
        lowercase: Whether to lowercase unquoted names Db2 folded to uppercase.

    Returns:
        list[str]: Column names in description order.
    """
    if not description:
        return []
    raw_names = tuple(str(desc[0]) for desc in description)
    if column_name_cache is None:
        return _normalize_column_names(list(raw_names), lowercase)
    cache_key = (raw_names, lowercase)
    cached = column_name_cache.get(cache_key)
    if cached is not None:
        return cached
    names = _normalize_column_names(list(raw_names), lowercase)
    if len(column_name_cache) >= _COLUMN_CACHE_MAX_SIZE:
        column_name_cache.pop(next(iter(column_name_cache)))
    column_name_cache[cache_key] = names
    return names


def collect_rows(
    fetched_data: Sequence[Any] | None,
    description: Sequence[Any] | None = None,
    column_name_cache: dict[tuple[tuple[str, ...], bool], list[str]] | None = None,
    *,
    lowercase: bool,
) -> tuple[list[Any], list[str], Literal["tuple"]]:
    """Collect and coerce fetched pyDRDA rows alongside normalized column names.

    Args:
        fetched_data: Rows returned by ``fetchall()`` or ``fetchmany()``.
        description: DB-API cursor description sequence.
        column_name_cache: Optional cache of resolved column names.
        lowercase: Whether to lowercase unquoted names Db2 folded to uppercase.

    Returns:
        tuple[list[Any], list[str], Literal["tuple"]]: Coerced rows, column names, and ``"tuple"``.
    """
    column_names = resolve_column_names(description, column_name_cache, lowercase=lowercase)
    rows = [coerce_pydrda_row(row, description=description) for row in fetched_data] if fetched_data else []
    return rows, column_names, "tuple"


def resolve_rowcount(cursor: Any) -> int:
    """Safely extract affected rowcount from a pyDRDA cursor.

    Normalizes missing, ``None``, and negative (including ``-N``) values to ``-1``.

    Args:
        cursor: Executed DB-API cursor.

    Returns:
        int: Non-negative rowcount, or ``-1`` when unknown.
    """
    if has_rowcount(cursor):
        count = cursor.rowcount
        return int(count) if count is not None and count >= 0 else -1
    return -1


def resolve_many_rowcount(cursor: Any, parameters: Any) -> int:
    """Resolve a batch rowcount without exposing pyDRDA's negative ``-N`` sum quirk.

    Args:
        cursor: Cursor that executed the batch.
        parameters: Parameter sets passed to ``executemany``.

    Returns:
        int: Non-negative driver rowcount, ``0`` for an empty batch, or ``-1`` when unknown.
    """
    count = resolve_rowcount(cursor)
    if count >= 0:
        return count
    if parameters is None or (
        isinstance(parameters, Sequence)
        and not isinstance(parameters, (str, bytes, bytearray, memoryview))
        and not parameters
    ):
        return 0
    return -1


def should_autocommit_statement(sql: str, *, is_read_only: bool) -> bool:
    """Determine whether an executed statement requires an explicit UOW commit in autocommit mode.

    pyDRDA executes every statement inside an implicit unit of work. Read-only statements and
    transaction-control statements (``SAVEPOINT``, ``RELEASE``, ``ROLLBACK``, ``COMMIT``,
    ``BEGIN``) do not trigger an implicit commit; DML, DDL, and data-change table references such
    as ``SELECT ... FROM FINAL TABLE (INSERT ...)`` (where ``is_read_only`` is ``False``) do.

    Args:
        sql: Compiled or wire SQL statement text.
        is_read_only: Whether statement classification marks the operation read-only.

    Returns:
        bool: ``True`` when the driver should commit after execution in autocommit mode.
    """
    if is_read_only:
        return False
    stripped = _strip_leading_sql_comments(sql)
    if not stripped:
        return False
    match = _LEADING_KEYWORD_PATTERN.match(stripped)
    return not (match is not None and match.group(1).upper() in _NON_AUTOCOMMIT_KEYWORDS)


def execute_cache_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: StatementConfig,
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]],
    wire_sql: str | None = None,
) -> SQLResult:
    """Execute a cached statement on a synchronous pyDRDA connection and build its result.

    Args:
        connection: Synchronous ``drda.connection.Connection`` to execute on.
        sql: Raw SQL text passed by the caller.
        params: Caller parameters for the compiled SQL.
        cached: Cached compilation metadata for ``sql``.
        statement_config: Statement configuration used to construct the result.
        state: Three-tuple ``(column_name_cache, lowercase_flag, autocommit_box)`` where
            ``autocommit_box`` is a 1-element mutable ``list[bool]`` tracking live autocommit.
        wire_sql: Optional wire SQL override with sqlcommenter formatting applied.

    Returns:
        SQLResult: Statement execution result.

    Raises:
        SQLSpecError: Mapped from any ``PYDRDA_DRIVER_ERRORS`` raised during execution.
    """
    parameters = normalize_execute_parameters(params) or ()
    compiled_sql = cached.compiled_sql if wire_sql is None else wire_sql
    column_name_cache, lowercase, autocommit_box = state
    should_autocommit = bool(autocommit_box[0]) if autocommit_box else False
    try:
        cursor = connection.cursor()
        try:
            if parameters:
                cursor.execute(compiled_sql, parameters)
            else:
                cursor.execute(compiled_sql)
            if not cached.operation_profile.returns_rows:
                rowcount = resolve_rowcount(cursor)
                if should_autocommit and should_autocommit_statement(
                    compiled_sql, is_read_only=cached.operation_profile.is_read_only
                ):
                    connection.commit()
                return DMLResult(cached.operation_type, rowcount)
            fetched_data = cursor.fetchall()
            description = cursor.description or None
            rows, column_names, row_format = collect_rows(
                fetched_data, description, column_name_cache, lowercase=lowercase
            )
            column_types = extract_arrow_column_types(description, column_names=column_names)
            if should_autocommit and should_autocommit_statement(
                compiled_sql, is_read_only=cached.operation_profile.is_read_only
            ):
                connection.commit()
            result = SQLResult.create_cached_select(
                sql,
                statement_config,
                cached.processed_state,
                compiled_sql,
                parameters,
                rows,
                column_names,
                len(rows),
                row_format,
            )
            if column_types:
                result.metadata = {"column_types": column_types}
            return result
        finally:
            with contextlib.suppress(Exception):
                cursor.close()
    except PYDRDA_DRIVER_ERRORS as exc:
        raise create_mapped_exception(exc, logger=logger) from exc


async def execute_cache_hit_async(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: StatementConfig,
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]],
    wire_sql: str | None = None,
) -> SQLResult:
    """Execute a cached statement on an asynchronous pyDRDA connection and build its result.

    Handles both synchronous and awaitable ``connection.cursor()`` / ``cursor.close()`` methods
    and closes the cursor outside ``except`` blocks so coroutine cleanup stays predictable.

    Args:
        connection: Asynchronous ``drda.aio.connection.AsyncConnection`` to execute on.
        sql: Raw SQL text passed by the caller.
        params: Caller parameters for the compiled SQL.
        cached: Cached compilation metadata for ``sql``.
        statement_config: Statement configuration used to construct the result.
        state: Three-tuple ``(column_name_cache, lowercase_flag, autocommit_box)`` where
            ``autocommit_box`` is a 1-element mutable ``list[bool]`` tracking live autocommit.
        wire_sql: Optional wire SQL override with sqlcommenter formatting applied.

    Returns:
        SQLResult: Statement execution result.

    Raises:
        SQLSpecError: Mapped from any ``PYDRDA_DRIVER_ERRORS`` raised during execution.
    """
    parameters = normalize_execute_parameters(params) or ()
    compiled_sql = cached.compiled_sql if wire_sql is None else wire_sql
    column_name_cache, lowercase, autocommit_box = state
    should_autocommit = bool(autocommit_box[0]) if autocommit_box else False
    try:
        cursor = connection.cursor()
        if inspect.isawaitable(cursor):
            cursor = await cursor
        error: BaseException | None = None
        result: SQLResult | None = None
        try:
            if parameters:
                await cursor.execute(compiled_sql, parameters)
            else:
                await cursor.execute(compiled_sql)
            if not cached.operation_profile.returns_rows:
                rowcount = resolve_rowcount(cursor)
                if should_autocommit and should_autocommit_statement(
                    compiled_sql, is_read_only=cached.operation_profile.is_read_only
                ):
                    await connection.commit()
                result = DMLResult(cached.operation_type, rowcount)
            else:
                fetched_data = await cursor.fetchall()
                description = cursor.description or None
                rows, column_names, row_format = collect_rows(
                    fetched_data, description, column_name_cache, lowercase=lowercase
                )
                column_types = extract_arrow_column_types(description, column_names=column_names)
                if should_autocommit and should_autocommit_statement(
                    compiled_sql, is_read_only=cached.operation_profile.is_read_only
                ):
                    await connection.commit()
                result = SQLResult.create_cached_select(
                    sql,
                    statement_config,
                    cached.processed_state,
                    compiled_sql,
                    parameters,
                    rows,
                    column_names,
                    len(rows),
                    row_format,
                )
                if column_types:
                    result.metadata = {"column_types": column_types}
        except BaseException as cleanup_trigger:
            error = cleanup_trigger
        with contextlib.suppress(Exception):
            close_result = cursor.close()
            if inspect.isawaitable(close_result):
                await close_result
        if error is not None:
            raise error
    except PYDRDA_DRIVER_ERRORS as exc:
        raise create_mapped_exception(exc, logger=logger) from exc
    else:
        return cast("SQLResult", result)


def build_profile() -> DriverParameterProfile:
    """Construct the pyDRDA driver parameter profile."""
    return DriverParameterProfile(
        name="pydrda",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions={**build_uuid_coercions(), dt.datetime: to_db_timestamp},
        default_dialect="db2",
    )


def build_statement_config(
    *, json_serializer: Callable[[Any], str] | None = None, json_deserializer: Callable[[str], Any] | None = None
) -> StatementConfig:
    """Construct the pyDRDA statement configuration."""
    return build_statement_config_from_profile(
        driver_profile,
        statement_overrides={"dialect": "db2"},
        json_serializer=json_serializer or to_json,
        json_deserializer=json_deserializer or from_json,
    )


def apply_driver_features(
    statement_config: StatementConfig, driver_features: Mapping[str, Any] | None
) -> tuple[StatementConfig, dict[str, Any]]:
    """Apply pyDRDA driver feature flags to statement configuration."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    json_serializer = features.setdefault("json_serializer", to_json)
    json_deserializer = features.setdefault("json_deserializer", from_json)
    features.setdefault("enable_lowercase_column_names", True)
    features.setdefault("enable_events", True)
    features.setdefault("events_backend", "poll_queue")

    if json_serializer is not None and (
        json_serializer is not to_json
        or json_deserializer is not from_json
        or statement_config.parameter_config.json_serializer is not to_json
        or statement_config.parameter_config.json_deserializer is not from_json
    ):
        parameter_config = statement_config.parameter_config.with_json_serializers(
            json_serializer, deserializer=json_deserializer
        )
        statement_config = statement_config.replace(parameter_config=parameter_config)

    return statement_config, features


def _reject_control_chars(value: str, field_name: str) -> None:
    """Raise ``ImproperConfigurationError`` if ``value`` contains NUL, CR, or LF."""
    if any(char in value for char in _FORBIDDEN_CONTROL_CHARS):
        msg = f"pydrda {field_name!r} must not contain control characters"
        raise ImproperConfigurationError(msg)


def _parse_bool_query_value(value: str, key: str) -> bool:
    """Parse a boolean DSN query parameter value."""
    return parse_bool_option(key, value, error_message=f"Invalid boolean value for pydrda DSN query parameter {key!r}")


def _parse_float_query_value(value: str, key: str) -> float:
    """Parse a numeric DSN query parameter value."""
    text = value.strip()
    if not text:
        msg = f"Invalid numeric value for pydrda DSN query parameter {key!r}"
        raise ImproperConfigurationError(msg)
    try:
        return float(text)
    except ValueError:
        msg = f"Invalid numeric value for pydrda DSN query parameter {key!r}"
        raise with_cause(ImproperConfigurationError(msg), None) from None


def _parse_drda_dsn(dsn: Any) -> dict[str, Any]:
    """Parse a ``db2://`` or ``pydrda://`` DRDA connection URL into config keys.

    Rejects control characters, raw IBM CLI ``KEY=VALUE;`` strings, unsupported schemes, URL
    fragments, multi-segment database paths, and unknown query parameters.

    Args:
        dsn: Connection URL string.

    Returns:
        dict[str, Any]: Parsed connection configuration fields.

    Raises:
        ImproperConfigurationError: When the DSN is malformed or unsupported.
    """
    if not isinstance(dsn, str) or not dsn.strip():
        msg = "pydrda 'dsn' must be a non-empty URL string"
        raise ImproperConfigurationError(msg)
    _reject_control_chars(dsn, "dsn")

    stripped = dsn.strip()
    if "://" not in stripped:
        msg = "pydrda 'dsn' must use the 'db2://' or 'pydrda://' scheme; IBM CLI KEY=VALUE strings are not supported"
        raise ImproperConfigurationError(msg)

    try:
        parsed = urlsplit(stripped)
        port = parsed.port
    except ValueError:
        msg = "Invalid pydrda DSN"
        raise with_cause(ImproperConfigurationError(msg), None) from None

    scheme = parsed.scheme.lower()
    if scheme not in _ALLOWED_DSN_SCHEMES:
        msg = f"Unsupported pydrda DSN scheme {parsed.scheme!r}; expected 'db2://' or 'pydrda://'"
        raise ImproperConfigurationError(msg)
    if parsed.fragment:
        msg = "pydrda 'dsn' must not contain a URL fragment; percent-encode '#' in credentials"
        raise ImproperConfigurationError(msg)

    result: dict[str, Any] = {}
    if parsed.hostname:
        host = unquote(parsed.hostname)
        _reject_control_chars(host, "host")
        result["host"] = host

    if port is not None:
        result["port"] = port

    if parsed.username is not None:
        user = unquote(parsed.username)
        _reject_control_chars(user, "user")
        if user:
            result["user"] = user

    if parsed.password is not None:
        password = unquote(parsed.password)
        _reject_control_chars(password, "password")
        result["password"] = password

    raw_path = parsed.path.lstrip("/")
    if "/" in raw_path:
        msg = "pydrda 'dsn' path must contain only a single database name"
        raise ImproperConfigurationError(msg)
    if raw_path:
        database = unquote(raw_path)
        _reject_control_chars(database, "database")
        result["database"] = database

    if parsed.query:
        seen_query_keys: set[str] = set()
        for raw_key, raw_value in parse_qsl(parsed.query, keep_blank_values=True):
            key = raw_key.lower()
            if key in seen_query_keys:
                msg = f"Duplicate query parameter in pydrda DSN: {raw_key!r}"
                raise ImproperConfigurationError(msg)
            seen_query_keys.add(key)
            if key not in _SUPPORTED_DSN_QUERY_KEYS:
                msg = f"Unsupported pydrda DSN query parameter: {raw_key!r}"
                raise ImproperConfigurationError(msg)
            _reject_control_chars(raw_value, key)
            if key in {"use_ssl", "autocommit"}:
                result[key] = _parse_bool_query_value(raw_value, key)
            elif key == "timeout":
                result[key] = _parse_float_query_value(raw_value, key)
            else:
                if not raw_value.strip():
                    msg = f"pydrda DSN query parameter {key!r} must not be empty"
                    raise ImproperConfigurationError(msg)
                result[key] = raw_value

    return result


def _extract_sqlcode(error: BaseException) -> int | None:
    """Extract the absolute SQLCODE number from an exception or its cause chain.

    Reads integer or string ``sqlcode`` / ``error_code`` attributes directly and falls back to
    regex matching on ``str(error)``.

    Args:
        error: Driver error or wrapper exception.

    Returns:
        int | None: Absolute SQLCODE value, or ``None`` when absent.
    """
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        explicit_code = getattr(current, "sqlcode", None)
        if explicit_code is None:
            explicit_code = getattr(current, "error_code", None)
        if isinstance(explicit_code, int) and not isinstance(explicit_code, bool):
            return abs(explicit_code)
        candidates: list[str] = []
        if isinstance(explicit_code, str) and explicit_code.strip():
            code_text = explicit_code.strip()
            if _INTEGER_TEXT_PATTERN.fullmatch(code_text):
                return abs(int(code_text))
            candidates.append(code_text)
        candidates.append(str(current))
        for text in candidates:
            match = _SQLCODE_PATTERN.search(text)
            if match is not None:
                return abs(int(match.group(1)))
        current = current.__cause__
    return None


def _extract_reason_code(error: BaseException) -> int | None:
    """Extract a Db2 reason code such as ``Reason code "68"`` from an exception or its cause."""
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        match = _REASON_CODE_PATTERN.search(str(current))
        if match is not None:
            return int(match.group(1))
        current = current.__cause__
    return None


def _build_mapped_exception(
    error_cls: "type[SQLSpecError]", description: str, sqlstate: str | None, sqlcode: int | None, error: BaseException
) -> SQLSpecError:
    """Build a mapped exception leading with SQLSTATE when known, otherwise SQLCODE.

    Returns:
        SQLSpecError: Mapped exception with ``__cause__`` set to ``error``.
    """
    redacted = redact_connection_secrets(str(error))
    if sqlstate is not None:
        mapped = error_cls(f"Db2 SQLSTATE {sqlstate}: {description}. Original error: {redacted}")
    else:
        mapped = error_cls(f"Db2 SQLCODE {sqlcode}: {description}. Original error: {redacted}")
    mapped.__cause__ = error
    return mapped


def _split_db2_raw_parts(name: str) -> list[str]:
    """Split a qualified Db2 identifier on dots outside double-quoted segments."""
    cleaned = name.strip()
    if not cleaned:
        return []
    parts: list[str] = []
    chars: list[str] = []
    in_quotes = False
    index = 0
    length = len(cleaned)
    while index < length:
        char = cleaned[index]
        if in_quotes:
            chars.append(char)
            if char == '"':
                if index + 1 < length and cleaned[index + 1] == '"':
                    chars.append('"')
                    index += 2
                    continue
                in_quotes = False
            index += 1
            continue
        if char == '"':
            in_quotes = True
            chars.append(char)
            index += 1
            continue
        if char == ".":
            part = "".join(chars).strip()
            if part:
                parts.append(part)
            chars.clear()
            index += 1
            continue
        chars.append(char)
        index += 1
    part = "".join(chars).strip()
    if part:
        parts.append(part)
    return parts


def _normalize_column_names(column_names: list[str], lowercase: bool) -> list[str]:
    """Lowercase column names that Db2 folded to uppercase when ``lowercase`` is enabled."""
    if not lowercase:
        return column_names
    return [name.lower() if name and _IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch(name) else name for name in column_names]


def _strip_leading_sql_comments(sql: str) -> str:
    """Strip leading whitespace, ``/* ... */`` block comments, and ``--`` line comments."""
    text = sql.lstrip()
    while text:
        if text.startswith("/*"):
            end = text.find("*/", 2)
            if end == -1:
                return ""
            text = text[end + 2 :].lstrip()
            continue
        if text.startswith("--"):
            newline_idx = text.find("\n")
            if newline_idx == -1:
                return ""
            text = text[newline_idx + 1 :].lstrip()
            continue
        break
    return text


driver_profile: Final = build_profile()
default_statement_config: Final = build_statement_config()
