"""ADBC adapter compiled helpers."""

import contextlib
import datetime as dt
import decimal
import importlib
import math
import os
import re
import tempfile
from collections.abc import Mapping, Sized
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, cast, final
from urllib.parse import parse_qsl, quote, unquote, urlencode, urlsplit, urlunsplit
from uuid import UUID

import sqlglot
from mypy_extensions import mypyc_attr
from sqlglot import exp
from sqlglot.errors import ParseError

from sqlspec.adapters.adbc._typing import AdbcNativeError, AdbcStatusCode
from sqlspec.adapters.adbc.type_converter import ADBCOutputConverter, get_adbc_type_converter
from sqlspec.core.parameters._processor import type_coercion_dispatcher, type_coercion_fallbacks
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._transformers import build_null_pruning_transform
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterStyle, TypedParameter
from sqlspec.core.result._base import DMLResult, SQLResult
from sqlspec.core.statement import StatementConfig
from sqlspec.core.type_converter import build_decimal_converter, build_uuid_coercions, hash_callable, time_iso_convert
from sqlspec.data_dictionary._registry import normalize_dialect_name
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    MissingDependencyError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
    _classify_timeout_or_cancellation,
    map_sqlstate_to_exception,
    redact_connection_secrets,
    with_cause,
)
from sqlspec.typing import PGVECTOR_INSTALLED, Empty, import_optional_attr
from sqlspec.utils._config_aliases import pop_alias
from sqlspec.utils.arrow_helpers import arrow_table_to_pylist
from sqlspec.utils.correlation import CorrelationContext
from sqlspec.utils.deprecation import warn_deprecation
from sqlspec.utils.module_loader import import_optional, import_string
from sqlspec.utils.serializers._json import from_json, to_json
from sqlspec.utils.text import normalize_identifier, split_qualified_identifier
from sqlspec.utils.type_guards import has_rowcount, has_sqlstate, resolve_row_format
from sqlspec.utils.uuids import uuid_from_string

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.result._base import RowFormat
    from sqlspec.core.statement import SQL
    from sqlspec.utils.dispatch import TypeDispatcher

__all__ = (
    "RECONCILE_ADBC_DIALECTS",
    "apply_driver_features",
    "build_connection_config",
    "build_profile",
    "cleanup_duckdb_profile_path",
    "collect_rows",
    "configure_adbc_duckdb_profiling",
    "create_duckdb_profile_path",
    "create_mapped_exception",
    "create_teradata_mapped_exception",
    "detect_dialect",
    "detect_postgres_extensions",
    "disable_adbc_duckdb_profiling",
    "driver_from_uri",
    "driver_kind_from_driver_name",
    "driver_kind_from_uri",
    "driver_profile",
    "enforce_strict_type_coercion",
    "execute_cache_hit",
    "execute_many_cache_hit",
    "execute_raw_select_hit",
    "get_statement_config",
    "handle_postgres_rollback",
    "is_postgres_dialect",
    "is_shared_object_driver",
    "is_sqlite_reconcile_target",
    "normalize_column_names",
    "normalize_connection_aliases",
    "normalize_driver_path",
    "normalize_postgres_empty_parameters",
    "normalize_script_rowcount",
    "prepare_batch_with_casts",
    "prepare_parameters_with_casts",
    "prepare_postgres_parameters",
    "prepare_postgres_uuid_bindings",
    "read_duckdb_profile_json",
    "resolve_column_names",
    "resolve_dialect_from_config",
    "resolve_dialect_from_driver_path",
    "resolve_dialect_name",
    "resolve_driver_connect_func",
    "resolve_driver_name",
    "resolve_driver_name_from_config",
    "resolve_many_rowcount",
    "resolve_parameter_casts",
    "resolve_reconcile_adbc_dialect",
    "resolve_rowcount",
    "split_db2_table_name",
    "split_teradata_table_name",
)

_MAX_TCP_PORT: Final = 65535
_MIN_BRACED_VALUE_LEN: Final = 2
_URI_SCHEME_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A[A-Za-z][A-Za-z0-9+.-]*://")
_FLIGHTSQL_HEADER_KEY_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A[A-Za-z0-9_-]+\Z")
_URI_HOST_FORBIDDEN_CHARS: Final[frozenset[str]] = frozenset({"/", "?", "#", "@", " ", "\t", "\r", "\n", "\x00"})
COLUMN_CACHE_MAX_SIZE: Final[int] = 256
RECONCILE_ADBC_DIALECTS: Final = frozenset({
    "bigquery",
    "db2",
    "duckdb",
    "mssql",
    "oracle",
    "postgres",
    "snowflake",
    "teradata",
    "sqlite",
})
_IMPLICIT_UPPER_COLUMN_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A(?!\d)(?:[A-Z0-9_]+)\Z")
_UUID_TYPES: Final[tuple[type[Any], ...]] = tuple(build_uuid_coercions())
_JSON_CAST_TYPES: Final[frozenset[str]] = frozenset({"JSON", "JSONB", "TYPE.JSON", "TYPE.JSONB"})
NoneType: Final = type(None)
_STRICT_COERCION_ALLOWED_TYPES: Final[tuple[type[Any], ...]] = (
    NoneType,
    bool,
    int,
    float,
    str,
    bytes,
    bytearray,
    memoryview,
    decimal.Decimal,
    dt.date,
    dt.time,
    dt.datetime,
    dt.timedelta,
    UUID,
    *_UUID_TYPES,
)

DIALECT_PATTERNS: Final["dict[str, tuple[str, ...]]"] = {
    "postgres": ("postgres", "postgresql"),
    "bigquery": ("bigquery",),
    "teradata": ("teradata", "vantage"),
    "sqlite": ("sqlite", "flight", "flightsql"),
    "duckdb": ("duckdb", "gizmosql", "gizmo", "quack"),
    "mysql": ("mysql",),
    "snowflake": ("snowflake",),
    "oracle": ("oracle",),
    "db2": ("db2", "ibm db2"),
    "mssql": ("mssql", "sql server", "sqlserver", "microsoft sql"),
}


DIALECT_PARAMETER_STYLES: Final["dict[str, tuple[ParameterStyle, list[ParameterStyle]]]"] = {
    "postgres": (ParameterStyle.NUMERIC, [ParameterStyle.NUMERIC]),
    "postgresql": (ParameterStyle.NUMERIC, [ParameterStyle.NUMERIC]),
    "bigquery": (ParameterStyle.NAMED_AT, [ParameterStyle.NAMED_AT]),
    "sqlite": (ParameterStyle.QMARK, [ParameterStyle.QMARK]),
    "duckdb": (
        ParameterStyle.QMARK,
        [ParameterStyle.QMARK, ParameterStyle.NUMERIC, ParameterStyle.NAMED_DOLLAR, ParameterStyle.NAMED_COLON],
    ),
    "mysql": (ParameterStyle.POSITIONAL_PYFORMAT, [ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT]),
    "snowflake": (
        ParameterStyle.QMARK,
        [ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.POSITIONAL_COLON],
    ),
    "oracle": (
        ParameterStyle.POSITIONAL_COLON,
        [ParameterStyle.POSITIONAL_COLON, ParameterStyle.NAMED_COLON, ParameterStyle.QMARK],
    ),
    "db2": (ParameterStyle.QMARK, [ParameterStyle.QMARK, ParameterStyle.NAMED_COLON]),
    "mssql": (ParameterStyle.QMARK, [ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_AT]),
    "tsql": (ParameterStyle.QMARK, [ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_AT]),
}

_DRIVER_ALIASES: Final["dict[str, str]"] = {
    "sqlite": "adbc_driver_sqlite.dbapi.connect",
    "sqlite3": "adbc_driver_sqlite.dbapi.connect",
    "duckdb": "adbc_driver_duckdb.dbapi.connect",
    "postgres": "adbc_driver_postgresql.dbapi.connect",
    "postgresql": "adbc_driver_postgresql.dbapi.connect",
    "pg": "adbc_driver_postgresql.dbapi.connect",
    "snowflake": "adbc_driver_snowflake.dbapi.connect",
    "sf": "adbc_driver_snowflake.dbapi.connect",
    "adbc-driver-flightsql": "adbc_driver_flightsql.dbapi.connect",
    "bigquery": "adbc_driver_bigquery.dbapi.connect",
    "bq": "adbc_driver_bigquery.dbapi.connect",
    "flightsql": "adbc_driver_flightsql.dbapi.connect",
    "grpc": "adbc_driver_flightsql.dbapi.connect",
    "oracle": "adbc_driver_oracle.dbapi.connect",
    "oracledb": "adbc_driver_oracle.dbapi.connect",
    "db2": "adbc_driver_db2.dbapi.connect",
    "ibmdb2": "adbc_driver_db2.dbapi.connect",
    "ibm_db": "adbc_driver_db2.dbapi.connect",
    "quack": "adbc_driver_quack.dbapi.connect",
}

_URI_PREFIX_DRIVER: Final["tuple[tuple[str, str], ...]"] = (
    ("postgresql://", "adbc_driver_postgresql.dbapi.connect"),
    ("postgres://", "adbc_driver_postgresql.dbapi.connect"),
    ("sqlite://", "adbc_driver_sqlite.dbapi.connect"),
    ("duckdb://", "adbc_driver_duckdb.dbapi.connect"),
    ("grpc://", "adbc_driver_flightsql.dbapi.connect"),
    ("grpc+tls://", "adbc_driver_flightsql.dbapi.connect"),
    ("snowflake://", "adbc_driver_snowflake.dbapi.connect"),
    ("bigquery://", "adbc_driver_bigquery.dbapi.connect"),
    ("oracle://", "adbc_driver_oracle.dbapi.connect"),
    ("db2://", "adbc_driver_db2.dbapi.connect"),
    ("quack://", "adbc_driver_quack.dbapi.connect"),
    ("quack+tls://", "adbc_driver_quack.dbapi.connect"),
)

_DRIVER_PATH_KEYWORDS_TO_DIALECT: Final["tuple[tuple[str, str], ...]"] = (
    ("postgresql", "postgres"),
    ("sqlite", "sqlite"),
    ("duckdb", "duckdb"),
    ("bigquery", "bigquery"),
    ("teradata", "teradata"),
    ("vantage", "teradata"),
    ("snowflake", "snowflake"),
    ("gizmosql", "duckdb"),
    ("quack", "duckdb"),
    ("oracle", "oracle"),
    ("db2", "db2"),
    ("mssql", "mssql"),
    ("sqlserver", "mssql"),
    ("flightsql", "sqlite"),
    ("grpc", "sqlite"),
)

_BIGQUERY_DB_KWARGS_OPTIONS: Final["tuple[tuple[str, str], ...]"] = (
    ("project_id", "adbc.bigquery.sql.project_id"),
    ("dataset_id", "adbc.bigquery.sql.dataset_id"),
    ("token", "adbc.bigquery.sql.auth.refresh_token"),
)
_BIGQUERY_AUTH_TYPES: Final[dict[str, str]] = {
    "bigquery": "adbc.bigquery.sql.auth_type.auth_bigquery",
    "default": "adbc.bigquery.sql.auth_type.auth_bigquery",
    "adc": "adbc.bigquery.sql.auth_type.auth_bigquery",
    "json_credential_file": "adbc.bigquery.sql.auth_type.json_credential_file",
    "service_account_file": "adbc.bigquery.sql.auth_type.json_credential_file",
    "json_credential_string": "adbc.bigquery.sql.auth_type.json_credential_string",
    "service_account_json": "adbc.bigquery.sql.auth_type.json_credential_string",
    "user_authentication": "adbc.bigquery.sql.auth_type.user_authentication",
    "user": "adbc.bigquery.sql.auth_type.user_authentication",
    "oauth": "adbc.bigquery.sql.auth_type.user_authentication",
}
_BIGQUERY_AUTH_VALUES: Final[frozenset[str]] = frozenset(_BIGQUERY_AUTH_TYPES.values())
_DB2_UNSUPPORTED_CLI_KEYWORDS: Final[frozenset[str]] = frozenset({
    "sslclientkeystoredb",
    "sslclientkeystash",
    "sslclientlabel",
    "authentication",
})
_DB2_STRING_OPTIONS: Final[tuple[tuple[str, str], ...]] = (
    ("host", "db2.host"),
    ("database", "db2.database"),
    ("schema", "db2.session.current_schema"),
    ("application", "db2.session.application_name"),
    ("ssl_ca", "db2.tls.ca_cert"),
)
_ORACLE_STRING_OPTIONS: Final[tuple[tuple[str, str], ...]] = (
    ("username", "username"),
    ("password", "password"),
    ("host", "oracle.host"),
    ("schema", "oracle.session.current_schema"),
    ("application", "oracle.session.application_name"),
    ("ssl_ca", "oracle.tls.ca_cert"),
    ("token", "oracle.auth.token"),
)
_SSL_MODE_TLS_SETTINGS: Final[dict[str, tuple[str, str | None]]] = {
    "disable": ("false", None),
    "require": ("true", "true"),
    "allow": ("true", "true"),
    "prefer": ("true", "true"),
    "verify-ca": ("true", None),
    "verify-full": ("true", None),
    "verify": ("true", None),
    "true": ("true", None),
}
_POSTGRES_SSL_QUERY_OPTIONS: Final[tuple[tuple[str, str], ...]] = (
    ("ssl_mode", "sslmode"),
    ("ssl_ca", "sslrootcert"),
    ("ssl_cert", "sslcert"),
    ("ssl_key", "sslkey"),
)
_ACCEPTED_OUTGOING_KWARGS: Final[dict[str, frozenset[str]]] = {
    "adbc_driver_postgresql.dbapi.connect": frozenset({"uri", "db_kwargs", "conn_kwargs", "autocommit"}),
    "adbc_driver_sqlite.dbapi.connect": frozenset({"uri", "autocommit"}),
    "adbc_driver_duckdb.dbapi.connect": frozenset({"path", "autocommit"}),
    "adbc_driver_db2.dbapi.connect": frozenset({
        "uri",
        "username",
        "password",
        "db_kwargs",
        "conn_kwargs",
        "autocommit",
    }),
    "adbc_driver_oracle.dbapi.connect": frozenset({"uri", "db_kwargs", "conn_kwargs", "autocommit"}),
    "adbc_driver_bigquery.dbapi.connect": frozenset({"db_kwargs", "conn_kwargs", "autocommit"}),
    "adbc_driver_snowflake.dbapi.connect": frozenset({"uri", "db_kwargs", "conn_kwargs", "autocommit"}),
    "adbc_driver_flightsql.dbapi.connect": frozenset({"uri", "db_kwargs", "conn_kwargs", "autocommit"}),
    "adbc_driver_gizmosql.dbapi.connect": frozenset({
        "uri",
        "profile",
        "username",
        "password",
        "tls_skip_verify",
        "auth_type",
        "oauth_port",
        "oauth_url",
        "oauth_tls_skip_verify",
        "oauth_timeout",
        "open_browser",
        "catalog",
        "db_schema",
        "db_kwargs",
        "conn_kwargs",
        "autocommit",
    }),
    "adbc_driver_manager.dbapi.connect": frozenset({
        "driver",
        "uri",
        "profile",
        "entrypoint",
        "db_kwargs",
        "conn_kwargs",
        "autocommit",
    }),
}
_GIZMOSQL_NULLABLE_TOP_LEVEL_KEYS: Final[tuple[str, ...]] = (
    "profile",
    "username",
    "password",
    "tls_skip_verify",
    "auth_type",
    "autocommit",
)
_SHARED_OBJECT_SUFFIXES: Final["tuple[str, ...]"] = (".so", ".dylib", ".dll")
_DRIVER_MANAGER_CONNECT: Final[str] = "adbc_driver_manager.dbapi.connect"
_GIZMOSQL_NATIVE_CONNECT: Final[str] = "adbc_driver_gizmosql.dbapi.connect"
_FLIGHTSQL_CONNECT: Final[str] = "adbc_driver_flightsql.dbapi.connect"
_MSSQL_NATIVE_CONNECT: Final[str] = "adbc_driver_mssql.dbapi.connect"
_QUACK_AUTH_KEY: Final[str] = "adbc.quack.token"
_FLIGHTSQL_DB_KWARGS_FIELDS: Final["tuple[str, ...]"] = ("username", "password")
_FLIGHTSQL_TLS_SKIP_VERIFY_KEY: Final[str] = "adbc.flight.sql.client_option.tls_skip_verify"
_FLIGHTSQL_AUTHORIZATION_HEADER_KEY: Final[str] = "adbc.flight.sql.authorization_header"
_FLIGHTSQL_STRING_OPTIONS: Final[tuple[tuple[str, str], ...]] = (
    ("grpc_max_message_size", "adbc.flight.sql.client_option.with_max_msg_size"),
    ("query_timeout", "adbc.flight.sql.rpc.timeout_seconds.query"),
    ("fetch_timeout", "adbc.flight.sql.rpc.timeout_seconds.fetch"),
    ("tls_root_certs", "adbc.flight.sql.client_option.tls_root_certs"),
    ("mtls_cert_chain", "adbc.flight.sql.client_option.mtls_cert_chain"),
    ("mtls_private_key", "adbc.flight.sql.client_option.mtls_private_key"),
)
_FLIGHTSQL_WITH_COOKIE_MIDDLEWARE_KEY: Final[str] = "adbc.flight.sql.rpc.with_cookie_middleware"
_FLIGHTSQL_RPC_CALL_HEADER_PREFIX: Final[str] = "adbc.flight.sql.rpc.call_header."
_SQLSTATE_CLASS_CODE_LEN: Final = 2
_SQLSTATE_DESCRIPTIONS: Final[dict[str, str]] = {
    "23": "integrity constraint violation",
    "40": "transaction error",
    "42": "SQL syntax error",
    "08": "connection error",
    "22": "data error",
    "28": "authorization error",
    "57": "operational error",
    "02": "no data",
}
_ORA_CODE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bORA-(\d{5})\b", re.IGNORECASE)
_ORA_INTEGRITY_START: Final[int] = 2290
_ORA_INTEGRITY_END: Final[int] = 2300
_ORA_PARSING_START: Final[int] = 900
_ORA_PARSING_END: Final[int] = 1000
_ORA_ERROR_CODE_MAP: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    1: (UniqueViolationError, "unique constraint violation"),
    60: (DeadlockError, "deadlock detected"),
    900: (SQLParsingError, "invalid SQL statement"),
    904: (SQLParsingError, "invalid identifier"),
    907: (SQLParsingError, "missing right parenthesis"),
    923: (SQLParsingError, "FROM keyword not found where expected"),
    933: (SQLParsingError, "SQL command not properly ended"),
    936: (SQLParsingError, "missing expression"),
    942: (SQLParsingError, "table or view does not exist"),
    1013: (QueryTimeoutError, "user requested cancel of current operation"),
    1017: (PermissionDeniedError, "invalid username/password"),
    1031: (PermissionDeniedError, "insufficient privileges"),
    1400: (NotNullViolationError, "not-null constraint violation"),
    1407: (NotNullViolationError, "not-null constraint violation"),
    1438: (DataError, "numeric precision overflow"),
    1722: (DataError, "invalid number"),
    1843: (DataError, "not a valid month"),
    1858: (DataError, "invalid character"),
    1861: (DataError, "literal does not match format string"),
    2290: (CheckViolationError, "check constraint violation"),
    2291: (ForeignKeyViolationError, "foreign key constraint violation"),
    2292: (ForeignKeyViolationError, "foreign key constraint violation"),
    3113: (DatabaseConnectionError, "end-of-file on communication channel"),
    3114: (DatabaseConnectionError, "not connected to ORACLE"),
    3135: (DatabaseConnectionError, "connection lost contact"),
    8177: (SerializationConflictError, "cannot serialize access"),
    12154: (DatabaseConnectionError, "TNS resolution failed"),
    12170: (QueryTimeoutError, "connect timeout"),
    12505: (DatabaseConnectionError, "listener rejected"),
    12514: (DatabaseConnectionError, "service not known"),
    12541: (DatabaseConnectionError, "no listener"),
    12899: (DataError, "value too large for column"),
}
_DB2_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?:SQLSTATE[=:\s]+|state[:=\s]+)([0-9A-Z]{5})\b", re.IGNORECASE
)
_DB2_SQLCODE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bSQL(?:CODE[=:\s]*)?(-?\d{3,5})[NCW]?\b", re.IGNORECASE)
_DB2_REASON_CODE_PATTERN: Final[re.Pattern[str]] = re.compile(r'Reason code\s*"?(\d+)"?', re.IGNORECASE)
_DB2_LOCK_TIMEOUT_REASON_CODE: Final[int] = 68
_DB2_UNDEFINED_OBJECT_CODE: Final[int] = 204
_DB2_ROLLBACK_SQLSTATES: Final[frozenset[str]] = frozenset({"40001", "57033"})
_DB2_ROLLBACK_SQLCODES: Final[frozenset[int]] = frozenset({911, 913})
_DB2_SQLCODE_MAP: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    104: (SQLParsingError, "sql syntax error"),
    204: (SQLParsingError, "undefined object"),
    302: (DataError, "numeric or string value out of range"),
    407: (NotNullViolationError, "not-null constraint violation"),
    433: (DataError, "value is too long"),
    530: (ForeignKeyViolationError, "foreign key constraint violation"),
    532: (ForeignKeyViolationError, "foreign key constraint violation"),
    545: (CheckViolationError, "check constraint violation"),
    551: (PermissionDeniedError, "permission denied"),
    552: (PermissionDeniedError, "authorization error"),
    803: (UniqueViolationError, "unique constraint violation"),
    900: (DatabaseConnectionError, "connection does not exist or was severed"),
    952: (QueryTimeoutError, "statement execution interrupted or timed out"),
    1042: (DatabaseConnectionError, "unexpected system error occurred"),
    30081: (DatabaseConnectionError, "communication failure"),
}
_MSSQL_MSG_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"\b(?:Msg|error|number)\s+(\d{3,5})\b", re.IGNORECASE)
_MSSQL_CONSTRAINT_ERROR_CODE: Final[int] = 547
_MSSQL_ERROR_CODE_MAP: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    53: (DatabaseConnectionError, "could not open connection to SQL Server"),
    102: (SQLParsingError, "incorrect syntax"),
    105: (SQLParsingError, "unclosed quotation mark"),
    156: (SQLParsingError, "incorrect syntax near keyword"),
    207: (SQLParsingError, "invalid column name"),
    208: (SQLParsingError, "invalid object name"),
    229: (PermissionDeniedError, "permission denied on object"),
    230: (PermissionDeniedError, "permission denied on column"),
    241: (DataError, "conversion failed when converting date/time"),
    242: (DataError, "datetime data type conversion out-of-range"),
    245: (DataError, "conversion failed when converting varchar to int"),
    262: (PermissionDeniedError, "permission denied in database"),
    515: (NotNullViolationError, "cannot insert the value NULL into column"),
    1205: (DeadlockError, "transaction was deadlocked on lock resources"),
    1222: (QueryTimeoutError, "lock request time out period exceeded"),
    2601: (UniqueViolationError, "cannot insert duplicate key row"),
    2627: (UniqueViolationError, "violation of unique or primary key constraint"),
    2628: (DataError, "string or binary data would be truncated"),
    3960: (SerializationConflictError, "snapshot isolation transaction aborted due to update conflict"),
    4060: (DatabaseConnectionError, "cannot open database requested by the login"),
    8114: (DataError, "error converting data type"),
    8115: (DataError, "arithmetic overflow error"),
    8152: (DataError, "string or binary data would be truncated"),
    18456: (PermissionDeniedError, "login failed for user"),
}


def detect_dialect(connection: Any, logger: Any | None = None, *, fallback_dialect: "str | None" = None) -> str:
    """Detect database dialect from ADBC driver information.

    Args:
        connection: ADBC connection with driver metadata.
        logger: Optional logger for diagnostics.
        fallback_dialect: Pre-resolved dialect from config. Used when introspection
            yields no match, before defaulting to ``postgres``.

    Returns:
        Detected dialect name, defaulting to ``postgres``.
    """
    try:
        driver_info = _get_adbc_driver_info(connection)
        vendor_name = driver_info.get("vendor_name", "").lower()
        vendor_version = driver_info.get("vendor_version", "").lower()
        driver_name = driver_info.get("driver_name", "").lower()

        if "gizmosql" in vendor_name or "gizmosql" in vendor_version:
            if "sqlite" in vendor_version:
                return "sqlite"
            if "duckdb" in vendor_version:
                return "duckdb"
            return "duckdb"

        for dialect, patterns in DIALECT_PATTERNS.items():
            for pattern in patterns:
                if pattern in vendor_name or pattern in driver_name:
                    if logger is not None:
                        logger.debug("Dialect detected: %s (from %s/%s)", dialect, vendor_name, driver_name)
                    return dialect
    except Exception as exc:
        if logger is not None:
            logger.debug("Dialect detection failed: %s", exc)

    if fallback_dialect:
        if logger is not None:
            logger.debug("Dialect from connection_config: %s (introspection yielded no match)", fallback_dialect)
        return fallback_dialect

    if logger is not None:
        logger.warning("Could not determine dialect from driver info. Defaulting to 'postgres'.")
    return "postgres"


def detect_postgres_extensions(
    connection: Any, *, enable_pgvector: bool = False, enable_paradedb: bool = False, enable_pg_textsearch: bool = False
) -> "tuple[bool, bool, bool]":
    """Detect pgvector, paradedb, and pg_textsearch extensions on a postgres connection.

    Queries ``pg_extension`` for the ``vector``, ``pg_search``, and ``pg_textsearch`` extensions.
    Returns cached-friendly booleans suitable for storing on the config instance.

    Args:
        connection: ADBC connection to a PostgreSQL database.
        enable_pgvector: Whether to check for the pgvector extension.
        enable_paradedb: Whether to check for the pg_search extension.
        enable_pg_textsearch: Whether to check for the pg_textsearch extension.

    Returns:
        Tuple of ``(pgvector_available, paradedb_available, pg_textsearch_available)``.
    """
    extensions: list[str] = []
    if enable_pgvector:
        extensions.append("vector")
    if enable_paradedb:
        extensions.append("pg_search")
    if enable_pg_textsearch:
        extensions.append("pg_textsearch")

    if not extensions:
        return False, False, False

    try:
        cursor = connection.cursor()
        try:
            cursor.execute("SELECT extname FROM pg_extension WHERE extname = ANY($1::text[])", [extensions])
            rows = cursor.fetchall()
            detected: set[str] = {row[0] for row in rows} if rows else set()
            return ("vector" in detected, "pg_search" in detected, "pg_textsearch" in detected)
        finally:
            cursor.close()
    except Exception:
        return False, False, False


def is_shared_object_driver(driver_name: str) -> bool:
    """Return whether a driver name points at a shared library rather than a module.

    Args:
        driver_name: Raw driver name or path from configuration.

    Returns:
        True when the value is a filesystem path to a driver shared object.
    """
    stripped = driver_name.strip()
    if not stripped:
        return False
    lowered = stripped.lower()
    return lowered.endswith(_SHARED_OBJECT_SUFFIXES) or "/" in stripped or "\\" in stripped


def normalize_driver_path(driver_name: str) -> str:
    """Normalize a driver name to an importable connect function path."""
    stripped = driver_name.strip()
    if is_shared_object_driver(stripped):
        return _DRIVER_MANAGER_CONNECT
    if stripped.endswith(".dbapi.connect"):
        return stripped
    if stripped.endswith(".dbapi"):
        return f"{stripped}.connect"
    if "." in stripped:
        return stripped
    return f"{stripped}.dbapi.connect"


def driver_from_uri(uri: str) -> "str | None":
    """Resolve a default driver connect path from a URI."""
    lowered = uri.lower()
    if lowered.startswith("teradata://"):
        return _resolve_teradata_driver_connect()
    if lowered.startswith(("gizmosql://", "gizmo://")):
        return _resolve_gizmosql_driver_connect()
    if lowered.startswith(("mssql://", "sqlserver://")):
        return _resolve_mssql_driver_connect()
    for prefix, driver_path in _URI_PREFIX_DRIVER:
        if lowered.startswith(prefix):
            return driver_path
    if _parse_db2_cli_dsn(uri) is not None:
        return "adbc_driver_db2.dbapi.connect"
    return None


def driver_kind_from_driver_name(driver_name: str) -> "str | None":
    """Return a canonical driver kind based on driver name content."""
    lowered_name = driver_name.lower()
    if is_shared_object_driver(driver_name):
        lowered_name = lowered_name.replace("\\", "/").rsplit("/", 1)[-1]
    if "teradata" in lowered_name or "vantage" in lowered_name:
        return "teradata"
    if lowered_name in {"gizmosql", "gizmo"} or "gizmosql" in lowered_name:
        return "gizmosql"
    if lowered_name in {"mssql", "sqlserver", "tsql"} or "mssql" in lowered_name or "sqlserver" in lowered_name:
        return "mssql"
    if lowered_name in {"oracle", "oracledb"} or "oracle" in lowered_name:
        return "oracle"
    if lowered_name in {"db2", "ibmdb2", "ibm_db"} or "db2" in lowered_name:
        return "db2"
    if lowered_name == "quack" or "quack" in lowered_name:
        return "quack"
    resolved = _DRIVER_ALIASES.get(lowered_name, lowered_name)
    lowered = resolved.lower()
    for keyword, _dialect in _DRIVER_PATH_KEYWORDS_TO_DIALECT:
        if keyword in lowered:
            return keyword
    return None


def driver_kind_from_uri(uri: str) -> "str | None":
    """Return a canonical driver kind based on URI scheme."""
    lowered = uri.lower()
    if lowered.startswith("teradata://"):
        return "teradata"
    if lowered.startswith(("gizmosql://", "gizmo://")):
        return "gizmosql"
    if lowered.startswith(("mssql://", "sqlserver://")):
        return "mssql"
    for prefix, driver_path in _URI_PREFIX_DRIVER:
        if lowered.startswith(prefix):
            return driver_kind_from_driver_name(driver_path)
    if _parse_db2_cli_dsn(uri) is not None:
        return "db2"
    return None


def resolve_driver_name(driver_name: str | None, uri: str | None) -> str:
    """Resolve and normalize the driver name."""
    if isinstance(driver_name, str):
        if is_shared_object_driver(driver_name):
            return _DRIVER_MANAGER_CONNECT
        lowered_driver = driver_name.lower()
        if lowered_driver in {"teradata", "vantage"}:
            return _resolve_teradata_driver_connect()
        if lowered_driver in {"gizmosql", "gizmo"}:
            return _resolve_gizmosql_driver_connect()
        if lowered_driver in {"mssql", "sqlserver", "tsql"}:
            return _resolve_mssql_driver_connect()
        alias = _DRIVER_ALIASES.get(lowered_driver)
        if alias is not None:
            return alias
        return normalize_driver_path(driver_name)

    if isinstance(uri, str):
        resolved = driver_from_uri(uri)
        if resolved is not None:
            return resolved
        if _URI_SCHEME_PATTERN.match(uri.strip()):
            msg = "Unsupported ADBC URI scheme."
            raise ImproperConfigurationError(msg)

    return "adbc_driver_sqlite.dbapi.connect"


def resolve_driver_name_from_config(connection_config: "Mapping[str, Any]") -> str:
    """Resolve and normalize the driver name from a connection config mapping."""
    db_kwargs = connection_config.get("db_kwargs")
    nested_uri = db_kwargs.get("uri") if isinstance(db_kwargs, dict) else None
    uri = (
        connection_config.get("uri")
        or connection_config.get("url")
        or connection_config.get("dsn")
        or connection_config.get("connection_string")
        or nested_uri
    )
    driver_name = connection_config.get("driver_name") or connection_config.get("driver")
    return resolve_driver_name(driver_name, uri)


def resolve_driver_connect_func(driver_name: str | None, uri: str | None) -> "Callable[..., Any]":
    """Resolve the driver connect function.

    Raises:
        ImproperConfigurationError: If driver cannot be loaded.
    """
    driver_path = resolve_driver_name(driver_name, uri)
    try:
        connect_func = import_string(driver_path)
    except ImportError as exc:
        msg = f"Failed to import connect function from '{driver_path}'. Is the driver installed? Error: {exc}"
        raise with_cause(ImproperConfigurationError(msg), exc) from exc

    if not callable(connect_func):
        msg = f"The path '{driver_path}' did not resolve to a callable function."
        raise ImproperConfigurationError(msg)

    return cast("Callable[..., Any]", connect_func)


def resolve_dialect_from_driver_path(driver_path: str) -> str:
    """Get the SQL dialect type based on the driver path.

    Only the final path segment is considered, because a directory on the way to
    the driver can carry the name of an unrelated database.
    """
    candidate = driver_path.replace("\\", "/").rsplit("/", 1)[-1] or driver_path
    for keyword, dialect in _DRIVER_PATH_KEYWORDS_TO_DIALECT:
        if keyword in candidate:
            return dialect
    return "sqlite"


def resolve_dialect_from_config(connection_config: "Mapping[str, Any]") -> str:
    """Resolve dialect using ADBC connection configuration.

    GizmoSQL connections default to DuckDB unless the backend is explicitly overridden.
    """
    override = connection_config.get("adbc_dialect")
    if isinstance(override, str) and override.strip():
        return normalize_dialect_name(override.strip())
    backend = connection_config.get("gizmosql_backend")
    if isinstance(backend, str):
        lowered_backend = backend.lower()
        if lowered_backend in {"duckdb", "sqlite"}:
            return lowered_backend

    driver_name = connection_config.get("driver_name") or connection_config.get("driver")
    if isinstance(driver_name, str):
        lowered_driver_name = driver_name.lower()
        if lowered_driver_name in {"teradata", "vantage"}:
            return "teradata"
        if lowered_driver_name in {"gizmosql", "gizmo"}:
            return "duckdb"
        if lowered_driver_name in {"mssql", "sqlserver", "tsql"}:
            return "mssql"
        if lowered_driver_name in {"oracle", "oracledb"}:
            return "oracle"
        if lowered_driver_name in {"db2", "ibmdb2", "ibm_db"}:
            return "db2"
        if lowered_driver_name == "quack":
            return "duckdb"
        if is_shared_object_driver(driver_name):
            return resolve_dialect_from_driver_path(lowered_driver_name)

    db_kwargs = connection_config.get("db_kwargs")
    nested_uri = db_kwargs.get("uri") if isinstance(db_kwargs, dict) else None
    uri = (
        connection_config.get("uri")
        or connection_config.get("url")
        or connection_config.get("dsn")
        or connection_config.get("connection_string")
        or nested_uri
    )
    if isinstance(uri, str):
        lowered_uri = uri.lower()
        if lowered_uri.startswith("teradata://"):
            return "teradata"
        if lowered_uri.startswith(("gizmosql://", "gizmo://", "quack://", "quack+tls://")):
            return "duckdb"
        if lowered_uri.startswith(("mssql://", "sqlserver://")):
            return "mssql"
        if lowered_uri.startswith("oracle://"):
            return "oracle"
        if lowered_uri.startswith("db2://") or _parse_db2_cli_dsn(uri) is not None:
            return "db2"
        if driver_name is None and lowered_uri.startswith("grpc+tls://"):
            return "duckdb"

    return resolve_dialect_from_driver_path(resolve_driver_name_from_config(connection_config))


def is_sqlite_reconcile_target(connection_config: "Mapping[str, Any]") -> bool:
    """Return whether an ADBC connection configuration targets local SQLite.

    Args:
        connection_config: Raw ADBC connection configuration mapping.

    Returns:
        True when the configuration unambiguously resolves to a local SQLite ADBC target.
    """
    override = connection_config.get("adbc_dialect")
    if isinstance(override, str) and override.strip().lower() not in {"", "sqlite"}:
        return False
    backend = connection_config.get("gizmosql_backend")
    if isinstance(backend, str) and backend.strip().lower() not in {"", "sqlite"}:
        return False

    raw_driver_name = connection_config.get("driver_name") or connection_config.get("driver")
    driver_name = raw_driver_name if isinstance(raw_driver_name, str) and raw_driver_name.strip() else None
    if driver_name is not None:
        if is_shared_object_driver(driver_name):
            basename = driver_name.replace("\\", "/").rsplit("/", 1)[-1].lower()
            if "sqlite" not in basename:
                return False
        elif driver_kind_from_driver_name(driver_name) != "sqlite":
            return False

    db_kwargs = connection_config.get("db_kwargs")
    nested_uri = db_kwargs.get("uri") if (type(db_kwargs) is dict or isinstance(db_kwargs, Mapping)) else None
    raw_uri = (
        connection_config.get("uri")
        or connection_config.get("url")
        or connection_config.get("dsn")
        or connection_config.get("connection_string")
        or nested_uri
    )
    uri = raw_uri if isinstance(raw_uri, str) and raw_uri.strip() else None
    if uri is not None:
        uri_driver_kind = driver_kind_from_uri(uri)
        if uri_driver_kind not in {"sqlite", None}:
            return False
        if uri_driver_kind is None and _URI_SCHEME_PATTERN.match(uri.strip()):
            return False
        if driver_name is None:
            return driver_kind_from_driver_name(resolve_driver_name_from_config(connection_config)) == "sqlite"
        return True

    if driver_name is not None:
        return True
    return driver_kind_from_driver_name(resolve_driver_name_from_config(connection_config)) == "sqlite"


def resolve_reconcile_adbc_dialect(connection_config: "Mapping[str, Any]", statement_dialect: str | None) -> str | None:
    """Return the reconcile dialect for an ADBC config, or None when it cannot be determined.

    Args:
        connection_config: Raw or normalized ADBC connection configuration mapping.
        statement_dialect: Caller-supplied statement dialect, or ``None`` when filled automatically.

    Returns:
        Canonical dialect name from ``RECONCILE_ADBC_DIALECTS``, or ``None`` when undetermined.
    """
    hint = connection_config.get("adbc_dialect")
    if isinstance(hint, str) and hint.strip():
        normalized_hint = normalize_dialect_name(hint.strip())
        return normalized_hint if normalized_hint in RECONCILE_ADBC_DIALECTS else None

    backend = connection_config.get("gizmosql_backend")
    if isinstance(backend, str) and backend.strip():
        normalized_backend = normalize_dialect_name(backend.strip())
        if normalized_backend in {"duckdb", "sqlite"}:
            return normalized_backend
        return None

    if is_sqlite_reconcile_target(connection_config):
        return "sqlite"

    raw_driver = connection_config.get("driver_name") or connection_config.get("driver")
    db_kwargs = connection_config.get("db_kwargs")
    nested_uri = db_kwargs.get("uri") if (type(db_kwargs) is dict or isinstance(db_kwargs, Mapping)) else None
    raw_uri = (
        connection_config.get("uri")
        or connection_config.get("url")
        or connection_config.get("dsn")
        or connection_config.get("connection_string")
        or nested_uri
    )

    driver_kind: str | None = None
    if isinstance(raw_driver, str) and raw_driver.strip():
        driver_candidate = (
            raw_driver.replace("\\", "/").rsplit("/", 1)[-1] if is_shared_object_driver(raw_driver) else raw_driver
        )
        driver_kind = driver_kind_from_driver_name(driver_candidate)
    elif isinstance(raw_uri, str) and raw_uri.strip():
        driver_kind = driver_kind_from_uri(raw_uri)

    if driver_kind is None:
        return None

    if driver_kind not in {"flightsql", "grpc"}:
        resolved = normalize_dialect_name(resolve_dialect_from_config(connection_config))
        if resolved in RECONCILE_ADBC_DIALECTS and resolved != "sqlite":
            return resolved
        return None

    if isinstance(statement_dialect, str) and statement_dialect.strip():
        normalized_statement = normalize_dialect_name(statement_dialect.strip())
        if normalized_statement in RECONCILE_ADBC_DIALECTS and normalized_statement != "sqlite":
            return normalized_statement

    return None


def normalize_connection_aliases(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Normalize URI and file-path aliases in an ADBC connection config mapping.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Dictionary with normalized ``uri`` / ``path`` keys.
    """
    config = dict(connection_config)

    uri_alias = pop_alias(config, ("uri", "url", "dsn", "connection_string"))
    if uri_alias is not None:
        config["uri"] = uri_alias

    driver_name = config.get("driver_name") or config.get("driver")
    uri = config.get("uri")
    driver_kind: str | None = None
    if isinstance(driver_name, str):
        driver_kind = driver_kind_from_driver_name(driver_name)
    if driver_kind is None and isinstance(uri, str):
        driver_kind = driver_kind_from_uri(uri)

    hint = config.get("adbc_dialect")
    non_sqlite_hint = isinstance(hint, str) and hint.strip().lower() not in {"", "sqlite"}
    if (
        not non_sqlite_hint
        and (driver_kind == "sqlite" or driver_kind is None)
        and "uri" not in config
        and "db_kwargs" not in config
    ):
        db_path = pop_alias(config, ("database", "db", "path", "file"))
        if db_path is not None:
            config["uri"] = db_path
    elif driver_kind == "duckdb" and "path" not in config:
        duck_path = pop_alias(config, ("database", "db", "file", "path"))
        if duck_path is not None:
            config["path"] = duck_path

    return config


def build_connection_config(connection_config: "Mapping[str, Any]") -> "dict[str, Any]":
    """Build a normalized connection configuration dictionary.

    Args:
        connection_config: Raw connection configuration mapping.

    Returns:
        Normalized connection configuration dictionary.
    """
    config = normalize_connection_aliases(connection_config)
    config.pop("adbc_dialect", None)

    driver_name = config.get("driver_name") or config.get("driver")
    db_kwargs_existing = config.get("db_kwargs")
    nested_uri = db_kwargs_existing.get("uri") if isinstance(db_kwargs_existing, dict) else None
    uri = config.get("uri") or nested_uri
    driver_kind: str | None = None
    if isinstance(driver_name, str):
        driver_kind = driver_kind_from_driver_name(driver_name)
    if driver_kind is None and isinstance(uri, str):
        driver_kind = driver_kind_from_uri(uri)
    if driver_kind is None and "uri" in config:
        driver_kind = "sqlite"

    if isinstance(uri, str) and driver_kind == "sqlite" and uri.lower().startswith("sqlite://"):
        config["uri"] = uri[9:]
    if driver_kind == "duckdb" or str(config.get("entrypoint", "")).strip().lower() == "duckdb_adbc_init":
        _normalize_and_validate_duckdb_config(config)
    if isinstance(uri, str) and driver_kind == "db2" and not uri.lower().startswith("db2://"):
        _normalize_db2_cli_dsn(config, uri)

    if "adbc_driver_manager_entrypoint" in config:
        warn_deprecation(
            "0.80.0", "adbc_driver_manager_entrypoint", "parameter", removal_in="0.81.0", alternative="entrypoint"
        )
    legacy_entrypoint = config.pop("adbc_driver_manager_entrypoint", None)
    if legacy_entrypoint is not None:
        config.setdefault("entrypoint", legacy_entrypoint)

    resolved_connect_path = resolve_driver_name(
        driver_name if isinstance(driver_name, str) else None, uri if isinstance(uri, str) else None
    )
    uses_driver_manager = resolved_connect_path == _DRIVER_MANAGER_CONNECT
    if not uses_driver_manager:
        config.pop("entrypoint", None)

    if driver_kind == "snowflake" and "user" in config:
        user = config.pop("user")
        config.setdefault("username", user)

    refreshed_auth_header = False
    refreshed_oracle_token = False
    refreshed_quack_token = False
    auth_token_provider = config.pop("auth_token_provider", None)
    if callable(auth_token_provider):
        if driver_kind == "bigquery":
            msg = "ADBC BigQuery does not support auth_token_provider; configure auth_type with credentials or token."
            raise ImproperConfigurationError(msg)
        fresh_token = str(auth_token_provider())
        if driver_kind == "snowflake":
            _apply_snowflake_auth_token_provider(config, fresh_token)
        elif driver_kind == "quack" and "username" not in config and "user" not in config:
            config["token"] = fresh_token
            refreshed_quack_token = True
        elif driver_kind == "oracle" and "username" not in config and "user" not in config:
            config["token"] = fresh_token
            refreshed_oracle_token = True
        elif driver_kind in {"gizmosql", "flightsql"} and "username" not in config and "user" not in config:
            config["authorization_header"] = (
                fresh_token if fresh_token.lower().startswith("bearer ") else f"Bearer {fresh_token}"
            )
            refreshed_auth_header = True
        else:
            config["password"] = fresh_token

    if driver_kind == "teradata":
        _build_or_augment_teradata_uri(config)
    if not uses_driver_manager and driver_kind in {"mssql", "teradata"}:
        config.pop("driver", None)
    _lift_driver_specific_db_kwargs(
        config,
        driver_kind,
        resolved_connect_path,
        force_authorization_header=refreshed_auth_header,
        force_oracle_token=refreshed_oracle_token,
        force_quack_token=refreshed_quack_token,
    )

    config.pop("driver_name", None)
    if uses_driver_manager:
        _apply_driver_manager_config(config, driver_kind, driver_name)
    else:
        config.pop("driver", None)

    for key in tuple(config):
        if config[key] is None:
            config.pop(key)

    accepted_keys = _ACCEPTED_OUTGOING_KWARGS.get(resolved_connect_path)
    if accepted_keys is not None:
        unsupported = sorted(key for key in config if key not in accepted_keys)
        if unsupported:
            msg = f"Unsupported ADBC connection parameter(s) for '{resolved_connect_path}': {', '.join(unsupported)}."
            raise ImproperConfigurationError(msg)

    return config


def resolve_dialect_name(dialect: Any) -> str:
    """Return the normalized dialect name string, reporting the ``vantage`` dialect as ``teradata``."""
    if dialect is None:
        return ""
    if isinstance(dialect, str):
        name = dialect.lower()
    elif isinstance(dialect, type) and issubclass(dialect, sqlglot.Dialect):
        name = dialect.__name__.lower()
    elif isinstance(dialect, sqlglot.Dialect):
        name = type(dialect).__name__.lower()
    else:
        return str(dialect)
    return "teradata" if name == "vantage" else name


def is_postgres_dialect(dialect_name: str) -> bool:
    """Return True when the dialect indicates PostgreSQL.

    Includes pgvector, paradedb, and pg_textsearch extension dialects.
    """
    return dialect_name in {"postgres", "postgresql", "pgvector", "paradedb", "pg_textsearch", "pgtextsearch"}


def handle_postgres_rollback(dialect: str, cursor: Any, logger: Any | None = None) -> None:
    """Clear an aborted PostgreSQL transaction after a statement failure.

    The connection-level rollback is preferred because the driver refuses to
    start a transaction on an errored connection, which a cursor needs in order
    to issue a ``ROLLBACK`` statement.

    Args:
        dialect: Active dialect identifier.
        cursor: Database cursor whose connection should be rolled back.
        logger: Optional logger for diagnostics.
    """
    if not is_postgres_dialect(dialect):
        return

    connection = getattr(cursor, "connection", None)
    if connection is not None and _try_rollback(connection.rollback):
        _log_rollback(logger)
        return

    if _try_rollback(partial(cursor.execute, "ROLLBACK")):
        _log_rollback(logger)


def normalize_postgres_empty_parameters(dialect: str, parameters: Any) -> Any:
    """Normalize empty parameter payloads for PostgreSQL drivers.

    Args:
        dialect: Active dialect identifier.
        parameters: Parameter payload in any supported shape.

    Returns:
        Normalized parameter payload.
    """
    if is_postgres_dialect(dialect) and isinstance(parameters, dict) and not parameters:
        return None
    return parameters


def prepare_postgres_parameters(
    parameters: Any,
    parameter_casts: "dict[int, str]",
    statement_config: "StatementConfig",
    *,
    dialect: str,
    json_serializer: "Callable[[Any], str]",
) -> Any:
    """Prepare Postgres parameters with cast-aware coercion."""
    postgres_compatible = normalize_postgres_empty_parameters(dialect, parameters)
    compat_type = type(postgres_compatible)
    if compat_type is list or compat_type is tuple or isinstance(postgres_compatible, (list, tuple)):
        converter: ADBCOutputConverter | None = None
        coerced: list[Any] | None = None
        if parameter_casts:
            for idx, item in enumerate(postgres_compatible, start=1):
                item_type = type(item)
                if item_type is list or item_type is tuple or isinstance(item, (list, tuple)):
                    cast_type = parameter_casts.get(idx)
                    if cast_type is None or (
                        cast_type not in _JSON_CAST_TYPES and cast_type.upper() not in _JSON_CAST_TYPES
                    ):
                        if converter is None:
                            converter = get_adbc_type_converter(dialect, json_serializer=json_serializer)
                        converted = converter.convert_sequence(item, json_serializer=json_serializer)
                        if coerced is None:
                            coerced = list(postgres_compatible[: idx - 1])
                        coerced.append(converted)
                        continue
                if coerced is not None:
                    coerced.append(item)
        else:
            for idx, item in enumerate(postgres_compatible):
                item_type = type(item)
                if item_type is list or item_type is tuple or isinstance(item, (list, tuple)):
                    if converter is None:
                        converter = get_adbc_type_converter(dialect, json_serializer=json_serializer)
                    converted = converter.convert_sequence(item, json_serializer=json_serializer)
                    if coerced is None:
                        coerced = list(postgres_compatible[:idx])
                    coerced.append(converted)
                elif coerced is not None:
                    coerced.append(item)
        if coerced is not None:
            postgres_compatible = (
                tuple(coerced) if compat_type is tuple or isinstance(postgres_compatible, tuple) else coerced
            )
    if not parameter_casts:
        return postgres_compatible
    return prepare_parameters_with_casts(
        postgres_compatible, parameter_casts, statement_config, dialect=dialect, json_serializer=json_serializer
    )


_ADBC_STATUS_CODE_MAP: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "TIMEOUT": (QueryTimeoutError, "query timeout"),
    "CANCELLED": (OperationCancelledError, "operation cancelled"),
    "UNAUTHENTICATED": (PermissionDeniedError, "unauthenticated"),
    "UNAUTHORIZED": (PermissionDeniedError, "unauthorized"),
    "NOT_FOUND": (NotFoundError, "not found"),
    "ALREADY_EXISTS": (IntegrityError, "already exists"),
    "INVALID_ARGUMENT": (DataError, "invalid argument"),
    "INVALID_DATA": (DataError, "invalid data"),
    "INTEGRITY": (IntegrityError, "integrity violation"),
    "IO": (DatabaseConnectionError, "I/O error"),
    "INVALID_STATE": (OperationalError, "invalid state"),
    "INTERNAL": (OperationalError, "internal error"),
    "NOT_IMPLEMENTED": (SQLSpecError, "not implemented"),
}
_IO_ERROR_HEADER_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:^|:\s*)io error:")
_OUT_OF_MEMORY_HEADER_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:^|:\s*)out of memory(?: error)?:")
_IO_ERROR_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bio error\b")
_OUT_OF_MEMORY_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bout of memory\b")
_MIN_QUALIFIED_PARTS: Final = 2
_MAX_TERADATA_QUALIFIED_PARTS: Final[int] = 2


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map ADBC errors to SQLSpec exceptions.

    Teradata ``[Error NNNN]`` diagnostics are mapped only when the message identifies Teradata;
    use ``create_teradata_mapped_exception`` for connections known to reach Teradata.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __exit__ handlers and
    avoids issues with exception control flow in different Python versions.

    Mapping priority:
        1. Cancellation and timeout status codes
        2. SQLSTATE codes and vendor-specific diagnostics
        3. Error message patterns
        4. Generic ADBC status codes or SQLSpecError fallback

    Args:
        error: The ADBC exception to map
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception that wraps the original error
    """
    _ = logger
    return _create_mapped_exception(error, assume_teradata=False)


def create_teradata_mapped_exception(error: Any) -> SQLSpecError:
    """Map an error from a connection known to reach Teradata, including Flight SQL routes.

    Teradata ``[Error NNNN]`` diagnostics are mapped even when the message carries no Teradata
    marker, then the generic ADBC mapping applies.

    Args:
        error: The ADBC exception to map.

    Returns:
        A SQLSpec exception that wraps the original error.
    """
    return _create_mapped_exception(error, assume_teradata=True)


def build_profile() -> "DriverParameterProfile":
    """Create the ADBC driver parameter profile."""

    return DriverParameterProfile(
        name="ADBC",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=True,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions={
            dt.datetime: _identity,
            dt.date: _identity,
            dt.time: _identity,
            decimal.Decimal: _identity,
            bool: _identity,
            int: _identity,
            float: _identity,
            bytes: _identity,
            tuple: _convert_array_for_postgres_adbc,
            list: _convert_array_for_postgres_adbc,
            dict: _identity,
            **build_uuid_coercions(native=True),
        },
        extras={
            "type_coercion_overrides": {list: _convert_array_for_postgres_adbc, tuple: _convert_array_for_postgres_adbc}
        },
    )


def get_statement_config(detected_dialect: str) -> StatementConfig:
    """Create statement configuration for the specified dialect."""
    detected_dialect = "teradata" if detected_dialect == "vantage" else detected_dialect
    default_style, supported_styles = DIALECT_PARAMETER_STYLES.get(
        "postgres" if is_postgres_dialect(detected_dialect) else detected_dialect,
        (ParameterStyle.QMARK, [ParameterStyle.QMARK]),
    )

    if detected_dialect == "postgresql":
        sqlglot_dialect = "postgres"
    elif detected_dialect == "mssql":
        sqlglot_dialect = "tsql"
    elif detected_dialect == "teradata":
        importlib.import_module("sqlspec.dialects.teradata")
        sqlglot_dialect = "vantage"
    else:
        sqlglot_dialect = detected_dialect
    profile = driver_profile

    parameter_overrides: dict[str, Any] = {
        "default_parameter_style": default_style,
        "supported_parameter_styles": set(supported_styles),
        "default_execution_parameter_style": default_style,
        "supported_execution_parameter_styles": set(supported_styles),
        "type_coercion_map": _BASE_TYPE_COERCION_MAP,
    }

    statement_overrides: dict[str, Any] = {"dialect": sqlglot_dialect}
    if detected_dialect == "sqlite":
        parameter_overrides["type_coercion_map"] = _SQLITE_TYPE_COERCION_MAP
    elif detected_dialect == "duckdb":
        parameter_overrides["preserve_parameter_format"] = False
        parameter_overrides["supported_execution_parameter_styles"] = {ParameterStyle.QMARK, ParameterStyle.NUMERIC}
        statement_overrides["statement_transformers"] = (_transform_duckdb_copy_parameters,)
    elif detected_dialect == "oracle":
        parameter_overrides["preserve_parameter_format"] = False
        parameter_overrides["supported_execution_parameter_styles"] = {ParameterStyle.POSITIONAL_COLON}
    elif detected_dialect in {"db2", "mssql", "tsql", "snowflake", "teradata"}:
        parameter_overrides["preserve_parameter_format"] = False
        parameter_overrides["supported_execution_parameter_styles"] = {ParameterStyle.QMARK}

    if is_postgres_dialect(detected_dialect) or detected_dialect == "snowflake":
        parameter_overrides["ast_transformer"] = build_null_pruning_transform(dialect=sqlglot_dialect)

    config = build_statement_config_from_profile(
        profile, parameter_overrides=parameter_overrides, statement_overrides=statement_overrides
    )
    if detected_dialect == "sqlite":
        return config.replace(
            parameter_config=config.parameter_config.replace(type_coercion_map=_SQLITE_TYPE_COERCION_MAP)
        )
    return config


def apply_driver_features(
    statement_config: "StatementConfig", driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply ADBC driver feature defaults to the statement config.

    Args:
        statement_config: Base statement configuration.
        driver_features: Optional driver feature overrides.

    Returns:
        Updated statement configuration and normalized driver features.
    """
    processed_features: dict[str, Any] = dict(driver_features) if driver_features else {}
    resolved_dialect = resolve_dialect_name(statement_config.dialect).lower()

    json_serializer = cast("Callable[[Any], str] | None", processed_features.setdefault("json_serializer", to_json))
    processed_features.setdefault("enable_cast_detection", True)
    processed_features.setdefault("enable_strict_type_coercion", False)
    processed_features.setdefault("enable_arrow_extension_types", True)
    processed_features.setdefault("enable_pgvector", PGVECTOR_INSTALLED)
    processed_features.setdefault("enable_paradedb", True)
    processed_features.setdefault("enable_pg_textsearch", True)
    processed_features.setdefault(
        "enable_lowercase_column_names", resolved_dialect in {"oracle", "db2", "snowflake", "teradata", "vantage"}
    )
    processed_features.setdefault("enable_statement_profiling", False)

    if json_serializer is not None:
        statement_config = _apply_adbc_json_serializer(statement_config, json_serializer)

    return statement_config, processed_features


def create_duckdb_profile_path() -> Path:
    """Create a 0600 temporary file path for DuckDB JSON statement profiling."""
    fd, raw_path = tempfile.mkstemp(prefix="sqlspec_duckdb_profile_", suffix=".json", dir=tempfile.gettempdir())
    path = Path(raw_path)
    try:
        os.close(fd)
        path.chmod(0o600)
    except BaseException:
        with contextlib.suppress(OSError):
            path.unlink(missing_ok=True)
        raise
    return path


def cleanup_duckdb_profile_path(profile_path: Path | str | None) -> None:
    """Remove a temporary DuckDB JSON statement profile file if it exists."""
    if not profile_path:
        return
    with contextlib.suppress(OSError):
        Path(profile_path).unlink(missing_ok=True)


def read_duckdb_profile_json(profile_path: Path | str | None, executed_sql: str | None = None) -> dict[str, Any] | None:
    """Read and validate the DuckDB JSON profile file written for executed_sql."""
    if not profile_path:
        return None
    path_obj = Path(profile_path)
    if not path_obj.exists():
        return None
    try:
        raw_bytes = path_obj.read_bytes()
    except OSError:
        return None
    if not raw_bytes:
        return None
    try:
        parsed: Any = from_json(raw_bytes)
    except Exception:
        return None
    if not isinstance(parsed, dict):
        return None
    query_name = parsed.get("query_name")
    if query_name is None and isinstance(parsed.get("query"), dict):
        query_name = parsed["query"].get("sql")
    if isinstance(query_name, str) and executed_sql:
        normalized_query = query_name.strip().rstrip(";").strip()
        normalized_sql = executed_sql.strip().rstrip(";").strip()
        if normalized_sql and normalized_query != normalized_sql:
            return None
    if "cpu_time" not in parsed and isinstance(parsed.get("query"), dict) and "cpu_time" in parsed["query"]:
        parsed["cpu_time"] = parsed["query"]["cpu_time"]
    if "children" not in parsed and isinstance(parsed.get("operator"), list) and parsed["operator"]:
        root_op = parsed["operator"][0]
        if isinstance(root_op, dict) and "children" in root_op:
            parsed["children"] = root_op["children"]
    return cast("dict[str, Any]", parsed)


def configure_adbc_duckdb_profiling(connection: Any, profile_path: Path) -> None:
    """Enable DuckDB JSON statement profiling on an ADBC DuckDB connection.

    Args:
        connection: Active ADBC DuckDB connection.
        profile_path: Temporary file path where DuckDB writes statement profiles.
    """
    escaped_path = str(profile_path).replace("'", "''")
    cursor = connection.cursor()
    try:
        cursor.execute("PRAGMA enable_profiling='json'")
        with contextlib.suppress(Exception):
            cursor.execute("SET profiling_coverage='ALL'")
        cursor.execute(f"SET profiling_output='{escaped_path}'")
    finally:
        with contextlib.suppress(Exception):
            cursor.close()


def disable_adbc_duckdb_profiling(connection: Any) -> None:
    """Disable DuckDB statement profiling before returning a pooled ADBC connection.

    Args:
        connection: Active ADBC DuckDB connection.
    """
    cursor = connection.cursor()
    try:
        cursor.execute("PRAGMA disable_profiling")
    finally:
        with contextlib.suppress(Exception):
            cursor.close()


def normalize_column_names(
    column_names: "list[str]", driver_features: "Mapping[str, Any] | None" = None
) -> "list[str]":
    """Lowercase implicit-uppercase column names when enabled in driver_features."""
    if not driver_features or not driver_features.get("enable_lowercase_column_names", False):
        return column_names
    return [name.lower() if name and _IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch(name) else name for name in column_names]


def enforce_strict_type_coercion(parameters: Any, *, is_many: bool = False) -> None:
    """Validate parameter values when ``strict_type_coercion`` is enabled.

    Args:
        parameters: Parameter payload to validate.
        is_many: Whether the payload represents an execute-many batch.

    Raises:
        SQLSpecError: If any parameter value is not a supported SQL/Arrow scalar or container type.
    """
    _ = is_many
    _validate_strict_parameter_value(parameters)


def resolve_column_names(
    description: "list[Any] | None", cache: "dict[Any, Any]", driver_features: "Mapping[str, Any] | None" = None
) -> list[str]:
    """Resolve and cache ADBC cursor description column names by column-name tuple."""
    if not description:
        return []

    raw_names = tuple(col[0] for col in description)
    lowercase_enabled = bool(driver_features and driver_features.get("enable_lowercase_column_names", False))
    cache_key = (raw_names, lowercase_enabled)
    cached = cache.get(cache_key)
    if cached is not None:
        return cast("list[str]", cached)

    column_names = normalize_column_names(list(raw_names), driver_features)
    if len(cache) >= COLUMN_CACHE_MAX_SIZE:
        cache.pop(next(iter(cache)))
    cache[cache_key] = column_names
    return column_names


def collect_rows(
    fetched_data: "list[Any] | None",
    description: "list[Any] | None",
    *,
    column_names: "list[str] | None" = None,
    driver_features: "Mapping[str, Any] | None" = None,
) -> "tuple[list[Any], list[str]]":
    """Collect ADBC rows and column names.

    Returns raw data without dict conversion. The row format is detected
    by the driver and passed to ``create_execution_result`` so that
    ``SQLResult`` can handle lazy dict materialisation.

    Args:
        fetched_data: Rows returned from cursor.fetchall().
        description: Cursor description metadata.
        column_names: Optional precomputed column names.
        driver_features: Optional driver feature configuration.

    Returns:
        Tuple of (rows, column_names).
    """
    if not description:
        return [], []
    resolved_column_names = (
        normalize_column_names([col[0] for col in description], driver_features)
        if column_names is None
        else normalize_column_names(column_names, driver_features)
    )
    if not fetched_data:
        return [], resolved_column_names
    return fetched_data, resolved_column_names


def resolve_rowcount(cursor: Any) -> int:
    """Resolve rowcount from an ADBC cursor.

    Args:
        cursor: ADBC cursor with optional rowcount metadata.

    Returns:
        Rowcount value or -1 when unavailable.
    """
    if not has_rowcount(cursor):
        return -1
    rowcount = cursor.rowcount
    if isinstance(rowcount, int):
        return rowcount
    return -1


def execute_cache_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[str | None, dict[str, Any], dict[Any, Any]]",
) -> "SQLResult | None":
    """Execute a cached statement on an ADBC connection and build its result.

    Declines for parameterized Db2 non-queries, DuckDB profiling, strict type
    coercion, PostgreSQL cast-prepared parameters, and cursors without the
    DB-API execution surface.

    Args:
        connection: ADBC connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration the result uses to rebuild its statement.
        state: The session's dialect name, driver features, and column-name cache.

    Returns:
        The statement result, or ``None`` when declined.

    Raises:
        SQLSpecError: Mapped from any ADBC error the statement raises.
        DataError: If Arrow cannot convert a parameter or result value.
    """
    dialect_name = state[0]
    driver_features = state[1]
    returns_rows = cached.operation_profile.returns_rows
    if dialect_name == "db2" and not returns_rows and params:
        return None
    if dialect_name == "duckdb" and driver_features.get("enable_statement_profiling", False):
        return None
    if params and driver_features.get("enable_strict_type_coercion", False):
        return None
    if (
        params
        and dialect_name
        and is_postgres_dialect(dialect_name)
        and driver_features.get("enable_cast_detection", True)
        and cached.parameter_casts
    ):
        return None
    cursor: Any = None
    try:
        cursor = (
            _open_snowflake_cache_hit_cursor(connection, driver_features)
            if dialect_name == "snowflake"
            else connection.cursor()
        )
        try:
            execute = getattr(cursor, "execute", None)
            if execute is None:
                return None
            if not returns_rows:
                if not hasattr(cursor, "rowcount"):
                    return None
                if params:
                    execute(cached.compiled_sql, params)
                else:
                    execute(cached.compiled_sql)
                return DMLResult(
                    cached.operation_type, _resolve_count_result_rowcount(cursor, fallback=resolve_rowcount(cursor))
                )
            fetch_arrow_table = getattr(cursor, "fetch_arrow_table", None)
            fetchall = getattr(cursor, "fetchall", None)
            if fetch_arrow_table is None and fetchall is None:
                return None
            if params:
                execute(cached.compiled_sql, params)
            else:
                execute(cached.compiled_sql)
            if fetch_arrow_table is not None:
                arrow_table = fetch_arrow_table()
                raw_column_names = list(arrow_table.column_names)
                column_names = resolve_column_names(
                    [(name, None) for name in raw_column_names], state[2], driver_features
                )
                if column_names != raw_column_names and hasattr(arrow_table, "rename_columns"):
                    arrow_table = arrow_table.rename_columns(column_names)
                data = arrow_table_to_pylist(
                    arrow_table,
                    decode_arrow_extension_types=bool(driver_features.get("enable_arrow_extension_types", True)),
                )
                column_types = _column_types_from_arrow_schema(getattr(arrow_table, "schema", None), column_names)
            elif fetchall is not None:
                fetched_data = fetchall()
                description = cursor.description
                data, column_names = collect_rows(
                    fetched_data,
                    description,
                    column_names=resolve_column_names(description, state[2], driver_features),
                    driver_features=driver_features,
                )
                column_types = _column_types_from_description(description, column_names)
            else:
                return None
            return SQLResult.create_cached_select(
                sql,
                statement_config,
                cached.processed_state,
                cached.compiled_sql,
                params,
                data,
                column_names,
                len(data),
                resolve_row_format(data),
                None,
                column_types,
            )
        except Exception:
            if cursor is not None:
                handle_postgres_rollback(dialect_name or "", cursor, None)
            raise
        finally:
            _close_cache_hit_cursor(cursor)
    except AdbcNativeError as exc:
        if dialect_name == "teradata":
            mapped_error = create_teradata_mapped_exception(exc)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    except Exception as exc:
        if _is_arrow_conversion_error(exc):
            msg = f"ADBC could not convert a parameter or result value: {exc}"
            mapped_error = DataError(msg)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        raise


_ADBC_MULTI_ROW_BIND_UNSUPPORTED: Final[str] = "Binding multiple rows at once is not supported"


def execute_raw_select_hit(
    connection: Any,
    sql: str,
    params: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[str | None, dict[str, Any], dict[Any, Any]]",
) -> "tuple[list[Any], list[str], RowFormat] | None":
    """Execute a cached row-returning statement on an ADBC connection and return raw rows.

    Declines when the statement does not return rows, when DuckDB statement profiling
    is enabled, when strict type coercion or Postgres cast preparation applies to
    bound parameters, or when the cursor lacks the DB-API execution surface.

    Args:
        connection: ADBC connection to execute on.
        sql: Raw SQL text the caller passed.
        params: Parameters the caller passed, already valid for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: The session's dialect name, driver features, and column-name cache.

    Returns:
        Tuple of ``(data, column_names, row_format)``, or ``None`` when declined.

    Raises:
        SQLSpecError: Mapped from any ADBC error the statement raises.
        DataError: If Arrow cannot convert a parameter or result value.
    """
    _ = (sql, statement_config)
    if not cached.operation_profile.returns_rows:
        return None
    dialect_name = state[0]
    driver_features = state[1]
    if dialect_name == "duckdb" and driver_features.get("enable_statement_profiling", False):
        return None
    if params and driver_features.get("enable_strict_type_coercion", False):
        return None
    if (
        params
        and dialect_name
        and is_postgres_dialect(dialect_name)
        and driver_features.get("enable_cast_detection", True)
        and cached.parameter_casts
    ):
        return None
    cursor: Any = None
    try:
        cursor = (
            _open_snowflake_cache_hit_cursor(connection, driver_features)
            if dialect_name == "snowflake"
            else connection.cursor()
        )
        try:
            execute = getattr(cursor, "execute", None)
            fetch_arrow_table = getattr(cursor, "fetch_arrow_table", None)
            fetchall = getattr(cursor, "fetchall", None)
            if execute is None or (fetch_arrow_table is None and fetchall is None):
                return None
            if params:
                execute(cached.compiled_sql, params)
            else:
                execute(cached.compiled_sql)
            if fetch_arrow_table is not None:
                arrow_table = fetch_arrow_table()
                raw_column_names = list(arrow_table.column_names)
                column_names = resolve_column_names(
                    [(name, None) for name in raw_column_names], state[2], driver_features
                )
                if column_names != raw_column_names and hasattr(arrow_table, "rename_columns"):
                    arrow_table = arrow_table.rename_columns(column_names)
                data = arrow_table_to_pylist(
                    arrow_table,
                    decode_arrow_extension_types=bool(driver_features.get("enable_arrow_extension_types", True)),
                )
            elif fetchall is not None:
                fetched_data = fetchall()
                description = cursor.description
                data, column_names = collect_rows(
                    fetched_data,
                    description,
                    column_names=resolve_column_names(description, state[2], driver_features),
                    driver_features=driver_features,
                )
            else:
                return None
            return data, column_names, resolve_row_format(data)
        except Exception:
            if cursor is not None:
                handle_postgres_rollback(dialect_name or "", cursor, None)
            raise
        finally:
            _close_cache_hit_cursor(cursor)
    except AdbcNativeError as exc:
        if dialect_name == "teradata":
            mapped_error = create_teradata_mapped_exception(exc)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    except Exception as exc:
        if _is_arrow_conversion_error(exc):
            msg = f"ADBC could not convert a parameter or result value: {exc}"
            mapped_error = DataError(msg)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        raise


def execute_many_cache_hit(
    connection: Any,
    sql: str,
    parameter_sets: Any,
    cached: "CachedQuery",
    statement_config: "StatementConfig",
    state: "tuple[str | None, dict[str, Any], dict[Any, Any]]",
) -> "SQLResult | None":
    """Execute a cached batch statement directly via ADBC ``cursor.executemany``.

    Declines for row-returning batches, empty parameter sets, DuckDB profiling,
    PostgreSQL dialects, strict type coercion mode, cursors lacking ``executemany``,
    or drivers that reject multi-row binding.

    Args:
        connection: ADBC connection to execute on.
        sql: Raw SQL text the caller passed.
        parameter_sets: Parameter sets already prepared for the compiled SQL.
        cached: Cached compilation of ``sql``.
        statement_config: Statement configuration for the session.
        state: The session's dialect name, driver features, and column-name cache.

    Returns:
        A ``DMLResult`` for the batch, or ``None`` to fall back to ``dispatch_execute_many``.

    Raises:
        SQLSpecError: Mapped from any ADBC error the statement raises.
        DataError: If Arrow cannot convert a parameter value.
    """
    _ = (sql, statement_config)
    if cached.operation_profile.returns_rows or not parameter_sets:
        return None
    dialect_name = state[0]
    driver_features = state[1]
    if dialect_name == "duckdb" and driver_features.get("enable_statement_profiling", False):
        return None
    if (dialect_name and is_postgres_dialect(dialect_name)) or driver_features.get(
        "enable_strict_type_coercion", False
    ):
        return None
    param_list = parameter_sets if isinstance(parameter_sets, list) else list(parameter_sets)
    if not param_list:
        return None
    cursor: Any = None
    try:
        cursor = (
            _open_snowflake_cache_hit_cursor(connection, driver_features)
            if dialect_name == "snowflake"
            else connection.cursor()
        )
        try:
            executemany = getattr(cursor, "executemany", None)
            if executemany is None:
                return None
            try:
                executemany(cached.compiled_sql, param_list)
            except Exception as exc:
                if _ADBC_MULTI_ROW_BIND_UNSUPPORTED in str(exc):
                    return None
                raise
            affected_rows = _resolve_count_result_rowcount(
                cursor, fallback=resolve_many_rowcount(cursor, param_list, fallback_count=len(param_list))
            )
            return DMLResult(cached.operation_type, affected_rows)
        except Exception:
            if cursor is not None:
                handle_postgres_rollback(dialect_name or "", cursor, None)
            raise
        finally:
            _close_cache_hit_cursor(cursor)
    except AdbcNativeError as exc:
        if dialect_name == "teradata":
            mapped_error = create_teradata_mapped_exception(exc)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        mapped_error = create_mapped_exception(exc)
        mapped_error.__cause__ = exc
        raise mapped_error from exc
    except Exception as exc:
        if _is_arrow_conversion_error(exc):
            msg = f"ADBC could not convert a parameter or result value: {exc}"
            mapped_error = DataError(msg)
            mapped_error.__cause__ = exc
            raise mapped_error from exc
        raise


def resolve_many_rowcount(cursor: Any, parameter_sets: Any, *, fallback_count: "int | None" = None) -> int:
    """Resolve execute_many rowcount with a parameter-count fallback.

    Args:
        cursor: ADBC cursor with optional rowcount metadata.
        parameter_sets: Execute-many payload.
        fallback_count: Optional precomputed execute-many payload size.

    Returns:
        Driver rowcount when available, otherwise parameter count when sized.
    """
    rowcount = resolve_rowcount(cursor)
    if rowcount != -1:
        return rowcount
    if fallback_count is not None:
        return fallback_count
    if isinstance(parameter_sets, Sized):
        return len(parameter_sets)
    return -1


def normalize_script_rowcount(previous: int, cursor: Any) -> int:
    """Normalize script rowcount using the latest cursor value when present.

    Args:
        previous: Previously recorded rowcount.
        cursor: ADBC cursor with optional rowcount metadata.

    Returns:
        Updated rowcount value.
    """
    rowcount = resolve_rowcount(cursor)
    return rowcount if rowcount != -1 else previous


def resolve_parameter_casts(statement: "SQL") -> "dict[int, str]":
    """Return parameter cast mapping from a compiled SQL statement."""
    processed_state = statement.get_processed_state()
    if processed_state is not Empty:
        return processed_state.parameter_casts or {}
    return {}


def prepare_parameters_with_casts(
    parameters: Any,
    parameter_casts: "dict[int, str]",
    statement_config: "StatementConfig",
    *,
    dialect: str,
    json_serializer: "Callable[[Any], str]",
) -> Any:
    """Prepare parameters with cast-aware type coercion for ADBC."""
    json_encoder = statement_config.parameter_config.json_serializer or json_serializer

    if isinstance(parameters, (list, tuple)):
        type_map = statement_config.parameter_config.type_coercion_map
        return _prepare_parameter_sequence_with_casts(
            parameters, parameter_casts, type_map, None, None, json_encoder, dialect=dialect
        )
    return parameters


def prepare_batch_with_casts(
    parameter_sets: Any,
    parameter_casts: "dict[int, str]",
    statement_config: "StatementConfig",
    *,
    dialect: str,
    json_serializer: "Callable[[Any], str]",
) -> Any:
    """Prepare an execute-many batch while sharing converter setup across rows."""
    if not isinstance(parameter_sets, (list, tuple)):
        return normalize_postgres_empty_parameters(dialect, parameter_sets)

    postgres_compatible = [normalize_postgres_empty_parameters(dialect, row) for row in parameter_sets]
    if not parameter_casts:
        return postgres_compatible

    json_encoder = statement_config.parameter_config.json_serializer or json_serializer
    converter = get_adbc_type_converter(dialect)
    type_map = statement_config.parameter_config.type_coercion_map
    fallbacks = type_coercion_fallbacks(type_map) if type_map else ()
    dispatcher = type_coercion_dispatcher(fallbacks) if fallbacks else None
    return [
        _prepare_parameter_sequence_with_casts(row, parameter_casts, type_map, dispatcher, converter, json_encoder)
        if isinstance(row, (list, tuple))
        else row
        for row in postgres_compatible
    ]


def prepare_postgres_uuid_bindings(
    compiled_sql: str, prepared_parameters: Any, *, is_many: bool, dialect: str
) -> "tuple[str, object]":
    """Bind top-level UUID values through PostgreSQL-family ADBC drivers.

    Args:
        compiled_sql: SQL after normal statement compilation and cache rebinding.
        prepared_parameters: Current execution's driver parameters.
        is_many: Whether parameters contain an execute-many batch.
        dialect: Resolved ADBC dialect name.

    Returns:
        Rewritten SQL and current-call parameters with UUID values normalized,
        or the inputs unchanged when no placeholder needs a new UUID cast.
    """
    if not is_postgres_dialect(dialect):
        return compiled_sql, prepared_parameters
    if is_many:
        scalar_ordinals, array_ordinals = _detect_batch_uuid_ordinals(prepared_parameters)
    elif isinstance(prepared_parameters, (list, tuple)):
        scalar_ordinals, array_ordinals = _detect_uuid_ordinals(prepared_parameters)
    else:
        scalar_ordinals, array_ordinals = (), ()
    if not scalar_ordinals and not array_ordinals:
        return compiled_sql, prepared_parameters
    sqlglot_dialect = "postgres" if dialect == "postgresql" else dialect
    rewritten_sql, effective_scalars, effective_arrays = _rewrite_postgres_uuid_placeholders(
        compiled_sql, tuple(sorted(scalar_ordinals)), tuple(sorted(array_ordinals)), sqlglot_dialect
    )
    if not effective_scalars and not effective_arrays:
        return compiled_sql, prepared_parameters
    if is_many:
        converted_rows = [
            _convert_uuid_row(row, effective_scalars, effective_arrays, row_number)
            for row_number, row in enumerate(prepared_parameters, 1)
        ]
        converted_parameters = tuple(converted_rows) if isinstance(prepared_parameters, tuple) else converted_rows
    else:
        converted_parameters = _convert_uuid_row(prepared_parameters, effective_scalars, effective_arrays, 1)
    return rewritten_sql, converted_parameters


def split_db2_table_name(table_name: str) -> "tuple[str | None, str]":
    """Split qualified DB2 table name into schema and table components."""
    parts = [part.strip() for part in split_qualified_identifier(table_name, quote_chars='"') if part.strip()]
    if len(parts) >= _MIN_QUALIFIED_PARTS:
        return normalize_identifier(parts[-2], "db2"), normalize_identifier(parts[-1], "db2")
    return None, normalize_identifier(parts[0] if parts else table_name, "db2")


def split_teradata_table_name(table_name: str) -> tuple[str | None, str]:
    """Split a qualified Teradata table name into optional database and table identifiers.

    Args:
        table_name: Bare or database-qualified Teradata table name.

    Returns:
        Tuple of ``(database_or_none, table)`` with unquoted segments uppercased
        and double-quoted segments preserved with ``""`` unescaped.

    Raises:
        ImproperConfigurationError: If the table name is empty, malformed, or has more than two parts.
    """
    cleaned = table_name.strip()
    if not cleaned or cleaned.startswith(".") or cleaned.endswith("."):
        msg = f"Invalid Teradata table name: {table_name!r}"
        raise ImproperConfigurationError(msg)
    parts = _split_raw_teradata_segments(cleaned)
    if not parts or len(parts) > _MAX_TERADATA_QUALIFIED_PARTS or any(not part.strip() for part in parts):
        msg = f"Invalid Teradata table name {table_name!r}: expected '[database.]table'"
        raise ImproperConfigurationError(msg)
    if len(parts) == _MAX_TERADATA_QUALIFIED_PARTS:
        return (
            _normalize_teradata_identifier_segment(parts[0], table_name),
            _normalize_teradata_identifier_segment(parts[1], table_name),
        )
    return None, _normalize_teradata_identifier_segment(parts[0], table_name)


def _map_adbc_status_exception(error: Any) -> "SQLSpecError | None":
    status_code = getattr(error, "status_code", None)
    if status_code is None:
        return None
    status_name: str | None = getattr(status_code, "name", None)
    if status_name is None and isinstance(status_code, int) and AdbcStatusCode is not None:
        with contextlib.suppress(ValueError):
            status_name = AdbcStatusCode(status_code).name
    if status_name is None:
        status_name = str(status_code).upper()
    if status_name in _ADBC_STATUS_CODE_MAP:
        exc_cls, desc = _ADBC_STATUS_CODE_MAP[status_name]
        return _create_adbc_error(error, exc_cls, desc)
    return None


def _create_mapped_exception(error: Any, *, assume_teradata: bool) -> SQLSpecError:
    status_mapped = _map_adbc_status_exception(error)
    if isinstance(status_mapped, (QueryTimeoutError, OperationCancelledError)):
        return status_mapped

    raw_message = str(error)
    error_msg = raw_message.lower()
    sqlstate_attr = error.sqlstate if has_sqlstate(error) else None
    sqlstate = sqlstate_attr.strip().upper() if isinstance(sqlstate_attr, str) and sqlstate_attr.strip() else None

    if enterprise_mapped := _map_enterprise_exception(
        error, raw_message, error_msg, sqlstate, assume_teradata=assume_teradata
    ):
        return enterprise_mapped

    if sqlstate:
        return _map_sqlstate_exception(error, sqlstate)

    is_connection_status = isinstance(status_mapped, DatabaseConnectionError)
    if not is_connection_status:
        has_oom_header = _OUT_OF_MEMORY_HEADER_PATTERN.search(error_msg) is not None
        has_io_header = not has_oom_header and _IO_ERROR_HEADER_PATTERN.search(error_msg) is not None
        if has_oom_header or has_io_header:
            if message_class := _classify_timeout_or_cancellation(error_msg):
                return _create_adbc_error(error, message_class, "query terminated")
            if has_oom_header:
                return _create_adbc_error(error, OperationalError, "out of memory error")
            return _create_adbc_error(error, OperationalError, "I/O error")

    if "unique" in error_msg or "duplicate" in error_msg:
        return _create_adbc_error(error, UniqueViolationError, "unique constraint violation")
    if "foreign key" in error_msg:
        return _create_adbc_error(error, ForeignKeyViolationError, "foreign key constraint violation")
    if "not null" in error_msg or "null value" in error_msg:
        return _create_adbc_error(error, NotNullViolationError, "not-null constraint violation")
    if "check constraint" in error_msg:
        return _create_adbc_error(error, CheckViolationError, "check constraint violation")
    if "constraint" in error_msg:
        return _create_adbc_error(error, IntegrityError, "integrity constraint violation")

    if "deadlock" in error_msg:
        return _create_adbc_error(error, DeadlockError, "deadlock detected")
    if "serialization" in error_msg or "concurrent update" in error_msg:
        return _create_adbc_error(error, SerializationConflictError, "serialization failure")

    if message_class := _classify_timeout_or_cancellation(error_msg):
        return _create_adbc_error(error, message_class, "query terminated")

    if "permission" in error_msg or "denied" in error_msg or "unauthorized" in error_msg:
        return _create_adbc_error(error, PermissionDeniedError, "permission denied")

    if "syntax" in error_msg:
        return _create_adbc_error(error, SQLParsingError, "SQL parsing error")

    if "connection" in error_msg or "connect" in error_msg:
        return _create_adbc_error(error, DatabaseConnectionError, "connection error")

    if not is_connection_status:
        if _IO_ERROR_PATTERN.search(error_msg) is not None:
            return _create_adbc_error(error, OperationalError, "I/O error")
        if _OUT_OF_MEMORY_PATTERN.search(error_msg) is not None:
            return _create_adbc_error(error, OperationalError, "out of memory error")

    if status_mapped is not None:
        return status_mapped

    return _create_adbc_error(error, SQLSpecError, "database error")


def _try_rollback(rollback: "Callable[[], Any]") -> bool:
    """Run a rollback callable and report whether it succeeded.

    Args:
        rollback: Zero-argument callable performing the rollback.

    Returns:
        True if the rollback completed without raising.
    """
    try:
        rollback()
    except Exception:
        return False
    return True


def _log_rollback(logger: "Any | None") -> None:
    """Record that a PostgreSQL rollback completed.

    Args:
        logger: Optional logger for diagnostics.
    """
    if logger is not None:
        logger.debug("PostgreSQL rollback executed after transaction failure")


def _identity(value: Any) -> Any:
    return value


def _convert_array_for_postgres_adbc(value: Any) -> Any:
    """Convert array values for PostgreSQL compatibility."""

    if isinstance(value, tuple):
        return list(value)
    return value


_BASE_TYPE_COERCION_MAP: Final[dict[type, Any]] = {
    dt.datetime: _identity,
    dt.date: _identity,
    dt.time: _identity,
    decimal.Decimal: _identity,
    bool: _identity,
    int: _identity,
    float: _identity,
    bytes: _identity,
    bytearray: bytes,
    memoryview: bytes,
    tuple: _convert_array_for_postgres_adbc,
    list: _convert_array_for_postgres_adbc,
    dict: _identity,
    UUID: _identity,
    **build_uuid_coercions(native=True),
}
_DECIMAL_TO_STRING: Final = build_decimal_converter(mode="string")
_SQLITE_TYPE_COERCION_MAP: Final[dict[type, Any]] = {
    **_BASE_TYPE_COERCION_MAP,
    dt.time: time_iso_convert,
    decimal.Decimal: _DECIMAL_TO_STRING,
    list: to_json,
}


def _parameter_ordinal(parameter: exp.Parameter) -> "int | None":
    value = parameter.this
    if not isinstance(value, exp.Literal) or value.is_string:
        return None
    try:
        return int(value.this)
    except (TypeError, ValueError):
        return None


def _direct_parameter_cast(parameter: exp.Parameter) -> "exp.Cast | None":
    current: exp.Expression = parameter
    parent = current.parent
    while isinstance(parent, exp.Paren):
        current = parent
        parent = current.parent
    if isinstance(parent, exp.Cast) and parent.this is current:
        return parent
    return None


def _is_uuid_data_type(target: Any) -> bool:
    """Report whether a cast target names the scalar ``UUID`` type."""
    if not isinstance(target, exp.DataType):
        return False
    if target.this == exp.DataType.Type.UUID:
        return True
    target_kind = target.args.get("kind")
    if isinstance(target_kind, exp.Dot):
        target_kind = target_kind.expression
    return (
        target.this == exp.DataType.Type.USERDEFINED
        and isinstance(target_kind, exp.Identifier)
        and target_kind.name.lower() == "uuid"
    )


def _is_uuid_array_data_type(target: Any) -> bool:
    """Report whether a cast target names a one-dimensional ``UUID[]`` type."""
    if not isinstance(target, exp.DataType) or target.this != exp.DataType.Type.ARRAY:
        return False
    element_types = target.expressions
    return len(element_types) == 1 and _is_uuid_data_type(element_types[0])


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _RewriteCacheState:
    __slots__ = ("cache", "hits", "maxsize", "misses")

    def __init__(self, maxsize: int = 256) -> None:
        self.maxsize = maxsize
        self.hits = 0
        self.misses = 0
        self.cache: dict[
            tuple[str, tuple[int, ...], tuple[int, ...], str], tuple[str, tuple[int, ...], tuple[int, ...]]
        ] = {}

    def clear(self) -> None:
        self.hits = 0
        self.misses = 0
        self.cache.clear()


_REWRITE_CACHE_STATE: Final[_RewriteCacheState] = _RewriteCacheState(256)


def _rewrite_postgres_uuid_placeholders(
    sql: str, scalar_ordinals: "tuple[int, ...]", array_ordinals: "tuple[int, ...]", dialect: str
) -> "tuple[str, tuple[int, ...], tuple[int, ...]]":
    """Wrap requested UUID parameter placeholders in explicit UUID or UUID[] casts.

    Placeholders already carrying the cast their ordinal requires keep that cast
    and stay effective. Placeholders carrying any other explicit cast stay
    authoritative and are excluded from the returned effective ordinals. Results
    are memoized per ``(sql, scalar_ordinals, array_ordinals, dialect)`` so
    repeated executions of the same statement shape reuse the rewrite without
    parsing again.
    """
    cache_key = (sql, scalar_ordinals, array_ordinals, dialect)
    cached = _REWRITE_CACHE_STATE.cache.get(cache_key)
    if cached is not None:
        _REWRITE_CACHE_STATE.hits += 1
        return cached

    _REWRITE_CACHE_STATE.misses += 1
    try:
        expressions = cast(
            "list[exp.Expression]",
            [expression for expression in sqlglot.parse(sql, read=dialect) if expression is not None],
        )
    except ParseError as exc:
        msg = f"Failed to parse PostgreSQL ADBC SQL for UUID parameter binding: {exc}"
        raise with_cause(SQLSpecError(msg), exc) from exc
    if not expressions:
        msg = "Failed to parse PostgreSQL ADBC SQL for UUID parameter binding: SQLGlot returned no statements."
        raise SQLSpecError(msg)

    array_requested = set(array_ordinals)
    requested = set(scalar_ordinals) | array_requested
    authoritative: set[int] = set()
    for expression in expressions:
        for parameter in expression.find_all(exp.Parameter):
            ordinal = _parameter_ordinal(parameter)
            if ordinal is None or ordinal not in requested:
                continue
            cast_expression = _direct_parameter_cast(parameter)
            if cast_expression is None:
                continue
            target = cast_expression.args.get("to")
            matches_required_cast = (
                _is_uuid_array_data_type(target) if ordinal in array_requested else _is_uuid_data_type(target)
            )
            if not matches_required_cast:
                authoritative.add(ordinal)
    effective_scalars = tuple(ordinal for ordinal in scalar_ordinals if ordinal not in authoritative)
    effective_arrays = tuple(ordinal for ordinal in array_ordinals if ordinal not in authoritative)
    effective_array_set = set(effective_arrays)
    effective_set = set(effective_scalars) | effective_array_set

    for expression in expressions:
        for node in list(expression.find_all(exp.Parameter)):
            ordinal = _parameter_ordinal(node)
            if ordinal is None or ordinal not in effective_set:
                continue
            if _direct_parameter_cast(node) is not None:
                continue
            target_type = "UUID[]" if ordinal in effective_array_set else "UUID"
            node.replace(exp.Cast(this=node.copy(), to=exp.DataType.build(target_type, dialect=dialect)))

    rewritten = "; ".join(expression.sql(dialect=dialect, copy=False) for expression in expressions)
    result = (rewritten, effective_scalars, effective_arrays)
    if len(_REWRITE_CACHE_STATE.cache) >= _REWRITE_CACHE_STATE.maxsize:
        _REWRITE_CACHE_STATE.cache.pop(next(iter(_REWRITE_CACHE_STATE.cache)))
    _REWRITE_CACHE_STATE.cache[cache_key] = result
    return result


def _sequence_holds_uuid(values: "list[Any] | tuple[Any, ...]") -> bool:
    """Report whether a sequence's first non-null element is a UUID."""
    for value in values:
        if value is not None:
            return isinstance(value, _UUID_TYPES)
    return False


def _detect_uuid_ordinals(parameters: "list[Any] | tuple[Any, ...]") -> "tuple[tuple[int, ...], tuple[int, ...]]":
    """Split a parameter sequence into scalar-UUID and UUID-array ordinals."""
    scalar_ordinals: list[int] = []
    array_ordinals: list[int] = []
    for ordinal, value in enumerate(parameters, 1):
        if isinstance(value, _UUID_TYPES):
            scalar_ordinals.append(ordinal)
        elif isinstance(value, (list, tuple)) and _sequence_holds_uuid(value):
            array_ordinals.append(ordinal)
    return tuple(scalar_ordinals), tuple(array_ordinals)


def _detect_batch_uuid_ordinals(parameters: Any) -> "tuple[tuple[int, ...], tuple[int, ...]]":
    if not isinstance(parameters, (list, tuple)) or not parameters:
        return (), ()
    first_row = parameters[0]
    if not isinstance(first_row, (list, tuple)):
        return (), ()
    expected_size = len(first_row)
    for row in parameters:
        if not isinstance(row, (list, tuple)) or len(row) != expected_size:
            return (), ()
    scalar_ordinals: list[int] = []
    array_ordinals: list[int] = []
    for ordinal in range(1, expected_size + 1):
        values = [row[ordinal - 1] for row in parameters]
        if any(isinstance(value, _UUID_TYPES) for value in values):
            scalar_ordinals.append(ordinal)
        elif any(isinstance(value, (list, tuple)) and _sequence_holds_uuid(value) for value in values):
            array_ordinals.append(ordinal)
    return tuple(scalar_ordinals), tuple(array_ordinals)


def _uuid_binding_error(ordinal: int, value: Any, row_number: int, element_index: "int | None" = None) -> str:
    """Build the incompatible-value message for a UUID parameter ordinal."""
    location = "" if element_index is None else f" at element {element_index}"
    return (
        f"ADBC PostgreSQL UUID parameter ordinal {ordinal} has incompatible "
        f"{type(value).__name__} value{location} in batch row {row_number}; expected a UUID object, "
        "parseable UUID string, or None."
    )


def _convert_uuid_value(value: Any, ordinal: int, row_number: int, element_index: "int | None" = None) -> Any:
    """Normalize one UUID-bound value to its canonical string form."""
    if value is None:
        return None
    if isinstance(value, _UUID_TYPES):
        return str(value)
    if not isinstance(value, str):
        raise SQLSpecError(_uuid_binding_error(ordinal, value, row_number, element_index))
    try:
        return str(uuid_from_string(value))
    except (TypeError, ValueError) as exc:
        raise with_cause(SQLSpecError(_uuid_binding_error(ordinal, value, row_number, element_index)), exc) from exc


def _null_array_element_error(ordinal: int, row_number: int, element_index: int) -> str:
    """Build the null-array-element message for a UUID array parameter ordinal."""
    return (
        f"ADBC PostgreSQL UUID parameter ordinal {ordinal} has a null value at element {element_index} "
        f"in batch row {row_number}; the PostgreSQL ADBC driver encodes null array elements as empty "
        "strings, which PostgreSQL rejects for UUID[]. Remove the null element or bind the array as text."
    )


def _convert_uuid_sequence(values: Any, ordinal: int, row_number: int) -> "list[Any]":
    """Normalize every element of a UUID array parameter."""
    converted: list[Any] = []
    for element_index, value in enumerate(values, 1):
        if value is None:
            raise SQLSpecError(_null_array_element_error(ordinal, row_number, element_index))
        converted.append(_convert_uuid_value(value, ordinal, row_number, element_index))
    return converted


def _convert_uuid_row(
    row: Any, scalar_ordinals: "tuple[int, ...]", array_ordinals: "tuple[int, ...]", row_number: int
) -> Any:
    converted = list(row)
    for ordinal in scalar_ordinals:
        converted[ordinal - 1] = _convert_uuid_value(converted[ordinal - 1], ordinal, row_number)
    for ordinal in array_ordinals:
        value = converted[ordinal - 1]
        if value is None:
            continue
        if not isinstance(value, (list, tuple)):
            raise SQLSpecError(_uuid_binding_error(ordinal, value, row_number))
        converted[ordinal - 1] = _convert_uuid_sequence(value, ordinal, row_number)
    return tuple(converted) if isinstance(row, tuple) else converted


def _create_adbc_error(error: Any, error_class: type[SQLSpecError], description: str) -> SQLSpecError:
    """Create an ADBC error instance without raising it."""
    msg = f"ADBC {description}: {redact_connection_secrets(str(error))}"
    exc = error_class(msg)
    exc.__cause__ = error
    return exc


def _get_sqlstate_description(sqlstate: str) -> str:
    """Get a human-readable description for a SQLSTATE code class."""
    class_code = sqlstate[:_SQLSTATE_CLASS_CODE_LEN] if len(sqlstate) >= _SQLSTATE_CLASS_CODE_LEN else sqlstate
    return _SQLSTATE_DESCRIPTIONS.get(class_code, "database error")


def _map_oracle_exception(error: Any, raw_message: str) -> "SQLSpecError | None":
    match = _ORA_CODE_PATTERN.search(raw_message)
    if match is None:
        return None
    code = int(match.group(1))
    if code in _ORA_ERROR_CODE_MAP:
        exc_cls, desc = _ORA_ERROR_CODE_MAP[code]
        return _create_adbc_error(error, exc_cls, desc)
    if _ORA_INTEGRITY_START <= code < _ORA_INTEGRITY_END:
        return _create_adbc_error(error, IntegrityError, "integrity constraint violation")
    if _ORA_PARSING_START <= code < _ORA_PARSING_END:
        return _create_adbc_error(error, SQLParsingError, "SQL parsing error")
    return None


def _extract_db2_sqlcode(error: Any, raw_message: str, has_db2_marker: bool) -> "int | None":
    match = _DB2_SQLCODE_PATTERN.search(raw_message)
    if match is not None:
        return abs(int(match.group(1)))
    vendor_code = getattr(error, "vendor_code", None)
    if isinstance(vendor_code, int) and (vendor_code < 0 or has_db2_marker):
        return abs(vendor_code)
    return None


def _map_db2_exception(
    error: Any, raw_message: str, lowered_message: str, explicit_sqlstate: "str | None"
) -> "SQLSpecError | None":
    sqlstate = explicit_sqlstate
    if sqlstate is None:
        state_matches = _DB2_SQLSTATE_PATTERN.findall(raw_message)
        if state_matches:
            sqlstate = str(state_matches[-1]).upper()

    has_db2_marker = (
        "db2" in lowered_message
        or "sqlstate=" in lowered_message
        or "reason code" in lowered_message
        or _DB2_SQLCODE_PATTERN.search(raw_message) is not None
    )
    sqlcode = _extract_db2_sqlcode(error, raw_message, has_db2_marker)
    if not has_db2_marker and sqlcode is None and sqlstate not in {"57033", "42704"}:
        return None

    if sqlstate in _DB2_ROLLBACK_SQLSTATES or (sqlcode is not None and sqlcode in _DB2_ROLLBACK_SQLCODES):
        reason_match = _DB2_REASON_CODE_PATTERN.search(raw_message)
        if reason_match is not None and int(reason_match.group(1)) == _DB2_LOCK_TIMEOUT_REASON_CODE:
            return _create_adbc_error(error, QueryTimeoutError, "lock timeout")
        if sqlstate == "57033" or (sqlcode is not None and sqlcode in _DB2_ROLLBACK_SQLCODES) or has_db2_marker:
            return _create_adbc_error(error, DeadlockError, "deadlock detected")

    if sqlstate == "42704" or sqlcode == _DB2_UNDEFINED_OBJECT_CODE:
        return _create_adbc_error(error, SQLParsingError, "undefined object")
    if sqlstate == "42501" or (sqlcode is not None and sqlcode in {551, 552}):
        return _create_adbc_error(error, PermissionDeniedError, "permission denied")

    if sqlcode is not None and sqlcode in _DB2_SQLCODE_MAP:
        exc_cls, desc = _DB2_SQLCODE_MAP[sqlcode]
        return _create_adbc_error(error, exc_cls, desc)
    return None


def _map_mssql_exception(error: Any, raw_message: str, lowered_message: str) -> "SQLSpecError | None":
    has_mssql_marker = any(marker in lowered_message for marker in ("mssql", "sql server", "sqlserver", "tds:", "msg "))
    code: int | None = None
    vendor_code = getattr(error, "vendor_code", None)
    if isinstance(vendor_code, int) and vendor_code > 0 and has_mssql_marker:
        code = vendor_code
    else:
        msg_match = _MSSQL_MSG_NUMBER_PATTERN.search(raw_message)
        if msg_match is not None and has_mssql_marker:
            code = int(msg_match.group(1))

    if code is None:
        return None
    if code == _MSSQL_CONSTRAINT_ERROR_CODE:
        if "check constraint" in lowered_message:
            return _create_adbc_error(error, CheckViolationError, "check constraint violation")
        return _create_adbc_error(error, ForeignKeyViolationError, "foreign key constraint violation")
    if code in _MSSQL_ERROR_CODE_MAP:
        exc_cls, desc = _MSSQL_ERROR_CODE_MAP[code]
        return _create_adbc_error(error, exc_cls, desc)
    return None


def _map_enterprise_exception(
    error: Any, raw_message: str, lowered_message: str, sqlstate: "str | None", *, assume_teradata: bool = False
) -> "SQLSpecError | None":
    if oracle_mapped := _map_oracle_exception(error, raw_message):
        return oracle_mapped
    if db2_mapped := _map_db2_exception(error, raw_message, lowered_message, sqlstate):
        return db2_mapped
    if snowflake_mapped := _map_snowflake_exception(error, raw_message):
        return snowflake_mapped
    if teradata_mapped := _map_teradata_exception(
        error, raw_message, lowered_message, sqlstate, assume_teradata=assume_teradata
    ):
        return teradata_mapped
    return _map_mssql_exception(error, raw_message, lowered_message)


def _map_sqlstate_exception(error: Any, sqlstate: str) -> SQLSpecError:
    if sqlstate == "25006":
        return _create_adbc_error(error, ReadOnlyTransactionError, "read-only transaction")
    if sqlstate == "23505":
        return _create_adbc_error(error, UniqueViolationError, "unique constraint violation")
    if sqlstate == "23503":
        return _create_adbc_error(error, ForeignKeyViolationError, "foreign key constraint violation")
    if sqlstate == "23502":
        return _create_adbc_error(error, NotNullViolationError, "not-null constraint violation")
    if sqlstate == "23514":
        return _create_adbc_error(error, CheckViolationError, "check constraint violation")

    if sqlstate == "40P01":
        return _create_adbc_error(error, DeadlockError, "deadlock detected")
    if sqlstate == "40001":
        return _create_adbc_error(error, SerializationConflictError, "serialization failure")

    if sqlstate == "57014":
        termination_class = _classify_timeout_or_cancellation(str(error)) or OperationalError
        return _create_adbc_error(error, termination_class, "query terminated")

    if sqlstate == "42501":
        return _create_adbc_error(error, PermissionDeniedError, "insufficient privilege")
    if sqlstate == "28000":
        return _create_adbc_error(error, PermissionDeniedError, "invalid authorization")

    exc_class = map_sqlstate_to_exception(sqlstate)
    if exc_class is not None and exc_class is not SQLSpecError:
        description = _get_sqlstate_description(sqlstate)
        return _create_adbc_error(error, exc_class, description)

    return _create_adbc_error(error, SQLSpecError, "database error")


def _validate_strict_parameter_value(value: Any) -> None:
    if isinstance(value, (list, tuple)):
        for item in value:
            _validate_strict_parameter_value(item)
        return
    if isinstance(value, dict):
        for item in value.values():
            _validate_strict_parameter_value(item)
        return
    if not isinstance(value, _STRICT_COERCION_ALLOWED_TYPES):
        msg = f"Unsupported parameter type for strict_type_coercion: {type(value).__name__}"
        raise SQLSpecError(msg)


def _transform_duckdb_copy_parameters(
    expression: Any, parameters: Any, _parameter_profile: Any = None, is_many: bool = False
) -> "tuple[Any, Any]":
    """Inline bound file-target placeholders in DuckDB ``COPY ... TO/FROM`` statements."""
    if is_many or not isinstance(expression, exp.Copy) or not isinstance(parameters, (list, tuple)) or not parameters:
        return expression, parameters

    files = expression.args.get("files")
    if not isinstance(files, list) or not files:
        return expression, parameters

    this_node = expression.this
    prefix_count = (
        len(list(this_node.find_all(exp.Placeholder, exp.Parameter))) if isinstance(this_node, exp.Expression) else 0
    )

    inlined_indices: set[int] = set()
    new_files: list[Any] = list(files)
    file_qmark_offset = 0
    for idx, file_expr in enumerate(new_files):
        placeholder_node: exp.Expression | None = None
        if isinstance(file_expr, (exp.Placeholder, exp.Parameter)):
            placeholder_node = file_expr
        elif isinstance(file_expr, exp.Table) and isinstance(file_expr.this, (exp.Placeholder, exp.Parameter)):
            placeholder_node = file_expr.this

        if placeholder_node is None:
            continue

        param_idx: int | None = None
        if isinstance(placeholder_node, exp.Parameter):
            ordinal = _parameter_ordinal(placeholder_node)
            if ordinal is not None:
                param_idx = ordinal - 1
        elif isinstance(placeholder_node, exp.Placeholder):
            raw_val = placeholder_node.this
            if raw_val is not None and str(raw_val).lstrip("$").isdigit():
                param_idx = int(str(raw_val).lstrip("$")) - 1

        if param_idx is None:
            param_idx = prefix_count + file_qmark_offset
            file_qmark_offset += 1

        if 0 <= param_idx < len(parameters):
            new_files[idx] = exp.Literal.string(str(parameters[param_idx]))
            inlined_indices.add(param_idx)

    if not inlined_indices:
        return expression, parameters

    transformed_copy = expression.copy()
    transformed_copy.set("files", new_files)
    remaining = [val for idx, val in enumerate(parameters) if idx not in inlined_indices]
    if not remaining:
        return transformed_copy, []
    return transformed_copy, tuple(remaining) if isinstance(parameters, tuple) else remaining


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _AdbcDeclaredJsonCoercer:
    """Serialize non-string values declared as JSON or JSONB for ADBC."""

    __slots__ = ("_serializer",)

    def __init__(self, serializer: "Callable[[Any], str]") -> None:
        self._serializer = serializer

    def __call__(self, value: Any, declared_type: str) -> Any:
        _ = declared_type
        return self._serializer(value)

    def __eq__(self, other: object) -> bool:
        if type(other) is not _AdbcDeclaredJsonCoercer:
            return NotImplemented
        return self._serializer == other._serializer

    def __hash__(self) -> int:
        return hash((_AdbcDeclaredJsonCoercer, hash_callable(self._serializer)))

    def __reduce__(self) -> "tuple[Any, ...]":
        return (_AdbcDeclaredJsonCoercer, (self._serializer,))


def _apply_adbc_json_serializer(
    statement_config: "StatementConfig", json_serializer: "Callable[[Any], str]"
) -> "StatementConfig":
    """Apply a JSON serializer to statement config while preserving list/tuple converters.

    Args:
        statement_config: Base statement configuration to update.
        json_serializer: JSON serializer function.

    Returns:
        Updated statement configuration.
    """
    parameter_config = statement_config.parameter_config
    declared_coercer = _AdbcDeclaredJsonCoercer(json_serializer)
    previous_dict_converter = parameter_config.type_coercion_map.get(dict)
    previous_list_converter = parameter_config.type_coercion_map.get(list)
    previous_tuple_converter = parameter_config.type_coercion_map.get(tuple)
    effective_tuple_converter = (
        _identity
        if previous_tuple_converter is _convert_array_for_postgres_adbc
        and is_postgres_dialect(str(statement_config.dialect or ""))
        else previous_tuple_converter
    )
    if (
        parameter_config.json_serializer == json_serializer
        and parameter_config.declared_json_coercer == declared_coercer
        and previous_dict_converter == json_serializer
        and previous_list_converter is not None
        and effective_tuple_converter is not None
        and previous_tuple_converter == effective_tuple_converter
    ):
        return statement_config

    updated_parameter_config = parameter_config.with_json_serializers(json_serializer)
    updated_map = dict(updated_parameter_config.type_coercion_map)

    if previous_list_converter is not None:
        updated_map[list] = (
            json_serializer
            if str(statement_config.dialect or "").lower() == "sqlite" and previous_list_converter is to_json
            else previous_list_converter
        )
    if effective_tuple_converter is not None:
        updated_map[tuple] = effective_tuple_converter

    return statement_config.replace(
        parameter_config=updated_parameter_config.replace(
            type_coercion_map=updated_map, declared_json_coercer=declared_coercer
        )
    )


def _prepare_parameter_sequence_with_casts(
    parameters: "list[Any] | tuple[Any, ...]",
    parameter_casts: "dict[int, str]",
    type_map: "dict[type, Callable[[Any], Any]]",
    dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None",
    converter: "ADBCOutputConverter | None",
    json_encoder: "Callable[[Any], str]",
    *,
    dialect: str = "",
) -> "list[Any] | tuple[Any, ...]":
    result: list[Any] = []
    dispatcher_resolved = dispatcher is not None or not type_map
    for idx, param in enumerate(parameters, start=1):
        param_type = type(param)
        if param_type is TypedParameter:
            param = param.value
            param_type = type(param)
        raw_cast = parameter_casts.get(idx)
        if raw_cast is not None and (raw_cast in _JSON_CAST_TYPES or raw_cast.upper() in _JSON_CAST_TYPES):
            if (
                param_type is dict
                or param_type is list
                or param_type is tuple
                or isinstance(param, (dict, list, tuple))
            ):
                result.append(json_encoder(param))
            else:
                result.append(param)
        elif param_type is dict or isinstance(param, dict):
            if converter is None:
                converter = get_adbc_type_converter(dialect)
            result.append(converter.convert_dict(param, json_serializer=json_encoder))
        else:
            coercer: Callable[[Any], Any] | None = None
            if type_map:
                coercer = type_map.get(param_type)
                if coercer is None:
                    if not dispatcher_resolved:
                        fallbacks = type_coercion_fallbacks(type_map)
                        dispatcher = type_coercion_dispatcher(fallbacks) if fallbacks else None
                        dispatcher_resolved = True
                    if dispatcher is not None:
                        coercer = dispatcher.get(param)
            if coercer is not None and coercer is not _identity and coercer is not _convert_array_for_postgres_adbc:
                param = coercer(param)
            elif param_type is list or param_type is tuple or isinstance(param, (list, tuple)):
                if converter is None:
                    converter = get_adbc_type_converter(dialect)
                param = converter.convert_sequence(param, json_serializer=json_encoder)
            result.append(param)
    return tuple(result) if isinstance(parameters, tuple) else result


def _resolve_gizmosql_driver_connect() -> str:
    """Return the preferred GizmoSQL connect path based on installed packages."""
    if import_optional("adbc_driver_gizmosql") is not None:
        return _GIZMOSQL_NATIVE_CONNECT
    return _FLIGHTSQL_CONNECT


def _resolve_mssql_driver_connect() -> str:
    """Return the preferred SQL Server connect path based on installed packages."""
    if import_optional("adbc_driver_mssql") is not None:
        return _MSSQL_NATIVE_CONNECT
    return _DRIVER_MANAGER_CONNECT


def _resolve_flightsql_db_kwargs_keys() -> "tuple[str, str]":
    database_options = import_optional_attr("adbc_driver_flightsql", "DatabaseOptions")
    if database_options is None:
        return _FLIGHTSQL_TLS_SKIP_VERIFY_KEY, _FLIGHTSQL_AUTHORIZATION_HEADER_KEY
    return (database_options.TLS_SKIP_VERIFY.value, database_options.AUTHORIZATION_HEADER.value)


def _split_extra_and_explicit_db_kwargs(
    config: "dict[str, Any]", *, backend: str
) -> "tuple[dict[str, Any], dict[str, Any]]":
    """Return validated ``(base_from_extra, explicit_db_kwargs)`` dictionaries without mutating inputs."""
    db_kwargs = config.pop("db_kwargs", None)
    explicit_db_kwargs: dict[str, Any] = (
        {k: v for k, v in db_kwargs.items() if v is not None}
        if type(db_kwargs) is dict or isinstance(db_kwargs, Mapping)
        else {}
    )
    extra = config.pop("extra", None)
    base: dict[str, Any] = {}
    if extra is not None:
        if type(extra) is not dict and not isinstance(extra, Mapping):
            msg = f"{backend} extra must be a mapping."
            raise ImproperConfigurationError(msg)
        for key, value in extra.items():
            if value is not None:
                base[str(key)] = value
    return base, explicit_db_kwargs


def _lift_flightsql_common_options(
    config: "dict[str, Any]",
    db_kwargs_dict: "dict[str, Any]",
    authorization_header_key: str,
    *,
    force_authorization_header: bool = False,
) -> "str | None":
    forced_auth_header: str | None = None
    if "authorization_header" in config:
        auth_header = config.pop("authorization_header")
        if auth_header is not None:
            auth_header_text = str(auth_header)
            if "\x00" in auth_header_text or "\r" in auth_header_text or "\n" in auth_header_text:
                msg = "FlightSQL authorization_header contains disallowed control characters."
                raise ImproperConfigurationError(msg)
            if force_authorization_header:
                forced_auth_header = auth_header_text
            db_kwargs_dict[authorization_header_key] = auth_header_text

    for field, option_key in _FLIGHTSQL_STRING_OPTIONS:
        if field in config:
            value = config.pop(field)
            if value is not None:
                db_kwargs_dict[option_key] = str(value)

    if "with_cookie_middleware" in config:
        val = config.pop("with_cookie_middleware")
        if val is not None:
            db_kwargs_dict[_FLIGHTSQL_WITH_COOKIE_MIDDLEWARE_KEY] = (
                str(val).lower() if isinstance(val, bool) else str(val)
            )

    if "headers" in config:
        headers = config.pop("headers")
        if headers is not None:
            if type(headers) is not dict and not isinstance(headers, Mapping):
                msg = "FlightSQL headers must be a mapping."
                raise ImproperConfigurationError(msg)
            for hdr_key, hdr_val in headers.items():
                if (
                    not isinstance(hdr_key, str)
                    or "\x00" in hdr_key
                    or "\r" in hdr_key
                    or "\n" in hdr_key
                    or _FLIGHTSQL_HEADER_KEY_PATTERN.fullmatch(hdr_key) is None
                ):
                    msg = f"Invalid FlightSQL header key: {hdr_key!r}."
                    raise ImproperConfigurationError(msg)
                hdr_val_text = str(hdr_val)
                if "\x00" in hdr_val_text or "\r" in hdr_val_text or "\n" in hdr_val_text:
                    msg = f"FlightSQL header {hdr_key!r} contains disallowed control characters."
                    raise ImproperConfigurationError(msg)
                db_kwargs_dict[f"{_FLIGHTSQL_RPC_CALL_HEADER_PREFIX}{hdr_key}"] = hdr_val_text
    return forced_auth_header


def _get_adbc_driver_info(connection: Any) -> "dict[Any, Any]":
    """Return per-connection ADBC driver metadata without class-level cache bleed."""
    conn_type: Any = type(connection)
    if "_get_info_cache" in conn_type.__dict__:
        conn_dict = getattr(connection, "__dict__", None)
        if isinstance(conn_dict, dict):
            cached = conn_dict.get("_get_info_cache")
            if isinstance(cached, dict):
                return cached
            for base_cls in conn_type.__mro__[1:]:
                base_method = base_cls.__dict__.get("adbc_get_info")
                if callable(base_method):
                    info = cast("dict[Any, Any]", base_method(connection))
                    conn_dict["_get_info_cache"] = info
                    return info
    return cast("dict[Any, Any]", connection.adbc_get_info())


def _lift_native_gizmosql_db_kwargs(config: "dict[str, Any]", *, force_authorization_header: bool = False) -> None:
    db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="GizmoSQL")
    _tls_skip_verify_key, authorization_header_key = _resolve_flightsql_db_kwargs_keys()
    forced_auth_header = _lift_flightsql_common_options(
        config, db_kwargs_dict, authorization_header_key, force_authorization_header=force_authorization_header
    )
    db_kwargs_dict.update(explicit_db_kwargs)
    if forced_auth_header is not None:
        db_kwargs_dict[authorization_header_key] = forced_auth_header
    config.pop("gizmosql_backend", None)
    for key in _GIZMOSQL_NULLABLE_TOP_LEVEL_KEYS:
        if key in config and config[key] is None:
            config.pop(key)
    config.setdefault("autocommit", False)
    if db_kwargs_dict:
        config["db_kwargs"] = db_kwargs_dict


def _lift_flightsql_db_kwargs(config: "dict[str, Any]", *, force_authorization_header: bool = False) -> None:
    db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="FlightSQL")
    tls_skip_verify_key, authorization_header_key = _resolve_flightsql_db_kwargs_keys()

    for field in _FLIGHTSQL_DB_KWARGS_FIELDS:
        if field in config:
            value = config.pop(field)
            if value is not None:
                db_kwargs_dict[field] = value

    if "auth_type" in config:
        auth_type = config.pop("auth_type")
        if auth_type is not None:
            msg = (
                "ADBC FlightSQL does not support 'auth_type'; "
                "install 'adbc-driver-gizmosql' for GizmoSQL external authentication."
            )
            raise ImproperConfigurationError(msg)

    if "tls_skip_verify" in config:
        tls_skip_verify = config.pop("tls_skip_verify")
        if tls_skip_verify is not None:
            if isinstance(tls_skip_verify, bool):
                tls_skip_verify = str(tls_skip_verify).lower()
            db_kwargs_dict[tls_skip_verify_key] = tls_skip_verify

    forced_auth_header = _lift_flightsql_common_options(
        config, db_kwargs_dict, authorization_header_key, force_authorization_header=force_authorization_header
    )
    db_kwargs_dict.update(explicit_db_kwargs)
    if forced_auth_header is not None:
        db_kwargs_dict[authorization_header_key] = forced_auth_header

    config.pop("gizmosql_backend", None)
    if db_kwargs_dict:
        config["db_kwargs"] = db_kwargs_dict


_SNOWFLAKE_AUTH_TYPES: Final[dict[str, str]] = {
    "snowflake": "auth_snowflake",
    "jwt": "auth_jwt",
    "keypair": "auth_jwt",
    "key_pair": "auth_jwt",
    "pat": "auth_pat",
    "programmatic_access_token": "auth_pat",
    "oauth": "auth_oauth",
    "workload_identity": "auth_wif",
    "wif": "auth_wif",
    "externalbrowser": "auth_ext_browser",
    "ext_browser": "auth_ext_browser",
    "okta": "auth_okta",
    "mfa": "auth_mfa",
}
_SNOWFLAKE_OPTIONS: Final[dict[str, str]] = {
    "account": "adbc.snowflake.sql.account",
    "warehouse": "adbc.snowflake.sql.warehouse",
    "database": "adbc.snowflake.sql.db",
    "schema": "adbc.snowflake.sql.schema",
    "role": "adbc.snowflake.sql.role",
    "region": "adbc.snowflake.sql.region",
    "host": "adbc.snowflake.sql.uri.host",
    "port": "adbc.snowflake.sql.uri.port",
    "protocol": "adbc.snowflake.sql.uri.protocol",
    "application": "adbc.snowflake.sql.client_option.app_name",
    "username": "username",
    "password": "password",
    "token": "adbc.snowflake.sql.client_option.auth_token",
    "okta_url": "adbc.snowflake.sql.client_option.okta_url",
    "workload_identity_provider": "adbc.snowflake.sql.client_option.identity_provider",
    "identity_provider": "adbc.snowflake.sql.client_option.identity_provider",
    "jwt_private_key": "adbc.snowflake.sql.client_option.jwt_private_key",
    "jwt_private_key_pkcs8_value": "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value",
    "jwt_private_key_pkcs8_password": "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password",
}
_SNOWFLAKE_BOOLEAN_OPTIONS: Final[tuple[str, ...]] = (
    "keep_session_alive",
    "ocsp_fail_open_mode",
    "tls_skip_verify",
    "use_high_precision",
)
_SNOWFLAKE_DURATION_OPTIONS: Final[tuple[tuple[str, str], ...]] = (
    ("connection_timeout", "login_timeout"),
    ("login_timeout", "login_timeout"),
    ("query_timeout", "request_timeout"),
    ("request_timeout", "request_timeout"),
    ("client_timeout", "client_timeout"),
    ("jwt_expire_timeout", "jwt_expire_timeout"),
)
_GO_DURATION_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A(?:\d+(?:\.\d+)?(?:ns|us|\u00b5s|ms|s|m|h))+\Z")
_NUMERIC_DURATION_PATTERN: Final[re.Pattern[str]] = re.compile(r"\d+(?:\.\d+)?")
_SNOWFLAKE_ERROR_MARKER: Final = "[snowflake]"
_SNOWFLAKE_ERROR_PATTERN: Final[re.Pattern[str]] = re.compile(r"\b(\d{6})(?:\s*\([0-9A-Z]{5}\))?\s*:")
_SNOWFLAKE_ERROR_CODES: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "002003": (NotFoundError, "object does not exist"),
    "000604": (QueryTimeoutError, "query timeout or canceled"),
    "000606": (OperationalError, "no active warehouse selected"),
    "250001": (DatabaseConnectionError, "authentication or connection failure"),
}


def _normalize_snowflake_auth_type(value: Any) -> str:
    """Resolve a Snowflake authentication shorthand or canonical option value."""
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in _SNOWFLAKE_AUTH_TYPES:
            return _SNOWFLAKE_AUTH_TYPES[lowered]
        if lowered in _SNOWFLAKE_AUTH_TYPES.values():
            return lowered
    msg = "Unsupported Snowflake authentication type."
    raise ImproperConfigurationError(msg)


def _snowflake_option_text(value: Any) -> str:
    """Render a database option without Python boolean spellings."""
    return ("true" if value else "false") if isinstance(value, bool) else str(value)


def _format_go_duration(value: Any, *, field_name: str) -> str:
    """Format a nonnegative seconds value as a Go duration."""
    if isinstance(value, str):
        text_value = value.strip()
        if _GO_DURATION_PATTERN.fullmatch(text_value):
            return text_value
        if _NUMERIC_DURATION_PATTERN.fullmatch(text_value):
            value = float(text_value)
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0:
        seconds = float(value)
        if seconds.is_integer():
            return f"{int(seconds)}s"
        milliseconds = seconds * 1000
        if math.isclose(milliseconds, round(milliseconds), rel_tol=0, abs_tol=1e-6):
            return f"{round(milliseconds)}ms"
        return f"{round(seconds * 1_000_000_000)}ns"
    msg = f"Snowflake {field_name} must be a finite nonnegative duration."
    raise ImproperConfigurationError(msg)


def _normalize_snowflake_private_key(value: Any, passphrase: Any, options: dict[str, Any]) -> None:
    """Normalize file, PEM, DER, and private key objects for Snowflake JWT authentication."""
    if passphrase is not None and not isinstance(passphrase, (str, bytes)):
        msg = "Snowflake private_key_passphrase must be str or bytes."
        raise ImproperConfigurationError(msg)
    password = passphrase.encode() if isinstance(passphrase, str) else passphrase
    password_text = passphrase.decode() if isinstance(passphrase, bytes) else passphrase
    prefix = "adbc.snowflake.sql.client_option."
    if isinstance(value, (str, Path)) and not (isinstance(value, str) and value.lstrip().startswith("-----BEGIN")):
        if password is None:
            options.setdefault(prefix + "jwt_private_key", str(value))
            return
        try:
            value = Path(value).read_bytes()
        except OSError as read_err:
            msg = "Cannot read Snowflake private key file."
            file_config_err = ImproperConfigurationError(msg)
            file_config_err.__cause__ = read_err
            raise file_config_err from read_err
    if isinstance(value, (bytearray, memoryview)):
        value = bytes(value)
    if isinstance(value, bytes) and value.lstrip().startswith(b"-----BEGIN"):
        value = value.decode()
    if isinstance(value, str):
        options.setdefault(prefix + "jwt_private_key_pkcs8_value", value)
    else:
        serialization = import_optional("cryptography.hazmat.primitives.serialization")
        if serialization is None:
            msg_0 = "cryptography"
            raise MissingDependencyError(msg_0)
        try:
            key = serialization.load_der_private_key(value, password=password) if isinstance(value, bytes) else value
            if not callable(getattr(key, "private_bytes", None)):
                msg = "Snowflake private_key must be a key object, PEM text, DER bytes, or file path."
                raise ImproperConfigurationError(msg)
            encryption = serialization.BestAvailableEncryption(password) if password else serialization.NoEncryption()
            pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, encryption)
        except (TypeError, ValueError) as decode_err:
            msg = "Cannot decode Snowflake private key."
            decode_config_err = ImproperConfigurationError(msg)
            decode_config_err.__cause__ = decode_err
            raise decode_config_err from decode_err
        options.setdefault(prefix + "jwt_private_key_pkcs8_value", pem.decode())
    if password_text is not None:
        options.setdefault(prefix + "jwt_private_key_pkcs8_password", password_text)


def _apply_snowflake_auth_token_provider(config: dict[str, Any], token: str) -> None:
    """Refresh a password or bearer token according to the effective auth mode."""
    nested = config.get("db_kwargs")
    options = dict(nested) if (type(nested) is dict or isinstance(nested, Mapping)) else {}
    raw_auth = options.get("adbc.snowflake.sql.auth_type", config.get("auth_type"))
    auth = _normalize_snowflake_auth_type(raw_auth) if raw_auth is not None else None
    token_mode = auth in {"auth_oauth", "auth_pat", "auth_wif"} or (
        auth is None
        and (
            "token" in config
            or "adbc.snowflake.sql.client_option.auth_token" in options
            or (
                not config.get("username")
                and not options.get("username")
                and not config.get("password")
                and not options.get("password")
            )
        )
    )
    if token_mode:
        options["adbc.snowflake.sql.client_option.auth_token"] = token
        options.setdefault("adbc.snowflake.sql.auth_type", auth or "auth_oauth")
        config.pop("token", None)
    else:
        options["password"] = token
        config.pop("password", None)
    config["db_kwargs"] = options


def _lift_snowflake_db_kwargs(config: dict[str, Any]) -> None:
    """Lift Snowflake connection fields with ``db_kwargs > top-level > session_parameters > extra`` precedence."""
    options, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="Snowflake")
    session_parameters = config.pop("session_parameters", None)
    if type(session_parameters) is dict or isinstance(session_parameters, Mapping):
        for key, value in session_parameters.items():
            if value is not None:
                options[str(key)] = value
    query_tag = config.pop("query_tag", None)
    if query_tag is not None:
        options["QUERY_TAG"] = query_tag
    for field, option in _SNOWFLAKE_OPTIONS.items():
        if field in config:
            value = config.pop(field)
            if value is not None:
                options[option] = value
    for field in _SNOWFLAKE_BOOLEAN_OPTIONS:
        if field in config:
            value = config.pop(field)
            if value is None:
                continue
            if not isinstance(value, bool) and not (isinstance(value, str) and value.lower() in {"true", "false"}):
                msg = f"Snowflake {field} must be a boolean."
                raise ImproperConfigurationError(msg)
            options["adbc.snowflake.sql.client_option." + field] = _snowflake_option_text(value).lower()
    for field, option in _SNOWFLAKE_DURATION_OPTIONS:
        if field in config:
            value = config.pop(field)
            if value is not None:
                options["adbc.snowflake.sql.client_option." + option] = _format_go_duration(value, field_name=field)
    auth = config.pop("auth_type", None)
    if auth is not None:
        options["adbc.snowflake.sql.auth_type"] = _normalize_snowflake_auth_type(auth)
    private_key = config.pop("private_key", None)
    passphrase = config.pop("private_key_passphrase", None)
    if private_key is not None:
        _normalize_snowflake_private_key(private_key, passphrase, options)
    if private_key is not None or any("jwt_private_key" in key for key in options):
        options.setdefault("adbc.snowflake.sql.auth_type", "auth_jwt")
    if "uri" in config:
        uri_val = config.pop("uri")
        if uri_val is not None:
            options["uri"] = uri_val
    options.update(explicit_db_kwargs)
    if "adbc.snowflake.sql.auth_type" in options:
        options["adbc.snowflake.sql.auth_type"] = _normalize_snowflake_auth_type(
            options["adbc.snowflake.sql.auth_type"]
        )
    if any("jwt_private_key" in key for key in options):
        options.setdefault("adbc.snowflake.sql.auth_type", "auth_jwt")
    uri = options.get("uri")
    if isinstance(uri, str) and uri.lower().startswith("snowflake://"):
        options["uri"] = uri[len("snowflake://") :]
    config["db_kwargs"] = {key: _snowflake_option_text(value) for key, value in options.items() if value is not None}


def _map_snowflake_exception(error: Any, message: str) -> SQLSpecError | None:
    """Map diagnostics carrying the Snowflake driver marker before generic SQLSTATE fallbacks."""
    if _SNOWFLAKE_ERROR_MARKER not in message.lower():
        return None
    match = _SNOWFLAKE_ERROR_PATTERN.search(message)
    code = match.group(1) if match else None
    vendor_code = getattr(error, "vendor_code", None)
    if code is None and isinstance(vendor_code, int) and not isinstance(vendor_code, bool) and vendor_code > 0:
        code = f"{vendor_code:06d}"
    if code is not None and code in _SNOWFLAKE_ERROR_CODES:
        exc_type, description = _SNOWFLAKE_ERROR_CODES[code]
        return _create_adbc_error(error, exc_type, description)
    return None


def _parse_adbc_port(value: Any, *, backend: str) -> int:
    if isinstance(value, bool):
        msg = f"{backend} port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if isinstance(value, int):
        parsed = value
    elif isinstance(value, str) and value.isascii() and value.isdigit():
        parsed = int(value)
    else:
        msg = f"{backend} port must be an integer between 1 and 65535."
        raise ImproperConfigurationError(msg)
    if not 1 <= parsed <= _MAX_TCP_PORT:
        msg = f"{backend} port must be an integer between 1 and 65535, got {parsed}."
        raise ImproperConfigurationError(msg)
    return parsed


def _parse_adbc_positive_int(value: Any, *, field_name: str, backend: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        msg = f"{backend} {field_name} must be a positive integer."
        raise ImproperConfigurationError(msg)
    return value


def _parse_adbc_timeout(value: Any, *, field_name: str, backend: str) -> float:
    if isinstance(value, bool):
        msg = f"{backend} {field_name} must be a finite nonnegative number."
        raise ImproperConfigurationError(msg)
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        msg = f"{backend} {field_name} must be a finite nonnegative number."
        raise with_cause(ImproperConfigurationError(msg), exc) from exc
    if not math.isfinite(parsed) or parsed < 0:
        msg = f"{backend} {field_name} must be a finite nonnegative number."
        raise ImproperConfigurationError(msg)
    return parsed


def _parse_adbc_bool_text(value: Any, *, field_name: str, backend: str) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "false"}:
            return lowered
    msg = f"{backend} {field_name} must be a boolean."
    raise ImproperConfigurationError(msg)


def _map_ssl_mode(value: Any, *, backend: str) -> "tuple[str, str | None]":
    if not isinstance(value, str):
        msg = f"Unsupported {backend} ssl_mode."
        raise ImproperConfigurationError(msg)
    lowered = value.strip().lower()
    mapping = _SSL_MODE_TLS_SETTINGS.get(lowered)
    if mapping is None:
        msg = f"Unsupported {backend} ssl_mode: {value!r}."
        raise ImproperConfigurationError(msg)
    return mapping


def _lift_postgres_db_kwargs(config: "dict[str, Any]") -> None:
    db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="PostgreSQL")
    db_kwargs_dict.update(explicit_db_kwargs)
    host = config.pop("host", None)
    port = config.pop("port", None)
    db_alias = config.pop("db", None)
    database = config.pop("database", None)
    if database is None and db_alias is not None:
        database = db_alias
    user_alias = config.pop("user", None)
    username = config.pop("username", None)
    if username is None and user_alias is not None:
        username = user_alias
    password = config.pop("password", None)
    ssl_params: dict[str, str] = {}
    for field, query_key in _POSTGRES_SSL_QUERY_OPTIONS:
        if field in config:
            val = config.pop(field)
            if val is not None:
                ssl_params[query_key] = str(val)
    connection_timeout = config.pop("connection_timeout", None)
    query_timeout = config.pop("query_timeout", None)
    if connection_timeout is not None:
        timeout_val = _parse_adbc_timeout(connection_timeout, field_name="connection_timeout", backend="PostgreSQL")
        if not timeout_val.is_integer():
            msg = "PostgreSQL connection_timeout must be an integer number of seconds for libpq connect_timeout."
            raise ImproperConfigurationError(msg)
        ssl_params["connect_timeout"] = str(int(timeout_val))
    statement_timeout_ms: int | None = None
    if query_timeout is not None:
        qtimeout = _parse_adbc_timeout(query_timeout, field_name="query_timeout", backend="PostgreSQL")
        statement_timeout_ms = round(qtimeout * 1000)
    needs_uri_build = any(
        val is not None for val in (host, port, database, username, password, statement_timeout_ms)
    ) or bool(ssl_params)
    if needs_uri_build:
        raw_uri = config.get("uri")
        if raw_uri is None and "uri" in db_kwargs_dict:
            raw_uri = db_kwargs_dict.pop("uri")
        if raw_uri is not None:
            try:
                parsed = urlsplit(str(raw_uri))
                parsed_port = parsed.port
            except ValueError:
                msg = "Invalid PostgreSQL ADBC URI."
                raise with_cause(ImproperConfigurationError(msg), None) from None
            scheme = parsed.scheme or "postgresql"
            query_pairs = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k not in ssl_params]
            raw_auth = parsed.netloc.rsplit("@", 1)[0] if "@" in parsed.netloc else ""
            raw_user, sep, raw_pass = raw_auth.partition(":")
            existing_host = _validate_uri_host(parsed.hostname, backend="PostgreSQL") if parsed.hostname else ""
            existing_path = parsed.path
            fragment = parsed.fragment
        else:
            scheme = "postgresql"
            query_pairs = []
            raw_user, sep, raw_pass = "", "", ""
            parsed_port = None
            existing_host = ""
            existing_path = ""
            fragment = ""
        resolved_host = _validate_uri_host(str(host), backend="PostgreSQL") if host is not None else existing_host
        resolved_port = _parse_adbc_port(port, backend="PostgreSQL") if port is not None else parsed_port
        if username is not None:
            raw_user = quote(str(username), safe="")
        if password is not None:
            raw_pass = quote(str(password), safe="")
            sep = ":"
        auth = (raw_user + sep + raw_pass + "@") if raw_user or sep else ""
        netloc = auth + resolved_host + (f":{resolved_port}" if resolved_port is not None else "")
        path = "/" + quote(str(database).lstrip("/"), safe="") if database is not None else existing_path
        if statement_timeout_ms is not None:
            timeout_opt = f"-c statement_timeout={statement_timeout_ms}"
            merged_pairs: list[tuple[str, str]] = []
            found_options = False
            for key, value in query_pairs:
                if key == "options":
                    combined = f"{value} {timeout_opt}".strip() if value else timeout_opt
                    merged_pairs.append((key, combined))
                    found_options = True
                else:
                    merged_pairs.append((key, value))
            if not found_options:
                merged_pairs.append(("options", timeout_opt))
            query_pairs = merged_pairs
        for key, value in ssl_params.items():
            query_pairs.append((key, value))
        config["uri"] = urlunsplit((scheme, netloc, path, urlencode(query_pairs), fragment))
    if db_kwargs_dict:
        config["db_kwargs"] = db_kwargs_dict


def _lift_db2_db_kwargs(config: "dict[str, Any]") -> None:
    db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="Db2")
    for field, option_key in _DB2_STRING_OPTIONS:
        if field in config:
            val = config.pop(field)
            if val is not None:
                db_kwargs_dict[option_key] = str(val)
    if "port" in config:
        val = config.pop("port")
        if val is not None:
            db_kwargs_dict["db2.port"] = str(_parse_adbc_port(val, backend="Db2"))
    if "connection_timeout" in config:
        val = config.pop("connection_timeout")
        if val is not None:
            timeout = _parse_adbc_timeout(val, field_name="connection_timeout", backend="Db2")
            db_kwargs_dict["db2.connect_timeout_seconds"] = str(int(timeout)) if timeout.is_integer() else str(timeout)
    if "batch_size" in config:
        val = config.pop("batch_size")
        if val is not None:
            db_kwargs_dict["db2.query.batch_rows"] = str(
                _parse_adbc_positive_int(val, field_name="batch_size", backend="Db2")
            )
    if "ssl_mode" in config:
        val = config.pop("ssl_mode")
        if val is not None:
            tls_enabled, default_skip = _map_ssl_mode(val, backend="Db2")
            db_kwargs_dict["db2.tls"] = tls_enabled
            if default_skip is not None:
                db_kwargs_dict.setdefault("db2.tls.skip_verify", default_skip)
    if "tls_skip_verify" in config:
        val = config.pop("tls_skip_verify")
        if val is not None:
            db_kwargs_dict["db2.tls.skip_verify"] = _parse_adbc_bool_text(
                val, field_name="tls_skip_verify", backend="Db2"
            )
    db_kwargs_dict.update(explicit_db_kwargs)
    if db_kwargs_dict:
        config["db_kwargs"] = {str(k): str(v) for k, v in db_kwargs_dict.items() if v is not None}


def _lift_oracle_db_kwargs(config: "dict[str, Any]", *, force_token: bool = False) -> None:
    db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="Oracle")
    forced_token: str | None = None
    for field, option_key in _ORACLE_STRING_OPTIONS:
        if field in config:
            val = config.pop(field)
            if val is not None:
                text_val = str(val)
                if force_token and field == "token":
                    forced_token = text_val
                db_kwargs_dict[option_key] = text_val
    if "port" in config:
        val = config.pop("port")
        if val is not None:
            db_kwargs_dict["oracle.port"] = str(_parse_adbc_port(val, backend="Oracle"))
    if "connection_timeout" in config:
        val = config.pop("connection_timeout")
        if val is not None:
            timeout = _parse_adbc_timeout(val, field_name="connection_timeout", backend="Oracle")
            db_kwargs_dict["oracle.connect_timeout_seconds"] = (
                str(int(timeout)) if timeout.is_integer() else str(timeout)
            )
    if "batch_size" in config:
        val = config.pop("batch_size")
        if val is not None:
            db_kwargs_dict["oracle.query.batch_size"] = str(
                _parse_adbc_positive_int(val, field_name="batch_size", backend="Oracle")
            )
    if "ssl_mode" in config:
        val = config.pop("ssl_mode")
        if val is not None:
            tls_enabled, default_skip = _map_ssl_mode(val, backend="Oracle")
            db_kwargs_dict["oracle.tls"] = tls_enabled
            if default_skip is not None:
                db_kwargs_dict.setdefault("oracle.tls.skip_verify", default_skip)
    if "tls_skip_verify" in config:
        val = config.pop("tls_skip_verify")
        if val is not None:
            db_kwargs_dict["oracle.tls.skip_verify"] = _parse_adbc_bool_text(
                val, field_name="tls_skip_verify", backend="Oracle"
            )
    db_kwargs_dict.update(explicit_db_kwargs)
    if forced_token is not None:
        db_kwargs_dict["oracle.auth.token"] = forced_token
    if db_kwargs_dict:
        config["db_kwargs"] = {str(k): str(v) for k, v in db_kwargs_dict.items() if v is not None}


def _lift_bigquery_db_kwargs(config: "dict[str, Any]") -> None:
    uri = config.pop("uri", None)
    db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="BigQuery")
    if isinstance(uri, str) and uri.lower().startswith("bigquery://"):
        parsed = urlsplit(uri)
        uri_project = unquote(parsed.netloc)
        uri_dataset = unquote(parsed.path.strip("/"))
        if uri_project:
            db_kwargs_dict["adbc.bigquery.sql.project_id"] = uri_project
        if uri_dataset:
            db_kwargs_dict["adbc.bigquery.sql.dataset_id"] = uri_dataset
    for param, option in _BIGQUERY_DB_KWARGS_OPTIONS:
        if param in config:
            val = config.pop(param)
            if val is not None:
                db_kwargs_dict[option] = str(val)
    if "auth_type" in config:
        auth_type = config.pop("auth_type")
        if auth_type is not None:
            if not isinstance(auth_type, str):
                msg = "Unsupported BigQuery auth_type."
                raise ImproperConfigurationError(msg)
            lowered = auth_type.strip().lower()
            mapped_auth = _BIGQUERY_AUTH_TYPES.get(lowered)
            if mapped_auth is None:
                if lowered in _BIGQUERY_AUTH_VALUES:
                    mapped_auth = lowered
                else:
                    msg = f"Unsupported BigQuery auth_type: {auth_type!r}."
                    raise ImproperConfigurationError(msg)
            db_kwargs_dict["adbc.bigquery.sql.auth_type"] = mapped_auth
    db_kwargs_dict.update(explicit_db_kwargs)
    if db_kwargs_dict:
        config["db_kwargs"] = db_kwargs_dict


def _lift_sqlite_or_duckdb_config(config: "dict[str, Any]", *, backend: str) -> None:
    extra = config.pop("extra", None)
    if extra is not None:
        if type(extra) is not dict and not isinstance(extra, Mapping):
            msg = f"{backend} extra must be a mapping."
            raise ImproperConfigurationError(msg)
        if extra:
            msg = f"ADBC {backend} does not support 'extra' database options."
            raise ImproperConfigurationError(msg)
    db_kwargs = config.pop("db_kwargs", None)
    if db_kwargs is not None:
        if type(db_kwargs) is not dict and not isinstance(db_kwargs, Mapping):
            msg = f"{backend} db_kwargs must be a mapping."
            raise ImproperConfigurationError(msg)
        if db_kwargs:
            msg = f"ADBC {backend} does not support 'db_kwargs'."
            raise ImproperConfigurationError(msg)
    conn_kwargs = config.pop("conn_kwargs", None)
    if conn_kwargs is not None:
        if type(conn_kwargs) is not dict and not isinstance(conn_kwargs, Mapping):
            msg = f"{backend} conn_kwargs must be a mapping."
            raise ImproperConfigurationError(msg)
        custom_keys = [key for key in conn_kwargs if key != "adbc.connection.autocommit"]
        if custom_keys:
            msg = (
                f"ADBC {backend} does not support custom conn_kwargs: "
                f"{', '.join(sorted(str(key) for key in custom_keys))}."
            )
            raise ImproperConfigurationError(msg)


def _lift_driver_specific_db_kwargs(
    config: "dict[str, Any]",
    driver_kind: "str | None",
    resolved_connect_path: str,
    *,
    force_authorization_header: bool = False,
    force_oracle_token: bool = False,
    force_quack_token: bool = False,
) -> None:
    if driver_kind == "postgresql" and resolved_connect_path == "adbc_driver_postgresql.dbapi.connect":
        _lift_postgres_db_kwargs(config)
        return
    if driver_kind == "sqlite" and resolved_connect_path == "adbc_driver_sqlite.dbapi.connect":
        _lift_sqlite_or_duckdb_config(config, backend="SQLite")
        return
    if driver_kind == "duckdb" and resolved_connect_path == "adbc_driver_duckdb.dbapi.connect":
        _lift_sqlite_or_duckdb_config(config, backend="DuckDB")
        return
    if driver_kind == "snowflake":
        _lift_snowflake_db_kwargs(config)
        return
    if driver_kind == "gizmosql" and resolved_connect_path == _GIZMOSQL_NATIVE_CONNECT:
        _lift_native_gizmosql_db_kwargs(config, force_authorization_header=force_authorization_header)
        return
    if driver_kind in {"gizmosql", "flightsql"}:
        _lift_flightsql_db_kwargs(config, force_authorization_header=force_authorization_header)
        return
    if driver_kind == "bigquery":
        _lift_bigquery_db_kwargs(config)
        return
    if driver_kind == "quack":
        db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="Quack")
        forced_quack_token: Any = None
        if "token" in config:
            token = config.pop("token")
            if token is not None:
                db_kwargs_dict[_QUACK_AUTH_KEY] = token
                if force_quack_token:
                    forced_quack_token = token
        db_kwargs_dict.update(explicit_db_kwargs)
        if forced_quack_token is not None:
            db_kwargs_dict[_QUACK_AUTH_KEY] = forced_quack_token
        if db_kwargs_dict:
            config["db_kwargs"] = db_kwargs_dict
        return
    if driver_kind == "oracle" and resolved_connect_path == "adbc_driver_oracle.dbapi.connect":
        _lift_oracle_db_kwargs(config, force_token=force_oracle_token)
        return
    if driver_kind == "db2" and resolved_connect_path == "adbc_driver_db2.dbapi.connect":
        _lift_db2_db_kwargs(config)


def _validate_uri_host(host: str, *, backend: str) -> str:
    """Validate a discrete URI host token, supporting IPv4, hostname, and IPv6 literals."""
    if not host or any(ch in _URI_HOST_FORBIDDEN_CHARS for ch in host):
        msg = f"Invalid {backend} host: {host!r}."
        raise ImproperConfigurationError(msg)
    if host.startswith("[") or host.endswith("]"):
        if (
            len(host) <= _MIN_BRACED_VALUE_LEN
            or not (host.startswith("[") and host.endswith("]"))
            or "[" in host[1:-1]
            or "]" in host[1:-1]
        ):
            msg = f"Invalid {backend} host: {host!r}."
            raise ImproperConfigurationError(msg)
        return host
    if ":" in host:
        if "[" in host or "]" in host:
            msg = f"Invalid {backend} host: {host!r}."
            raise ImproperConfigurationError(msg)
        return f"[{host}]"
    return host


def _parse_db2_cli_dsn(uri: str) -> "dict[str, str] | None":
    """Parse semicolon-delimited Db2 CLI keyword=value pairs with MS-ODBCSTR brace awareness."""
    if "://" in uri or ";" not in uri:
        return None
    if "\x00" in uri or "\r" in uri or "\n" in uri:
        msg = "Db2 CLI DSN contains disallowed control characters."
        raise ImproperConfigurationError(msg)
    segments: list[str] = []
    buf: list[str] = []
    in_braces = False
    idx = 0
    length = len(uri)
    while idx < length:
        ch = uri[idx]
        if in_braces:
            if ch == "}":
                if idx + 1 < length and uri[idx + 1] == "}":
                    buf.append("}}")
                    idx += 2
                    continue
                in_braces = False
            buf.append(ch)
            idx += 1
            continue
        if ch == "{":
            in_braces = True
            buf.append(ch)
            idx += 1
            continue
        if ch == "}":
            msg = "Db2 CLI DSN contains an unmatched closing brace."
            raise ImproperConfigurationError(msg)
        if ch == ";":
            segments.append("".join(buf))
            buf.clear()
            idx += 1
            continue
        buf.append(ch)
        idx += 1
    if in_braces:
        msg = "Db2 CLI DSN contains an unclosed opening brace."
        raise ImproperConfigurationError(msg)
    segments.append("".join(buf))

    parsed: dict[str, str] = {}
    for raw_segment in segments:
        segment = raw_segment.strip()
        if not segment or "=" not in segment:
            continue
        key, raw_value = segment.split("=", 1)
        normalized_key = key.strip().lower()
        if "{" in normalized_key or "}" in normalized_key:
            msg = f"Invalid Db2 CLI DSN keyword: {key.strip()!r}."
            raise ImproperConfigurationError(msg)
        trimmed_val = raw_value.strip()
        if trimmed_val.startswith("{"):
            if len(trimmed_val) < _MIN_BRACED_VALUE_LEN or not trimmed_val.endswith("}"):
                msg = f"Malformed braced value for Db2 CLI keyword {key.strip()!r}."
                raise ImproperConfigurationError(msg)
            inner = trimmed_val[1:-1]
            if "}" in inner.replace("}}", ""):
                msg = f"Unescaped closing brace in Db2 CLI keyword {key.strip()!r}."
                raise ImproperConfigurationError(msg)
            normalized_val = inner.replace("}}", "}")
        elif "{" in trimmed_val or "}" in trimmed_val:
            msg = f"Malformed brace in Db2 CLI keyword {key.strip()!r}."
            raise ImproperConfigurationError(msg)
        else:
            normalized_val = trimmed_val
        if normalized_key and normalized_val:
            parsed[normalized_key] = normalized_val
    if "driver" in parsed:
        return None
    database = parsed.get("database") or parsed.get("dbalias")
    host = parsed.get("hostname") or parsed.get("host")
    if not database or not host:
        return None
    return parsed


def _normalize_db2_cli_dsn(config: "dict[str, Any]", uri: str) -> None:
    """Convert an IBM Db2 CLI keyword DSN into a db2:// URI, credentials, and db_kwargs."""
    parsed = _parse_db2_cli_dsn(uri)
    if parsed is None:
        return
    database = parsed.get("database") or parsed.get("dbalias") or ""
    host = parsed.get("hostname") or parsed.get("host") or ""
    port_raw = parsed.get("port", "")
    formatted_host = _validate_uri_host(host, backend="Db2")
    encoded_database = quote(database, safe="")
    if port_raw:
        try:
            port_num = int(port_raw)
        except ValueError as exc:
            msg = f"Db2 port must be an integer between 1 and 65535, got {port_raw!r}."
            raise with_cause(ImproperConfigurationError(msg), exc) from exc
        if not 1 <= port_num <= _MAX_TCP_PORT:
            msg = f"Db2 port must be an integer between 1 and 65535, got {port_num}."
            raise ImproperConfigurationError(msg)
        config["uri"] = f"db2://{formatted_host}:{port_num}/{encoded_database}"
    else:
        config["uri"] = f"db2://{formatted_host}/{encoded_database}"

    uid = parsed.get("uid") or parsed.get("user")
    if uid is not None:
        config.setdefault("username", uid)
    pwd = parsed.get("pwd") or parsed.get("password")
    if pwd is not None:
        config.setdefault("password", pwd)

    existing_db_kwargs = config.get("db_kwargs")
    db_kwargs_dict: dict[str, Any] = dict(existing_db_kwargs) if isinstance(existing_db_kwargs, dict) else {}
    if "uri" in db_kwargs_dict and db_kwargs_dict.get("uri") == uri:
        db_kwargs_dict.pop("uri", None)

    unsupported = sorted(key for key in parsed if key in _DB2_UNSUPPORTED_CLI_KEYWORDS)
    if unsupported:
        msg = f"Unsupported Db2 CLI keyword(s) for adbc-driver-db2: {', '.join(unsupported)}."
        raise ImproperConfigurationError(msg)

    security = parsed.get("security", "").lower()
    if security in {"ssl", "tls"}:
        db_kwargs_dict.setdefault("db2.tls", "true")
    ssl_cert = parsed.get("sslservercertificate")
    if ssl_cert is not None:
        db_kwargs_dict.setdefault("db2.tls.ca_cert", ssl_cert)
    current_schema = parsed.get("currentschema")
    if current_schema is not None:
        db_kwargs_dict.setdefault("db2.session.current_schema", current_schema)
    connect_timeout = parsed.get("connecttimeout")
    if connect_timeout is not None:
        timeout = _parse_adbc_timeout(connect_timeout, field_name="CONNECTTIMEOUT", backend="Db2")
        db_kwargs_dict.setdefault(
            "db2.connect_timeout_seconds", str(int(timeout)) if timeout.is_integer() else str(timeout)
        )

    if db_kwargs_dict:
        config["db_kwargs"] = db_kwargs_dict
    elif isinstance(existing_db_kwargs, dict) and "uri" in existing_db_kwargs:
        config.pop("db_kwargs", None)


def _apply_driver_manager_config(config: "dict[str, Any]", driver_kind: "str | None", driver_name: Any) -> None:
    if driver_kind in {"mssql", "teradata"} and not (
        isinstance(driver_name, str) and is_shared_object_driver(driver_name)
    ):
        config["driver"] = driver_kind
    elif isinstance(driver_name, str) and "driver" not in config:
        config["driver"] = driver_name.strip()
    extra = config.get("extra")
    if any(field in config for field in ("uri", "username", "password")) or extra is not None:
        db_kwargs_dict, explicit_db_kwargs = _split_extra_and_explicit_db_kwargs(config, backend="ADBC")
        for field in ("uri", "username", "password"):
            if field in config:
                value = config.pop(field)
                if value is not None:
                    db_kwargs_dict[field] = value
        db_kwargs_dict.update(explicit_db_kwargs)
        if db_kwargs_dict:
            config["db_kwargs"] = db_kwargs_dict


def _normalize_duckdb_memory_path(value: str) -> str:
    stripped = value.strip()
    if stripped in {":memory:", "/:memory:"}:
        return ":memory:"
    if stripped.startswith((":memory:", "/:memory:")):
        msg = "DuckDB ADBC does not support named ':memory:<name>' identifiers; use ':memory:' instead."
        raise ImproperConfigurationError(msg)
    return value


def _normalize_and_validate_duckdb_config(config: "dict[str, Any]") -> None:
    if isinstance(config.get("uri"), str):
        raw_uri = config.pop("uri")
        raw_path = raw_uri[9:] if raw_uri.lower().startswith("duckdb://") else raw_uri
        if "path" not in config:
            config["path"] = raw_path
    elif "uri" in config:
        config.pop("uri", None)

    path_value = config.get("path")
    if isinstance(path_value, str):
        config["path"] = _normalize_duckdb_memory_path(path_value)

    db_kwargs = config.get("db_kwargs")
    if isinstance(db_kwargs, dict):
        updated_kwargs = dict(db_kwargs)
        changed = False
        for key in ("path", "uri"):
            nested_val = updated_kwargs.get(key)
            if isinstance(nested_val, str):
                candidate = (
                    nested_val[9:] if key == "uri" and nested_val.lower().startswith("duckdb://") else nested_val
                )
                normalized = _normalize_duckdb_memory_path(candidate)
                if normalized != nested_val:
                    updated_kwargs[key] = normalized
                    changed = True
        if changed:
            config["db_kwargs"] = updated_kwargs


driver_profile: Final[DriverParameterProfile] = build_profile()

_DB2_TABLE_EXISTS_SQL: Final = (
    "SELECT 1 FROM SYSCAT.TABLES WHERE TABSCHEMA = COALESCE(CAST(? AS VARCHAR(128)), CURRENT SCHEMA) AND TABNAME = ?"
)
_DB2_INDEX_EXISTS_SQL: Final = (
    "SELECT 1 FROM SYSCAT.INDEXES WHERE INDSCHEMA = COALESCE(CAST(? AS VARCHAR(128)), CURRENT SCHEMA) AND INDNAME = ?"
)


_TERADATA_ERROR_CODE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\[\s*Error\s+(\d+)\s*\]", re.IGNORECASE)
_TERADATA_ERROR_CODE_MAP: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    2616: (DataError, "numeric overflow"),
    2620: (DataError, "format or data contains a bad character"),
    2621: (DataError, "bad character in number"),
    2631: (DeadlockError, "transaction ABORTed due to deadlock"),
    2644: (OperationalError, "no more room in database"),
    2646: (OperationalError, "no more spool space"),
    2665: (DataError, "invalid date"),
    2700: (ForeignKeyViolationError, "referential constraint violation"),
    2701: (ForeignKeyViolationError, "referential constraint violation"),
    2801: (UniqueViolationError, "duplicate unique prime key"),
    2802: (UniqueViolationError, "duplicate row error"),
    2803: (UniqueViolationError, "secondary index uniqueness violation"),
    2843: (OperationalError, "no more temporary table space"),
    3110: (QueryTimeoutError, "transaction aborted due to timeout"),
    3156: (QueryTimeoutError, "request aborted by TDWM"),
    3523: (PermissionDeniedError, "insufficient access privilege"),
    3524: (PermissionDeniedError, "insufficient privilege for database object"),
    3604: (NotNullViolationError, "cannot place a null value in a not-null field"),
    3706: (SQLParsingError, "syntax error"),
    3707: (SQLParsingError, "syntax error"),
    3802: (NotFoundError, "database does not exist"),
    3807: (NotFoundError, "object does not exist"),
    3811: (NotNullViolationError, "column is NOT NULL"),
    3932: (OperationalError, "only an ET or null statement is legal after a DDL statement"),
    5312: (ForeignKeyViolationError, "referential integrity violation"),
    5313: (ForeignKeyViolationError, "referential integrity violation"),
    5317: (CheckViolationError, "check constraint violation"),
    5628: (NotFoundError, "column not found"),
    6706: (DataError, "untranslatable character"),
    6758: (DataError, "invalid time"),
    6760: (DataError, "invalid timestamp"),
    8017: (PermissionDeniedError, "invalid username or password"),
}


def _map_teradata_exception(
    error: Any, raw_message: str, lowered_message: str, sqlstate: str | None, *, assume_teradata: bool = False
) -> SQLSpecError | None:
    """Map Teradata DBS [Error NNNN] diagnostics and ODBC SQLSTATE codes to SQLSpecError.

    Diagnostics are mapped only for messages that name Teradata, or when the caller knows the
    connection reaches Teradata.
    """
    has_teradata_marker = assume_teradata or any(
        marker in lowered_message for marker in ("teradata", "[teradata", "teradatasql", "tdwm")
    )
    if not has_teradata_marker:
        return None
    match = _TERADATA_ERROR_CODE_PATTERN.search(raw_message)
    code: int | None = None
    if match is not None:
        code = int(match.group(1))
    elif has_teradata_marker:
        vendor_code = getattr(error, "vendor_code", None)
        if isinstance(vendor_code, int) and not isinstance(vendor_code, bool) and vendor_code != 0:
            code = abs(vendor_code)

    if code is not None and code in _TERADATA_ERROR_CODE_MAP:
        exc_cls, desc = _TERADATA_ERROR_CODE_MAP[code]
        return _create_adbc_error(error, exc_cls, desc)

    if has_teradata_marker and sqlstate is not None:
        if sqlstate in {"HYT00", "HYT01"}:
            return _create_adbc_error(error, QueryTimeoutError, "query timeout")
        if sqlstate == "HY008":
            return _create_adbc_error(error, OperationCancelledError, "operation cancelled")
        if sqlstate == "42S02":
            return _create_adbc_error(error, NotFoundError, "object does not exist")

    return None


def _resolve_teradata_driver_connect() -> str:
    """Resolve the optional native module or dbc-managed Teradata manifest."""
    if import_optional("adbc_driver_teradata") is not None:
        return "adbc_driver_teradata.dbapi.connect"
    return _DRIVER_MANAGER_CONNECT


def _build_or_augment_teradata_uri(config: dict[str, Any]) -> None:
    """Encode discrete Teradata fields while preserving pre-encoded URI components.

    Raises:
        ImproperConfigurationError: If a discrete port is invalid.
    """
    nested = config.get("db_kwargs")
    uri = config.get("uri") or (nested.get("uri") if isinstance(nested, dict) else None)
    host = config.pop("host", None)
    port = config.pop("port", None)
    database = config.pop("database", None)
    user = config.pop("user", None)
    username = config.pop("username", None)
    username = username if username is not None else user
    password = config.pop("password", None)
    resolved_port: int | None = _parse_adbc_port(port, backend="Teradata") if port is not None else None
    if uri is None and host is None:
        if database is not None:
            msg = "Teradata database requires host or uri."
            raise ImproperConfigurationError(msg)
        if username is not None:
            config["username"] = username
        if password is not None:
            config["password"] = password
        return
    if isinstance(uri, str) and all(value is None for value in (host, resolved_port, database, username, password)):
        return
    try:
        parsed = urlsplit(uri) if isinstance(uri, str) else None
        parsed_port = parsed.port if parsed is not None else None
    except ValueError:
        msg = "Invalid Teradata ADBC URI"
        raise with_cause(ImproperConfigurationError(msg), None) from None
    if host is not None:
        host_text = _validate_uri_host(str(host), backend="Teradata")
    elif parsed is not None and parsed.hostname:
        host_text = _validate_uri_host(parsed.hostname, backend="Teradata")
    else:
        host_text = ""
    final_port = resolved_port if resolved_port is not None else (parsed_port if parsed is not None else 1025)
    raw_auth = parsed.netloc.rsplit("@", 1)[0] if parsed is not None and "@" in parsed.netloc else ""
    raw_user, separator, raw_password = raw_auth.partition(":")
    if username is not None:
        raw_user = quote(str(username), safe="")
    if password is not None:
        raw_password = quote(str(password), safe="")
        separator = ":"
    auth = (raw_user + separator + raw_password + "@") if raw_user or separator else ""
    path = parsed.path if parsed is not None else ""
    if database is not None:
        path = "/" + quote(str(database).strip().lstrip("/"), safe="")
    netloc = auth + host_text + (":" + str(final_port) if final_port is not None else "")
    config["uri"] = urlunsplit((
        "teradata",
        netloc,
        path,
        parsed.query if parsed else "",
        parsed.fragment if parsed else "",
    ))
    if isinstance(nested, dict) and nested.get("uri") == uri:
        nested_copy = dict(nested)
        nested_copy.pop("uri", None)
        config["db_kwargs"] = nested_copy


_TERADATA_TABLE_EXISTS_SQL: Final[str] = (
    "LOCKING ROW FOR ACCESS SELECT 1 FROM DBC.TablesV "
    "WHERE UPPER(TRIM(DatabaseName)) = UPPER(TRIM(COALESCE(CAST(? AS VARCHAR(128)), DATABASE))) "
    "AND UPPER(TRIM(TableName)) = UPPER(TRIM(CAST(? AS VARCHAR(128)))) "
    "AND TableKind IN ('T', 'O')"
)
_TERADATA_INDEX_EXISTS_SQL: Final[str] = (
    "LOCKING ROW FOR ACCESS SELECT 1 FROM DBC.IndicesV "
    "WHERE UPPER(TRIM(DatabaseName)) = UPPER(TRIM(COALESCE(CAST(? AS VARCHAR(128)), DATABASE))) "
    "AND UPPER(TRIM(TableName)) = UPPER(TRIM(CAST(? AS VARCHAR(128)))) "
    "AND UPPER(TRIM(IndexName)) = UPPER(TRIM(CAST(? AS VARCHAR(128))))"
)


def _normalize_teradata_identifier_segment(segment: str, raw_table_name: str) -> str:
    """Normalize one Teradata identifier segment, preserving double-quoted case and unescaping quotes."""
    stripped = segment.strip()
    if not stripped:
        msg = f"Invalid Teradata table name: {raw_table_name!r}"
        raise ImproperConfigurationError(msg)
    if stripped.startswith('"') or stripped.endswith('"'):
        if len(stripped) < _MIN_QUALIFIED_PARTS or not (stripped.startswith('"') and stripped.endswith('"')):
            msg = f"Invalid Teradata table name: {raw_table_name!r}"
            raise ImproperConfigurationError(msg)
        inner = stripped[1:-1]
        if '"' in inner.replace('""', ""):
            msg = f"Invalid Teradata table name: {raw_table_name!r}"
            raise ImproperConfigurationError(msg)
        unquoted = inner.replace('""', '"')
        if not unquoted:
            msg = f"Invalid Teradata table name: {raw_table_name!r}"
            raise ImproperConfigurationError(msg)
        return unquoted
    if '"' in stripped:
        msg = f"Invalid Teradata table name: {raw_table_name!r}"
        raise ImproperConfigurationError(msg)
    return stripped.upper()


def _split_raw_teradata_segments(table_name: str) -> list[str]:
    """Split a Teradata table reference on unquoted dots while preserving raw segment quotes."""
    segments: list[str] = []
    buf: list[str] = []
    in_quotes = False
    idx = 0
    length = len(table_name)
    while idx < length:
        ch = table_name[idx]
        if ch == '"':
            buf.append(ch)
            if in_quotes and idx + 1 < length and table_name[idx + 1] == '"':
                buf.append('"')
                idx += 2
                continue
            in_quotes = not in_quotes
        elif ch == "." and not in_quotes:
            segments.append("".join(buf))
            buf.clear()
        else:
            buf.append(ch)
        idx += 1
    if in_quotes:
        msg = f"Invalid Teradata table name: {table_name!r}"
        raise ImproperConfigurationError(msg)
    segments.append("".join(buf))
    return segments


def _open_snowflake_cache_hit_cursor(connection: Any, driver_features: "dict[str, Any]") -> Any:
    """Open a Snowflake cursor tagged with the configured query tag and active correlation id."""
    raw_tag = driver_features.get("query_tag")
    tag = raw_tag.strip() if isinstance(raw_tag, str) else ""
    correlation = CorrelationContext.get()
    if correlation and correlation != tag:
        tag = f"{tag}:{correlation}" if tag else correlation
    if tag:
        return connection.cursor(adbc_stmt_kwargs={"adbc.snowflake.statement.query_tag": tag})
    return connection.cursor()


def _close_cache_hit_cursor(cursor: Any) -> None:
    """Close a cursor, ignoring one that can no longer be closed."""
    try:
        cursor.close()
    except Exception:
        return


def _is_arrow_conversion_error(error: BaseException) -> bool:
    """Return whether an error is a PyArrow value or type conversion failure."""
    invalid_error = import_optional_attr("pyarrow", "ArrowInvalid")
    if isinstance(invalid_error, type) and isinstance(error, invalid_error):
        return True
    type_error = import_optional_attr("pyarrow", "ArrowTypeError")
    return isinstance(type_error, type) and isinstance(error, type_error)


def _resolve_count_result_rowcount(cursor: Any, *, fallback: int) -> int:
    """Consume ADBC count result streams and return their affected row count."""
    if not getattr(cursor, "description", None):
        return fallback
    try:
        rows = cursor.fetchall()
    except Exception:
        return fallback
    if not rows:
        return fallback

    first_row = rows[0]
    if isinstance(first_row, dict):
        first_value = next(iter(first_row.values()), None)
    elif isinstance(first_row, (tuple, list)) and first_row:
        first_value = first_row[0]
    else:
        first_value = first_row

    if isinstance(first_value, int):
        return first_value
    return fallback


def _column_types_from_description(
    description: "list[Any] | None", column_names: "list[str]"
) -> "dict[str, str] | None":
    """Extract a mapping of normalized column names to stringified type codes from cursor metadata."""
    if not description or len(description) != len(column_names):
        return None
    types: dict[str, str] = {}
    for name, col in zip(column_names, description, strict=True):
        if len(col) > 1 and col[1] is not None:
            types[name] = str(col[1])
    return types or None


def _column_types_from_arrow_schema(schema: Any, column_names: "list[str]") -> "dict[str, str] | None":
    """Extract a mapping of normalized column names to Arrow type strings from a schema."""
    if schema is None:
        return None
    fields = getattr(schema, "__iter__", None)
    if fields is None:
        return None
    types: dict[str, str] = {}
    for name, field in zip(column_names, schema, strict=False):
        field_type = getattr(field, "type", None)
        if field_type is not None:
            types[name] = str(field_type)
    return types or None
