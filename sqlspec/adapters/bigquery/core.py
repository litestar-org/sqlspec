"""BigQuery adapter compiled helpers."""

import contextlib
import datetime as dt
import importlib
import io
import ipaddress
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Any, Final, Protocol, cast, get_args
from urllib.parse import urlparse

import sqlglot
from sqlglot import exp

from sqlspec.adapters.bigquery._typing import BIGQUERY_DEFAULT_RETRY as DEFAULT_RETRY
from sqlspec.adapters.bigquery._typing import BigQueryConnection, BigQueryParam, GoogleCloudError
from sqlspec.adapters.bigquery._typing import BigQueryLoadJobConfig as LoadJobConfig
from sqlspec.adapters.bigquery._typing import BigQueryQueryJob as QueryJob
from sqlspec.adapters.bigquery._typing import BigQueryQueryJobConfig as QueryJobConfig
from sqlspec.adapters.bigquery._typing import BigQueryRetry as Retry
from sqlspec.adapters.bigquery._typing import bigquery_exceptions as api_exceptions
from sqlspec.adapters.bigquery._typing import bigquery_module as bigquery
from sqlspec.core.parameters._registry import build_statement_config_from_profile
from sqlspec.core.parameters._transformers import build_null_pruning_transform
from sqlspec.core.parameters._types import DriverParameterProfile, ParameterProfile, ParameterStyle, TypedParameter
from sqlspec.core.statement import StatementConfig
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.exceptions import (
    DataError,
    ImproperConfigurationError,
    NotFoundError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLParsingError,
    SQLSpecError,
    StorageCapabilityError,
    StorageOperationFailedError,
    UniqueViolationError,
    _classify_timeout_or_cancellation,
    redact_connection_secrets,
)
from sqlspec.storage._arrow_payload import write_arrow_table_to_parquet
from sqlspec.storage._utils import import_pyarrow, import_pyarrow_parquet
from sqlspec.typing import PYARROW_INSTALLED
from sqlspec.utils.arrow_helpers import arrow_table_from_pylist
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, normalize_json_builtins, to_json
from sqlspec.utils.type_guards import has_errors

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Mapping
    from typing import Literal

    from sqlspec.driver._common import SyncExceptionHandler
    from sqlspec.migrations.schema import SchemaTarget
    from sqlspec.storage.pipeline import StorageFormat, StorageTelemetry
    from sqlspec.typing import StatementParameters

    BigQueryLoadFormat = Literal["jsonl", "json", "parquet", "arrow-ipc", "csv", "avro", "orc"]

__all__ = (
    "BigQueryStreamSource",
    "apply_driver_features",
    "build_arrow_write_stream_payload",
    "build_dml_rowcount",
    "build_export_statement",
    "build_export_uri",
    "build_inlined_script",
    "build_load_job_config",
    "build_load_job_telemetry",
    "build_profile",
    "build_retry",
    "build_statement_config",
    "collect_rows",
    "copy_job_config",
    "create_mapped_exception",
    "create_parameters",
    "default_statement_config",
    "driver_profile",
    "extract_insert_table",
    "is_simple_insert",
    "normalize_script_rowcount",
    "resolve_column_names",
    "resolve_dataset_id",
    "resolve_export_format",
    "run_query_and_wait",
    "run_query_job",
    "storage_api_available",
    "try_bulk_insert",
    "uses_local_bigquery_endpoint",
)

HTTP_CONFLICT: Final = 409
HTTP_NOT_FOUND: Final = 404
HTTP_BAD_REQUEST: Final = 400
HTTP_FORBIDDEN: Final = 403
HTTP_SERVER_ERROR: Final = 500
COLUMN_CACHE_MAX_SIZE: Final = 256
_CONNECTION_NAME_PARTS: Final = 3
none_type: Final = type(None)


DEFAULT_REQUEST_TIMEOUT: Final = 120.0
"""Fallback per-request HTTP timeout (seconds) for job API calls.

``google-cloud-bigquery`` defaults the transport timeout to ``None``, which
waits on the socket indefinitely when a server accepts the request but never
responds. Real BigQuery answers ``jobs.insert`` immediately, so a finite bound
only converts hung servers (notably emulators that execute jobs synchronously
inside the HTTP handler) into fast, retryable errors.
"""
LOCAL_BIGQUERY_ENDPOINT_HOSTS: Final = frozenset({"localhost", "127.0.0.1", ipaddress.IPv4Address(0).compressed, "::1"})
BQ_STORAGE_WRITE_MAX_APPEND_REQUEST_BYTES: Final = 20_000_000


def storage_api_available() -> bool:
    """Return True when the BigQuery Storage API client can be imported."""
    try:
        importlib.import_module("google.cloud.bigquery_storage_v1")
    except Exception:
        return False
    return True


_UUID_TYPES: Final[tuple[type[Any], ...]] = tuple(build_uuid_coercions().keys())
_BQ_TYPE_MAP: Final["dict[type[Any], tuple[str, str | None]]"] = {
    bool: ("BOOL", None),
    int: ("INT64", None),
    float: ("FLOAT64", None),
    Decimal: ("BIGNUMERIC", None),
    str: ("STRING", None),
    bytes: ("BYTES", None),
    dt.date: ("DATE", None),
    dt.time: ("TIME", None),
    dict: ("JSON", None),
    **dict.fromkeys(_UUID_TYPES, ("STRING", None)),
}


def try_bulk_insert(
    connection: "BigQueryConnection",
    sql: str,
    parameters: "list[dict[str, Any]]",
    expression: "exp.Expr | None" = None,
    *,
    allow_parse: bool = True,
    result_timeout: float | None = None,
    default_dataset: str | None = None,
) -> "int | None":
    """Attempt bulk insert via Parquet load.

    Args:
        connection: BigQuery connection instance.
        sql: INSERT SQL statement.
        parameters: Parameter dictionaries for the insert.
        expression: Optional parsed expression to reuse.
        allow_parse: Whether to parse SQL when expression is unavailable.
        result_timeout: Timeout forwarded to the load job request and result wait.
        default_dataset: Optional default dataset used to qualify unqualified table names.

    Returns:
        Inserted row count if bulk insert succeeds, otherwise None.
    """
    if uses_local_bigquery_endpoint(connection):
        return None

    table_name = extract_insert_table(sql, expression, allow_parse=allow_parse)
    if not table_name:
        return None
    if "." not in table_name and default_dataset:
        table_name = f"{default_dataset}.{table_name}"

    remapped_parameters = _remap_bulk_insert_parameters(sql, parameters, expression, allow_parse=allow_parse)
    if remapped_parameters is None:
        return None

    if _has_synthetic_positional_keys(remapped_parameters):
        return None

    if not PYARROW_INSTALLED:
        logger.debug("pyarrow not available, falling back to literal inlining")
        return None

    try:
        pa = import_pyarrow()
        pq = import_pyarrow_parquet()
        arrow_table = arrow_table_from_pylist(remapped_parameters, pa_module=pa)

        buffer = io.BytesIO()
        write_arrow_table_to_parquet(arrow_table, buffer, pq_module=pq)
        buffer.seek(0)

        job_config = build_load_job_config("parquet", overwrite=False)
        job = connection.load_table_from_file(buffer, table_name, job_config=job_config, timeout=result_timeout)
        job.result(timeout=result_timeout)
        return len(remapped_parameters)
    except Exception as exc:
        logger.debug("Bulk insert failed, falling back to literal inlining: %s", exc)
        return None


_MAX_INLINED_INSERT_ROWS: Final = 500


def build_inlined_script(
    sql: str,
    parameters: "list[dict[str, Any]]",
    expression: "exp.Expr | None" = None,
    *,
    allow_parse: bool = True,
    literal_inliner: "Callable[[Any, Any, ParameterProfile], tuple[Any, Any]]",
) -> str:
    """Build a BigQuery script with literal inlining.

    Simple INSERT ... VALUES batches collapse into chunked multi-row INSERT
    statements; other statements emit one inlined statement per parameter set.

    Args:
        sql: SQL statement to inline.
        parameters: Parameter dictionaries to inline.
        expression: Optional parsed expression to reuse.
        allow_parse: Whether to parse SQL when expression is unavailable.
        literal_inliner: Callable used to inline literal values.

    Returns:
        Script SQL with inlined parameters.
    """
    parsed_expression = expression
    if parsed_expression is None and allow_parse:
        try:
            parsed_expression = sqlglot.parse_one(sql, dialect="bigquery")
        except sqlglot.ParseError:
            parsed_expression = None

    if parsed_expression is None:
        return ";\n".join([sql] * len(parameters))

    multi_row_script = _build_multi_row_insert_script(parsed_expression, parameters, literal_inliner)
    if multi_row_script is not None:
        return multi_row_script

    script_statements: list[str] = []
    for param_set in parameters:
        expression_copy: exp.Expr = parsed_expression.copy()
        script_statements.append(_inline_bigquery_literals(expression_copy, param_set, literal_inliner))
    return ";\n".join(script_statements)


logger: Final = get_logger("sqlspec.adapters.bigquery.core")


def create_parameters(parameters: Any, json_serializer: "Callable[[Any], str] | None" = None) -> "list[BigQueryParam]":
    """Create BigQuery QueryParameter objects from parameters.

    Args:
        parameters: Dict of named parameters or list of positional parameters
        json_serializer: Serializer used to normalize JSON values before the
            client encodes them, so types the stdlib encoder rejects still work.

    Returns:
        List of BigQuery QueryParameter objects
    """
    if not parameters:
        return []

    bq_parameters: list[BigQueryParam] = []

    if isinstance(parameters, dict):
        for name, value in parameters.items():
            param_name_for_bq = name.lstrip("@")
            if isinstance(
                value, (bigquery.ScalarQueryParameter, bigquery.ArrayQueryParameter, bigquery.StructQueryParameter)
            ):
                bq_parameters.append(value)
                continue
            declared_type: type[Any] | None = None
            declared_semantic: str | None = None
            if type(value) is TypedParameter:
                declared_type = value.original_type
                declared_semantic = value.semantic_name
                actual_value = value.value
                if isinstance(actual_value, Enum):
                    actual_value = actual_value.value
                elif isinstance(actual_value, _UUID_TYPES):
                    actual_value = str(actual_value)
            elif isinstance(value, Enum):
                actual_value = value.value
            elif isinstance(value, _UUID_TYPES):
                actual_value = str(value)
            else:
                actual_value = value
            if declared_semantic is not None and declared_semantic.strip().upper() in {"JSON", "JSONB"}:
                param_type: str | None = "JSON"
                array_element_type: str | None = None
            else:
                param_type, array_element_type = _query_parameter_type(actual_value, declared_type)

            if param_type == "ARRAY" and array_element_type:
                bq_parameters.append(
                    _create_array_parameter(param_name_for_bq, actual_value, array_element_type, json_serializer)
                )
            elif param_type == "JSON":
                bq_parameters.append(_create_json_parameter(param_name_for_bq, actual_value, json_serializer))
            elif param_type:
                bq_parameters.append(
                    cast("BigQueryParam", bigquery.ScalarQueryParameter(param_name_for_bq, param_type, actual_value))
                )
            else:
                msg = f"Unsupported BigQuery parameter type for value of param '{name}': {type(actual_value)}"
                raise SQLSpecError(msg)

    elif isinstance(parameters, (list, tuple)):
        msg = "BigQuery driver requires named parameters; positional parameters are not supported"
        raise SQLSpecError(msg)

    return bq_parameters


def build_retry(deadline: float) -> "Retry":
    """Build retry policy for job restarts based on error reason codes."""
    return Retry(predicate=_should_retry_bigquery_job, deadline=deadline)


_COPY_JOB_FIELDS: Final[tuple[str, ...]] = (
    "allow_large_results",
    "clustering_fields",
    "connection_properties",
    "create_disposition",
    "create_session",
    "default_dataset",
    "destination",
    "destination_encryption_configuration",
    "dry_run",
    "flatten_results",
    "job_timeout_ms",
    "labels",
    "max_slots",
    "maximum_billing_tier",
    "maximum_bytes_billed",
    "priority",
    "range_partitioning",
    "reservation",
    "schema_update_options",
    "script_options",
    "table_definitions",
    "time_partitioning",
    "udf_resources",
    "use_legacy_sql",
    "use_query_cache",
    "write_disposition",
    "write_incremental_results",
)


def copy_job_config(source_config: "QueryJobConfig", target_config: "QueryJobConfig") -> None:
    """Copy known job config fields from source to target."""
    for attr in _COPY_JOB_FIELDS:
        _copy_job_config_field(source_config, target_config, attr)


def run_query_job(
    connection: "BigQueryConnection",
    sql: str,
    parameters: Any,
    *,
    default_job_config: "QueryJobConfig | None",
    job_config: "QueryJobConfig | None",
    json_serializer: "Callable[[Any], str]",
    retry: "Retry | None" = None,
    timeout: float | None = None,
    job_retry: "Retry | None" = None,
    api_method: str | None = None,
    timestamp_precision: Any | None = None,
    job_id: str | None = None,
    job_id_prefix: str | None = None,
) -> "QueryJob":
    """Execute a BigQuery query job with merged configuration.

    Args:
        connection: BigQuery connection instance.
        sql: SQL string to execute.
        parameters: Prepared parameters payload.
        default_job_config: Default job configuration to merge.
        job_config: Optional job configuration override.
        json_serializer: JSON serializer for parameter values.
        retry: Retry policy for the API request that starts the query job.
            ``None`` disables API retries instead of using the client default.
        timeout: Per-request HTTP timeout for the API request that starts the
            query job. ``None`` waits on the transport indefinitely.
        job_retry: Retry policy attached to the returned query job. ``None``
            disables job retries and the client's built-in ``jobs.insert``
            retry wrapper (which carries a fixed 600s deadline).
        api_method: Optional query API method override.
        timestamp_precision: Optional timestamp precision override.
        job_id: Explicit BigQuery job ID.
        job_id_prefix: Prefix used by BigQuery to generate a job ID when
            ``job_id`` is not provided.

    Returns:
        QueryJob object representing the executed job.
    """
    final_job_config = QueryJobConfig()
    if default_job_config:
        copy_job_config(default_job_config, final_job_config)
    if job_config:
        copy_job_config(job_config, final_job_config)
    final_job_config.query_parameters = create_parameters(parameters, json_serializer)

    query_kwargs: dict[str, Any] = {
        "job_config": final_job_config,
        "retry": retry,
        "timeout": timeout,
        "job_retry": job_retry,
    }
    if api_method is not None:
        query_kwargs["api_method"] = api_method
    if timestamp_precision is not None:
        query_kwargs["timestamp_precision"] = timestamp_precision
    if job_id is not None:
        query_kwargs["job_id"] = job_id
    elif job_id_prefix is not None:
        query_kwargs["job_id_prefix"] = job_id_prefix
    return connection.query(sql, **query_kwargs)


def build_load_job_config(file_format: "BigQueryLoadFormat", overwrite: bool) -> "LoadJobConfig":
    job_config = LoadJobConfig()
    job_config.source_format = _map_bigquery_source_format(file_format)
    job_config.write_disposition = "WRITE_TRUNCATE" if overwrite else "WRITE_APPEND"
    return job_config


def build_arrow_write_stream_payload(
    stream_name: str,
    arrow_table: Any,
    types: Any,
    *,
    max_request_bytes: int = BQ_STORAGE_WRITE_MAX_APPEND_REQUEST_BYTES,
) -> "list[Any]":
    """Build PENDING-stream AppendRowsRequest payloads from an Arrow table (native arrow_rows)."""
    schema_bytes = arrow_table.schema.serialize().to_pybytes()
    requests: list[Any] = []
    for batch in arrow_table.to_batches():
        _append_sized_arrow_requests(
            requests, stream_name, batch, schema_bytes, types, max_request_bytes=max_request_bytes
        )
    return requests


def build_load_job_telemetry(job: "QueryJob", table: str, *, format_label: str) -> "StorageTelemetry":
    try:
        properties = cast("Any", job)._properties
    except AttributeError:
        properties = {}
    load_stats = properties.get("statistics", {}).get("load", {})
    rows_processed = int(load_stats.get("outputRows") or 0)
    bytes_processed = int(load_stats.get("outputBytes") or load_stats.get("inputFileBytes", 0) or 0)
    duration = 0.0
    if job.ended and job.started:
        duration = (job.ended - job.started).total_seconds()
    telemetry: StorageTelemetry = {
        "destination": table,
        "rows_processed": rows_processed,
        "bytes_processed": bytes_processed,
        "duration_s": duration,
        "format": format_label,
    }
    return telemetry


def is_simple_insert(sql: str, expression: "exp.Expr | None" = None, *, allow_parse: bool = True) -> bool:
    """Check if SQL is a simple INSERT VALUES statement.

    Args:
        sql: SQL string to inspect.
        expression: Optional pre-parsed expression to reuse.
        allow_parse: When False, skip parsing and return False if expression is missing.
    """
    if expression is None and not allow_parse:
        return False
    try:
        parsed = expression or sqlglot.parse_one(sql, dialect="bigquery")
        if not isinstance(parsed, exp.Insert):
            return False
        values = parsed.args.get("expression")
        if not isinstance(values, exp.Values):
            return False
        value_tuples = values.expressions
        if len(value_tuples) != 1 or not isinstance(value_tuples[0], exp.Tuple):
            return False
        return all(
            isinstance(item, (exp.Parameter, exp.Placeholder, exp.Var, exp.Literal, exp.Boolean, exp.Null))
            for item in value_tuples[0].expressions
        )
    except Exception:
        return False


def extract_insert_table(sql: str, expression: "exp.Expr | None" = None, *, allow_parse: bool = True) -> str | None:
    """Extract table name from INSERT statement using sqlglot.

    Args:
        sql: SQL string to inspect.
        expression: Optional pre-parsed expression to reuse.
        allow_parse: When False, skip parsing and return None if expression is missing.
    """
    if expression is None and not allow_parse:
        return None
    try:
        parsed = expression or sqlglot.parse_one(sql, dialect="bigquery")
        if isinstance(parsed, exp.Insert):
            table = parsed.find(exp.Table)
            if table:
                parts = []
                if table.catalog:
                    parts.append(table.catalog)
                if table.db:
                    parts.append(table.db)
                parts.append(table.name)
                return ".".join(parts)
    except Exception:
        logger.debug("Failed to extract table name from INSERT statement")
    return None


def resolve_column_names(schema: Any | None, cache: "dict[Any, Any]") -> list[str]:
    """Resolve and cache BigQuery schema column names by field-name tuple.

    Args:
        schema: BigQuery schema object.
        cache: Driver-local cache keyed by the tuple of schema field names.

    Returns:
        Resolved column names.
    """
    if not schema:
        return []

    cache_key = tuple(field.name for field in schema)
    cached = cache.get(cache_key)
    if cached is not None:
        return cast("list[str]", cached)

    column_names = list(cache_key)
    if len(cache) >= COLUMN_CACHE_MAX_SIZE:
        cache.pop(next(iter(cache)))
    cache[cache_key] = column_names
    return column_names


class BigQueryStreamSource:
    """Compiled chunk source streaming dict rows from a BigQuery ``RowIterator`` page by page."""

    __slots__ = ("_chunk_size", "_driver", "_job", "_pages", "_parameters", "_sql")

    def __init__(
        self, driver: "_BigQueryStreamDriver", sql: str, parameters: "StatementParameters", chunk_size: int
    ) -> None:
        self._driver = driver
        self._sql = sql
        self._parameters = parameters
        self._chunk_size = chunk_size
        self._job: QueryJob | None = None
        self._pages: Iterator[Iterable[_BigQueryRow]] | None = None

    def start(self) -> None:
        handler = self._driver.handle_database_exceptions()
        with handler:
            page_size = None if uses_local_bigquery_endpoint(self._driver.connection) else self._chunk_size
            deadline = self._driver._job_retry_deadline
            page_retry = DEFAULT_RETRY.with_timeout(deadline) if deadline > 0 else None
            job = self._driver._run_query_job(self._driver.connection, self._sql, self._parameters)
            result_kwargs: dict[str, Any] = {
                "page_size": page_size,
                "retry": page_retry,
                "job_retry": self._driver._job_retry,
                "timeout": self._driver._job_result_timeout,
            }
            job_result_defaults = getattr(self._driver, "_job_result_kwargs_defaults", None)
            if isinstance(job_result_defaults, dict) and "max_results" in job_result_defaults:
                result_kwargs["max_results"] = job_result_defaults["max_results"]
            row_iterator = job.result(**result_kwargs)
            self._job = job
            self._pages = row_iterator.pages
        self._driver._check_pending_exception(handler)

    def fetch_chunk(self) -> "list[dict[str, Any]]":
        pages = self._pages
        if pages is None:
            return []
        while True:
            handler = self._driver.handle_database_exceptions()
            page: Iterable[_BigQueryRow] | None = None
            with handler:
                page = next(pages, None)
            self._driver._check_pending_exception(handler)
            if page is None:
                return []
            rows = [dict(cast("Mapping[str, Any]", row)) for row in page]
            if rows:
                return rows

    def close(self, error: bool = False) -> None:
        job = self._job
        self._job = None
        self._pages = None
        if job is not None and getattr(job, "state", None) in {"PENDING", "RUNNING"}:
            with contextlib.suppress(Exception):
                job.cancel()


def collect_rows(
    job_result: Any,
    schema: Any | None,
    *,
    column_names: "list[str] | None" = None,
    column_name_cache: "dict[Any, Any] | None" = None,
) -> "tuple[list[Any], list[str]]":
    """Collect BigQuery rows and schema into structured lists.

    Returns raw BigQuery Row objects without copying to dicts.
    Lazy dict materialization is handled by SQLResult when needed.

    Args:
        job_result: BigQuery job result iterator.
        schema: BigQuery schema object (or None).
        column_names: Optional precomputed column names.
        column_name_cache: Optional cache used when column names are not precomputed.

    Returns:
        Tuple of (rows_list, column_names).
    """
    rows_list = job_result if isinstance(job_result, list) else list(iter(job_result))
    if column_names is not None:
        resolved_column_names = column_names
    elif column_name_cache is not None:
        resolved_column_names = resolve_column_names(schema, column_name_cache)
    else:
        resolved_column_names = [field.name for field in schema] if schema else []
    return rows_list, resolved_column_names


def build_dml_rowcount(job: Any, fallback: int) -> int:
    """Resolve affected rowcount for BigQuery DML jobs.

    Args:
        job: BigQuery job object with optional num_dml_affected_rows.
        fallback: Fallback rowcount when job does not expose metadata.

    Returns:
        Resolved rowcount.
    """
    try:
        rowcount = job.num_dml_affected_rows
    except AttributeError:
        return fallback
    if rowcount is None:
        return fallback
    if isinstance(rowcount, int):
        return rowcount
    return fallback


def normalize_script_rowcount(previous: int, job: Any) -> int:
    """Normalize BigQuery script rowcount from the latest job metadata.

    Args:
        previous: Previously recorded rowcount value.
        job: BigQuery job with optional num_dml_affected_rows metadata.

    Returns:
        Updated rowcount value.
    """
    return build_dml_rowcount(job, previous)


def build_profile() -> "DriverParameterProfile":
    """Create the BigQuery driver parameter profile."""

    return DriverParameterProfile(
        name="BigQuery",
        default_style=ParameterStyle.NAMED_AT,
        supported_styles={ParameterStyle.NAMED_AT},
        default_execution_style=ParameterStyle.NAMED_AT,
        supported_execution_styles={ParameterStyle.NAMED_AT},
        has_native_list_expansion=True,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions={
            int: _identity,
            float: _identity,
            bytes: _identity,
            dt.datetime: _identity,
            dt.date: _identity,
            dt.time: _identity,
            Decimal: _identity,
            dict: _identity,
            list: _identity,
            none_type: _return_none,
            TypedParameter: _identity,
            **build_uuid_coercions(),
        },
        default_ast_transformer=build_null_pruning_transform(dialect="bigquery"),
        extras={"json_tuple_strategy": "tuple", "type_coercion_overrides": {list: _identity, tuple: _tuple_to_list}},
        default_dialect="bigquery",
    )


def build_statement_config(*, json_serializer: "Callable[[Any], str] | None" = None) -> StatementConfig:
    """Construct the BigQuery statement configuration with optional JSON serializer."""
    serializer = json_serializer or to_json
    profile = driver_profile
    return build_statement_config_from_profile(
        profile,
        parameter_overrides={"declared_json_coercer": _coerce_declared_json},
        statement_overrides={"dialect": "bigquery"},
        json_serializer=serializer,
    )


def apply_driver_features(
    statement_config: StatementConfig, driver_features: "Mapping[str, Any] | None"
) -> "tuple[StatementConfig, dict[str, Any]]":
    """Apply BigQuery driver feature defaults and extract core options."""
    features: dict[str, Any] = dict(driver_features) if driver_features else {}
    features.setdefault("enable_uuid_conversion", True)
    features.setdefault("json_serializer", to_json)
    if not features["enable_uuid_conversion"]:
        type_coercion_map = dict(statement_config.parameter_config.type_coercion_map)
        for uuid_type in build_uuid_coercions():
            type_coercion_map.pop(uuid_type, None)
        parameter_config = statement_config.parameter_config.replace(type_coercion_map=type_coercion_map)
        statement_config = statement_config.replace(parameter_config=parameter_config)
    return statement_config, features


def create_mapped_exception(error: Any, *, logger: Any | None = None) -> SQLSpecError:
    """Map BigQuery exceptions to SQLSpec exceptions.

    This is a factory function that returns an exception instance rather than
    raising. This pattern is more robust for use in __exit__ handlers and
    avoids issues with exception control flow in different Python versions.

    Mapping priority:
        1. HTTP status codes from BigQuery API
        2. Message pattern matching for specific errors
        3. Default SQLSpecError fallback

    Mapped Statuses:
        * UniqueViolationError: HTTP 409 (Conflict) or "already exists" in message
        * NotFoundError: HTTP 404 (Not Found) or "not found" in message
        * QueryTimeoutError or OperationCancelledError for terminated queries
        * SQLParsingError / DataError / SQLSpecError: HTTP 400 (Bad Request)
        * PermissionDeniedError: HTTP 403 (Forbidden) or "access denied" / "permission denied" in message
        * OperationalError: HTTP 500+ (Server error)

    Args:
        error: The BigQuery exception to map
        logger: Optional logger accepted for adapter signature parity.

    Returns:
        A SQLSpec exception that wraps the original error
    """
    _ = logger
    try:
        status_code = error.code
    except AttributeError:
        status_code = None
    error_msg = str(error).lower()

    if status_code == HTTP_CONFLICT or "already exists" in error_msg:
        return _create_bigquery_error(error, status_code, UniqueViolationError, "resource already exists")

    if status_code == HTTP_NOT_FOUND or "not found" in error_msg:
        return _create_bigquery_error(error, status_code, NotFoundError, "resource not found")

    if isinstance(error, api_exceptions.Cancelled):
        return _create_bigquery_error(error, status_code, OperationCancelledError, "query cancelled")

    if isinstance(error, api_exceptions.RetryError):
        return _create_bigquery_error(error, status_code, QueryTimeoutError, "query retry timeout expired")

    if error_class := _classify_timeout_or_cancellation(error_msg):
        return _create_bigquery_error(error, status_code, error_class, "query terminated")

    if status_code == HTTP_BAD_REQUEST:
        if "syntax" in error_msg or "invalid query" in error_msg:
            return _create_bigquery_error(error, status_code, SQLParsingError, "query syntax error")
        if "type" in error_msg or "format" in error_msg:
            return _create_bigquery_error(error, status_code, DataError, "data error")
        return _create_bigquery_error(error, status_code, SQLSpecError, "error")

    if status_code == HTTP_FORBIDDEN or "access denied" in error_msg or "permission denied" in error_msg:
        return _create_bigquery_error(error, status_code, PermissionDeniedError, "permission denied")

    if status_code and status_code >= HTTP_SERVER_ERROR:
        return _create_bigquery_error(error, status_code, OperationalError, "operational error")

    return _create_bigquery_error(error, status_code, SQLSpecError, "error")


def resolve_export_format(format_hint: "StorageFormat | None") -> str | None:
    """Map the Arrow writer's format default to a native export format."""
    if format_hint is None or format_hint == "parquet":
        return "PARQUET"
    if format_hint == "csv":
        return "CSV"
    if format_hint in {"json", "jsonl"}:
        return "JSON"
    return None


def build_export_statement(sql: str, uri: str, export_format: str, connection: str | None) -> str:
    """Wrap compiled SQL without changing its bound query parameters."""
    connection_clause = ""
    if connection is not None:
        parts = connection.split(".")
        if len(parts) != _CONNECTION_NAME_PARTS or any(
            not part or not all(char.isascii() and (char.isalnum() or char in "-_") for char in part) for part in parts
        ):
            msg = "native_export_connection must be a project.location.connection identifier"
            raise ImproperConfigurationError(msg)
        connection_clause = f" WITH CONNECTION `{connection}`"
    options = f"uri='{uri}', format='{export_format}', overwrite=true"
    if export_format == "CSV":
        options += ", header=true"
    return f"EXPORT DATA{connection_clause} OPTIONS ({options}) AS {sql}"


def build_export_uri(uri: str, format_hint: "StorageFormat | None" = None) -> str:
    """Build a single-leaf-wildcard URI from a resolved storage destination.

    The filename suffix is preserved independently of the selected encoding.
    Directory destinations receive a filename matching the actual format.
    """
    format_name = resolve_export_format(format_hint)
    if format_name is None:
        msg = "Unsupported native BigQuery export format."
        raise ImproperConfigurationError(msg)
    if not uri.isprintable() or any(character in uri for character in ("'", '"', "\\", "?", "#")):
        msg = "BigQuery export URI contains unsafe characters."
        raise ImproperConfigurationError(msg)

    parsed = urlparse(uri)
    scheme = "gs" if parsed.scheme == "gcs" else parsed.scheme
    authority = parsed.netloc
    if (
        scheme not in {"gs", "s3", "azure"}
        or not authority
        or any(not (character.isalnum() or character in ".-_") for character in authority)
    ):
        msg = "BigQuery export requires a supported URI with a valid storage authority."
        raise ImproperConfigurationError(msg)

    path = parsed.path
    if scheme == "azure":
        account = authority.removesuffix(".blob.core.windows.net")
        container = path.lstrip("/").split("/", 1)[0]
        if account == authority or not account or not container or "*" in container:
            msg = "BigQuery Azure export requires an account-qualified Blob Storage URI and container."
            raise ImproperConfigurationError(msg)
        if path.count("/") == 1:
            path += "/"

    parent, _, leaf = path.rpartition("/")
    if "*" in parent or path.count("*") > 1:
        msg = "BigQuery export URI must contain at most one wildcard, in the leaf object name."
        raise ImproperConfigurationError(msg)
    if "*" not in leaf:
        if not leaf:
            extension = "jsonl" if format_name == "JSON" else format_name.lower()
            leaf = f"part-*.{extension}"
        else:
            stem, separator, suffix = leaf.rpartition(".")
            leaf = f"{stem}-*.{suffix}" if stem and separator and suffix else f"{leaf}-*"
    return f"{scheme}://{authority}{parent}/{leaf}"


def uses_local_bigquery_endpoint(connection: "BigQueryConnection") -> bool:
    """Return True when a BigQuery client points at a local emulator endpoint."""
    bq_conn = cast("object", getattr(connection, "_connection", None))
    api_base_url = cast("str | None", getattr(bq_conn, "API_BASE_URL", None)) if bq_conn is not None else None
    if not isinstance(api_base_url, str):
        return False
    try:
        hostname = urlparse(api_base_url).hostname
    except ValueError:
        return False
    return hostname in LOCAL_BIGQUERY_ENDPOINT_HOSTS


def run_query_and_wait(
    connection: "BigQueryConnection",
    sql: str,
    parameters: Any,
    *,
    default_job_config: "QueryJobConfig | None",
    json_serializer: "Callable[[Any], str]",
    retry: "Retry | None" = None,
    wait_timeout: float | None = None,
    polling_timeout: float | None = None,
    job_retry: "Retry | None" = None,
    page_size: int | None = None,
    max_results: int | None = None,
) -> Any:
    """Execute a BigQuery query via query_and_wait and return the row iterator."""
    final_job_config = QueryJobConfig()
    if default_job_config:
        copy_job_config(default_job_config, final_job_config)
    final_job_config.query_parameters = create_parameters(parameters, json_serializer)

    query_kwargs: dict[str, Any] = {"job_config": final_job_config}
    if retry is not None:
        query_kwargs["retry"] = retry
    if wait_timeout is not None:
        query_kwargs["api_timeout"] = wait_timeout
    if polling_timeout is not None:
        query_kwargs["wait_timeout"] = polling_timeout
    if job_retry is not None:
        query_kwargs["job_retry"] = job_retry
    if page_size is not None:
        query_kwargs["page_size"] = page_size
    if max_results is not None:
        query_kwargs["max_results"] = max_results
    return connection.query_and_wait(sql, **query_kwargs)


def resolve_dataset_id(config: Any) -> "str | None":
    """Resolve the dataset identifier from connection configuration or default job config."""
    connection_config = getattr(config, "connection_config", None)
    if isinstance(connection_config, dict):
        dataset_id = connection_config.get("dataset_id")
        if isinstance(dataset_id, str) and dataset_id:
            return dataset_id
    default_job_config = getattr(config, "_default_query_job_config", None)
    if default_job_config is None and isinstance(connection_config, dict):
        default_job_config = connection_config.get("default_query_job_config")
    if default_job_config is None:
        driver_features = getattr(config, "driver_features", None)
        if isinstance(driver_features, dict):
            default_job_config = driver_features.get("default_query_job_config")
    if default_job_config is None:
        return None
    default_dataset = getattr(default_job_config, "default_dataset", None)
    if default_dataset is None:
        return None
    if isinstance(default_dataset, str):
        return default_dataset or None
    resolved_id = getattr(default_dataset, "dataset_id", None)
    if resolved_id:
        return str(resolved_id)
    return str(default_dataset)


class _BigQueryRow(Protocol):
    def items(self) -> "Iterable[tuple[str, object]]": ...


class _BigQueryStreamDriver(Protocol):
    connection: "BigQueryConnection"
    _job_retry: "Retry | None"
    _job_retry_deadline: float
    _job_result_timeout: float | object

    def handle_database_exceptions(self) -> "SyncExceptionHandler": ...

    def _run_query_job(
        self, connection: "BigQueryConnection", sql: str, parameters: "StatementParameters"
    ) -> "QueryJob": ...

    def _check_pending_exception(self, exc_handler: "SyncExceptionHandler") -> None: ...


def _remap_bulk_insert_parameters(
    sql: str, parameters: "list[dict[str, Any]]", expression: "exp.Expr | None" = None, *, allow_parse: bool = True
) -> "list[dict[str, Any]] | None":
    """Validate INSERT VALUES parameter expressions and map parameter keys to target column names."""
    parsed = expression
    if parsed is None and allow_parse:
        try:
            parsed = sqlglot.parse_one(sql, dialect="bigquery")
        except Exception:
            parsed = None
    if not isinstance(parsed, exp.Insert):
        return parameters
    values = parsed.args.get("expression")
    if not isinstance(values, exp.Values) or len(values.expressions) != 1:
        return None
    value_tuple = values.expressions[0]
    if not isinstance(value_tuple, exp.Tuple):
        return None
    param_names: list[str] = []
    for item in value_tuple.expressions:
        if isinstance(item, exp.Parameter):
            inner = item.this
            name = inner.name if isinstance(inner, exp.Expr) else str(inner)
            param_names.append(name.lstrip("@"))
        elif isinstance(item, (exp.Placeholder, exp.Var)):
            param_names.append(item.name.lstrip("@"))
        else:
            return None
    schema_expr = parsed.this
    if not isinstance(schema_expr, exp.Schema) or not schema_expr.expressions:
        return parameters
    col_names = [col.name for col in schema_expr.expressions]
    if len(col_names) != len(param_names):
        return None
    if col_names == param_names:
        return parameters
    remapped: list[dict[str, Any]] = []
    for row in parameters:
        remapped_row: dict[str, Any] = {}
        for col_name, param_name in zip(col_names, param_names, strict=False):
            if param_name in row:
                remapped_row[col_name] = row[param_name]
            elif f"@{param_name}" in row:
                remapped_row[col_name] = row[f"@{param_name}"]
            elif col_name in row:
                remapped_row[col_name] = row[col_name]
            else:
                return None
        remapped.append(remapped_row)
    return remapped


def _has_synthetic_positional_keys(parameters: "list[dict[str, Any]]") -> bool:
    """Return True when the first parameter mapping is keyed only by synthetic positional names.

    Synthetic names are ``param_<int>`` or bare digit strings produced by qmark/positional
    parameter expansion. They do not correspond to the target table's columns, so a Parquet
    column-load cannot be built from them.
    """
    if not parameters:
        return False
    first = parameters[0]
    if not isinstance(first, dict) or not first:
        return False
    return all(
        isinstance(key, str) and (key.isdigit() or (key.startswith("param_") and key[6:].isdigit())) for key in first
    )


def _build_multi_row_insert_script(
    expression: "exp.Expr",
    parameters: "list[dict[str, Any]]",
    literal_inliner: "Callable[[Any, Any, ParameterProfile], tuple[Any, Any]]",
) -> "str | None":
    """Collapse a single-tuple INSERT ... VALUES batch into chunked multi-row statements.

    Args:
        expression: Parsed statement expression.
        parameters: Parameter dictionaries to inline.
        literal_inliner: Callable used to inline literal values.

    Returns:
        Script SQL with one multi-row INSERT per chunk, or None when the statement
        shape does not support multi-row collapsing.
    """
    if not isinstance(expression, exp.Insert):
        return None
    values = expression.args.get("expression")
    if not isinstance(values, exp.Values):
        return None
    value_tuples = values.expressions
    if len(value_tuples) != 1 or not isinstance(value_tuples[0], exp.Tuple):
        return None

    template_tuple = value_tuples[0]
    inlined_tuples: list[exp.Expr] = []
    for param_set in parameters:
        tuple_copy: exp.Expr = template_tuple.copy()
        if param_set:
            transformed, _ = literal_inliner(tuple_copy, param_set, ParameterProfile.empty())
            if not isinstance(transformed, exp.Tuple):
                return None
            tuple_copy = transformed
        inlined_tuples.append(tuple_copy)

    statements: list[str] = []
    for start in range(0, len(inlined_tuples), _MAX_INLINED_INSERT_ROWS):
        chunk = inlined_tuples[start : start + _MAX_INLINED_INSERT_ROWS]
        statement = expression.copy()
        statement_values = statement.args.get("expression")
        if not isinstance(statement_values, exp.Values):
            return None
        statement_values.set("expressions", chunk)
        statements.append(str(statement.sql(dialect="bigquery", copy=False)))
    return ";\n".join(statements)


def _normalize_json_value(value: Any, json_serializer: "Callable[[Any], str] | None" = None) -> Any:
    if json_serializer is None or json_serializer is to_json:
        return normalize_json_builtins(value)
    return from_json(json_serializer(value))


def _create_array_parameter(
    name: str, value: Any, array_type: str, json_serializer: "Callable[[Any], str] | None" = None
) -> "BigQueryParam":
    """Create BigQuery ARRAY parameter.

    Args:
        name: Parameter name.
        value: Array value (converted to list, empty list if None).
        array_type: BigQuery array element type.
        json_serializer: Optional JSON serializer for JSON array elements.

    Returns:
        ArrayQueryParameter instance.
    """
    if value is None:
        normalized_items: list[Any] = []
    else:
        normalized_items = []
        for item in value:
            if item is None:
                normalized_items.append(None)
            elif isinstance(item, Enum):
                normalized_items.append(item.value)
            elif isinstance(item, _UUID_TYPES):
                normalized_items.append(str(item))
            elif array_type == "JSON":
                normalized_items.append(_normalize_json_value(item, json_serializer))
            else:
                normalized_items.append(item)
    return cast("BigQueryParam", bigquery.ArrayQueryParameter(name, array_type, normalized_items))


def _create_json_parameter(
    name: str, value: Any, json_serializer: "Callable[[Any], str] | None" = None
) -> "BigQueryParam":
    """Create a BigQuery JSON parameter.

    The client encodes JSON parameters itself with the standard library, which
    rejects values such as UUID and Decimal. Default serialization normalizes
    values directly into JSON-safe builtins, while custom serializers decode
    their JSON output back into plain containers so the client encodes a JSON
    object rather than a JSON string.

    Args:
        name: Parameter name.
        value: JSON-serializable value.
        json_serializer: Serializer to normalize the value with.

    Returns:
        ScalarQueryParameter with JSON type.
    """
    normalized = _normalize_json_value(value, json_serializer) if value is not None else None
    return cast("BigQueryParam", bigquery.ScalarQueryParameter(name, "JSON", normalized))


def _resolve_declared_element_type(declared_type: "type[Any] | None") -> "str | None":
    if declared_type is None:
        return None
    args = get_args(declared_type)
    element_type = args[0] if args else declared_type
    if isinstance(element_type, type) and issubclass(element_type, Enum):
        first_member = next(iter(element_type), None)
        if first_member is not None:
            member_type, _ = _query_parameter_type(first_member.value)
            return member_type or "STRING"
        return "STRING"
    if element_type in _BQ_TYPE_MAP and element_type not in (list, tuple):
        return _BQ_TYPE_MAP[element_type][0]
    if element_type is dt.datetime:
        return "TIMESTAMP"
    return None


def _query_parameter_type(value: Any, declared_type: "type[Any] | None" = None) -> "tuple[str | None, str | None]":
    """Determine BigQuery parameter type from Python value.

    Args:
        value: Python value to determine BigQuery type for
        declared_type: Type declared on the parameter, used for NULL values
            where the runtime type carries no information.

    Returns:
        Tuple of (parameter_type, array_element_type)
    """
    if isinstance(value, Enum):
        value = value.value

    if isinstance(value, _UUID_TYPES):
        return ("STRING", None)

    if isinstance(value, bigquery.StructQueryParameter):
        return ("STRUCT", None)

    if value is None:
        if isinstance(declared_type, type) and issubclass(declared_type, Enum):
            first_member = next(iter(declared_type), None)
            if first_member is not None:
                return _query_parameter_type(first_member.value)
            return ("STRING", None)
        if declared_type is not None and declared_type in _BQ_TYPE_MAP:
            return _BQ_TYPE_MAP[declared_type]
        if declared_type is dt.datetime:
            return ("TIMESTAMP", None)
        return ("STRING", None)

    value_type = type(value)

    if value_type is dt.datetime:
        return ("TIMESTAMP" if value.tzinfo else "DATETIME", None)

    if value_type in _BQ_TYPE_MAP:
        return _BQ_TYPE_MAP[value_type]

    if isinstance(value, (list, tuple)):
        if not value:
            resolved_elem = _resolve_declared_element_type(declared_type)
            if resolved_elem is not None:
                return ("ARRAY", resolved_elem)
            msg = "Cannot determine BigQuery ARRAY type for empty sequence."
            raise SQLSpecError(msg)
        first_non_null = next((item for item in value if item is not None), None)
        if first_non_null is None:
            resolved_elem = _resolve_declared_element_type(declared_type)
            return ("ARRAY", resolved_elem or "STRING")
        element_type, _ = _query_parameter_type(first_non_null)
        if element_type is None:
            msg = f"Unsupported element type in ARRAY: {type(first_non_null)}"
            raise SQLSpecError(msg)
        return "ARRAY", element_type

    return None, None


def _inline_bigquery_literals(
    expression: "exp.Expr", parameters: Any, inliner: "Callable[[Any, Any, ParameterProfile], tuple[Any, Any]]"
) -> str:
    """Inline literal values into a parsed SQLGlot expression."""
    if not parameters:
        return str(expression.sql(dialect="bigquery"))

    transformed_expression, _ = inliner(expression, parameters, ParameterProfile.empty())
    return str(transformed_expression.sql(dialect="bigquery"))


def _should_retry_bigquery_job(exception: Exception) -> bool:
    """Return True when a BigQuery job exception is safe to retry."""
    if not isinstance(exception, GoogleCloudError):
        return False

    errors = exception.errors if has_errors(exception) and exception.errors is not None else []
    retryable_reasons = {
        "backendError",
        "internalError",
        "jobInternalError",
        "rateLimitExceeded",
        "jobRateLimitExceeded",
    }

    for err in errors:
        if not isinstance(err, dict):
            continue
        reason = err.get("reason")
        message = (err.get("message") or "").lower()
        if reason in retryable_reasons:
            return not ("nonexistent_column" in message or ("column" in message and "not present" in message))

    return False


def _copy_job_config_field(source_config: "QueryJobConfig", target_config: "QueryJobConfig", attr: str) -> None:
    try:
        value = getattr(source_config, attr)
    except (AttributeError, TypeError):
        return
    if value is not None:
        setattr(target_config, attr, value)


def _append_sized_arrow_requests(
    requests: "list[Any]", stream_name: str, batch: Any, schema_bytes: bytes, types: Any, *, max_request_bytes: int
) -> None:
    pending = [batch]
    while pending:
        current = pending.pop(0)
        include_schema = not requests
        request = _build_arrow_append_request(
            stream_name, current, schema_bytes, types, include_stream=include_schema, include_schema=include_schema
        )
        if _append_request_size(request) < max_request_bytes:
            requests.append(request)
            continue
        if current.num_rows <= 1:
            msg = "BigQuery Storage Write API row exceeds the maximum AppendRowsRequest size."
            raise StorageOperationFailedError(msg)
        left_count = current.num_rows // 2
        pending.insert(0, current.slice(left_count, current.num_rows - left_count))
        pending.insert(0, current.slice(0, left_count))


def _build_arrow_append_request(
    stream_name: str, batch: Any, schema_bytes: bytes, types: Any, *, include_stream: bool, include_schema: bool
) -> Any:
    arrow_data = types.AppendRowsRequest.ArrowData(
        rows=types.ArrowRecordBatch(serialized_record_batch=batch.serialize().to_pybytes(), row_count=batch.num_rows)
    )
    if include_schema:
        arrow_data.writer_schema = types.ArrowSchema(serialized_schema=schema_bytes)
    request = types.AppendRowsRequest(arrow_rows=arrow_data)
    if include_stream:
        request.write_stream = stream_name
    return request


def _append_request_size(request: Any) -> int:
    try:
        return int(request._pb.ByteSize())
    except AttributeError:
        arrow_rows = request.arrow_rows
        size = len(arrow_rows.rows.serialized_record_batch)
        size += len(getattr(arrow_rows.writer_schema, "serialized_schema", b"") or b"")
        size += len(getattr(request, "write_stream", "").encode())
        return size


def _map_bigquery_source_format(file_format: "BigQueryLoadFormat | str") -> str:
    if file_format == "parquet":
        return "PARQUET"
    if file_format in {"json", "jsonl"}:
        return "NEWLINE_DELIMITED_JSON"
    if file_format == "csv":
        return "CSV"
    if file_format == "avro":
        return "AVRO"
    if file_format == "orc":
        return "ORC"
    msg = f"BigQuery does not support loading '{file_format}' artifacts via the storage bridge"
    raise StorageCapabilityError(msg, capability="parquet_import_enabled")


def _identity(value: Any) -> Any:
    return value


def _tuple_to_list(value: Any) -> Any:
    if isinstance(value, tuple):
        return list(value)
    return value


def _return_none(_: Any) -> None:
    return None


def _create_bigquery_error(
    error: Any, code: "int | None", error_class: type[SQLSpecError], description: str
) -> SQLSpecError:
    """Create a SQLSpec exception from a BigQuery error.

    Args:
        error: The original BigQuery exception
        code: HTTP status code
        error_class: The SQLSpec exception class to instantiate
        description: Human-readable description of the error type

    Returns:
        A new SQLSpec exception instance with the original as its cause
    """
    code_str = f"[HTTP {code}]" if code else ""
    redacted = redact_connection_secrets(str(error))
    msg = f"BigQuery {description} {code_str}: {redacted}" if code_str else f"BigQuery {description}: {redacted}"
    exc = error_class(msg)
    exc.__cause__ = error
    return exc


def _coerce_declared_json(value: Any, declared_type: str) -> Any:
    """Tag declared JSON and JSONB values so BigQuery emits a JSON query parameter."""
    _ = declared_type
    return TypedParameter(value, type(value), "JSON")


driver_profile: Final = build_profile()

default_statement_config: Final = build_statement_config()


def _positive_int_or_none(value: object, key: str) -> "int | None":
    """Validate that an extension config setting is a positive integer or None."""
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        msg = f"'{key}' must be a positive integer"
        raise ValueError(msg)
    return value


def _bigquery_partition_clauses(
    column: str, *, enabled: bool, expiration_days: "int | None", require_filter: bool
) -> "tuple[str, str]":
    """Build BigQuery PARTITION BY and OPTIONS clauses for table DDL."""
    if not enabled:
        return "", ""
    options: list[str] = []
    if require_filter:
        options.append("require_partition_filter = TRUE")
    if expiration_days is not None:
        options.append(f"partition_expiration_days = {expiration_days}")
    options_clause = f" OPTIONS({', '.join(options)})" if options else ""
    return f" PARTITION BY DATE({column})", options_clause


def _bigquery_additive_target(target: "SchemaTarget") -> "SchemaTarget":
    """Mark NOT NULL and defaulted columns as unsafe, because ALTER TABLE ADD COLUMN cannot add them."""
    from sqlspec.migrations.schema import SchemaTarget

    unsafe = {c.name.casefold() for c in target.create_table.columns if c.not_null or c.default is not None}
    return SchemaTarget(
        target.table_name,
        target.create_table,
        schema=target.schema,
        create_statement=target.create_statement,
        constraint_columns=target.constraint_columns,
        unsafe_add_columns=target.unsafe_add_columns | unsafe,
    )
