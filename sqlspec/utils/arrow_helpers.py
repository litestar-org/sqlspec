"""Arrow conversion helpers for dict-to-Arrow transformations.

This module provides utilities for converting Python dictionaries to Apache Arrow
format, handling empty results, NULL values, and type inference.
"""

import contextlib
import logging
import re
import struct
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from functools import lru_cache
from itertools import islice
from typing import TYPE_CHECKING, Any, Final, Literal, cast, overload

from sqlspec.exceptions import ImproperConfigurationError, SQLBuilderError
from sqlspec.utils.dispatch import TypeDispatcher
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.module_loader import (
    ensure_pandas,
    ensure_polars,
    ensure_pyarrow,
    import_optional,
    import_optional_attr,
)
from sqlspec.utils.type_guards import has_arrow_table_stats, has_get_data
from sqlspec.utils.uuids import uuid_from_bytes

if TYPE_CHECKING:
    from sqlspec.core.result import ArrowResult
    from sqlspec.data_dictionary import DialectConfig
    from sqlspec.storage import StorageTelemetry
    from sqlspec.typing import ArrowRecordBatch, ArrowRecordBatchReader, ArrowTable, PandasDataFrame, PolarsDataFrame

__all__ = (
    "PG_BINARY_COPY_HEADER",
    "PG_BINARY_COPY_TRAILER",
    "arrow_batch_to_rows",
    "arrow_batches_from_async_rows",
    "arrow_batches_from_rows",
    "arrow_reader_to_return_format",
    "arrow_reader_with_deferred_close",
    "arrow_table_column_names",
    "arrow_table_needs_parameter_preparation",
    "arrow_table_num_columns",
    "arrow_table_num_rows",
    "arrow_table_to_pandas",
    "arrow_table_to_polars",
    "arrow_table_to_pylist",
    "arrow_table_to_return_format",
    "arrow_table_to_rows",
    "arrow_type_from_token",
    "build_ingest_telemetry",
    "cast_arrow_table_schema",
    "coerce_arrow_batches",
    "coerce_arrow_table",
    "coerce_oracle_df_to_arrow_batches",
    "coerce_oracle_df_to_arrow_table",
    "convert_dict_to_arrow",
    "convert_dict_to_arrow_with_schema",
    "encode_arrow_batch_pg_binary",
    "ensure_arrow_table",
    "iter_pgcopy_binary_chunks",
    "iter_pgcopy_binary_chunks_async",
    "oracle_df_batches_to_arrow_reader",
    "oracle_df_to_arrow_table",
    "records_to_arrow_table",
    "sql_type_for_category",
    "sql_type_from_arrow_type",
)
logger = get_logger("sqlspec.utils.arrow_helpers")
PG_BINARY_COPY_HEADER: Final[bytes] = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
PG_BINARY_COPY_TRAILER: Final[bytes] = b"\xff\xff"
_PG_DATE_EPOCH_DAYS: Final[int] = 10957
_PG_EPOCH_OFFSET_US: Final[int] = 946_684_800_000_000
_PG_NULL_MARKER: Final[bytes] = b"\xff\xff\xff\xff"
_ARROW_TABLE_COERCER: "TypeDispatcher[Any] | None" = None
_DEFERRED_CLOSE_READER_CLS: "type[Any] | None" = None
_ARROW_SCHEMA_DECISION_CACHE_SIZE = 512
_CONFIG_CATEGORY_DEFAULTS: "dict[str, str]" = {
    "uuid": "UUID",
    "boolean": "BOOLEAN",
    "blob": "BLOB",
    "json": "JSON",
    "text": "TEXT",
}
_PLAIN_CATEGORY_TYPES: "dict[str, str]" = {
    "smallint": "SMALLINT",
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "real": "REAL",
    "date": "DATE",
    "time": "TIME",
    "interval": "INTERVAL",
}
_NAIVE_TIMESTAMP_TYPES: "dict[str, str]" = {
    "mssql": "DATETIME2(6)",
    "bigquery": "DATETIME",
    "sybase": "BIGDATETIME",
    "databricks": "TIMESTAMP_NTZ",
}
_AWARE_TIMESTAMP_TYPES: "dict[str, str]" = {
    "postgres": "TIMESTAMP WITH TIME ZONE",
    "cockroachdb": "TIMESTAMPTZ",
    "duckdb": "TIMESTAMP WITH TIME ZONE",
    "oracle": "TIMESTAMP WITH TIME ZONE",
    "mssql": "DATETIMEOFFSET(6)",
    "sybase": "BIGDATETIME",
    "sqlanywhere": "TIMESTAMP WITH TIME ZONE",
    "snowflake": "TIMESTAMP_TZ",
    "teradata": "TIMESTAMP(6) WITH TIME ZONE",
}
_BOUNDED_KEY_TEXT_DIALECTS: "frozenset[str]" = frozenset({
    "mysql",
    "mariadb",
    "oracle",
    "mssql",
    "db2",
    "sybase",
    "sqlanywhere",
    "teradata",
})
_KEY_TEXT_LENGTH = 255
_DEFAULT_DECIMAL_PRECISION = 38
_DEFAULT_DECIMAL_SCALE = 9
_DECIMAL_MAX_PRECISION: "dict[str, int]" = {
    "databricks": 38,
    "snowflake": 38,
    "sybase": 38,
    "sqlanywhere": 127,
    "duckdb": 38,
    "mssql": 38,
    "oracle": 38,
    "db2": 31,
    "mysql": 65,
    "mariadb": 65,
    "postgres": 1000,
    "cockroachdb": 1000,
    "bigquery": 76,
    "teradata": 38,
}
_SPANNER_NUMERIC_SCALE = 9
_SPANNER_NUMERIC_INTEGER_DIGITS = 29
_BIGQUERY_NUMERIC_MAX_PRECISION = 38
_BIGQUERY_NUMERIC_MAX_SCALE = 9
_BIGQUERY_BIGNUMERIC_MAX_PRECISION = 76
_ARROW_TOKEN_FACTORIES: "dict[str, Callable[[Any], Any]]" = {
    "bool": lambda pa: pa.bool_(),
    "int16": lambda pa: pa.int16(),
    "int32": lambda pa: pa.int32(),
    "int64": lambda pa: pa.int64(),
    "float32": lambda pa: pa.float32(),
    "float64": lambda pa: pa.float64(),
    "decimal": lambda pa: pa.decimal128(38, 9),
    "string": lambda pa: pa.string(),
    "binary": lambda pa: pa.binary(),
    "date": lambda pa: pa.date32(),
    "time": lambda pa: pa.time64("us"),
    "timestamp": lambda pa: pa.timestamp("us"),
    "timestamptz": lambda pa: pa.timestamp("us", tz="UTC"),
    "duration": lambda pa: pa.duration("us"),
}
_DECIMAL128_MAX_PRECISION = 38
_DECIMAL256_MAX_PRECISION = 76
_DECIMAL_TOKEN_PATTERN: Final[re.Pattern[str]] = re.compile(r"^decimal\((\d+),(\d+)\)$")
_PINNABLE_NULL_TOKENS: Final[frozenset[str]] = frozenset({
    "bool",
    "int16",
    "int32",
    "int64",
    "float32",
    "float64",
    "date",
    "timestamp",
    "timestamptz",
})


@overload
def convert_dict_to_arrow(
    data: "list[dict[str, Any]]",
    return_format: Literal["table"] = "table",
    batch_size: int | None = None,
    column_types: "Mapping[str, str] | None" = None,
) -> "ArrowTable": ...


@overload
def convert_dict_to_arrow(
    data: "list[dict[str, Any]]",
    return_format: Literal["reader"],
    batch_size: int | None = None,
    column_types: "Mapping[str, str] | None" = None,
) -> "ArrowRecordBatchReader": ...


@overload
def convert_dict_to_arrow(
    data: "list[dict[str, Any]]",
    return_format: Literal["batch"],
    batch_size: int | None = None,
    column_types: "Mapping[str, str] | None" = None,
) -> "ArrowRecordBatch": ...


@overload
def convert_dict_to_arrow(
    data: "list[dict[str, Any]]",
    return_format: Literal["batches"],
    batch_size: int | None = None,
    column_types: "Mapping[str, str] | None" = None,
) -> "list[ArrowRecordBatch]": ...


def convert_dict_to_arrow(
    data: "list[dict[str, Any]]",
    return_format: Literal["table", "reader", "batch", "batches"] = "table",
    batch_size: int | None = None,
    column_types: "Mapping[str, str] | None" = None,
) -> "ArrowTable | ArrowRecordBatch | ArrowRecordBatchReader | list[ArrowRecordBatch]":
    """Convert list of dictionaries to Arrow Table or RecordBatch.

    Handles empty results, NULL values, and automatic type inference.
    Used by adapters that don't have native Arrow support to convert
    dict-based results to Arrow format.

    Args:
        data: List of dictionaries (one per row).
        return_format: Output format - "table" for Table, "batch"/"batches" for RecordBatch.
            "reader" returns a RecordBatchReader.
        batch_size: Chunk size for batching (used when return_format="batch"/"batches").
        column_types: Optional column name to neutral type-token map reported by the
            adapter. Used to type columns that are NULL in every row and would
            otherwise infer as Arrow ``null``.

    Returns:
        ArrowTable or ArrowRecordBatch depending on return_format.
    """
    ensure_pyarrow()
    import pyarrow as pa

    if not data:
        empty_schema = pa.schema([])
        empty_table = pa.Table.from_pydict({}, schema=empty_schema)

        if return_format == "reader":
            return pa.RecordBatchReader.from_batches(empty_table.schema, empty_table.to_batches())

        if return_format == "batches":
            return []

        if return_format == "batch":
            batches = empty_table.to_batches(max_chunksize=batch_size)
            return batches[0] if batches else pa.RecordBatch.from_pydict({})

        return empty_table
    arrow_table = _resolve_null_columns(pa.Table.from_pylist(data), column_types)

    if return_format == "reader":
        batches = arrow_table.to_batches(max_chunksize=batch_size)
        return pa.RecordBatchReader.from_batches(arrow_table.schema, batches)

    if return_format == "batches":
        return arrow_table.to_batches(max_chunksize=batch_size)

    if return_format == "batch":
        batches = arrow_table.to_batches(max_chunksize=batch_size)
        return batches[0] if batches else pa.RecordBatch.from_pydict({})

    return arrow_table


def arrow_type_from_token(token: str) -> Any:
    """Return the pyarrow type for a neutral column-type token.

    Unknown tokens resolve to ``string`` so an adapter reporting a type this
    module does not model degrades to the safe fallback rather than raising.
    Exact ``decimal(P,S)`` tokens resolve to ``decimal128`` for ``P <= 38``
    and ``decimal256`` for ``38 < P <= 76``.
    """
    import pyarrow as pa

    factory = _ARROW_TOKEN_FACTORIES.get(token)
    if factory is not None:
        return factory(pa)
    parsed_decimal = _parse_decimal_token(token)
    if parsed_decimal is not None:
        precision, scale = parsed_decimal
        if precision <= _DECIMAL128_MAX_PRECISION:
            return pa.decimal128(precision, scale)
        return pa.decimal256(precision, scale)
    return pa.string()


def sql_type_from_arrow_type(arrow_type: Any, dialect: str | None = None) -> str:
    """Return a SQL column type string for a PyArrow DataType.

    Args:
        arrow_type: PyArrow DataType instance.
        dialect: Optional target SQL dialect name.

    Returns:
        Dialect-optimal or standard SQL type string.
    """
    ensure_pyarrow()
    import pyarrow as pa

    if _arrow_type_is_uuid(arrow_type):
        return sql_type_for_category("uuid", dialect)

    unwrapped = arrow_type
    if pa.types.is_dictionary(unwrapped):
        unwrapped = unwrapped.value_type
    is_extension = getattr(pa.types, "is_extension", None)
    if is_extension is not None and is_extension(unwrapped) and not _arrow_type_is_uuid(unwrapped):
        unwrapped = unwrapped.storage_type

    if _arrow_type_is_uuid(unwrapped):
        return sql_type_for_category("uuid", dialect)
    if pa.types.is_decimal(unwrapped):
        return sql_type_for_category("decimal", dialect, precision=unwrapped.precision, scale=unwrapped.scale)
    if pa.types.is_timestamp(unwrapped):
        return sql_type_for_category("timestamptz" if getattr(unwrapped, "tz", None) else "timestamp", dialect)
    return sql_type_for_category(_arrow_type_category(pa, unwrapped), dialect)


def sql_type_for_category(
    category: str, dialect: str | None = None, *, precision: int | None = None, scale: int | None = None
) -> str:
    """Return a dialect-aware SQL column type for a neutral value category.

    This is the single mapping shared by Arrow schema conversion and Python value
    inference. Categories are ``uuid``, ``boolean``, ``smallint``, ``integer``,
    ``bigint``, ``real``, ``double``, ``decimal``, ``date``, ``time``,
    ``timestamp`` (naive), ``timestamptz`` (timezone-aware), ``interval``,
    ``blob``, ``json``, ``text``, and ``key_text`` (text used in a primary key,
    which must be bounded on engines that cannot index unbounded text).

    Args:
        category: Neutral value category.
        dialect: Optional target SQL dialect name.
        precision: Decimal precision for the ``decimal`` category.
        scale: Decimal scale for the ``decimal`` category.

    Returns:
        Dialect-specific SQL type string.

    Raises:
        SQLBuilderError: When a decimal precision exceeds what the dialect can store exactly.
    """
    config = _resolve_dialect_config(dialect)
    name = config.name if config is not None else None
    if category in _CONFIG_CATEGORY_DEFAULTS:
        return config.get_optimal_type(category) if config is not None else _CONFIG_CATEGORY_DEFAULTS[category]
    if category == "key_text":
        if name in _BOUNDED_KEY_TEXT_DIALECTS and config is not None:
            return config.get_optimal_type("varchar", length=_KEY_TEXT_LENGTH)
        return config.get_optimal_type("text") if config is not None else "TEXT"
    if category == "double":
        if name in {"databricks", "duckdb", "mysql", "mariadb"}:
            return "DOUBLE"
        if name in {"bigquery", "spanner"} and config is not None:
            return config.get_optimal_type("float")
        return "DOUBLE PRECISION"
    if category == "decimal":
        return _decimal_sql_type(name, precision, scale)
    if category == "timestamp":
        return _NAIVE_TIMESTAMP_TYPES.get(name or "", "TIMESTAMP")
    if category == "timestamptz":
        if name is None:
            return "TIMESTAMP WITH TIME ZONE"
        return _AWARE_TIMESTAMP_TYPES.get(name, "TIMESTAMP")
    if category in _PLAIN_CATEGORY_TYPES:
        return _PLAIN_CATEGORY_TYPES[category]
    msg = f"Unknown SQL type category: {category!r}"
    raise SQLBuilderError(msg)


def convert_dict_to_arrow_with_schema(
    data: "list[dict[str, Any]]",
    return_format: Literal["table", "reader", "batch", "batches"] = "table",
    batch_size: int | None = None,
    arrow_schema: Any = None,
    column_types: "Mapping[str, str] | None" = None,
    column_names: "Sequence[str] | None" = None,
) -> "ArrowTable | ArrowRecordBatch | ArrowRecordBatchReader | list[ArrowRecordBatch]":
    """Convert dict rows to Arrow, optionally casting to an explicit schema.

    An explicit ``arrow_schema`` always wins; ``column_types`` only fills in
    columns that would otherwise infer as Arrow ``null``. Empty results retain
    ``column_names`` with reported types or Arrow ``null`` when types are unknown.
    """
    table = convert_dict_to_arrow(data, return_format="table", batch_size=batch_size, column_types=column_types)
    if arrow_schema is not None or (not data and column_names):
        import pyarrow as pa

        if arrow_schema is not None:
            if not isinstance(arrow_schema, pa.Schema):
                msg = f"arrow_schema must be a pyarrow.Schema, got {type(arrow_schema).__name__}"
                raise TypeError(msg)
            if not data:
                table = pa.Table.from_pydict({name: [] for name in arrow_schema.names}, schema=arrow_schema)
            else:
                table = table.cast(arrow_schema)
        else:
            hints = column_types or {}
            schema = pa.schema([
                (name, arrow_type_from_token(hints[name]) if name in hints else pa.null())
                for name in column_names or ()
            ])
            table = pa.Table.from_pydict({name: [] for name in schema.names}, schema=schema)
    return arrow_table_to_return_format(table, return_format=return_format, batch_size=batch_size)


def arrow_batches_from_rows(
    rows: "Iterator[dict[str, Any]]",
    *,
    batch_size: int,
    arrow_schema: Any = None,
    integer_may_widen: bool = False,
    on_read_ahead: "Callable[[tuple[str, ...]], None] | None" = None,
) -> "ArrowRecordBatchReader | None":
    """Convert a synchronous row iterator into a lazy Arrow RecordBatchReader.

    Args:
        rows: Synchronous iterator yielding row dictionaries.
        batch_size: Maximum number of rows to convert per batch.
        arrow_schema: Optional explicit PyArrow schema overriding inference.
        integer_may_widen: Whether top-level integer columns may widen to floats in later chunks.
        on_read_ahead: Optional callback receiving unsettled column names when read-ahead occurs.

    Returns:
        A ``pyarrow.RecordBatchReader`` streaming converted batches, or ``None`` when ``rows`` is empty.

    Raises:
        ValueError: When ``batch_size < 1``.
        TypeError: When ``arrow_schema`` is provided and is not a ``pyarrow.Schema``.
    """
    if batch_size < 1:
        msg = "batch_size must be greater than or equal to 1"
        raise ValueError(msg)

    ensure_pyarrow()
    import pyarrow as pa

    if arrow_schema is not None and not isinstance(arrow_schema, pa.Schema):
        _close_sync_rows(rows)
        msg = f"arrow_schema must be a pyarrow.Schema, got {type(arrow_schema).__name__}"
        raise TypeError(msg)

    try:
        iterator = iter(rows)
        first_chunk = list(islice(iterator, batch_size))
        if not first_chunk:
            _close_sync_rows(rows)
            return None

        raw_types = getattr(rows, "column_types", None)
        column_types: Mapping[str, str] | None = raw_types if isinstance(raw_types, Mapping) else None
        probe = pa.Table.from_pylist(first_chunk)

        if arrow_schema is not None:
            _reject_lost_struct_fields(probe.schema, arrow_schema)
            first_table = cast(
                "ArrowTable",
                convert_dict_to_arrow_with_schema(
                    first_chunk, return_format="table", arrow_schema=arrow_schema, column_types=column_types
                ),
            )
            schema = first_table.schema
        else:
            declared = _declared_types(probe.schema, column_types)
            unsettled = tuple(
                field.name
                for field in probe.schema
                if field.name not in declared and _type_is_unsettled(field.type, integer_may_widen=integer_may_widen)
            )
            if unsettled:
                log_with_context(
                    logger, logging.INFO, "storage.export.read_ahead", columns=list(unsettled), mode="sync"
                )
                if on_read_ahead is not None:
                    on_read_ahead(unsettled)
                tables = [probe]
                while True:
                    next_chunk = list(islice(iterator, batch_size))
                    if not next_chunk:
                        break
                    tables.append(pa.Table.from_pylist(next_chunk))
                _close_sync_rows(rows)
                combined = _resolve_null_columns(pa.concat_tables(tables, promote_options="permissive"), column_types)
                if declared:
                    declared_schema = pa.schema([
                        field.with_type(declared[field.name]) if field.name in declared else field
                        for field in combined.schema
                    ])
                    combined = combined.cast(declared_schema)
                return pa.RecordBatchReader.from_batches(combined.schema, combined.to_batches(max_chunksize=batch_size))

            if declared:
                pinned_schema = pa.schema([
                    field.with_type(declared[field.name]) if field.name in declared else field for field in probe.schema
                ])
                first_table = probe.cast(pinned_schema)
            else:
                first_table = probe
            schema = first_table.schema
    except BaseException:
        _close_sync_rows(rows)
        raise

    explicit = arrow_schema is not None
    rows_closed = False

    def _close_rows_once() -> None:
        nonlocal rows_closed
        if not rows_closed:
            rows_closed = True
            _close_sync_rows(rows)

    def _iter_batches() -> "Iterator[ArrowRecordBatch]":
        try:
            yield from first_table.to_batches(max_chunksize=batch_size)
            while True:
                later_chunk = list(islice(iterator, batch_size))
                if not later_chunk:
                    break
                later_table = _convert_later_chunk(later_chunk, schema, explicit=explicit)
                yield from later_table.to_batches(max_chunksize=batch_size)
        finally:
            _close_rows_once()

    return arrow_reader_with_deferred_close(
        pa.RecordBatchReader.from_batches(schema, _iter_batches()), _close_rows_once
    )


async def arrow_batches_from_async_rows(
    rows: "AsyncIterator[dict[str, Any]]",
    *,
    batch_size: int,
    arrow_schema: Any = None,
    integer_may_widen: bool = False,
    on_read_ahead: "Callable[[tuple[str, ...]], None] | None" = None,
) -> "AsyncIterator[ArrowRecordBatch] | None":
    """Convert an asynchronous row iterator into an async Arrow RecordBatch iterator.

    Args:
        rows: Asynchronous iterator yielding row dictionaries.
        batch_size: Maximum number of rows to convert per batch.
        arrow_schema: Optional explicit PyArrow schema overriding inference.
        integer_may_widen: Whether top-level integer columns may widen to floats in later chunks.
        on_read_ahead: Optional callback receiving unsettled column names when read-ahead occurs.

    Returns:
        An async iterator yielding ``pyarrow.RecordBatch`` objects, or ``None`` when ``rows`` is empty.

    Raises:
        ValueError: When ``batch_size < 1``.
        TypeError: When ``arrow_schema`` is provided and is not a ``pyarrow.Schema``.
    """
    if batch_size < 1:
        msg = "batch_size must be greater than or equal to 1"
        raise ValueError(msg)

    ensure_pyarrow()
    import pyarrow as pa

    if arrow_schema is not None and not isinstance(arrow_schema, pa.Schema):
        await _aclose_async_rows(rows)
        msg = f"arrow_schema must be a pyarrow.Schema, got {type(arrow_schema).__name__}"
        raise TypeError(msg)

    try:
        iterator = aiter(rows)
        first_chunk = await _read_async_chunk(iterator, batch_size)
        if not first_chunk:
            await _aclose_async_rows(rows)
            return None

        raw_types = getattr(rows, "column_types", None)
        column_types: Mapping[str, str] | None = raw_types if isinstance(raw_types, Mapping) else None
        probe = pa.Table.from_pylist(first_chunk)

        if arrow_schema is not None:
            _reject_lost_struct_fields(probe.schema, arrow_schema)
            first_table = cast(
                "ArrowTable",
                convert_dict_to_arrow_with_schema(
                    first_chunk, return_format="table", arrow_schema=arrow_schema, column_types=column_types
                ),
            )
            schema = first_table.schema
        else:
            declared = _declared_types(probe.schema, column_types)
            unsettled = tuple(
                field.name
                for field in probe.schema
                if field.name not in declared and _type_is_unsettled(field.type, integer_may_widen=integer_may_widen)
            )
            if unsettled:
                log_with_context(
                    logger, logging.INFO, "storage.export.read_ahead", columns=list(unsettled), mode="async"
                )
                if on_read_ahead is not None:
                    on_read_ahead(unsettled)
                tables = [probe]
                while True:
                    next_chunk = await _read_async_chunk(iterator, batch_size)
                    if not next_chunk:
                        break
                    tables.append(pa.Table.from_pylist(next_chunk))
                await _aclose_async_rows(rows)
                combined = _resolve_null_columns(pa.concat_tables(tables, promote_options="permissive"), column_types)
                if declared:
                    declared_schema = pa.schema([
                        field.with_type(declared[field.name]) if field.name in declared else field
                        for field in combined.schema
                    ])
                    combined = combined.cast(declared_schema)
                read_ahead_batches = combined.to_batches(max_chunksize=batch_size)

                async def _iter_read_ahead() -> "AsyncIterator[ArrowRecordBatch]":
                    for batch in read_ahead_batches:
                        yield batch

                return _AsyncRowBatchIterator(_iter_read_ahead(), None)

            if declared:
                pinned_schema = pa.schema([
                    field.with_type(declared[field.name]) if field.name in declared else field for field in probe.schema
                ])
                first_table = probe.cast(pinned_schema)
            else:
                first_table = probe
            schema = first_table.schema
    except BaseException:
        await _aclose_async_rows(rows)
        raise

    explicit = arrow_schema is not None

    async def _iter_pinned() -> "AsyncIterator[ArrowRecordBatch]":
        for batch in first_table.to_batches(max_chunksize=batch_size):
            yield batch
        while True:
            later_chunk = await _read_async_chunk(iterator, batch_size)
            if not later_chunk:
                break
            later_table = _convert_later_chunk(later_chunk, schema, explicit=explicit)
            for batch in later_table.to_batches(max_chunksize=batch_size):
                yield batch

    return _AsyncRowBatchIterator(_iter_pinned(), rows)


def records_to_arrow_table(
    records: "Iterable[Mapping[str, Any]] | Iterable[Iterable[Any]]", columns: "list[str] | None"
) -> "ArrowTable":
    """Normalize mapping or positional records into a PyArrow table for ingest."""
    ensure_pyarrow()
    import pyarrow as pa

    materialized = list(records)
    if not materialized:
        msg = "load_from_records requires at least one record."
        raise ImproperConfigurationError(msg)

    first = materialized[0]
    if isinstance(first, Mapping):
        resolved = columns if columns is not None else list(first.keys())
        expected = set(resolved)
        for record in materialized:
            if not isinstance(record, Mapping):
                msg = "load_from_records mapping records must all be mappings."
                raise ImproperConfigurationError(msg)
            if record.keys() != expected:
                msg = "load_from_records mapping records must all share the same keys."
                raise ImproperConfigurationError(msg)
        mapping_records = cast("list[Mapping[str, Any]]", materialized)
        table = pa.Table.from_pylist(mapping_records)
        return table if columns is None else table.select(resolved)

    if columns is None:
        msg = "load_from_records requires columns when records are positional sequences."
        raise ImproperConfigurationError(msg)

    row_values = [tuple(record) for record in materialized]
    if any(len(row) != len(columns) for row in row_values):
        msg = "load_from_records positional records must match the number of columns."
        raise ImproperConfigurationError(msg)
    try:
        arrays = [pa.array(values) for values in zip(*row_values, strict=True)]
    except ValueError as exc:
        msg = "load_from_records positional records must match the number of columns."
        raise ImproperConfigurationError(msg) from exc
    return pa.Table.from_arrays(arrays, names=columns)


def coerce_arrow_table(source: "ArrowResult | Any") -> "ArrowTable":
    """Coerce various sources to a PyArrow Table.

    Accepts ``ArrowResult`` (any ``ArrowReturnFormat`` payload), ``pyarrow.Table``,
    ``pyarrow.RecordBatch``, ``pyarrow.RecordBatchReader``, ``__arrow_c_stream__``
    providers, sequences/iterables of ``pyarrow.RecordBatch``, column mappings,
    and row-dict iterables.
    """
    ensure_pyarrow()

    as_table = getattr(source, "_as_table", None)
    if callable(as_table):
        return cast("ArrowTable", as_table())
    if has_get_data(source):
        return _coerce_arrow_table_value(source.get_data())
    return _coerce_arrow_table_value(source)


def coerce_arrow_batches(
    source: "ArrowResult | Any", *, batch_size: int = 65_536
) -> "tuple[list[str], Iterator[ArrowRecordBatch]]":
    """Coerce an Arrow source into column names and a lazy RecordBatch iterator.

    Streams ``pyarrow.RecordBatchReader``, ``__arrow_c_stream__``, and
    ``pyarrow.RecordBatch`` sequences/iterables without materializing a full
    table into memory.

    Args:
        source: ArrowResult, RecordBatchReader, RecordBatch, Table, RecordBatch
            sequence/iterable, C stream, or dict/row iterable.
        batch_size: Maximum rows per batch when splitting an in-memory Table.

    Returns:
        Tuple of ``(column_names, batch_iterator)``.
    """
    ensure_pyarrow()
    import pyarrow as pa

    cached_table = getattr(source, "_cached_table", None)
    if cached_table is not None:
        return list(cached_table.schema.names), iter(cached_table.to_batches(max_chunksize=batch_size))
    unwrapped = source.get_data() if has_get_data(source) else source
    if isinstance(unwrapped, pa.RecordBatchReader):
        return list(unwrapped.schema.names), iter(unwrapped)
    if isinstance(unwrapped, pa.RecordBatch):
        return list(unwrapped.schema.names), iter((unwrapped,))
    if isinstance(unwrapped, pa.Table):
        return list(unwrapped.schema.names), iter(unwrapped.to_batches(max_chunksize=batch_size))
    if hasattr(unwrapped, "__arrow_c_stream__"):
        reader = pa.RecordBatchReader.from_stream(cast("Any", unwrapped))
        return list(reader.schema.names), iter(reader)
    if isinstance(unwrapped, Sequence) and not isinstance(unwrapped, (str, bytes, bytearray)):
        if not unwrapped:
            return [], iter(())
        if isinstance(unwrapped[0], pa.RecordBatch):
            if not all(isinstance(item, pa.RecordBatch) for item in unwrapped):
                msg = "RecordBatch sequence must contain only pyarrow.RecordBatch instances"
                raise TypeError(msg)
            return list(unwrapped[0].schema.names), iter(unwrapped)
    elif isinstance(unwrapped, Iterable) and not isinstance(unwrapped, (Mapping, str, bytes, bytearray)):
        iterator = iter(unwrapped)
        try:
            first = next(iterator)
        except StopIteration:
            return [], iter(())
        if isinstance(first, pa.RecordBatch):
            return list(first.schema.names), _iter_validated_record_batches(first, iterator)
        table = pa.Table.from_pylist([first, *iterator])
        return list(table.schema.names), iter(table.to_batches(max_chunksize=batch_size))
    table = _coerce_arrow_table_value(unwrapped)
    return list(table.schema.names), iter(table.to_batches(max_chunksize=batch_size))


def arrow_batch_to_rows(batch: "ArrowRecordBatch", columns: "list[str] | None" = None) -> "list[tuple[Any, ...]]":
    """Convert a single Arrow RecordBatch to a list of row tuples.

    Args:
        batch: Arrow RecordBatch to extract rows from.
        columns: Optional subset or ordering of column names.

    Returns:
        List of row tuples for the batch.
    """
    ensure_pyarrow()
    resolved_columns = columns or list(batch.schema.names)
    if not resolved_columns or batch.num_rows == 0:
        return []
    col_data = [batch.column(col).to_pylist() for col in resolved_columns]
    if not col_data or not col_data[0]:
        return []
    return [tuple(row) for row in zip(*col_data, strict=False)]


def ensure_arrow_table(data: Any) -> "ArrowTable":
    """Ensure data is a PyArrow Table."""
    ensure_pyarrow()
    import pyarrow as pa

    if isinstance(data, pa.Table):
        return data
    msg = f"Expected an Arrow Table, but got {type(data).__name__}"
    raise TypeError(msg)


def cast_arrow_table_schema(table: "ArrowTable", arrow_schema: Any) -> "ArrowTable":
    """Cast an Arrow table to a provided schema.

    Args:
        table: Arrow table to cast.
        arrow_schema: Optional pyarrow.Schema for casting.

    Returns:
        Arrow table with updated schema.

    Raises:
        TypeError: If arrow_schema is not a pyarrow.Schema instance.
    """
    if arrow_schema is None:
        return table

    ensure_pyarrow()
    import pyarrow as pa

    if not isinstance(arrow_schema, pa.Schema):
        msg = f"arrow_schema must be a pyarrow.Schema, got {type(arrow_schema).__name__}"
        raise TypeError(msg)
    return table.cast(arrow_schema)


def arrow_table_to_return_format(
    table: "ArrowTable",
    return_format: Literal["table", "reader", "batch", "batches"] = "table",
    batch_size: int | None = None,
) -> "ArrowTable | ArrowRecordBatch | ArrowRecordBatchReader | list[ArrowRecordBatch]":
    """Convert an Arrow table into the requested return format.

    Args:
        table: Arrow table to convert.
        return_format: Output format (table, reader, batch, batches).
        batch_size: Batch size for reader/batch outputs.

    Returns:
        Converted Arrow data in the requested format.
    """
    ensure_pyarrow()
    import pyarrow as pa

    if return_format == "table":
        return table

    batches = table.to_batches(max_chunksize=batch_size)
    if return_format == "reader":
        return pa.RecordBatchReader.from_batches(table.schema, batches)
    if return_format == "batches":
        return batches
    return batches[0] if batches else pa.RecordBatch.from_pylist([], schema=table.schema)


def arrow_table_to_rows(
    table: "ArrowTable", columns: "list[str] | None" = None
) -> "tuple[list[str], list[tuple[Any, ...]]]":
    """Convert Arrow table to column names and row tuples."""
    ensure_pyarrow()
    resolved_columns = columns or list(table.column_names)
    if not resolved_columns:
        msg = "Arrow table has no columns to import"
        raise ValueError(msg)

    col_data = [table.column(col).to_pylist() for col in resolved_columns]
    if not col_data or not col_data[0]:
        return resolved_columns, []

    records: list[tuple[Any, ...]] = [tuple(row) for row in zip(*col_data, strict=False)]
    return resolved_columns, records


def arrow_table_needs_parameter_preparation(table: "ArrowTable | ArrowRecordBatch") -> bool:
    """Return whether Arrow rows may emit nested values needing driver preparation."""
    return _arrow_schema_needs_preparation(table.schema)


def arrow_table_to_pylist(
    table: "ArrowTable | ArrowRecordBatch", *, decode_arrow_extension_types: bool = False
) -> "list[dict[str, Any]]":
    """Convert Arrow data to dictionaries and optionally decode opaque UUID fields."""
    if not decode_arrow_extension_types or not _arrow_schema_has_opaque_uuid(table.schema):
        return table.to_pylist()

    column_values = [
        _arrow_uuid_column_to_pylist(table.column(index), field.type) for index, field in enumerate(table.schema)
    ]
    return [dict(zip(table.column_names, row, strict=False)) for row in zip(*column_values, strict=False)]


def arrow_table_column_names(table: "ArrowTable") -> "list[str]":
    """Return Arrow table column names."""
    return list(table.column_names)


def arrow_table_num_rows(table: "ArrowTable") -> int:
    """Return Arrow table row count."""
    return int(table.num_rows)


def arrow_table_num_columns(table: "ArrowTable") -> int:
    """Return Arrow table column count."""
    return int(table.num_columns)


def arrow_table_to_pandas(table: "ArrowTable") -> "PandasDataFrame":
    """Convert Arrow table to pandas DataFrame."""
    ensure_pandas()
    import pandas as pd

    result = table.to_pandas()
    if not isinstance(result, pd.DataFrame):
        msg = f"Expected a pandas DataFrame, but got {type(result).__name__}"
        raise TypeError(msg)
    return result


def arrow_table_to_polars(table: "ArrowTable") -> "PolarsDataFrame":
    """Convert Arrow table to Polars DataFrame."""
    ensure_polars()
    import polars as pl

    result = pl.from_arrow(table)
    if not isinstance(result, pl.DataFrame):
        msg = f"Expected a Polars DataFrame, but got {type(result).__name__}"
        raise TypeError(msg)
    return result


def build_ingest_telemetry(table: "ArrowTable", *, format_label: str = "arrow") -> "StorageTelemetry":
    """Build telemetry dict from Arrow table statistics."""
    if has_arrow_table_stats(table):
        rows = int(table.num_rows)
        bytes_processed = int(table.nbytes)
    else:
        rows = 0
        bytes_processed = 0
    return {"rows_processed": rows, "bytes_processed": bytes_processed, "format": format_label}


def arrow_reader_with_deferred_close(reader: Any, close_callback: "Callable[[], None]") -> "ArrowRecordBatchReader":
    """Wrap a RecordBatchReader so close_callback fires on close, exhaustion, or error."""
    ensure_pyarrow()
    import pyarrow as pa

    iterator = _DeferredCloseBatchIterator(reader, close_callback)
    base_reader = pa.RecordBatchReader.from_batches(reader.schema, iterator)
    reader_cls = _get_deferred_close_reader_cls()
    return cast("ArrowRecordBatchReader", reader_cls(base_reader, iterator.close))


def arrow_reader_to_return_format(
    reader: Any,
    return_format: Literal["table", "reader", "batch", "batches"] = "reader",
    batch_size: "int | None" = None,
    arrow_schema: Any = None,
) -> "tuple[Any, int]":
    """Shape a RecordBatchReader into the requested Arrow payload and row count.

    Returns -1 as the row count for lazily-streamed reader payloads.
    """
    ensure_pyarrow()
    import pyarrow as pa

    if not isinstance(reader, pa.RecordBatchReader):
        msg = f"Expected a pyarrow.RecordBatchReader, got {type(reader).__name__}"
        raise TypeError(msg)
    if arrow_schema is not None:
        if not isinstance(arrow_schema, pa.Schema):
            reader_close = getattr(reader, "close", None)
            if callable(reader_close):
                with contextlib.suppress(Exception):
                    reader_close()
            msg = f"arrow_schema must be a pyarrow.Schema, got {type(arrow_schema).__name__}"
            raise TypeError(msg)
        try:
            reader = reader.cast(arrow_schema)
        except BaseException:
            reader_close = getattr(reader, "close", None)
            if callable(reader_close):
                with contextlib.suppress(Exception):
                    reader_close()
            raise
    if return_format == "reader":
        return reader, -1
    try:
        if return_format == "batches":
            batches = list(reader)
            return batches, sum(batch.num_rows for batch in batches)
        table = reader.read_all()
        shaped = arrow_table_to_return_format(table, return_format=return_format, batch_size=batch_size)
        return shaped, int(table.num_rows)
    finally:
        reader_close = getattr(reader, "close", None)
        if callable(reader_close):
            with contextlib.suppress(Exception):
                reader_close()


def encode_arrow_batch_pg_binary(
    batch: "ArrowRecordBatch",
    *,
    columns: "Sequence[str] | None" = None,
    vector_columns: frozenset[str] = frozenset(),
    jsonb_columns: frozenset[str] = frozenset(),
    include_header: bool = False,
    include_trailer: bool = False,
) -> bytes:
    """Encode an Arrow RecordBatch into PostgreSQL COPY BINARY format.

    Uses zero-loop structured NumPy dtype packing when all columns have fixed
    wire widths and no nulls, falling back to direct Arrow buffer slicing for
    variable-width and nullable columns.

    Args:
        batch: Arrow RecordBatch to encode.
        columns: Optional subset or order of columns to encode.
        vector_columns: Column names using pgvector binary wire format.
        jsonb_columns: Column names requiring PostgreSQL jsonb version byte prefix.
        include_header: Whether to prepend ``PG_BINARY_COPY_HEADER``.
        include_trailer: Whether to append ``PG_BINARY_COPY_TRAILER``.

    Returns:
        PostgreSQL ``COPY ... WITH (FORMAT BINARY)`` byte payload.
    """
    ensure_pyarrow()
    resolved_columns = list(columns) if columns is not None else list(batch.schema.names)
    body = b""
    if resolved_columns and batch.num_rows > 0:
        fast_body = _encode_pg_binary_fast_path_1(batch, resolved_columns, jsonb_columns)
        if fast_body is not None:
            body = fast_body
        else:
            body = _encode_pg_binary_fast_path_2(batch, resolved_columns, vector_columns, jsonb_columns)
    parts: list[bytes] = []
    if include_header:
        parts.append(PG_BINARY_COPY_HEADER)
    if body:
        parts.append(body)
    if include_trailer:
        parts.append(PG_BINARY_COPY_TRAILER)
    return b"".join(parts)


def iter_pgcopy_binary_chunks(
    source: "ArrowResult | Any",
    *,
    columns: "Sequence[str] | None" = None,
    batch_size: int = 65_536,
    chunk_bytes: int = 8_388_608,
    vector_columns: frozenset[str] = frozenset(),
    jsonb_columns: frozenset[str] = frozenset(),
    metrics: "dict[str, int] | None" = None,
) -> "Iterator[bytes]":
    """Yield PostgreSQL COPY BINARY chunks from an Arrow source in bounded memory.

    Args:
        source: Arrow Table, RecordBatch, RecordBatchReader, ArrowResult, or RecordBatch iterator.
        columns: Optional explicit column order.
        batch_size: Maximum rows per batch when splitting a Table.
        chunk_bytes: Target byte size for yielded chunks (default 8 MiB).
        vector_columns: Column names using pgvector binary wire format.
        jsonb_columns: Column names requiring PostgreSQL jsonb version byte prefix.
        metrics: Optional mutable dict updated in-place with ``rows_processed`` and ``bytes_processed``.

    Yields:
        Byte chunks forming a complete ``PGCOPY`` binary stream.
    """
    ensure_pyarrow()
    import pyarrow as pa

    if columns is not None and isinstance(source, Iterator) and not isinstance(source, pa.RecordBatchReader):
        resolved_columns = list(columns)
        batches: Iterator[ArrowRecordBatch] = source
    else:
        inferred_columns, batches = coerce_arrow_batches(source, batch_size=batch_size)
        resolved_columns = list(columns) if columns is not None else inferred_columns

    buffer = bytearray(PG_BINARY_COPY_HEADER)
    threshold = max(1, int(chunk_bytes))
    total_rows = 0
    total_bytes = 0
    for batch in batches:
        if batch.num_rows == 0:
            continue
        total_rows += int(batch.num_rows)
        total_bytes += int(batch.nbytes)
        encoded = encode_arrow_batch_pg_binary(
            batch,
            columns=resolved_columns,
            vector_columns=vector_columns,
            jsonb_columns=jsonb_columns,
            include_header=False,
            include_trailer=False,
        )
        buffer.extend(encoded)
        if len(buffer) >= threshold:
            yield bytes(buffer)
            buffer.clear()
    if metrics is not None:
        metrics["rows_processed"] = total_rows
        metrics["bytes_processed"] = total_bytes
    buffer.extend(PG_BINARY_COPY_TRAILER)
    yield bytes(buffer)


def iter_pgcopy_binary_chunks_async(
    source: "ArrowResult | Any",
    *,
    columns: "Sequence[str] | None" = None,
    batch_size: int = 65_536,
    chunk_bytes: int = 8_388_608,
    vector_columns: frozenset[str] = frozenset(),
    jsonb_columns: frozenset[str] = frozenset(),
    metrics: "dict[str, int] | None" = None,
) -> Any:
    """Return an async byte-chunk iterator of PostgreSQL COPY BINARY payloads."""
    return _AsyncBytesIterator(
        iter_pgcopy_binary_chunks(
            source,
            columns=columns,
            batch_size=batch_size,
            chunk_bytes=chunk_bytes,
            vector_columns=vector_columns,
            jsonb_columns=jsonb_columns,
            metrics=metrics,
        )
    )


def _extract_pg_fixed_column_array(col: Any, dtype: Any, num_rows: int) -> "tuple[int, str, Any] | None":
    """Return ``(byte_width, numpy_dtype_str, numpy_array)`` for fixed-width scalar columns."""
    import numpy as np
    import pyarrow as pa

    is_extension = getattr(pa.types, "is_extension", None)
    if is_extension is not None and is_extension(dtype):
        dtype = dtype.storage_type
        col = col.storage if hasattr(col, "storage") else col

    if pa.types.is_boolean(dtype):
        filled = col.fill_null(False) if col.null_count > 0 else col
        arr = filled.to_numpy(zero_copy_only=False).astype("|u1", copy=False)
        return 1, "|u1", arr
    if pa.types.is_int8(dtype):
        return (
            2,
            ">i2",
            np.frombuffer(col.buffers()[1], dtype=np.int8, count=col.offset + num_rows)[col.offset :].astype(">i2"),
        )
    if pa.types.is_uint8(dtype):
        return (
            2,
            ">i2",
            np.frombuffer(col.buffers()[1], dtype=np.uint8, count=col.offset + num_rows)[col.offset :].astype(">i2"),
        )
    if pa.types.is_int16(dtype):
        return (
            2,
            ">i2",
            np.frombuffer(col.buffers()[1], dtype=np.int16, count=col.offset + num_rows)[col.offset :].astype(
                ">i2", copy=False
            ),
        )
    if pa.types.is_uint16(dtype):
        return (
            4,
            ">i4",
            np.frombuffer(col.buffers()[1], dtype=np.uint16, count=col.offset + num_rows)[col.offset :].astype(">i4"),
        )
    if pa.types.is_int32(dtype):
        return (
            4,
            ">i4",
            np.frombuffer(col.buffers()[1], dtype=np.int32, count=col.offset + num_rows)[col.offset :].astype(
                ">i4", copy=False
            ),
        )
    if pa.types.is_uint32(dtype):
        return (
            8,
            ">i8",
            np.frombuffer(col.buffers()[1], dtype=np.uint32, count=col.offset + num_rows)[col.offset :].astype(">i8"),
        )
    if pa.types.is_int64(dtype) or pa.types.is_uint64(dtype):
        return (
            8,
            ">i8",
            np.frombuffer(col.buffers()[1], dtype=np.int64, count=col.offset + num_rows)[col.offset :].astype(
                ">i8", copy=False
            ),
        )
    if pa.types.is_float16(dtype):
        return (
            4,
            ">f4",
            np.frombuffer(col.buffers()[1], dtype=np.float16, count=col.offset + num_rows)[col.offset :].astype(">f4"),
        )
    if pa.types.is_float32(dtype):
        return (
            4,
            ">f4",
            np.frombuffer(col.buffers()[1], dtype=np.float32, count=col.offset + num_rows)[col.offset :].astype(
                ">f4", copy=False
            ),
        )
    if pa.types.is_float64(dtype):
        return (
            8,
            ">f8",
            np.frombuffer(col.buffers()[1], dtype=np.float64, count=col.offset + num_rows)[col.offset :].astype(
                ">f8", copy=False
            ),
        )
    if pa.types.is_date32(dtype):
        buf = col.buffers()[1]
        raw_date32 = np.frombuffer(buf, dtype=np.int32, count=col.offset + num_rows)[col.offset :]
        return 4, ">i4", (raw_date32 - _PG_DATE_EPOCH_DAYS).astype(">i4")
    if pa.types.is_date64(dtype):
        buf = col.buffers()[1]
        raw_date64 = np.frombuffer(buf, dtype=np.int64, count=col.offset + num_rows)[col.offset :]
        return 4, ">i4", ((raw_date64 // 86_400_000) - _PG_DATE_EPOCH_DAYS).astype(">i4")
    if pa.types.is_timestamp(dtype):
        buf = col.buffers()[1]
        raw_ts = np.frombuffer(buf, dtype=np.int64, count=col.offset + num_rows)[col.offset :]
        unit = dtype.unit
        if unit == "us":
            shifted = raw_ts - _PG_EPOCH_OFFSET_US
        elif unit == "ms":
            shifted = raw_ts * 1_000 - _PG_EPOCH_OFFSET_US
        elif unit == "s":
            shifted = raw_ts * 1_000_000 - _PG_EPOCH_OFFSET_US
        else:
            shifted = (raw_ts // 1_000) - _PG_EPOCH_OFFSET_US
        return 8, ">i8", shifted.astype(">i8")
    if pa.types.is_fixed_size_binary(dtype):
        width = int(dtype.byte_width)
        buf = col.buffers()[1]
        arr = np.frombuffer(buf, dtype=f"|V{width}", count=col.offset + num_rows)[col.offset :]
        return width, f"|V{width}", arr
    return None


def _encode_pg_binary_fast_path_1(
    batch: "ArrowRecordBatch", columns: "list[str]", jsonb_columns: frozenset[str]
) -> bytes | None:
    """Pack non-null fixed-width and FixedSizeList float vector columns via structured NumPy dtype."""
    import numpy as np
    import pyarrow as pa

    num_rows = int(batch.num_rows)
    dtype_fields: list[Any] = [("ncols", ">i2")]
    assignments: list[tuple[str, Any]] = [("ncols", len(columns))]

    for idx, col_name in enumerate(columns):
        if col_name in jsonb_columns:
            return None
        col = batch.column(col_name)
        if col.null_count > 0:
            return None
        if isinstance(col, pa.ChunkedArray):
            col = col.combine_chunks()
        field_type = col.type
        fixed_info = _extract_pg_fixed_column_array(col, field_type, num_rows)
        if fixed_info is not None:
            byte_width, np_dtype, arr = fixed_info
            len_key = f"c{idx}_len"
            val_key = f"c{idx}_val"
            dtype_fields.append((len_key, ">i4"))
            dtype_fields.append((val_key, np_dtype))
            assignments.append((len_key, byte_width))
            assignments.append((val_key, arr))
            continue

        if pa.types.is_fixed_size_list(field_type) and pa.types.is_floating(field_type.value_type):
            dim = int(field_type.list_size)
            flat_values = cast("Any", col).flatten()
            if flat_values.null_count > 0:
                return None
            is_f16 = pa.types.is_float16(field_type.value_type)
            elem_dtype = ">f2" if is_f16 else ">f4"
            elem_size = 2 if is_f16 else 4
            arr_2d = flat_values.to_numpy(zero_copy_only=False).astype(elem_dtype, copy=False).reshape(num_rows, dim)
            len_key = f"c{idx}_len"
            dim_key = f"c{idx}_dim"
            unused_key = f"c{idx}_unused"
            val_key = f"c{idx}_val"
            dtype_fields.extend([
                (len_key, ">i4"),
                (dim_key, ">u2"),
                (unused_key, ">u2"),
                (val_key, elem_dtype, (dim,)),
            ])
            assignments.extend([(len_key, 4 + elem_size * dim), (dim_key, dim), (unused_key, 0), (val_key, arr_2d)])
            continue

        return None

    row_dtype = np.dtype(dtype_fields)
    out = np.empty(num_rows, dtype=row_dtype)
    for field_key, value in assignments:
        out[field_key] = value
    return out.tobytes()


def _create_pg_fixed_column_encoder(
    col: Any, field_type: Any, num_rows: int, null_mask: Any
) -> "Callable[[int, bytearray], None] | None":
    """Create an encoder for fixed-width columns or fixed-size list vectors."""
    import numpy as np
    import pyarrow as pa

    fixed_info = _extract_pg_fixed_column_array(col, field_type, num_rows)
    if fixed_info is not None:
        byte_width, np_dtype, arr = fixed_info
        packed = np.empty(num_rows, dtype=np.dtype([("len", ">i4"), ("val", np_dtype)]))
        packed["len"] = byte_width
        packed["val"] = arr
        packed_mv = memoryview(packed.tobytes())
        stride = 4 + byte_width

        def _emit_fixed(
            row_idx: int,
            out_buf: bytearray,
            _mv: memoryview = packed_mv,
            _stride: int = stride,
            _nulls: Any = null_mask,
        ) -> None:
            if _nulls is not None and _nulls[row_idx]:
                out_buf.extend(_PG_NULL_MARKER)
            else:
                start = row_idx * _stride
                out_buf.extend(_mv[start : start + _stride])

        return _emit_fixed

    if pa.types.is_fixed_size_list(field_type) and pa.types.is_floating(field_type.value_type):
        dim = int(field_type.list_size)
        if null_mask is not None and np.any(null_mask):
            col_filled = col.fill_null([0.0] * dim)
            flat_values = col_filled.flatten()
        else:
            flat_values = col.flatten()
        is_f16 = pa.types.is_float16(field_type.value_type)
        elem_dtype = ">f2" if is_f16 else ">f4"
        elem_size = 2 if is_f16 else 4
        arr_2d = flat_values.to_numpy(zero_copy_only=False).astype(elem_dtype, copy=False).reshape(num_rows, dim)
        packed = np.empty(
            num_rows, dtype=np.dtype([("len", ">i4"), ("dim", ">u2"), ("unused", ">u2"), ("val", elem_dtype, (dim,))])
        )
        packed["len"] = 4 + elem_size * dim
        packed["dim"] = dim
        packed["unused"] = 0
        packed["val"] = arr_2d
        packed_mv = memoryview(packed.tobytes())
        stride = 8 + elem_size * dim

        def _emit_fixed_vec(
            row_idx: int,
            out_buf: bytearray,
            _mv: memoryview = packed_mv,
            _stride: int = stride,
            _nulls: Any = null_mask,
        ) -> None:
            if _nulls is not None and _nulls[row_idx]:
                out_buf.extend(_PG_NULL_MARKER)
            else:
                start = row_idx * _stride
                out_buf.extend(_mv[start : start + _stride])

        return _emit_fixed_vec

    return None


def _create_pg_column_encoder(
    col: Any, col_name: str, num_rows: int, vector_columns: frozenset[str], jsonb_columns: frozenset[str]
) -> Callable[[int, bytearray], None]:
    """Create an encoder function for a single column."""
    import numpy as np
    import pyarrow as pa

    if isinstance(col, pa.ChunkedArray):
        col = col.combine_chunks()
    field_type = col.type
    has_nulls = col.null_count > 0
    null_mask = col.is_null().to_numpy(zero_copy_only=False) if has_nulls else None

    if col_name not in jsonb_columns:
        fixed_encoder = _create_pg_fixed_column_encoder(col, field_type, num_rows, null_mask)
        if fixed_encoder is not None:
            return fixed_encoder

    if (
        pa.types.is_string(field_type)
        or pa.types.is_large_string(field_type)
        or pa.types.is_binary(field_type)
        or pa.types.is_large_binary(field_type)
    ):
        offset_dtype = (
            np.int64 if (pa.types.is_large_string(field_type) or pa.types.is_large_binary(field_type)) else np.int32
        )
        offsets = np.frombuffer(col.buffers()[1], dtype=offset_dtype, count=col.offset + num_rows + 1)[col.offset :]
        data_buf = col.buffers()[2]
        data_mv = memoryview(data_buf) if data_buf is not None else memoryview(b"")
        is_jsonb = col_name in jsonb_columns
        diffs = np.diff(offsets)
        lengths_mv = memoryview((diffs + (1 if is_jsonb else 0)).astype(">i4").tobytes())

        def _emit_varlen(
            row_idx: int,
            out_buf: bytearray,
            _offsets: Any = offsets,
            _data_mv: memoryview = data_mv,
            _len_mv: memoryview = lengths_mv,
            _nulls: Any = null_mask,
            _is_jsonb: bool = is_jsonb,
        ) -> None:
            if _nulls is not None and _nulls[row_idx]:
                out_buf.extend(_PG_NULL_MARKER)
                return
            out_buf.extend(_len_mv[row_idx * 4 : (row_idx + 1) * 4])
            if _is_jsonb:
                out_buf.append(1)
            start = int(_offsets[row_idx])
            end = int(_offsets[row_idx + 1])
            if end > start:
                out_buf.extend(_data_mv[start:end])

        return _emit_varlen

    if (pa.types.is_list(field_type) or pa.types.is_large_list(field_type)) and (
        col_name in vector_columns or pa.types.is_floating(field_type.value_type)
    ):
        offset_dtype = np.int64 if pa.types.is_large_list(field_type) else np.int32
        offsets = np.frombuffer(col.buffers()[1], dtype=offset_dtype, count=col.offset + num_rows + 1)[col.offset :]
        is_f16 = pa.types.is_float16(field_type.value_type)
        elem_dtype = ">f2" if is_f16 else ">f4"
        elem_size = 2 if is_f16 else 4
        values_attr = "values"
        flat_bytes = getattr(col, values_attr).to_numpy(zero_copy_only=False).astype(elem_dtype, copy=False).tobytes()
        flat_mv = memoryview(flat_bytes)
        dims = np.diff(offsets)
        headers = np.empty(num_rows, dtype=np.dtype([("len", ">i4"), ("dim", ">u2"), ("unused", ">u2")]))
        headers["len"] = 4 + elem_size * dims
        headers["dim"] = dims
        headers["unused"] = 0
        headers_mv = memoryview(headers.tobytes())

        def _emit_var_vec(
            row_idx: int,
            out_buf: bytearray,
            _offsets: Any = offsets,
            _flat_mv: memoryview = flat_mv,
            _hdr_mv: memoryview = headers_mv,
            _elem_size: int = elem_size,
            _nulls: Any = null_mask,
        ) -> None:
            if _nulls is not None and _nulls[row_idx]:
                out_buf.extend(_PG_NULL_MARKER)
                return
            out_buf.extend(_hdr_mv[row_idx * 8 : (row_idx + 1) * 8])
            start = int(_offsets[row_idx]) * _elem_size
            end = int(_offsets[row_idx + 1]) * _elem_size
            if end > start:
                out_buf.extend(_flat_mv[start:end])

        return _emit_var_vec

    py_values = col.to_pylist()
    is_jsonb = col_name in jsonb_columns

    def _emit_fallback(
        row_idx: int, out_buf: bytearray, _vals: list[Any] = py_values, _is_jsonb: bool = is_jsonb
    ) -> None:
        val = _vals[row_idx]
        if val is None:
            out_buf.extend(_PG_NULL_MARKER)
            return
        if isinstance(val, (bytes, bytearray, memoryview)):
            raw = bytes(val)
        elif isinstance(val, str):
            raw = val.encode("utf-8")
        elif isinstance(val, (dict, list, tuple)):
            raw = _encode_json_bytes(val)
        else:
            raw = str(val).encode("utf-8")
        if _is_jsonb:
            out_buf.extend(struct.pack(">iB", len(raw) + 1, 1))
        else:
            out_buf.extend(struct.pack(">i", len(raw)))
        out_buf.extend(raw)

    return _emit_fallback


def _encode_json_bytes(val: Any) -> bytes:
    """Encode value to JSON bytes using msgspec or stdlib json without circular imports."""
    encoder = import_optional_attr("sqlspec.utils.serializers._json", "to_json")
    if encoder is not None:
        return cast("bytes", encoder(val, as_bytes=True))
    import json

    return json.dumps(val).encode("utf-8")


def _encode_pg_binary_fast_path_2(
    batch: "ArrowRecordBatch", columns: "list[str]", vector_columns: frozenset[str], jsonb_columns: frozenset[str]
) -> bytes:
    """Encode variable-width and nullable columns by slicing Arrow buffers directly."""
    num_rows = int(batch.num_rows)
    row_header = struct.pack(">h", len(columns))
    col_encoders = [
        _create_pg_column_encoder(batch.column(col_name), col_name, num_rows, vector_columns, jsonb_columns)
        for col_name in columns
    ]

    out_buf = bytearray()
    for row_idx in range(num_rows):
        out_buf.extend(row_header)
        for encoder in col_encoders:
            encoder(row_idx, out_buf)
    return bytes(out_buf)


@lru_cache(maxsize=_ARROW_SCHEMA_DECISION_CACHE_SIZE)
def _arrow_schema_has_opaque_uuid(schema: Any) -> bool:
    return any(
        _arrow_type_is_opaque_uuid(field.type) or _arrow_type_is_list_of_opaque_uuid(field.type) for field in schema
    )


def _resolve_dialect_config(dialect: str | None) -> "DialectConfig | None":
    if not dialect:
        return None
    get_dialect_config = import_optional_attr("sqlspec.data_dictionary._registry", "get_dialect_config")
    with contextlib.suppress(ValueError):
        return cast("DialectConfig", get_dialect_config(str(dialect).strip()))
    return None


def _arrow_type_category(pa: Any, data_type: Any) -> str:
    """Map a non-decimal, non-timestamp PyArrow DataType to a neutral SQL type category."""
    types = pa.types
    if types.is_boolean(data_type):
        return "boolean"
    if types.is_int8(data_type) or types.is_int16(data_type) or types.is_uint8(data_type):
        return "smallint"
    if types.is_int32(data_type) or types.is_uint16(data_type):
        return "integer"
    if types.is_int64(data_type) or types.is_uint32(data_type) or types.is_uint64(data_type):
        return "bigint"
    if types.is_float16(data_type) or types.is_float32(data_type):
        return "real"
    if types.is_float64(data_type):
        return "double"
    if types.is_date(data_type):
        return "date"
    if types.is_time(data_type):
        return "time"
    if types.is_duration(data_type) or types.is_interval(data_type):
        return "interval"
    if (
        types.is_binary(data_type)
        or types.is_large_binary(data_type)
        or types.is_fixed_size_binary(data_type)
        or getattr(types, "is_binary_view", lambda _: False)(data_type)
    ):
        return "blob"
    if (
        types.is_list(data_type)
        or types.is_large_list(data_type)
        or types.is_fixed_size_list(data_type)
        or types.is_struct(data_type)
        or types.is_map(data_type)
        or getattr(types, "is_list_view", lambda _: False)(data_type)
        or getattr(types, "is_large_list_view", lambda _: False)(data_type)
    ):
        return "json"
    return "text"


def _decimal_sql_type(dialect_name: str | None, precision: int | None, scale: int | None) -> str:
    """Render an exact decimal type, refusing precisions the dialect cannot store exactly."""
    resolved_precision = _DEFAULT_DECIMAL_PRECISION if precision is None else int(precision)
    resolved_scale = _DEFAULT_DECIMAL_SCALE if scale is None else int(scale)
    if dialect_name == "spanner":
        if (
            resolved_scale > _SPANNER_NUMERIC_SCALE
            or resolved_precision - resolved_scale > _SPANNER_NUMERIC_INTEGER_DIGITS
        ):
            msg = (
                f"DECIMAL({resolved_precision}, {resolved_scale}) does not fit Spanner NUMERIC "
                f"(at most {_SPANNER_NUMERIC_INTEGER_DIGITS} integer digits and {_SPANNER_NUMERIC_SCALE} fractional digits)"
            )
            raise SQLBuilderError(msg)
        return "NUMERIC"
    if dialect_name == "bigquery":
        if resolved_precision <= _BIGQUERY_NUMERIC_MAX_PRECISION and resolved_scale <= _BIGQUERY_NUMERIC_MAX_SCALE:
            return f"NUMERIC({resolved_precision}, {resolved_scale})"
        if resolved_precision <= _BIGQUERY_BIGNUMERIC_MAX_PRECISION:
            return f"BIGNUMERIC({resolved_precision}, {resolved_scale})"
    max_precision = _DECIMAL_MAX_PRECISION.get(dialect_name or "")
    if max_precision is not None and resolved_precision > max_precision:
        msg = (
            f"DECIMAL({resolved_precision}, {resolved_scale}) exceeds the maximum precision {max_precision} "
            f"supported by {dialect_name}; cast the column to a narrower decimal or a text type explicitly"
        )
        raise SQLBuilderError(msg)
    return f"DECIMAL({resolved_precision}, {resolved_scale})"


def _arrow_type_is_uuid(data_type: Any) -> bool:
    if _arrow_type_is_opaque_uuid(data_type):
        return True
    ext_name = getattr(data_type, "extension_name", None)
    return isinstance(ext_name, str) and "uuid" in ext_name.casefold()


def _arrow_type_is_opaque_uuid(data_type: Any) -> bool:
    return (
        getattr(data_type, "extension_name", None) == "arrow.opaque"
        and getattr(data_type, "type_name", "").casefold() == "uuid"
    )


def _arrow_type_is_list_of_opaque_uuid(data_type: Any) -> bool:
    ensure_pyarrow()
    import pyarrow as pa

    return pa.types.is_list(data_type) and _arrow_type_is_opaque_uuid(data_type.value_type)


def _arrow_uuid_column_to_pylist(column: Any, data_type: Any) -> "list[Any]":
    if _arrow_type_is_opaque_uuid(data_type):
        ensure_pyarrow()
        import pyarrow as pa

        array = cast("Any", column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column)
        storage_values = cast("list[Any]", array.storage.to_pylist())
        return [uuid_from_bytes(value) if value is not None else None for value in storage_values]
    if _arrow_type_is_list_of_opaque_uuid(data_type):
        nested_values = cast("list[Any]", column.to_pylist())
        return [
            [uuid_from_bytes(item) if item is not None else None for item in value] if value is not None else None
            for value in nested_values
        ]
    return cast("list[Any]", column.to_pylist())


def _resolve_null_columns(table: "ArrowTable", column_types: "Mapping[str, str] | None" = None) -> "ArrowTable":
    """Give value-inferred Arrow ``null`` columns their real type.

    ``pa.Table.from_pylist`` infers column types from values alone, so a column
    that is ``NULL`` in every row arrives as Arrow ``null`` and loses the type
    the database declared. When the adapter reported that column's type, use it.
    Otherwise fall back to ``string``, which holds the nulls without breaking
    string operations downstream.
    """
    import pyarrow as pa

    if not any(pa.types.is_null(field.type) for field in table.schema):
        return table

    hints = column_types or {}
    fields = [
        field.with_type(arrow_type_from_token(hints[field.name]))
        if pa.types.is_null(field.type) and field.name in hints
        else (field.with_type(pa.string()) if pa.types.is_null(field.type) else field)
        for field in table.schema
    ]
    return table.cast(pa.schema(fields))


def _parse_decimal_token(token: str) -> "tuple[int, int] | None":
    match = _DECIMAL_TOKEN_PATTERN.match(token)
    if match is None:
        return None
    precision = int(match.group(1))
    scale = int(match.group(2))
    if precision < 1 or precision > _DECIMAL256_MAX_PRECISION or scale > precision:
        return None
    return precision, scale


def _declared_types(probe_schema: Any, column_types: "Mapping[str, str] | None") -> "dict[str, Any]":
    if not column_types:
        return {}
    import pyarrow as pa

    declared: dict[str, Any] = {}
    for field in probe_schema:
        token = column_types.get(field.name)
        if token is None:
            continue
        if pa.types.is_decimal(field.type):
            if _parse_decimal_token(token) is not None:
                declared[field.name] = arrow_type_from_token(token)
        elif pa.types.is_null(field.type) and (
            token in _PINNABLE_NULL_TOKENS or _parse_decimal_token(token) is not None
        ):
            declared[field.name] = arrow_type_from_token(token)
    return declared


def _is_any_list_type(pa: Any, data_type: Any) -> bool:
    types = pa.types
    return bool(
        types.is_list(data_type)
        or types.is_large_list(data_type)
        or types.is_fixed_size_list(data_type)
        or getattr(types, "is_list_view", lambda _: False)(data_type)
        or getattr(types, "is_large_list_view", lambda _: False)(data_type)
    )


def _type_is_unsettled(data_type: Any, *, integer_may_widen: bool = False, _in_list: bool = False) -> bool:
    import pyarrow as pa

    types = pa.types
    if types.is_null(data_type) or types.is_decimal(data_type) or types.is_struct(data_type) or types.is_map(data_type):
        return True
    if types.is_integer(data_type):
        return _in_list or integer_may_widen
    if _is_any_list_type(pa, data_type):
        return _type_is_unsettled(data_type.value_type, integer_may_widen=integer_may_widen, _in_list=True)
    return False


def _struct_loses_fields(pa: Any, found_type: Any, target_type: Any) -> bool:
    types = pa.types
    if types.is_struct(found_type) and types.is_struct(target_type):
        target_fields = {child.name: child.type for child in target_type}
        for child in found_type:
            if child.name not in target_fields:
                return True
            if _struct_loses_fields(pa, child.type, target_fields[child.name]):
                return True
        return False
    if _is_any_list_type(pa, found_type) and _is_any_list_type(pa, target_type):
        return _struct_loses_fields(pa, found_type.value_type, target_type.value_type)
    if types.is_map(found_type) and types.is_map(target_type):
        return _struct_loses_fields(pa, found_type.key_type, target_type.key_type) or _struct_loses_fields(
            pa, found_type.item_type, target_type.item_type
        )
    return False


def _reject_lost_struct_fields(inferred_schema: Any, target_schema: Any) -> None:
    import pyarrow as pa

    target_fields = {field.name: field.type for field in target_schema}
    for field in inferred_schema:
        target_type = target_fields.get(field.name)
        if target_type is not None and _struct_loses_fields(pa, field.type, target_type):
            msg = f"Column {field.name!r} changed type from {target_type} to {field.type} during streaming"
            raise pa.ArrowTypeError(msg)


def _locked_type_family(pa: Any, data_type: Any) -> str | None:
    types = pa.types
    if types.is_integer(data_type):
        return "integer"
    if types.is_floating(data_type):
        return "floating"
    if (
        types.is_string(data_type)
        or types.is_large_string(data_type)
        or getattr(types, "is_string_view", lambda _: False)(data_type)
    ):
        return "string"
    if (
        types.is_binary(data_type)
        or types.is_large_binary(data_type)
        or types.is_fixed_size_binary(data_type)
        or getattr(types, "is_binary_view", lambda _: False)(data_type)
    ):
        return "binary"
    if types.is_boolean(data_type):
        return "boolean"
    if types.is_temporal(data_type):
        return "temporal"
    if types.is_decimal(data_type):
        return "decimal"
    return None


def _locked_type_accepts(pa: Any, target_type: Any, found_type: Any) -> bool:
    if pa.types.is_null(found_type) or target_type == found_type:
        return True
    if _is_any_list_type(pa, target_type) and _is_any_list_type(pa, found_type):
        return _locked_type_accepts(pa, target_type.value_type, found_type.value_type)
    target_family = _locked_type_family(pa, target_type)
    found_family = _locked_type_family(pa, found_type)
    if target_family is not None and target_family == found_family:
        return True
    return target_family == "floating" and found_family == "integer"


def _convert_later_chunk(chunk: "list[dict[str, Any]]", schema: Any, *, explicit: bool) -> "ArrowTable":
    import pyarrow as pa

    inferred = pa.Table.from_pylist(chunk)
    _reject_lost_struct_fields(inferred.schema, schema)
    if not explicit:
        target_fields = {field.name: field.type for field in schema}
        for field in inferred.schema:
            if field.name not in target_fields:
                msg = f"Column {field.name!r} appeared after schema was pinned during streaming"
                raise pa.ArrowTypeError(msg)
            target_type = target_fields[field.name]
            if not _locked_type_accepts(pa, target_type, field.type):
                msg = f"Column {field.name!r} changed type from {target_type} to {field.type} during streaming"
                raise pa.ArrowTypeError(msg)
    if inferred.column_names != schema.names and set(inferred.column_names) <= set(schema.names):
        present = set(inferred.column_names)
        columns = [
            inferred.column(field.name) if field.name in present else pa.nulls(inferred.num_rows, type=field.type)
            for field in schema
        ]
        inferred = pa.Table.from_arrays(
            columns,
            schema=pa.schema([
                inferred.schema.field(field.name) if field.name in present else field for field in schema
            ]),
        )
    return inferred.cast(schema)


def _close_sync_rows(rows: Any) -> None:
    close = getattr(rows, "close", None)
    if callable(close):
        close()


async def _aclose_async_rows(rows: Any) -> None:
    aclose = getattr(rows, "aclose", None)
    if callable(aclose):
        await cast("Callable[[], Awaitable[Any]]", aclose)()


async def _read_async_chunk(iterator: "AsyncIterator[dict[str, Any]]", batch_size: int) -> "list[dict[str, Any]]":
    chunk: list[dict[str, Any]] = []
    for _ in range(batch_size):
        try:
            chunk.append(await anext(iterator))
        except StopAsyncIteration:
            break
    return chunk


class _AsyncRowBatchIterator:
    """Async RecordBatch iterator ensuring the underlying row source closes on exhaustion or aclose."""

    __slots__ = ("_closed", "_gen", "_rows")

    def __init__(self, gen: "AsyncIterator[ArrowRecordBatch]", rows: Any) -> None:
        self._gen = gen
        self._rows = rows
        self._closed = False

    def __aiter__(self) -> "_AsyncRowBatchIterator":
        return self

    async def __anext__(self) -> "ArrowRecordBatch":
        try:
            return await self._gen.__anext__()
        except StopAsyncIteration:
            await self._finalize()
            raise
        except BaseException:
            await self._finalize()
            raise

    async def aclose(self) -> None:
        gen_aclose = getattr(self._gen, "aclose", None)
        try:
            if callable(gen_aclose):
                await cast("Callable[[], Awaitable[Any]]", gen_aclose)()
        finally:
            await self._finalize()

    async def _finalize(self) -> None:
        if not self._closed:
            self._closed = True
            await _aclose_async_rows(self._rows)


def _coerce_arrow_table_value(value: Any) -> "ArrowTable":
    coercer = _get_arrow_table_coercer().get(value)
    if coercer is not None:
        return cast("ArrowTable", coercer(value))
    if hasattr(value, "__arrow_c_stream__"):
        import pyarrow as pa

        return pa.RecordBatchReader.from_stream(cast("Any", value)).read_all()
    if isinstance(value, Mapping):
        import pyarrow as pa

        return pa.Table.from_pydict(value)
    if isinstance(value, Iterable) and not isinstance(value, (str, bytes, bytearray)):
        import pyarrow as pa

        items = list(value)
        if not items:
            return pa.Table.from_pylist([])
        if isinstance(items[0], pa.RecordBatch):
            if not all(isinstance(item, pa.RecordBatch) for item in items):
                msg = "RecordBatch iterable must contain only pyarrow.RecordBatch instances"
                raise TypeError(msg)
            return pa.Table.from_batches(items)
        return pa.Table.from_pylist(items)
    msg = f"Unsupported Arrow source type: {type(value).__name__}"
    raise TypeError(msg)


def _iter_validated_record_batches(
    first: "ArrowRecordBatch", iterator: "Iterator[Any]"
) -> "Iterator[ArrowRecordBatch]":
    import pyarrow as pa

    try:
        yield first
        for item in iterator:
            if not isinstance(item, pa.RecordBatch):
                msg = "RecordBatch iterable must contain only pyarrow.RecordBatch instances"
                raise TypeError(msg)
            yield item
    finally:
        close_fn = getattr(iterator, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


def _coerce_arrow_table_identity(source: Any) -> Any:
    return source


def _coerce_arrow_record_batch(source: Any) -> Any:
    import pyarrow as pa

    return pa.Table.from_batches([source])


def _coerce_arrow_record_batch_reader(source: Any) -> Any:
    return source.read_all()


def _get_arrow_table_coercer() -> "TypeDispatcher[Any]":
    global _ARROW_TABLE_COERCER
    if _ARROW_TABLE_COERCER is None:
        ensure_pyarrow()
        import pyarrow as pa

        dispatcher = TypeDispatcher[Any]()
        dispatcher.register(pa.Table, _coerce_arrow_table_identity)
        dispatcher.register(pa.RecordBatch, _coerce_arrow_record_batch)
        dispatcher.register(pa.RecordBatchReader, _coerce_arrow_record_batch_reader)
        _ARROW_TABLE_COERCER = dispatcher
    return _ARROW_TABLE_COERCER


def _arrow_type_needs_preparation(data_type: Any) -> bool:
    ensure_pyarrow()
    import pyarrow as pa

    if pa.types.is_dictionary(data_type):
        return _arrow_type_needs_preparation(data_type.value_type)

    is_extension = getattr(pa.types, "is_extension", None)
    if is_extension is not None and is_extension(data_type):
        return _arrow_type_needs_preparation(data_type.storage_type)

    nested_type_checks = (
        "is_struct",
        "is_list",
        "is_large_list",
        "is_fixed_size_list",
        "is_map",
        "is_union",
        "is_list_view",
        "is_large_list_view",
    )
    return any(getattr(pa.types, check, lambda _: False)(data_type) for check in nested_type_checks)


@lru_cache(maxsize=_ARROW_SCHEMA_DECISION_CACHE_SIZE)
def _arrow_schema_needs_preparation(schema: Any) -> bool:
    return any(_arrow_type_needs_preparation(field.type) for field in schema)


class _DeferredCloseBatchIterator:
    """Iterate RecordBatches from a reader and invoke a callback on exhaustion or error."""

    __slots__ = ("_close_callback", "_closed", "_reader")

    def __init__(self, reader: Any, close_callback: "Callable[[], None]") -> None:
        self._reader = reader
        self._close_callback = close_callback
        self._closed = False

    def __del__(self) -> None:
        self._finalize()

    def __iter__(self) -> "_DeferredCloseBatchIterator":
        return self

    def __next__(self) -> Any:
        try:
            return self._reader.read_next_batch()
        except StopIteration:
            self._finalize()
            raise
        except Exception:
            self._finalize()
            raise

    def close(self) -> None:
        self._finalize()

    def _finalize(self) -> None:
        if not self._closed:
            self._closed = True
            with contextlib.suppress(Exception):
                self._close_callback()


def _deferred_reader_init(self: Any, reader: Any, close_fn: "Callable[[], None] | None") -> None:
    self._reader = reader
    self._close_fn = close_fn


def _deferred_reader_enter(self: Any) -> Any:
    return self


def _deferred_reader_exit(self: Any, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
    _ = (exc_type, exc_val, exc_tb)
    self.close()


def _deferred_reader_iter(self: Any) -> Any:
    return self


def _deferred_reader_next(self: Any) -> Any:
    return self._reader.read_next_batch()


def _deferred_reader_read_next_batch(self: Any) -> Any:
    return self._reader.read_next_batch()


def _deferred_reader_read_next_batch_with_custom_metadata(self: Any) -> Any:
    return self._reader.read_next_batch_with_custom_metadata()


def _deferred_reader_iter_batches_with_custom_metadata(self: Any) -> Any:
    return self._reader.iter_batches_with_custom_metadata()


def _deferred_reader_read_all(self: Any) -> Any:
    try:
        return self._reader.read_all()
    finally:
        self.close()


def _deferred_reader_read_pandas(self: Any, **options: Any) -> Any:
    try:
        return self._reader.read_pandas(**options)
    finally:
        self.close()


def _deferred_reader_export_to_c(self: Any, out_ptr: int) -> None:
    self._reader._export_to_c(out_ptr)


def _deferred_reader_arrow_c_stream(self: Any, requested_schema: Any = None) -> Any:
    return self._reader.__arrow_c_stream__(requested_schema=requested_schema)


def _deferred_reader_cast(self: Any, target_schema: Any) -> Any:
    fn = self._close_fn
    casted = self._reader.cast(target_schema)
    self._close_fn = None
    return type(self)(casted, fn)


def _deferred_reader_close(self: Any) -> None:
    reader = getattr(self, "_reader", None)
    try:
        reader_close = getattr(reader, "close", None)
        if callable(reader_close):
            with contextlib.suppress(Exception):
                reader_close()
    finally:
        fn = getattr(self, "_close_fn", None)
        if fn is not None:
            self._close_fn = None
            if callable(fn):
                with contextlib.suppress(Exception):
                    fn()


def _get_deferred_close_reader_cls() -> "type[Any]":
    global _DEFERRED_CLOSE_READER_CLS
    if _DEFERRED_CLOSE_READER_CLS is None:
        ensure_pyarrow()
        import pyarrow as pa

        namespace: dict[str, Any] = {
            "__module__": __name__,
            "__slots__": ("_close_fn", "_reader"),
            "__init__": _deferred_reader_init,
            "__del__": _deferred_reader_close,
            "__enter__": _deferred_reader_enter,
            "__exit__": _deferred_reader_exit,
            "__iter__": _deferred_reader_iter,
            "__next__": _deferred_reader_next,
            "schema": property(lambda self: self._reader.schema),
            "read_next_batch": _deferred_reader_read_next_batch,
            "read_next_batch_with_custom_metadata": _deferred_reader_read_next_batch_with_custom_metadata,
            "iter_batches_with_custom_metadata": _deferred_reader_iter_batches_with_custom_metadata,
            "read_all": _deferred_reader_read_all,
            "read_pandas": _deferred_reader_read_pandas,
            "_export_to_c": _deferred_reader_export_to_c,
            "__arrow_c_stream__": _deferred_reader_arrow_c_stream,
            "cast": _deferred_reader_cast,
            "close": _deferred_reader_close,
        }
        _DEFERRED_CLOSE_READER_CLS = type("_DeferredCloseReader", (pa.RecordBatchReader,), namespace)
    return _DEFERRED_CLOSE_READER_CLS


class _AsyncBytesIterator:
    """Wrap a synchronous byte-chunk iterator as an async iterator."""

    __slots__ = ("_iterator",)

    def __init__(self, iterator: "Iterator[bytes]") -> None:
        self._iterator = iterator

    def __aiter__(self) -> "_AsyncBytesIterator":
        return self

    async def __anext__(self) -> bytes:
        try:
            return next(self._iterator)
        except StopIteration as exc:
            raise StopAsyncIteration from exc


def oracle_df_to_arrow_table(oracle_df: Any, pa_module: Any = None, arrow_schema: Any = None) -> "ArrowTable":
    """Convert an Oracle DataFrame to a PyArrow Table using the zero-copy Arrow C Stream interface when supported."""
    if pa_module is None:
        ensure_pyarrow()
        pa_module = import_optional("pyarrow")

    if hasattr(oracle_df, "__arrow_c_stream__"):
        reader = (
            pa_module.RecordBatchReader.from_stream(oracle_df, schema=arrow_schema)
            if arrow_schema is not None
            else pa_module.RecordBatchReader.from_stream(oracle_df)
        )
        return cast("ArrowTable", reader.read_all())
    table = pa_module.table(oracle_df)
    if arrow_schema is not None:
        table = table.cast(arrow_schema)
    return cast("ArrowTable", table)


def coerce_oracle_df_to_arrow_table(oracle_df: Any, pa_module: Any = None, arrow_schema: Any = None) -> "ArrowTable":
    """Alias for :func:`oracle_df_to_arrow_table`."""
    return oracle_df_to_arrow_table(oracle_df, pa_module=pa_module, arrow_schema=arrow_schema)


def coerce_oracle_df_to_arrow_batches(
    oracle_df: Any, pa_module: Any = None, arrow_schema: Any = None
) -> "list[ArrowRecordBatch]":
    """Convert an Oracle DataFrame batch into PyArrow RecordBatches via the Arrow C Stream interface when supported."""
    if pa_module is None:
        ensure_pyarrow()
        pa_module = import_optional("pyarrow")

    if hasattr(oracle_df, "__arrow_c_stream__"):
        reader = (
            pa_module.RecordBatchReader.from_stream(oracle_df, schema=arrow_schema)
            if arrow_schema is not None
            else pa_module.RecordBatchReader.from_stream(oracle_df)
        )
        return cast("list[ArrowRecordBatch]", list(reader))
    table = pa_module.table(oracle_df)
    if arrow_schema is not None:
        table = table.cast(arrow_schema)
    return cast("list[ArrowRecordBatch]", table.to_batches())


def oracle_df_batches_to_arrow_reader(
    batches: "Iterable[Any]", schema: Any = None, pa_module: Any = None
) -> "ArrowRecordBatchReader":
    """Convert an iterable of Oracle DataFrame batches into a PyArrow RecordBatchReader."""
    if pa_module is None:
        ensure_pyarrow()
        pa_module = import_optional("pyarrow")

    collected_batches: list[Any] = []
    for df_batch in batches:
        collected_batches.extend(coerce_oracle_df_to_arrow_batches(df_batch, pa_module=pa_module, arrow_schema=schema))
    if collected_batches:
        resolved_schema = schema if schema is not None else collected_batches[0].schema
        return cast(
            "ArrowRecordBatchReader", pa_module.RecordBatchReader.from_batches(resolved_schema, collected_batches)
        )
    resolved_schema = schema if schema is not None else pa_module.schema([])
    return cast("ArrowRecordBatchReader", pa_module.RecordBatchReader.from_batches(resolved_schema, []))
