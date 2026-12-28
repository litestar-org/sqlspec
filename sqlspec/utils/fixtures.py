"""Fixture loading utilities for SQLSpec.

Provides functions for writing, loading and parsing JSON fixture files
used in testing and development, and for loading and exporting per-table
fixture files against a database driver. Supports both sync and async operations.
"""

import array
import base64
import gzip
import importlib
import os
import re
import secrets
import struct
import zipfile
from collections.abc import Callable, Mapping, Sequence
from datetime import time, timedelta
from decimal import Decimal
from inspect import isawaitable
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, NamedTuple, final

from sqlspec.core.parameters._types import TypedParameter
from sqlspec.core.type_converter import convert_iso_date, convert_iso_datetime, convert_uuid
from sqlspec.exceptions import with_cause
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json, from_jsonl, to_json, to_jsonl
from sqlspec.utils.serializers._schema import schema_dump
from sqlspec.utils.sync_tools import async_

if TYPE_CHECKING:
    from sqlglot import exp
    from sqlglot.dialects.dialect import DialectType

    from sqlspec.data_dictionary._types import VersionInfo
    from sqlspec.driver._async import AsyncDriverAdapterBase
    from sqlspec.driver._sync import SyncDriverAdapterBase
    from sqlspec.typing import SupportedSchemaModel

try:
    from librt.base64 import b64encode as _b64encode
except ImportError:
    from base64 import b64encode as _b64encode

__all__ = (
    "export_table_fixtures_async",
    "export_table_fixtures_sync",
    "load_table_fixtures_async",
    "load_table_fixtures_sync",
    "open_fixture_async",
    "open_fixture_sync",
    "write_fixture_async",
    "write_fixture_sync",
)

_TABLE_FIXTURE_EXTENSIONS: Final["tuple[str, ...]"] = (".jsonl.gz", ".json.gz", ".jsonl", ".json")
_SHARD_STEM_PATTERN: Final["re.Pattern[str]"] = re.compile(r"^(.+)\.(\d+)$")
_COLUMN_NAME_PATTERN: Final["re.Pattern[str]"] = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_TABLE_NAME_PATTERN: Final["re.Pattern[str]"] = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?")
_SEQUENCE_IDENTIFIER_PATTERN: Final["re.Pattern[str]"] = re.compile(
    r"[A-Za-z_][A-Za-z0-9_$]*(?:\.[A-Za-z_][A-Za-z0-9_$]*)?"
)
_NEXTVAL_CALL_PATTERN: Final["re.Pattern[str]"] = re.compile(r"""(?i)\bnextval\(\s*(?:'([^']+)'|([`A-Za-z0-9_.$]+))""")
_NEXT_VALUE_FOR_PATTERN: Final["re.Pattern[str]"] = re.compile(
    r"""(?i)\b(?:next\s+value|nextval)\s+for\s+([A-Za-z0-9_.$"\[\]`]+)"""
)
_ORACLE_NEXTVAL_PATTERN: Final["re.Pattern[str]"] = re.compile(
    r"""(?i)^\s*\(*\s*([A-Za-z0-9_.$"]+)\.\s*"?nextval"?\s*\)*\s*$"""
)
_INSERT_VALUES_CLAUSE_PATTERN: Final["re.Pattern[str]"] = re.compile(r"\)\s+VALUES\s+\(")
_POSTGRES_DIALECTS: Final["frozenset[str]"] = frozenset({"cockroach", "cockroachdb", "postgres", "postgresql"})
_SEQUENCE_RESYNC_DIALECTS: Final["frozenset[str]"] = frozenset({
    "cockroach",
    "cockroachdb",
    "db2",
    "duckdb",
    "mariadb",
    "mssql",
    "mysql",
    "oracle",
    "postgres",
    "postgresql",
    "sqlanywhere",
    "sqlite",
    "sybase",
    "tsql",
})
_MYSQL_DIALECTS: Final["frozenset[str]"] = frozenset({"mariadb", "mysql"})
_ON_CONFLICT_FAMILIES: Final["frozenset[str]"] = frozenset({"duckdb", "postgres", "sqlite"})
_MERGE_FAMILIES: Final["frozenset[str]"] = frozenset({"bigquery", "db2", "oracle", "snowflake", "tsql"})
_CONFLICT_KEY_FAMILIES: Final["frozenset[str]"] = _ON_CONFLICT_FAMILIES | _MERGE_FAMILIES | frozenset({"mysql"})
_MULTI_KEY_MIN_VERSIONS: Final["Mapping[str, tuple[tuple[int, int, int], str]]"] = {
    "postgres": ((15, 0, 0), "PostgreSQL 15"),
    "sqlite": ((3, 35, 0), "SQLite 3.35"),
    "duckdb": ((1, 4, 0), "DuckDB 1.4"),
}
_JSON_VALUE_FAMILIES: Final["frozenset[str]"] = frozenset({"duckdb", "mysql", "postgres", "sqlite"})
_JSON_TYPE_NAMES: Final["frozenset[str]"] = frozenset({"json", "jsonb"})
_BINARY_TYPES: Final["frozenset[str]"] = frozenset({
    "binary",
    "blob",
    "byte",
    "bytea",
    "image",
    "long binary",
    "long raw",
    "longblob",
    "mediumblob",
    "raw",
    "tinyblob",
    "varbinary",
    "varbyte",
})
_BINARY_TYPE_PREFIXES: Final["tuple[str, ...]"] = ("binary(", "varbinary(", "byte(", "varbyte(")
_UNORDERABLE_POSTGRES_TYPES: Final["frozenset[str]"] = frozenset({
    "box",
    "circle",
    "halfvec",
    "json",
    "line",
    "lseg",
    "path",
    "point",
    "polygon",
    "sparsevec",
    "vector",
    "xml",
})
_UNORDERABLE_FAMILY_TYPES: Final["Mapping[str, frozenset[str]]"] = {
    "teradata": frozenset({"blob", "clob", "json", "xml", "st_geometry", "mbr", "mbb", "period"}),
    "bigquery": frozenset({"geography", "json"}),
    "snowflake": frozenset({"array", "geography", "geometry", "object", "variant"}),
    "db2": frozenset({"blob", "clob", "dbclob", "long varchar", "long vargraphic", "xml"}),
    "mysql": frozenset({"blob", "geometry", "json", "longblob", "mediumblob", "point", "tinyblob", "vector"}),
    "oracle": frozenset({"bfile", "blob", "clob", "long", "long raw", "nclob", "vector", "xmltype"}),
    "spanner": frozenset({"json", "tokenlist"}),
    "sqlanywhere": frozenset({"long binary", "long nvarchar", "long varchar", "xml"}),
    "sybase": frozenset({"image", "long binary", "long nvarchar", "long varchar", "text", "unitext"}),
    "tsql": frozenset({"geography", "geometry", "image", "ntext", "text", "xml"}),
}
_IDENTITY_GENERATION_VALUES: Final["frozenset[str]"] = frozenset({"always", "by default", "by default on null"})
_ALWAYS_IDENTITY_GENERATION_VALUES: Final["frozenset[str]"] = frozenset({"always"})
_ISO_DURATION_PATTERN: Final["re.Pattern[str]"] = re.compile(
    r"(-)?P(?:(\d+(?:\.\d+)?)W)?(?:(\d+(?:\.\d+)?)D)?"
    r"(?:T(?:(\d+(?:\.\d+)?)H)?(?:(\d+(?:\.\d+)?)M)?(?:(\d+(?:\.\d+)?)S)?)?"
)
_DUCKDB_INTERVAL_PARTS: Final[int] = 3
_NANOSECONDS_PER_MICROSECOND: Final[int] = 1000
_TEMPORARY_FILE_MODE: Final[int] = 0o666
_MAX_ZIP_FIXTURE_BYTES: Final[int] = 256 * 1024 * 1024
_FLOAT32_BYTES: Final[int] = 4
_PG_VECTOR_HEADER_BYTES: Final[int] = 4
_NEXT_VAL_PLACEHOLDER: Final[str] = "__SQLSPEC_NEXT_VAL__"

logger: Final = get_logger("sqlspec.utils.fixtures")
storage_registry: Any = None


def open_fixture_sync(fixtures_path: Any, fixture_name: str) -> Any:
    """Load and parse a JSON fixture file with compression support.

    Supports reading from:
        - Regular JSON files (.json)
        - Gzipped JSON files (.json.gz)
        - Zipped JSON files (.json.zip)

    Args:
        fixtures_path: The path to look for fixtures (pathlib.Path)
        fixture_name: The fixture name to load.

    Returns:
        The parsed JSON data
    """
    fixture_path = _FixtureFileReader(fixtures_path).find_fixture_file(fixture_name)

    if fixture_path.suffix in {".gz", ".zip"}:
        f_data = _FixtureFileReader.read_compressed_file(fixture_path)
    else:
        with fixture_path.open(mode="r", encoding="utf-8") as f:
            f_data = f.read()

    return from_json(f_data)


async def open_fixture_async(fixtures_path: Any, fixture_name: str) -> Any:
    """Load and parse a JSON fixture file asynchronously with compression support.

    Supports reading from:
        - Regular JSON files (.json)
        - Gzipped JSON files (.json.gz)
        - Zipped JSON files (.json.zip)

    For compressed files, uses sync reading in a thread pool since gzip and zipfile
    don't have native async equivalents.

    Args:
        fixtures_path: The path to look for fixtures (pathlib.Path)
        fixture_name: The fixture name to load.

    Returns:
        The parsed JSON data
    """
    fixture_path = _FixtureFileReader(fixtures_path).find_fixture_file(fixture_name)

    if fixture_path.suffix in {".gz", ".zip"}:
        f_data = await _async_read_compressed(fixture_path)
    else:
        f_data = await _async_read_text(fixture_path)

    return from_json(f_data)


def write_fixture_sync(
    fixtures_path: str,
    table_name: str,
    data: "list[SupportedSchemaModel] | list[dict[str, Any]] | SupportedSchemaModel",
    storage_backend: str = "local",
    compress: bool = False,
    **storage_kwargs: Any,
) -> None:
    """Write fixture data to storage using SQLSpec storage backend.

    Args:
        fixtures_path: Base path where fixtures should be stored
        table_name: Name of the table/fixture (used as filename)
        data: Data to write - can be list of dicts, models, or single model
        storage_backend: Storage backend to use (default: "local")
        compress: Whether to gzip compress the output
        **storage_kwargs: Additional arguments for the storage backend

    Raises:
        ValueError: If storage backend is not found or table_name is invalid
    """
    _validated_fixture_name(table_name)
    if storage_backend == "local":
        uri = "file://"
        storage_kwargs["base_path"] = _resolve_path_str(fixtures_path)
    else:
        uri = storage_backend

    try:
        storage = _get_storage_registry().get(uri, **storage_kwargs)
    except Exception as exc:
        msg = f"Failed to get storage backend for '{storage_backend}': {exc}"
        raise with_cause(ValueError(msg), exc) from exc

    json_content = _serialize_data(data)

    if compress:
        file_path = f"{table_name}.json.gz"
        content = gzip.compress(json_content.encode("utf-8"))
        storage.write_bytes_sync(file_path, content)
    else:
        file_path = f"{table_name}.json"
        storage.write_text_sync(file_path, json_content)


async def write_fixture_async(
    fixtures_path: str,
    table_name: str,
    data: "list[SupportedSchemaModel] | list[dict[str, Any]] | SupportedSchemaModel",
    storage_backend: str = "local",
    compress: bool = False,
    **storage_kwargs: Any,
) -> None:
    """Write fixture data to storage using SQLSpec storage backend asynchronously.

    Args:
        fixtures_path: Base path where fixtures should be stored
        table_name: Name of the table/fixture (used as filename)
        data: Data to write - can be list of dicts, models, or single model
        storage_backend: Storage backend to use (default: "local")
        compress: Whether to gzip compress the output
        **storage_kwargs: Additional arguments for the storage backend

    Raises:
        ValueError: If storage backend is not found or table_name is invalid
    """
    _validated_fixture_name(table_name)
    if storage_backend == "local":
        uri = "file://"
        storage_kwargs["base_path"] = _resolve_path_str(fixtures_path)
    else:
        uri = storage_backend

    try:
        storage = _get_storage_registry().get(uri, **storage_kwargs)
    except Exception as exc:
        msg = f"Failed to get storage backend for '{storage_backend}': {exc}"
        raise with_cause(ValueError(msg), exc) from exc

    json_content = await _async_serialize(data)

    if compress:
        file_path = f"{table_name}.json.gz"
        content = await _async_compress(json_content)
        await storage.write_bytes_async(file_path, content)
    else:
        file_path = f"{table_name}.json"
        await storage.write_text_async(file_path, json_content)


def load_table_fixtures_sync(
    driver: "SyncDriverAdapterBase",
    fixtures_path: "str | Path",
    *,
    tables: "Sequence[str] | None" = None,
    table_order: "Sequence[str] | None" = None,
    conflict_keys: "Mapping[str, Sequence[Sequence[str]] | Sequence[str] | str] | None" = None,
    batch_size: int = 500,
    resync_sequences: bool = False,
    ignore_unknown_columns: bool = False,
    exclude_update_columns: "Sequence[str] | Mapping[str, Sequence[str] | str] | None" = None,
) -> "dict[str, int]":
    """Load per-table fixture files into database tables.

    Each table reads from one or more files named after it: ``<table>.json`` holding a JSON
    array of row objects, or ``<table>.jsonl`` holding one row object per line, either
    optionally gzipped (``.gz``). Tables split into multiple shards (e.g. ``<table>.001.jsonl.gz``,
    ``<table>.002.jsonl.gz``) are loaded in ascending numeric shard order. Sparse row objects
    are normalized across the ordered union of column keys in the file, defaulting omitted keys
    to ``None``. Table and column names are quoted, so they must match the database spelling
    exactly. Rows are inserted in batches with ``execute_many``; each file is read into memory.
    Transaction control stays with the caller.

    The target table's columns are read from the driver's data dictionary first, and
    JSON values of these column types are converted: ISO 8601 strings in timestamp,
    datetime, date (datetimes on Oracle, whose DATE carries a time), and (except on
    MySQL) time columns to datetimes, dates, and times; ISO 8601 durations without year
    or month parts and numbers of seconds in interval columns to ``timedelta``, and
    DuckDB ``[months, days, nanoseconds]`` interval lists to interval text; strings and
    numbers in numeric and decimal columns to ``Decimal``; strings in uuid columns to
    ``UUID``; base64 strings in bytea, blob, raw, image, binary, and varbinary columns
    to bytes; and PostgreSQL, MySQL, DuckDB, and SQLite json and jsonb values to JSON
    text. Vector column values are converted according to the driver family and data
    type. Values of generated (computed) columns are ignored, while identity column
    values are loaded. On PostgreSQL, ``GENERATED ALWAYS`` identity columns receive
    the loaded values through ``OVERRIDING SYSTEM VALUE`` and are never updated by upserts;
    on SQL Server, inserts into identity columns run between ``SET IDENTITY_INSERT ... ON``
    and ``OFF``. Other databases receive identity values as given and reject them for
    identity columns that only allow generated values.

    Args:
        driver: Sync driver that runs the inserts.
        fixtures_path: Directory containing the table fixture files.
        tables: Tables to load. Defaults to every table fixture file in the directory;
            files whose names are not table identifiers are skipped with a debug log, and
            a dot in a file name marks a schema-qualified table.
        table_order: Tables to load first, in this order. Remaining tables load
            afterwards in alphabetical order; names not being loaded are ignored.
        conflict_keys: Mapping of table name to a column name, a sequence of column names
            forming one composite key, or a sequence of key column sequences representing
            alternative unique keys; tables not being loaded are ignored. Rows for matched
            tables are upserted, updating every loaded column except primary-key columns,
            identity columns, ``exclude_update_columns``, and (for a single key) the key
            columns themselves. Supported on PostgreSQL (``ON CONFLICT`` for one key;
            ``MERGE`` on PostgreSQL 15+ for several keys), CockroachDB (single key),
            SQLite (``ON CONFLICT``; chained ``ON CONFLICT`` on SQLite 3.35+ for several
            keys), DuckDB (``ON CONFLICT`` for one key; ``MERGE`` on DuckDB 1.4+ for
            several keys), MySQL and MariaDB (``ON DUPLICATE KEY UPDATE``), and Oracle,
            SQL Server, IBM Db2, BigQuery, and Snowflake (``MERGE``).
        batch_size: Maximum number of rows per ``execute_many`` call.
        resync_sequences: On supported database drivers (PostgreSQL, CockroachDB,
            DuckDB, Oracle, SQL Server, SQLite, IBM Db2, MySQL, MariaDB), set the
            sequence, identity column, or auto-increment counter behind each loaded
            table to follow the column's maximum value, or back to its initial
            minimum/seed value for an empty table, so subsequent generated values follow
            the loaded rows. On MySQL, MariaDB, and Oracle, sequence and identity
            resynchronization executes ``ALTER TABLE`` or ``ALTER SEQUENCE`` DDL, which
            issues an implicit commit of the active transaction. On dialects where
            monotonic sequence resynchronization does not apply (Cloud Spanner,
            BigQuery), the option is skipped with a debug log.
        ignore_unknown_columns: When ``True`` and table column metadata is available,
            strip fixture columns not present in the target table before inserting.
        exclude_update_columns: Column names (or per-table mapping of column names) to
            omit from the ``SET`` clause of upserts so existing values are preserved on
            conflict.

    Returns:
        Mapping of table name to the number of rows loaded, in load order.

    Raises:
        ValueError: If ``batch_size`` is below 1, ``conflict_keys`` is given for an
            unsupported dialect, a table or column name is not a plain SQL identifier,
            a table has both unsharded and sharded fixture files, mixed extensions across
            shards, duplicate shard indices, a row in a fixture file is empty, or a fixture
            file only holds generated columns.
        TypeError: If a fixture file does not hold a list of row objects, or
            ``conflict_keys`` / ``exclude_update_columns`` has an invalid type.
        FileNotFoundError: If a requested table has no fixture file.
    """
    dialect = driver.statement_config.dialect
    dialect_name = _effective_dialect_name(driver, dialect)
    family = _dialect_family(dialect_name)
    normalized_conflict_keys = _validate_load_arguments(
        conflict_keys, batch_size, dialect_name, family, exclude_update_columns
    )
    table_files = _FixtureFileReader(fixtures_path).ordered_table_files(tables, table_order)
    if family in _MULTI_KEY_MIN_VERSIONS and any(
        len(normalized_conflict_keys.get(table, ())) > 1 for table, _ in table_files
    ):
        _validate_multi_key_version(family, driver.data_dictionary.get_version(driver))
    resync = _sequence_resync_enabled(resync_sequences, dialect_name, family)
    counts: dict[str, int] = {}
    for table, file_paths in table_files:
        columns: list[_TableColumn] | None = _table_columns_sync(driver, family, table) if resync else None
        insert_dialect: DialectType | None = None
        total_loaded = 0
        for file_path in file_paths:
            rows = _FixtureFileReader.table_fixture_rows(
                file_path, _FixtureFileReader.read_table_fixture_text(file_path)
            )
            if not rows:
                continue
            if columns is None:
                columns = _table_columns_sync(driver, family, table)
            if insert_dialect is None:
                insert_dialect = _resolve_insert_dialect_sync(driver, dialect, dialect_name, family, columns)
            loaded_count = _insert_table_rows_sync(
                driver,
                insert_dialect,
                family,
                table,
                rows,
                columns or [],
                normalized_conflict_keys.get(table, ()),
                _excluded_update_columns_for(exclude_update_columns, table),
                batch_size,
                ignore_unknown_columns=ignore_unknown_columns,
            )
            total_loaded += loaded_count
        if resync and columns:
            _resync_table_sequences_sync(driver, family, dialect_name, table, columns)
        counts[table] = total_loaded
    return counts


async def load_table_fixtures_async(
    driver: "AsyncDriverAdapterBase",
    fixtures_path: "str | Path",
    *,
    tables: "Sequence[str] | None" = None,
    table_order: "Sequence[str] | None" = None,
    conflict_keys: "Mapping[str, Sequence[Sequence[str]] | Sequence[str] | str] | None" = None,
    batch_size: int = 500,
    resync_sequences: bool = False,
    ignore_unknown_columns: bool = False,
    exclude_update_columns: "Sequence[str] | Mapping[str, Sequence[str] | str] | None" = None,
) -> "dict[str, int]":
    """Load per-table fixture files into database tables asynchronously.

    Each table reads from one or more files named after it: ``<table>.json`` holding a JSON
    array of row objects, or ``<table>.jsonl`` holding one row object per line, either
    optionally gzipped (``.gz``). Tables split into multiple shards (e.g. ``<table>.001.jsonl.gz``,
    ``<table>.002.jsonl.gz``) are loaded in ascending numeric shard order. Sparse row objects
    are normalized across the ordered union of column keys in the file, defaulting omitted keys
    to ``None``. Table and column names are quoted, so they must match the database spelling
    exactly. Rows are inserted in batches with ``execute_many``; each file is read into memory in a
    worker thread. Transaction control stays with the caller.

    The target table's columns are read from the driver's data dictionary first, and
    JSON values of these column types are converted: ISO 8601 strings in timestamp,
    datetime, date (datetimes on Oracle, whose DATE carries a time), and (except on
    MySQL) time columns to datetimes, dates, and times; ISO 8601 durations without year
    or month parts and numbers of seconds in interval columns to ``timedelta``, and
    DuckDB ``[months, days, nanoseconds]`` interval lists to interval text; strings and
    numbers in numeric and decimal columns to ``Decimal``; strings in uuid columns to
    ``UUID``; base64 strings in bytea, blob, raw, image, binary, and varbinary columns
    to bytes; and PostgreSQL, MySQL, DuckDB, and SQLite json and jsonb values to JSON
    text. Vector column values are converted according to the driver family and data
    type. Values of generated (computed) columns are ignored, while identity column
    values are loaded. On PostgreSQL, ``GENERATED ALWAYS`` identity columns receive
    the loaded values through ``OVERRIDING SYSTEM VALUE`` and are never updated by upserts;
    on SQL Server, inserts into identity columns run between ``SET IDENTITY_INSERT ... ON``
    and ``OFF``. Other databases receive identity values as given and reject them for
    identity columns that only allow generated values.

    Args:
        driver: Async driver that runs the inserts.
        fixtures_path: Directory containing the table fixture files.
        tables: Tables to load. Defaults to every table fixture file in the directory;
            files whose names are not table identifiers are skipped with a debug log, and
            a dot in a file name marks a schema-qualified table.
        table_order: Tables to load first, in this order. Remaining tables load
            afterwards in alphabetical order; names not being loaded are ignored.
        conflict_keys: Mapping of table name to a column name, a sequence of column names
            forming one composite key, or a sequence of key column sequences representing
            alternative unique keys; tables not being loaded are ignored. Rows for matched
            tables are upserted, updating every loaded column except primary-key columns,
            identity columns, ``exclude_update_columns``, and (for a single key) the key
            columns themselves. Supported on PostgreSQL (``ON CONFLICT`` for one key;
            ``MERGE`` on PostgreSQL 15+ for several keys), CockroachDB (single key),
            SQLite (``ON CONFLICT``; chained ``ON CONFLICT`` on SQLite 3.35+ for several
            keys), DuckDB (``ON CONFLICT`` for one key; ``MERGE`` on DuckDB 1.4+ for
            several keys), MySQL and MariaDB (``ON DUPLICATE KEY UPDATE``), and Oracle,
            SQL Server, IBM Db2, BigQuery, and Snowflake (``MERGE``).
        batch_size: Maximum number of rows per ``execute_many`` call.
        resync_sequences: On supported database drivers (PostgreSQL, CockroachDB,
            DuckDB, Oracle, SQL Server, SQLite, IBM Db2, MySQL, MariaDB), set the
            sequence, identity column, or auto-increment counter behind each loaded
            table to follow the column's maximum value, or back to its initial
            minimum/seed value for an empty table, so subsequent generated values follow
            the loaded rows. On MySQL, MariaDB, and Oracle, sequence and identity
            resynchronization executes ``ALTER TABLE`` or ``ALTER SEQUENCE`` DDL, which
            issues an implicit commit of the active transaction. On dialects where
            monotonic sequence resynchronization does not apply (Cloud Spanner,
            BigQuery), the option is skipped with a debug log.
        ignore_unknown_columns: When ``True`` and table column metadata is available,
            strip fixture columns not present in the target table before inserting.
        exclude_update_columns: Column names (or per-table mapping of column names) to
            omit from the ``SET`` clause of upserts so existing values are preserved on
            conflict.

    Returns:
        Mapping of table name to the number of rows loaded, in load order.

    Raises:
        ValueError: If ``batch_size`` is below 1, ``conflict_keys`` is given for an
            unsupported dialect, a table or column name is not a plain SQL identifier,
            a table has both unsharded and sharded fixture files, mixed extensions across
            shards, duplicate shard indices, a row in a fixture file is empty, or a fixture
            file only holds generated columns.
        TypeError: If a fixture file does not hold a list of row objects, or
            ``conflict_keys`` / ``exclude_update_columns`` has an invalid type.
        FileNotFoundError: If a requested table has no fixture file.
    """
    dialect = driver.statement_config.dialect
    dialect_name = _effective_dialect_name(driver, dialect)
    family = _dialect_family(dialect_name)
    normalized_conflict_keys = _validate_load_arguments(
        conflict_keys, batch_size, dialect_name, family, exclude_update_columns
    )
    table_files = await _async_ordered_table_files(fixtures_path, tables, table_order)
    if family in _MULTI_KEY_MIN_VERSIONS and any(
        len(normalized_conflict_keys.get(table, ())) > 1 for table, _ in table_files
    ):
        _validate_multi_key_version(family, await driver.data_dictionary.get_version(driver))
    resync = _sequence_resync_enabled(resync_sequences, dialect_name, family)
    counts: dict[str, int] = {}
    for table, file_paths in table_files:
        columns: list[_TableColumn] | None = await _table_columns_async(driver, family, table) if resync else None
        insert_dialect: DialectType | None = None
        total_loaded = 0
        for file_path in file_paths:
            rows = _FixtureFileReader.table_fixture_rows(file_path, await _async_read_table_fixture_text(file_path))
            if not rows:
                continue
            if columns is None:
                columns = await _table_columns_async(driver, family, table)
            if insert_dialect is None:
                insert_dialect = await _resolve_insert_dialect_async(driver, dialect, dialect_name, family, columns)
            loaded_count = await _insert_table_rows_async(
                driver,
                insert_dialect,
                family,
                table,
                rows,
                columns or [],
                normalized_conflict_keys.get(table, ()),
                _excluded_update_columns_for(exclude_update_columns, table),
                batch_size,
                ignore_unknown_columns=ignore_unknown_columns,
            )
            total_loaded += loaded_count
        if resync and columns:
            await _resync_table_sequences_async(driver, family, dialect_name, table, columns)
        counts[table] = total_loaded
    return counts


def export_table_fixtures_sync(
    driver: "SyncDriverAdapterBase",
    fixtures_path: "str | Path",
    tables: "Sequence[str]",
    *,
    compress: bool = True,
    jsonl: bool = False,
    max_shard_bytes: "int | None" = None,
    max_rows_per_shard: "int | None" = None,
) -> "dict[str, int]":
    """Export database tables to per-table fixture files.

    Writes every row of each table to ``<table>.json`` (a JSON array) or, with
    ``jsonl``, ``<table>.jsonl`` (one JSON object per line), gzipped with a ``.gz``
    suffix when ``compress`` is set. When ``max_shard_bytes`` or ``max_rows_per_shard``
    is provided and the table exceeds the threshold, rows are split across numbered
    shards ``<table>.001<ext>``, ``<table>.002<ext>``, etc. Generated columns are left out.
    Rows are ordered by the primary key, or by every orderable column when the table has none,
    and each table is read into memory. Dates, times, and datetimes are written as ISO 8601
    strings, ``Decimal`` and ``UUID`` values as strings, bytes as base64 strings, and vector
    values as lists of numbers, which :func:`load_table_fixtures_sync` converts back for typed
    columns.

    Each file is written to a temporary file in the directory, created with the
    process umask, and stale table fixture files for the same table in the directory
    are removed before moving the new files into place, so the next load reads the
    exported files.
    The directory is created when missing. Table names are quoted and must match the database
    spelling exactly.

    Args:
        driver: Sync driver that reads the tables.
        fixtures_path: Directory to write the fixture files to.
        tables: Tables to export.
        compress: Whether to gzip the written files.
        jsonl: Whether to write one JSON object per line instead of a JSON array.
        max_shard_bytes: Maximum uncompressed bytes per shard file before splitting.
        max_rows_per_shard: Maximum rows per shard file before splitting.

    Returns:
        Mapping of table name to the number of rows written.

    Raises:
        ValueError: If a table name is not a plain SQL identifier, or shard limits are invalid.
    """
    if max_shard_bytes is not None and max_shard_bytes <= 0:
        msg = f"max_shard_bytes must be greater than 0, got {max_shard_bytes}"
        raise ValueError(msg)
    if max_rows_per_shard is not None and max_rows_per_shard <= 0:
        msg = f"max_rows_per_shard must be greater than 0, got {max_rows_per_shard}"
        raise ValueError(msg)
    table_names = [_validated_table_name(table) for table in tables]
    dialect = driver.statement_config.dialect
    dialect_name = _effective_dialect_name(driver, dialect)
    family = _dialect_family(dialect_name)
    statement_builder = _FixtureStatementBuilder(_effective_dialect(dialect, dialect_name), family)
    counts: dict[str, int] = {}
    for table in table_names:
        columns = _table_columns_sync(driver, family, table)
        rows = _without_generated_values(driver.select(statement_builder.export_query(table, columns)), columns, family)
        _write_table_fixture(
            Path(fixtures_path),
            table,
            rows,
            compress,
            jsonl,
            max_shard_bytes=max_shard_bytes,
            max_rows_per_shard=max_rows_per_shard,
        )
        counts[table] = len(rows)
    return counts


async def export_table_fixtures_async(
    driver: "AsyncDriverAdapterBase",
    fixtures_path: "str | Path",
    tables: "Sequence[str]",
    *,
    compress: bool = True,
    jsonl: bool = False,
    max_shard_bytes: "int | None" = None,
    max_rows_per_shard: "int | None" = None,
) -> "dict[str, int]":
    """Export database tables to per-table fixture files asynchronously.

    Writes every row of each table to ``<table>.json`` (a JSON array) or, with
    ``jsonl``, ``<table>.jsonl`` (one JSON object per line), gzipped with a ``.gz``
    suffix when ``compress`` is set. When ``max_shard_bytes`` or ``max_rows_per_shard``
    is provided and the table exceeds the threshold, rows are split across numbered
    shards ``<table>.001<ext>``, ``<table>.002<ext>``, etc. Generated columns are left out.
    Rows are ordered by the primary key, or by every orderable column when the table has none,
    and each table is read into memory. Dates, times, and datetimes are written as ISO 8601
    strings, ``Decimal`` and ``UUID`` values as strings, bytes as base64 strings, and vector
    values as lists of numbers, which :func:`load_table_fixtures_async` converts back for typed
    columns.

    Each file is written to a temporary file in the directory, created with the
    process umask, and stale table fixture files for the same table in the directory
    are removed before moving the new files into place, so the next load reads the
    exported files.
    The directory is created when missing, and file writes run in a worker thread.
    Table names are quoted and must match the database spelling exactly.

    Args:
        driver: Async driver that reads the tables.
        fixtures_path: Directory to write the fixture files to.
        tables: Tables to export.
        compress: Whether to gzip the written files.
        jsonl: Whether to write one JSON object per line instead of a JSON array.
        max_shard_bytes: Maximum uncompressed bytes per shard file before splitting.
        max_rows_per_shard: Maximum rows per shard file before splitting.

    Returns:
        Mapping of table name to the number of rows written.

    Raises:
        ValueError: If a table name is not a plain SQL identifier, or shard limits are invalid.
    """
    if max_shard_bytes is not None and max_shard_bytes <= 0:
        msg = f"max_shard_bytes must be greater than 0, got {max_shard_bytes}"
        raise ValueError(msg)
    if max_rows_per_shard is not None and max_rows_per_shard <= 0:
        msg = f"max_rows_per_shard must be greater than 0, got {max_rows_per_shard}"
        raise ValueError(msg)
    table_names = [_validated_table_name(table) for table in tables]
    dialect = driver.statement_config.dialect
    dialect_name = _effective_dialect_name(driver, dialect)
    family = _dialect_family(dialect_name)
    statement_builder = _FixtureStatementBuilder(_effective_dialect(dialect, dialect_name), family)
    counts: dict[str, int] = {}
    for table in table_names:
        columns = await _table_columns_async(driver, family, table)
        rows = _without_generated_values(
            await driver.select(statement_builder.export_query(table, columns)), columns, family
        )
        await _async_write_table_fixture(
            Path(fixtures_path), table, rows, compress, jsonl, max_shard_bytes, max_rows_per_shard
        )
        counts[table] = len(rows)
    return counts


def _is_binary_type_info(data_type: str) -> bool:
    """Return whether a normalized column data-type label represents raw binary data."""
    normalized = data_type.strip().lower()
    return normalized in _BINARY_TYPES or normalized.startswith(_BINARY_TYPE_PREFIXES)


class _TableColumn(NamedTuple):
    """Column metadata used to convert, insert, order, and resync table fixture rows.

    Attributes:
        name: Column name as spelled in the catalog.
        data_type: Lower-case catalog data type name.
        is_primary: Whether the column is part of the primary key.
        is_identity: Whether the column is an identity column.
        identity_always: Whether the catalog reports the identity as ``GENERATED ALWAYS``.
        sequence_name: Sequence owned by or defaulted on the column.
        is_generated: Whether the column is a computed column that never accepts values.
        identity_on_null: Whether the catalog reports the identity as ``GENERATED BY DEFAULT ON NULL``.
    """

    name: str
    data_type: str
    is_primary: bool
    is_identity: bool
    identity_always: bool
    sequence_name: "str | None"
    is_generated: bool
    identity_on_null: bool = False


class _ResyncStep(NamedTuple):
    """Planned SQL step for resynchronizing a table sequence, identity column, or auto-increment counter.

    Attributes:
        statement: SQL statement or DDL template containing ``{next_val}`` when ``max_query`` is set.
        parameters: Bind parameters for direct statement execution.
        max_query: Optional ``SELECT`` query returning the next or maximum value to format into ``statement``.
        default_next: Fallback integer value when ``max_query`` returns ``None`` or ``0``.
        skip_when_zero: Whether to skip executing ``statement`` when the resolved integer value is ``<= 0``.
        ignore_missing_sqlite_sequence: Whether to suppress ``no such table: sqlite_sequence`` errors.
    """

    statement: str
    parameters: "dict[str, Any]"
    max_query: "str | None" = None
    default_next: int = 1
    skip_when_zero: bool = False
    ignore_missing_sqlite_sequence: bool = False


@final
class _FixtureFileReader:
    """Reads, decompresses, discovers, and parses fixture files."""

    __slots__ = ("base_path",)

    def __init__(self, fixtures_path: Any) -> None:
        self.base_path = Path(fixtures_path)

    @classmethod
    def ordered_table_files_for(
        cls, fixtures_path: "str | Path", tables: "Sequence[str] | None", table_order: "Sequence[str] | None"
    ) -> "list[tuple[str, tuple[Path, ...]]]":
        """Resolve ordered table fixture files for ``fixtures_path``."""
        return cls(fixtures_path).ordered_table_files(tables, table_order)

    @staticmethod
    def parse_table_fixture_filename(file_name: str) -> "tuple[str, int | None, str] | None":
        """Parse a table fixture file name into (table, shard_index, extension).

        Returns ``None`` if the file does not have a recognized table fixture extension.
        For sharded files like ``users.001.jsonl.gz``, returns ``("users", 1, ".jsonl.gz")``.
        For unsharded files like ``users.jsonl.gz``, returns ``("users", None, ".jsonl.gz")``.
        """
        for extension in _TABLE_FIXTURE_EXTENSIONS:
            if file_name.endswith(extension):
                stem = file_name[: -len(extension)]
                match = _SHARD_STEM_PATTERN.fullmatch(stem)
                if match is not None:
                    table, digits = match.groups()
                    return table, int(digits), extension
                return stem, None, extension
        return None

    @staticmethod
    def read_compressed_file(file_path: Path) -> str:
        """Read and decompress a file based on its extension.

        Args:
            file_path: Path to the file to read

        Returns:
            The decompressed file content as a string

        Raises:
            ValueError: If the file format is not supported
        """
        if file_path.suffix == ".gz":
            with gzip.open(file_path, mode="rb") as f:
                data = f.read(_MAX_ZIP_FIXTURE_BYTES + 1)
            if len(data) > _MAX_ZIP_FIXTURE_BYTES:
                msg = f"Gzip fixture {file_path.name!r} exceeds maximum allowed size ({_MAX_ZIP_FIXTURE_BYTES} bytes)"
                raise ValueError(msg)
            return data.decode("utf-8")
        if file_path.suffix == ".zip":
            with zipfile.ZipFile(file_path, "r") as zf:
                json_name = file_path.stem + ".json"
                if json_name in zf.namelist():
                    return _FixtureFileReader._read_zip_member(zf, json_name)
                json_files = [name for name in zf.namelist() if name.endswith(".json")]
                if json_files:
                    return _FixtureFileReader._read_zip_member(zf, json_files[0])
                msg = f"No JSON file found in ZIP archive: {file_path}"
                raise ValueError(msg)
        msg = f"Unsupported compression format: {file_path.suffix}"
        raise ValueError(msg)

    @staticmethod
    def read_table_fixture_text(file_path: Path) -> str:
        """Read a table fixture file, decompressing gzipped files."""
        if file_path.suffix == ".gz":
            return _FixtureFileReader.read_compressed_file(file_path)
        return file_path.read_text(encoding="utf-8")

    @staticmethod
    def table_fixture_rows(file_path: Path, content: str) -> "list[dict[str, Any]]":
        """Decode the row objects of a table fixture file and normalize sparse columns.

        Raises:
            TypeError: If the content is not a list of row objects.
            ValueError: If any row is empty or has an unsafe column name.
        """
        decoded: Any
        if file_path.name.endswith((".jsonl", ".jsonl.gz")):
            decoded = from_jsonl(content)
        else:
            decoded = from_json(content)
            if not isinstance(decoded, list):
                msg = f"Table fixture {file_path} must contain a JSON array of row objects"
                raise TypeError(msg)
        raw_rows: list[dict[str, Any]] = []
        ordered_columns: list[str] = []
        seen_columns: set[str] = set()
        for index, row in enumerate(decoded):
            if not isinstance(row, dict):
                msg = f"Row {index} in table fixture {file_path} must be an object"
                raise TypeError(msg)
            if not row:
                msg = f"Row {index} in table fixture {file_path} must have at least one column"
                raise ValueError(msg)
            for column in row:
                if column not in seen_columns:
                    _validated_column_name(column)
                    seen_columns.add(column)
                    ordered_columns.append(column)
            raw_rows.append(row)
        return [{column: raw_row.get(column) for column in ordered_columns} for raw_row in raw_rows]

    def find_fixture_file(self, fixture_name: str) -> Path:
        """Find a fixture file with various extensions.

        Args:
            fixture_name: The fixture name to load

        Returns:
            Path to the found fixture file

        Raises:
            FileNotFoundError: If no fixture file is found
            ValueError: If fixture_name contains path traversal segments
        """
        validated_name = _validated_fixture_name(fixture_name)
        resolved_base = self.base_path.resolve()

        for extension in [".json", ".json.gz", ".json.zip"]:
            fixture_path = (resolved_base / f"{validated_name}{extension}").resolve()
            if not fixture_path.is_relative_to(resolved_base):
                msg = f"Invalid fixture name: {fixture_name!r}"
                raise ValueError(msg)
            if fixture_path.exists():
                return fixture_path

        msg = f"Could not find the {fixture_name} fixture"
        raise FileNotFoundError(msg)

    def ordered_table_files(
        self, tables: "Sequence[str] | None", table_order: "Sequence[str] | None"
    ) -> "list[tuple[str, tuple[Path, ...]]]":
        """Resolve the tables to load and their fixture files in load order.

        Raises:
            ValueError: If a table name is not a safe identifier or a table has invalid fixture files.
            FileNotFoundError: If a requested table has no fixture file.
        """
        if tables is None:
            table_files = self._discover_table_files()
        else:
            for table in tables:
                _validated_table_name(table)
            all_files = self._discover_table_files()
            table_files = {}
            for table in tables:
                if table not in all_files:
                    msg = f"Could not find the {table} fixture"
                    raise FileNotFoundError(msg)
                table_files[table] = all_files[table]
        ordered = [table for table in dict.fromkeys(table_order or ()) if table in table_files]
        listed = set(ordered)
        ordered.extend(sorted(table for table in table_files if table not in listed))
        return [(table, table_files[table]) for table in ordered]

    @staticmethod
    def _read_zip_member(zf: zipfile.ZipFile, member_name: str) -> str:
        """Read and decode a single JSON member from a ZIP archive with size bounds checking."""
        info = zf.getinfo(member_name)
        if info.file_size > _MAX_ZIP_FIXTURE_BYTES:
            msg = f"ZIP fixture member {member_name!r} exceeds maximum allowed size ({_MAX_ZIP_FIXTURE_BYTES} bytes)"
            raise ValueError(msg)
        with zf.open(member_name) as member_file:
            data = member_file.read(_MAX_ZIP_FIXTURE_BYTES + 1)
        if len(data) > _MAX_ZIP_FIXTURE_BYTES:
            msg = f"ZIP fixture member {member_name!r} exceeds maximum allowed size ({_MAX_ZIP_FIXTURE_BYTES} bytes)"
            raise ValueError(msg)
        return data.decode("utf-8")

    @staticmethod
    def _resolve_table_fixture_paths(table: str, entries: "list[tuple[int | None, str, Path]]") -> "tuple[Path, ...]":
        """Validate and return ordered fixture file paths for a table.

        Raises:
            FileNotFoundError: If no fixture files exist for the table.
            ValueError: If unsharded and sharded files are mixed, multiple unsharded files exist,
                extensions differ across shards, or duplicate shard indices are present.
        """
        if not entries:
            msg = f"Could not find the {table} fixture"
            raise FileNotFoundError(msg)
        unsharded = [entry for entry in entries if entry[0] is None]
        sharded = [entry for entry in entries if entry[0] is not None]
        if unsharded and sharded:
            names = ", ".join(path.name for _, _, path in entries)
            msg = f"Table {table!r} has both unsharded and sharded fixture files: {names}"
            raise ValueError(msg)
        if unsharded:
            if len(unsharded) > 1:
                names = ", ".join(path.name for _, _, path in unsharded)
                msg = f"Table {table!r} has more than one fixture file: {names}"
                raise ValueError(msg)
            return (unsharded[0][2],)
        extensions = {ext for _, ext, _ in sharded}
        if len(extensions) > 1:
            names = ", ".join(path.name for _, _, path in sharded)
            msg = f"Table {table!r} has mixed fixture extensions across shards: {names}"
            raise ValueError(msg)
        seen_indices: set[int] = set()
        for idx, _, _path in sharded:
            if idx is not None and idx in seen_indices:
                names = ", ".join(p.name for _, _, p in sharded)
                msg = f"Table {table!r} has duplicate shard index {idx}: {names}"
                raise ValueError(msg)
            if idx is not None:
                seen_indices.add(idx)
        sorted_shards = sorted(sharded, key=lambda item: item[0] or 0)
        return tuple(path for _, _, path in sorted_shards)

    def _discover_table_files(self) -> "dict[str, tuple[Path, ...]]":
        """Map each table with fixture files in the directory to its ordered file paths.

        Raises:
            ValueError: If a table has both unsharded and sharded fixture files, mixed
                extensions across shards, or duplicate shard indices.
        """
        table_entries: dict[str, list[tuple[int | None, str, Path]]] = {}
        for entry in sorted(self.base_path.iterdir()):
            if not entry.is_file():
                continue
            parsed = self.parse_table_fixture_filename(entry.name)
            if parsed is None:
                continue
            table, shard_idx, ext = parsed
            if not _TABLE_NAME_PATTERN.fullmatch(table):
                logger.debug("Skipping table fixture file %s: %r is not a table identifier", entry.name, table)
                continue
            if "." in table:
                logger.debug("Table fixture file %s names schema-qualified table %r", entry.name, table)
            table_entries.setdefault(table, []).append((shard_idx, ext, entry))
        return {table: self._resolve_table_fixture_paths(table, entries) for table, entries in table_entries.items()}


@final
class _FixtureStatementBuilder:
    """Constructs dialect-native fixture SQL statements using lazily imported SQLGlot helpers."""

    __slots__ = ("_sqlglot_dialect", "dialect", "family")

    def __init__(self, dialect: "DialectType", family: str) -> None:
        from sqlglot import Dialect

        self.dialect = dialect
        self.family = family
        if family == "teradata":
            importlib.import_module("sqlspec.dialects.teradata")
            self._sqlglot_dialect: DialectType = "vantage"
        elif family in {"postgres", "mysql", "tsql"}:
            self._sqlglot_dialect = family
        elif family in {"sybase", "sqlanywhere"} and family not in Dialect.classes:
            importlib.import_module("sqlspec.dialects.sybase")
            self._sqlglot_dialect = dialect
        else:
            self._sqlglot_dialect = dialect

    def placeholder_map(self, columns: "Sequence[str]") -> "dict[str, str]":
        """Return a collision-free mapping from fixture column names to safe placeholder names."""
        from sqlspec.core.query_modifiers import sanitize_parameter_name

        mapping: dict[str, str] = {}
        used: set[str] = set()
        for column in columns:
            base = sanitize_parameter_name(column)
            candidate = base
            suffix = 2
            while candidate in used:
                candidate = f"{base}_{suffix}"
                suffix += 1
            used.add(candidate)
            mapping[column] = candidate
        return mapping

    def insert_statement(
        self,
        table: str,
        columns: "list[str]",
        conflict_keys: "tuple[tuple[str, ...], ...]",
        table_columns: "list[_TableColumn]",
        excluded_updates: "set[str] | None" = None,
        placeholder_names: "Mapping[str, str] | None" = None,
    ) -> str:
        """Return INSERT or MERGE SQL text with a named placeholder per quoted column.

        The statement is rendered directly from the expression in the target dialect so
        quoted catalog names keep their exact spelling. On PostgreSQL, an insert into
        ``GENERATED ALWAYS`` identity columns carries ``OVERRIDING SYSTEM VALUE``.
        """
        from sqlglot import exp

        param_map = placeholder_names if placeholder_names is not None else self.placeholder_map(columns)
        if conflict_keys and (
            self.family in _MERGE_FAMILIES or (len(conflict_keys) > 1 and self.family in {"postgres", "duckdb"})
        ):
            return self._merge_statement(
                table,
                columns,
                conflict_keys,
                table_columns,
                excluded_updates=excluded_updates,
                placeholder_names=param_map,
            )

        col_map = {col.name: col for col in table_columns}
        value_expressions = [self._column_value_expression(column, col_map, param_map) for column in columns]

        insert_expression = exp.Insert(
            this=exp.Schema(
                this=self._quoted_table(table), expressions=[self._quoted_identifier(column) for column in columns]
            ),
            expression=exp.Values(expressions=[exp.Tuple(expressions=value_expressions)]),
        )
        if self.family == "snowflake" and any(
            column.data_type in {"variant", "object", "array"} for column in table_columns if column.name in columns
        ):
            insert_expression.set("expression", exp.Select(expressions=value_expressions))
        always_identity = {column.name for column in table_columns if column.identity_always}

        chained_sqlite_clauses: list[exp.OnConflict] = []
        if conflict_keys:
            if self.family == "sqlite" and len(conflict_keys) > 1:
                chained_sqlite_clauses = [
                    self._conflict_clause(columns, conflict_keys, table_columns, excluded_updates, key_set=key_set)
                    for key_set in conflict_keys
                ]
            else:
                insert_expression.set(
                    "conflict", self._conflict_clause(columns, conflict_keys, table_columns, excluded_updates)
                )

        rendered_sql = insert_expression.sql(dialect=self._sqlglot_dialect, copy=False)
        if chained_sqlite_clauses:
            clauses_sql = " ".join(
                clause.sql(dialect=self._sqlglot_dialect, copy=False) for clause in chained_sqlite_clauses
            )
            rendered_sql = f"{rendered_sql} {clauses_sql}"
        if self.family != "postgres" or always_identity.isdisjoint(columns):
            return rendered_sql
        return _INSERT_VALUES_CLAUSE_PATTERN.sub(") OVERRIDING SYSTEM VALUE VALUES (", rendered_sql, count=1)

    def identity_insert_statements(
        self, table: str, columns: "list[str]", table_columns: "list[_TableColumn]"
    ) -> "tuple[str, str] | None":
        """Return the SQL Server and Sybase ASE statements that allow and then disallow explicit identity values.

        SQL Server and Sybase ASE reject values for identity columns unless ``IDENTITY_INSERT`` is on for
        the table, so inserts that include an identity column run between these statements.
        Other dialects return ``None``.
        """
        inserted = set(columns)
        if self.family not in {"tsql", "sybase"} or not any(
            column.is_identity and column.name in inserted for column in table_columns
        ):
            return None
        table_sql = self.quoted_table_sql(table)
        return f"SET IDENTITY_INSERT {table_sql} ON", f"SET IDENTITY_INSERT {table_sql} OFF"

    def export_query(self, table: str, table_columns: "list[_TableColumn]") -> str:
        """Return SELECT SQL text for every row ordered by the primary key, every orderable column, or position 1.

        The statement is rendered directly from the expression in the target dialect so
        quoted catalog names keep their exact spelling.
        """
        from sqlglot import exp

        order_columns = [column.name for column in table_columns if column.is_primary] or [
            column.name for column in table_columns if self._is_orderable_type(self.family, column.data_type)
        ]
        order_by: list[exp.Expr] = [exp.Column(this=self._quoted_identifier(name)) for name in order_columns]
        if not order_by and not table_columns:
            order_by = [exp.Literal.number(1)]
        projections: list[exp.Expr] = []
        if self.family in _JSON_VALUE_FAMILIES and any(
            column.data_type in _JSON_TYPE_NAMES for column in table_columns
        ):
            for column in table_columns:
                expression = exp.Column(this=self._quoted_identifier(column.name))
                if column.data_type in _JSON_TYPE_NAMES:
                    projections.append(
                        exp.Alias(
                            this=exp.Cast(this=expression, to=exp.DataType(this=exp.DataType.Type.TEXT)),
                            alias=self._quoted_identifier(column.name),
                        )
                    )
                else:
                    projections.append(expression)
        query = (
            exp.Select().select(*(projections or [exp.Star()]), copy=False).from_(self._quoted_table(table), copy=False)
        )
        if order_by:
            query = query.order_by(*order_by, copy=False)
        return query.sql(dialect=self._sqlglot_dialect, copy=False)

    def quoted_table_sql(self, table: str) -> str:
        """Return a quoted table SQL fragment rendered in the target SQLGlot dialect."""
        return self._quoted_table(table).sql(dialect=self._sqlglot_dialect, copy=False)

    def quoted_column_sql(self, column: str) -> str:
        """Return a quoted column SQL fragment rendered in the target SQLGlot dialect."""
        from sqlglot import exp

        return exp.column(self._quoted_identifier(column), copy=False).sql(dialect=self._sqlglot_dialect, copy=False)

    @staticmethod
    def _updatable_columns(
        columns: "list[str]",
        conflict_key_sets: "tuple[tuple[str, ...], ...]",
        table_columns: "list[_TableColumn]",
        excluded_updates: "set[str] | None" = None,
        *,
        skip_key_set: "tuple[str, ...] | None" = None,
    ) -> "list[str]":
        """Return loaded columns eligible for UPDATE SET on an upsert match."""
        excluded = excluded_updates or set()
        detected_primary = {column.name for column in table_columns if column.is_primary}
        primary_columns = detected_primary or set(conflict_key_sets[0])
        identity_columns = {column.name for column in table_columns if column.is_identity}
        skip = primary_columns | identity_columns | excluded
        if skip_key_set is not None:
            skip |= set(skip_key_set)
        elif len(conflict_key_sets) == 1:
            skip |= set(conflict_key_sets[0])
        return [column for column in columns if column not in skip]

    @staticmethod
    def _is_orderable_type(family: str, data_type: str) -> bool:
        """Return whether a column type can be used in ORDER BY."""
        base_type = data_type.partition("[")[0].partition("(")[0].strip().lower()
        if base_type in _UNORDERABLE_POSTGRES_TYPES:
            return False
        if base_type.startswith(("array<", "struct<")):
            return False
        family_types = _UNORDERABLE_FAMILY_TYPES.get(family)
        return family_types is None or base_type not in family_types

    def _quoted_identifier(self, name: str) -> "exp.Identifier":
        """Return a quoted identifier expression for a name."""
        from sqlglot import exp

        return exp.to_identifier(name, quoted=True)

    def _quoted_table(self, table: str) -> "exp.Table":
        """Return a table expression with each part of a plain or schema-qualified name quoted."""
        from sqlglot import exp

        schema_name, _, table_name = table.rpartition(".")
        return exp.Table(
            this=self._quoted_identifier(table_name), db=self._quoted_identifier(schema_name) if schema_name else None
        )

    def _column_value_expression(
        self, column: str, col_map: "Mapping[str, _TableColumn]", param_map: "Mapping[str, str]"
    ) -> "exp.Expr":
        """Return the dialect-adjusted placeholder expression for a loaded column."""
        from sqlglot import exp

        col = col_map.get(column)
        ph = exp.Placeholder(this=param_map[column])
        if col is not None and self.family == "snowflake" and col.data_type in {"variant", "object", "array"}:
            return exp.Anonymous(this="PARSE_JSON", expressions=[ph])
        if col is not None and self.family == "postgres" and _postgres_vector_kind(col.data_type):
            target_type = exp.DataType.build(col.data_type, dialect="postgres", udt=True)
            cast_text = exp.Cast(this=ph, to=exp.DataType(this=exp.DataType.Type.TEXT))
            return exp.Cast(this=cast_text, to=target_type)
        if col is not None and self.family == "postgres" and col.data_type in _JSON_TYPE_NAMES:
            target_type = exp.DataType.build(col.data_type, dialect="postgres")
            cast_text = exp.Cast(this=ph, to=exp.DataType(this=exp.DataType.Type.TEXT))
            return exp.Cast(this=cast_text, to=target_type)
        if col is not None and self.family == "mysql" and _mysql_vector_kind(col.data_type):
            dialect_str = _dialect_name(self.dialect)
            if dialect_str == "mariadb":
                return exp.Anonymous(this="VEC_FromText", expressions=[ph])
            return exp.Anonymous(this="STRING_TO_VECTOR", expressions=[ph])
        return ph

    def _conflict_clause(
        self,
        columns: "list[str]",
        conflict_key_sets: "tuple[tuple[str, ...], ...]",
        table_columns: "list[_TableColumn]",
        excluded_updates: "set[str] | None" = None,
        *,
        key_set: "tuple[str, ...] | None" = None,
    ) -> "exp.OnConflict":
        """Return an ``ON CONFLICT`` or ``ON DUPLICATE KEY UPDATE`` clause for a table upsert."""
        from sqlglot import exp

        active_key_set = key_set if key_set is not None else conflict_key_sets[0]
        updates = self._updatable_columns(
            columns,
            conflict_key_sets,
            table_columns,
            excluded_updates,
            skip_key_set=active_key_set if self.family != "mysql" else None,
        )
        if self.family == "mysql":
            if updates:
                assignments = [
                    exp.EQ(
                        this=exp.column(self._quoted_identifier(column), copy=False),
                        expression=exp.Anonymous(
                            this="VALUES", expressions=[exp.column(self._quoted_identifier(column), copy=False)]
                        ),
                    )
                    for column in updates
                ]
            else:
                assignments = [
                    exp.EQ(
                        this=exp.column(self._quoted_identifier(column), copy=False),
                        expression=exp.column(self._quoted_identifier(column), copy=False),
                    )
                    for column in active_key_set
                ]
            return exp.OnConflict(duplicate=True, action=exp.var("UPDATE"), expressions=assignments)
        keys = [self._quoted_identifier(key) for key in active_key_set]
        if not updates:
            return exp.OnConflict(conflict_keys=keys, action=exp.var("DO NOTHING"))
        assignments = [
            exp.EQ(
                this=exp.column(self._quoted_identifier(column), copy=False),
                expression=exp.column(
                    self._quoted_identifier(column), table=self._quoted_identifier("excluded"), copy=False
                ),
            )
            for column in updates
        ]
        return exp.OnConflict(conflict_keys=keys, action=exp.var("DO UPDATE"), expressions=assignments)

    def _merge_statement(
        self,
        table: str,
        columns: "list[str]",
        conflict_key_sets: "tuple[tuple[str, ...], ...]",
        table_columns: "list[_TableColumn]",
        excluded_updates: "set[str] | None" = None,
        placeholder_names: "Mapping[str, str] | None" = None,
    ) -> str:
        """Return a dialect-native ``MERGE`` statement supporting one or more conflict key sets."""
        col_map = {col.name: col for col in table_columns}
        param_map = placeholder_names if placeholder_names is not None else self.placeholder_map(columns)

        for key_set in conflict_key_sets:
            for key in key_set:
                if key not in param_map:
                    msg = f"conflict_keys column {key!r} is not present in fixture rows for table {table!r}"
                    raise ValueError(msg)

        def _q(name: str) -> str:
            return self._quoted_identifier(name).sql(dialect=self._sqlglot_dialect, copy=False)

        def _expr(col: str) -> str:
            return self._column_value_expression(col, col_map, param_map).sql(dialect=self._sqlglot_dialect, copy=False)

        def _match_predicate(alias_sql: str) -> str:
            clauses = [
                "(" + " AND ".join(f"{alias_sql}.{_q(key)} = {_expr(key)}" for key in key_set) + ")"
                for key_set in conflict_key_sets
            ]
            return " OR ".join(clauses)

        table_sql = self.quoted_table_sql(table)
        target_alias = _q("target")
        src_alias = _q("src")

        if self.family == "oracle":
            match_alias = _q("match")
            rowid_alias = _q("__sqlspec_rowid")
            on_match = _match_predicate(match_alias)
            head = (
                f"MERGE INTO {table_sql} {target_alias} "
                f"USING (SELECT {match_alias}.ROWID AS {rowid_alias} "
                f"FROM DUAL LEFT JOIN {table_sql} {match_alias} ON {on_match}) {src_alias} "
                f"ON ({target_alias}.ROWID = {src_alias}.{rowid_alias})"
            )
        else:
            one_alias = _q("one")
            from_dummy = " FROM SYSIBM.SYSDUMMY1" if self.family == "db2" else ""
            on_match = _match_predicate(target_alias)
            head = (
                f"MERGE INTO {table_sql} AS {target_alias} "
                f"USING (SELECT 1 AS {one_alias}{from_dummy}) AS {src_alias} "
                f"ON {on_match}"
            )

        updates = self._updatable_columns(columns, conflict_key_sets, table_columns, excluded_updates)
        matched = ""
        if updates:
            set_clause = ", ".join(f"{_q(col)} = {_expr(col)}" for col in updates)
            matched = f" WHEN MATCHED THEN UPDATE SET {set_clause}"

        insert_cols = ", ".join(_q(col) for col in columns)
        insert_vals = ", ".join(_expr(col) for col in columns)
        always_identity = {column.name for column in table_columns if column.identity_always}
        overriding = (
            " OVERRIDING SYSTEM VALUE" if self.family == "postgres" and not always_identity.isdisjoint(columns) else ""
        )
        not_matched = f" WHEN NOT MATCHED THEN INSERT ({insert_cols}){overriding} VALUES ({insert_vals})"
        terminator = ";" if self.family == "tsql" else ""
        return f"{head}{matched}{not_matched}{terminator}"


def _get_storage_registry() -> Any:
    if storage_registry is not None:
        return storage_registry
    from sqlspec.storage.registry import storage_registry as _storage_registry

    return _storage_registry


def _postgres_vector_kind(data_type: str) -> "str | None":
    """Return the vector kind if the PostgreSQL column is a pgvector type."""
    base = data_type.partition("(")[0].strip().lower()
    if base in {"vector", "halfvec", "sparsevec"}:
        return base
    return None


def _mysql_vector_kind(data_type: str) -> "str | None":
    """Return the vector kind if the MySQL column is a vector type."""
    base = data_type.partition("(")[0].strip().lower()
    if base == "vector":
        return "vector"
    return None


def _is_vector_column(data_type: str) -> bool:
    """Return whether a column data type represents a vector."""
    normalized = data_type.lower().strip()
    base = normalized.partition("(")[0].partition("[")[0].strip()
    if base in {"vector", "halfvec", "sparsevec", "f32_blob", "float32_blob"}:
        return True
    if base in {"float", "double"} and "[" in normalized:
        return True
    return normalized.startswith(("array<float32>", "array<float64>"))


def _truthy_metadata_flag(value: Any) -> bool:
    """Interpret a catalog flag value (bool, number, or yes/true/1 text) as a boolean."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "t", "yes", "y", "always"}
    return bool(value)


def _read_text_sync(path: "Path") -> str:
    return path.read_text(encoding="utf-8")


def _resolve_path_str(path: str) -> str:
    return str(Path(path).resolve())


def _compress_text(content: str) -> bytes:
    return gzip.compress(content.encode("utf-8"))


def _serialize_data(data: Any) -> str:
    """Serialize data to JSON string, handling different input types.

    Args:
        data: Data to serialize. Can be dict, list, or SQLSpec model types

    Returns:
        JSON string representation of the data
    """
    if isinstance(data, (list, tuple)):
        serialized_items: list[Any] = []

        for item in data:
            if isinstance(item, (str, int, float, bool, type(None))):
                serialized_items.append(item)
            else:
                serialized_items.append(schema_dump(item))

        return to_json(serialized_items)
    if isinstance(data, (str, int, float, bool, type(None))):
        return to_json(data)

    return to_json(schema_dump(data))


def _validated_fixture_name(name: str) -> str:
    """Return the fixture name when it is a safe single-segment file stem.

    Raises:
        ValueError: If the name is empty or contains path separators or traversal segments.
    """
    candidate = Path(name)
    if (
        not name
        or candidate.is_absolute()
        or len(candidate.parts) != 1
        or name in {".", ".."}
        or "/" in name
        or "\\" in name
    ):
        msg = f"Invalid fixture name: {name!r}"
        raise ValueError(msg)
    return name


def _validated_table_name(name: str) -> str:
    """Return the table name when it is a plain or schema-qualified SQL identifier.

    Raises:
        ValueError: If the name is not a safe identifier.
    """
    if not _TABLE_NAME_PATTERN.fullmatch(name):
        msg = f"Invalid table name for table fixtures: {name!r}"
        raise ValueError(msg)
    return name


def _validated_column_name(name: str) -> str:
    """Return the column name when it is a plain SQL identifier.

    Raises:
        ValueError: If the name is not a safe identifier.
    """
    if not _COLUMN_NAME_PATTERN.fullmatch(name):
        msg = f"Invalid column name for table fixtures: {name!r}"
        raise ValueError(msg)
    return name


def _dialect_name(dialect: "DialectType") -> str:
    """Return the lower-case name of a dialect, or an empty string when unset."""
    if dialect is None:
        return ""
    if isinstance(dialect, str):
        return dialect.lower()
    if isinstance(dialect, type):
        return dialect.__name__.lower()
    return type(dialect).__name__.lower()


def _effective_dialect_name(driver: Any, dialect: "DialectType") -> str:
    """Return the concrete dialect name, refining wire-compatible drivers via data dictionary metadata."""
    dialect_name = _dialect_name(dialect)
    data_dictionary = getattr(driver, "data_dictionary", None)
    dd_dialect = getattr(data_dictionary, "dialect", None)
    if isinstance(dd_dialect, str):
        normalized_dd = dd_dialect.lower()
        if normalized_dd in {"cockroach", "cockroachdb", "mariadb"}:
            return normalized_dd
        if not dialect_name and normalized_dd not in {"", "generic"}:
            return normalized_dd
    return dialect_name


def _effective_dialect(dialect: "DialectType", dialect_name: str) -> "DialectType":
    """Return the dialect token to pass into SQL generation, preferring refined wire-family names."""
    if dialect_name in {"cockroach", "cockroachdb", "mariadb"}:
        return dialect_name
    return dialect if dialect is not None else (dialect_name or None)


def _resolve_insert_dialect_sync(
    driver: "SyncDriverAdapterBase",
    dialect: "DialectType",
    dialect_name: str,
    family: str,
    columns: "list[_TableColumn]",
) -> "DialectType":
    """Return the insert statement dialect, probing MySQL drivers with vector columns for MariaDB."""
    if family == "mysql" and dialect_name != "mariadb" and any(_mysql_vector_kind(col.data_type) for col in columns):
        data_dictionary = getattr(driver, "data_dictionary", None)
        get_capabilities = getattr(data_dictionary, "get_metadata_capabilities", None)
        if callable(get_capabilities):
            profile = get_capabilities(driver)
            if getattr(profile, "dialect", None) == "mariadb":
                return "mariadb"
    return _effective_dialect(dialect, dialect_name)


async def _resolve_insert_dialect_async(
    driver: "AsyncDriverAdapterBase",
    dialect: "DialectType",
    dialect_name: str,
    family: str,
    columns: "list[_TableColumn]",
) -> "DialectType":
    """Return the insert statement dialect asynchronously, probing MySQL drivers with vector columns for MariaDB."""
    if family == "mysql" and dialect_name != "mariadb" and any(_mysql_vector_kind(col.data_type) for col in columns):
        data_dictionary = getattr(driver, "data_dictionary", None)
        get_capabilities = getattr(data_dictionary, "get_metadata_capabilities", None)
        if callable(get_capabilities):
            profile = get_capabilities(driver)
            if isawaitable(profile):
                profile = await profile
            if getattr(profile, "dialect", None) == "mariadb":
                return "mariadb"
    return _effective_dialect(dialect, dialect_name)


def _dialect_family(dialect_name: str) -> str:
    """Return canonical dialect family for a dialect name."""
    if dialect_name in _POSTGRES_DIALECTS:
        return "postgres"
    if dialect_name in _MYSQL_DIALECTS:
        return "mysql"
    if dialect_name in {"mssql", "tsql"}:
        return "tsql"
    if dialect_name in {"teradata", "vantage"}:
        return "teradata"
    if dialect_name == "ase":
        return "sybase"
    if dialect_name == "sa":
        return "sqlanywhere"
    return dialect_name


def _normalize_column_sequence(columns: "Sequence[str] | str", parameter_name: str) -> "tuple[str, ...]":
    """Normalize a single column name or sequence of column names to a validated non-empty tuple."""
    if isinstance(columns, (bytes, bytearray)):
        msg = f"{parameter_name} must be a column name or sequence of column names, not bytes"
        raise TypeError(msg)
    if isinstance(columns, str):
        items: tuple[Any, ...] = (columns,)
    elif isinstance(columns, Sequence):
        items = tuple(columns)
    else:
        msg = f"{parameter_name} must be a column name or sequence of column names"
        raise TypeError(msg)
    if not items:
        msg = f"{parameter_name} must not be empty"
        raise ValueError(msg)
    normalized: list[str] = []
    for item in items:
        if not isinstance(item, str):
            msg = f"{parameter_name} items must be column name strings"
            raise TypeError(msg)
        normalized.append(_validated_column_name(item))
    return tuple(normalized)


def _normalize_conflict_keys(
    keys: "Sequence[Sequence[str]] | Sequence[str] | str", parameter_name: str
) -> "tuple[tuple[str, ...], ...]":
    """Normalize conflict keys into a non-empty tuple of key-column tuples.

    Accepts a single column name (``"id"``), a single composite key sequence
    (``("scope_id", "rule_key")``), or a sequence of alternative key sets
    (``(("id",), ("scope_id", "rule_key"))``).
    """
    if isinstance(keys, (bytes, bytearray)):
        msg = f"{parameter_name} must be a column name, sequence of column names, or sequence of key sets, not bytes"
        raise TypeError(msg)
    if isinstance(keys, str):
        return ((_validated_column_name(keys),),)
    if not isinstance(keys, Sequence):
        msg = f"{parameter_name} must be a column name, sequence of column names, or sequence of key sets"
        raise TypeError(msg)
    items = tuple(keys)
    if not items:
        msg = f"{parameter_name} must not be empty"
        raise ValueError(msg)
    str_items = [item for item in items if isinstance(item, str)]
    if len(str_items) == len(items):
        return (tuple(_validated_column_name(item) for item in str_items),)
    if str_items:
        msg = f"{parameter_name} must not mix column names and key-set sequences"
        raise TypeError(msg)
    key_sets: list[tuple[str, ...]] = []
    for index, item in enumerate(items):
        if isinstance(item, (bytes, bytearray)) or not isinstance(item, Sequence):
            msg = f"{parameter_name}[{index}] must be a sequence of column names"
            raise TypeError(msg)
        key_sets.append(_normalize_column_sequence(item, f"{parameter_name}[{index}]"))
    return tuple(dict.fromkeys(key_sets))


def _validate_load_arguments(
    conflict_keys: "Mapping[str, Sequence[Sequence[str]] | Sequence[str] | str] | None",
    batch_size: int,
    dialect_name: str,
    family: str,
    exclude_update_columns: "Sequence[str] | Mapping[str, Sequence[str] | str] | None" = None,
) -> "dict[str, tuple[tuple[str, ...], ...]]":
    """Validate load arguments and return normalized per-table conflict key sets.

    Raises:
        ValueError: If ``batch_size`` is below 1, conflict keys are unsupported for the
            dialect, or a table or column name is unsafe or empty.
        TypeError: If ``conflict_keys`` or ``exclude_update_columns`` has an invalid type.
    """
    if batch_size < 1:
        msg = f"batch_size must be at least 1, got {batch_size}"
        raise ValueError(msg)
    if exclude_update_columns is not None:
        if isinstance(exclude_update_columns, (str, bytes, bytearray)):
            msg = (
                "exclude_update_columns must be a sequence of column names or a mapping of table names to column names"
            )
            raise TypeError(msg)
        if isinstance(exclude_update_columns, Mapping):
            for table, cols in exclude_update_columns.items():
                _validated_table_name(table)
                if cols or isinstance(cols, (str, bytes, bytearray)):
                    _normalize_column_sequence(cols, f"exclude_update_columns[{table!r}]")
        else:
            for column in exclude_update_columns:
                if not isinstance(column, str):
                    msg = "exclude_update_columns items must be column name strings"
                    raise TypeError(msg)
                _validated_column_name(column)
    if not conflict_keys:
        return {}
    if family not in _CONFLICT_KEY_FAMILIES:
        msg = (
            f"conflict_keys is not supported for dialect {dialect_name!r}; "
            "supported dialects are PostgreSQL-family, SQLite, DuckDB, MySQL, MariaDB, "
            "Oracle, SQL Server, IBM Db2, BigQuery, and Snowflake"
        )
        raise ValueError(msg)
    normalized_map: dict[str, tuple[tuple[str, ...], ...]] = {}
    for table, keys in conflict_keys.items():
        _validated_table_name(table)
        normalized = _normalize_conflict_keys(keys, f"conflict_keys[{table!r}]")
        if dialect_name in {"cockroach", "cockroachdb"} and len(normalized) > 1:
            msg = f"Multiple conflict_keys are not supported for dialect {dialect_name!r}"
            raise ValueError(msg)
        normalized_map[table] = normalized
    return normalized_map


def _validate_multi_key_version(family: str, version: "VersionInfo | None") -> None:
    """Raise ``ValueError`` when a detected database version is below the multi-key minimum."""
    requirement = _MULTI_KEY_MIN_VERSIONS.get(family)
    if requirement is None or version is None:
        return
    min_tuple, label = requirement
    if version.version_tuple < min_tuple:
        msg = f"Multiple conflict_keys require {label} or later, got {version}"
        raise ValueError(msg)


def _excluded_update_columns_for(
    exclude_update_columns: "Sequence[str] | Mapping[str, Sequence[str] | str] | None", table: str
) -> "set[str]":
    """Return the column names excluded from upsert updates for a table."""
    if not exclude_update_columns:
        return set()
    if isinstance(exclude_update_columns, Mapping):
        raw = exclude_update_columns.get(table)
        if not raw:
            return set()
        return set(_normalize_column_sequence(raw, f"exclude_update_columns[{table!r}]"))
    return set(exclude_update_columns)


def _quoted_identifier_sql(name: str) -> str:
    """Return the name as double-quoted SQL identifier text."""
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def _quoted_table_name(table: str) -> str:
    """Return a validated plain or schema-qualified table name with each part double-quoted."""
    return ".".join(_quoted_identifier_sql(part) for part in table.split("."))


def _validated_sequence_identifier(name: str) -> str:
    """Return a plain or schema-qualified sequence identifier stripped of dialect quotes.

    Raises:
        ValueError: If the sequence name is not a safe SQL identifier.
    """
    cleaned = ".".join(part.strip('`"[] ') for part in name.strip().split("."))
    if not _SEQUENCE_IDENTIFIER_PATTERN.fullmatch(cleaned):
        msg = f"Invalid sequence name for table fixtures: {name!r}"
        raise ValueError(msg)
    return cleaned


def _extract_sequence_from_default(column_default: Any) -> "str | None":
    """Extract a backing sequence name from a column ``DEFAULT`` expression if present.

    Recognizes ``nextval('seq'::regclass)`` / ``nextval('seq')`` / ``nextval(`seq`)``
    (PostgreSQL, CockroachDB, DuckDB, MariaDB), ``NEXT VALUE FOR seq`` / ``NEXTVAL FOR seq``
    (SQL Server, IBM Db2, MariaDB), and ``seq.NEXTVAL`` (Oracle).
    """
    if not isinstance(column_default, str) or not column_default.strip():
        return None
    text = column_default.strip()
    nextval_match = _NEXTVAL_CALL_PATTERN.search(text)
    if nextval_match is not None:
        single_quoted, identifier_expr = nextval_match.groups()
        if single_quoted is not None:
            cleaned_single = single_quoted.split("::", 1)[0].strip()
            cleaned = ".".join(part.strip('`"[] ') for part in cleaned_single.split("."))
            if _SEQUENCE_IDENTIFIER_PATTERN.fullmatch(cleaned):
                return cleaned
            return None
        if identifier_expr is not None:
            cleaned = ".".join(part.strip("` ") for part in identifier_expr.split("."))
            if _SEQUENCE_IDENTIFIER_PATTERN.fullmatch(cleaned):
                return cleaned
    next_value_for_match = _NEXT_VALUE_FOR_PATTERN.search(text)
    if next_value_for_match is not None:
        raw_seq = next_value_for_match.group(1)
        cleaned = ".".join(part.strip('`"[] ') for part in raw_seq.split("."))
        if _SEQUENCE_IDENTIFIER_PATTERN.fullmatch(cleaned):
            return cleaned
    oracle_match = _ORACLE_NEXTVAL_PATTERN.match(text)
    if oracle_match is not None:
        raw_seq = oracle_match.group(1)
        cleaned = ".".join(part.strip('" ') for part in raw_seq.split("."))
        if _SEQUENCE_IDENTIFIER_PATTERN.fullmatch(cleaned):
            return cleaned
    return None


def _table_column(row: "Mapping[str, Any]") -> _TableColumn:
    """Return column metadata from a data dictionary column row.

    Identity columns are recognized from canonical ``is_identity`` (boolean, numeric,
    or truthy string flag), ``identity_generation`` (such as ``ALWAYS``, ``BY DEFAULT``,
    or ``BY DEFAULT ON NULL``), or ``auto_increment`` in ``extra`` (MySQL, MariaDB).
    Standalone sequence defaults are recognized from ``sequence_name`` or parsed from
    ``column_default``. An identity column is never treated as generated, because Db2
    also flags identity columns in ``is_generated``.
    """
    sequence_name = row.get("sequence_name")
    if sequence_name is None:
        sequence_name = _extract_sequence_from_default(row.get("column_default"))
    identity_generation = str(row.get("identity_generation") or "").strip().lower()
    extra = str(row.get("extra") or "").lower()
    is_identity = (
        identity_generation in _IDENTITY_GENERATION_VALUES
        or _truthy_metadata_flag(row.get("is_identity"))
        or "auto_increment" in extra
    )
    identity_always = identity_generation in _ALWAYS_IDENTITY_GENERATION_VALUES
    identity_on_null = identity_generation == "by default on null"
    return _TableColumn(
        name=str(row["column_name"]),
        data_type=str(row.get("data_type") or "").lower(),
        is_primary=_truthy_metadata_flag(row.get("is_primary")),
        is_identity=is_identity,
        identity_always=identity_always,
        sequence_name=None if sequence_name is None else str(sequence_name),
        is_generated=not is_identity and _is_generated_column(row),
        identity_on_null=identity_on_null,
    )


def _is_generated_column(row: "Mapping[str, Any]") -> bool:
    """Return whether a data dictionary column row describes a generated (computed) column.

    Recognized from canonical ``is_generated`` or ``generation_expression`` metadata,
    or dialect-specific ``extra`` flags containing the word ``generated``.
    """
    if _truthy_metadata_flag(row.get("is_generated")) or bool(row.get("generation_expression")):
        return True
    return "generated" in str(row.get("extra") or "").lower().split()


def _column_lookup_names(family: str, table: str) -> "tuple[str, str | None]":
    """Return the table and schema names to pass to the data dictionary for an exact-case table."""
    schema_name, _, table_name = table.rpartition(".")
    if family == "postgres":
        return _quoted_identifier_sql(table_name), _quoted_identifier_sql(schema_name) if schema_name else None
    return table_name, schema_name or None


def _table_columns_sync(driver: "SyncDriverAdapterBase", family: str, table: str) -> "list[_TableColumn]":
    """Read the column metadata of a table from the driver's data dictionary.

    An unqualified PostgreSQL-family table with no rows is looked up again in
    ``current_schema()``, because the data dictionary resolves unqualified names
    through the search path.
    """
    table_name, schema_name = _column_lookup_names(family, table)
    rows = driver.data_dictionary.get_columns(driver, table=table_name, schema=schema_name)
    if not rows and family == "postgres" and schema_name is None:
        active_schema = driver.select_value_or_none("SELECT current_schema()")
        if active_schema:
            rows = driver.data_dictionary.get_columns(
                driver, table=table_name, schema=_quoted_identifier_sql(str(active_schema))
            )
    return [_table_column(row) for row in rows]


async def _table_columns_async(driver: "AsyncDriverAdapterBase", family: str, table: str) -> "list[_TableColumn]":
    """Read the column metadata of a table from the driver's data dictionary.

    An unqualified PostgreSQL-family table with no rows is looked up again in
    ``current_schema()``, because the data dictionary resolves unqualified names
    through the search path.
    """
    table_name, schema_name = _column_lookup_names(family, table)
    rows = await driver.data_dictionary.get_columns(driver, table=table_name, schema=schema_name)
    if not rows and family == "postgres" and schema_name is None:
        active_schema = await driver.select_value_or_none("SELECT current_schema()")
        if active_schema:
            rows = await driver.data_dictionary.get_columns(
                driver, table=table_name, schema=_quoted_identifier_sql(str(active_schema))
            )
    return [_table_column(row) for row in rows]


def _generated_column_names(columns: "list[_TableColumn]") -> "set[str]":
    """Return the names of the generated columns of a table."""
    return {column.name for column in columns if column.is_generated}


def _drop_generated_values(
    rows: "list[dict[str, Any]]", columns: "list[_TableColumn]", *, ignore_unknown_columns: bool = False
) -> None:
    """Remove generated columns and optionally unknown columns from fixture rows in place.

    Raises:
        ValueError: If only generated columns remain in the rows.
    """
    if not rows or not columns:
        return
    generated = _generated_column_names(columns)
    unknown: set[str] = set()
    if ignore_unknown_columns:
        known = {column.name for column in columns}
        unknown = set(rows[0]) - known
    to_drop = (generated & set(rows[0])) | unknown
    if not to_drop:
        return
    for row in rows:
        for name in to_drop:
            row.pop(name, None)
    if not rows[0]:
        if unknown:
            rows.clear()
            return
        msg = f"Table fixture rows only contain generated columns: {sorted(generated)}"
        raise ValueError(msg)


def _decode_exported_json_value(value: Any) -> Any:
    """Decode a JSON string returned by a driver on a JSON/JSONB column, falling back to the raw string."""
    if not isinstance(value, str):
        return value
    try:
        return from_json(value)
    except (ValueError, TypeError):
        return value


def _vector_items(value: Any) -> "list[float] | None":
    """Extract a list of floats from a sequence, array, vector object, or bracketed/sparse string."""
    if isinstance(value, (list, tuple, array.array)):
        return [float(x) for x in value]
    if hasattr(value, "tolist"):
        return [float(x) for x in value.tolist()]
    if hasattr(value, "to_list"):
        return [float(x) for x in value.to_list()]
    if isinstance(value, str):
        v = value.strip()
        if v.startswith("[") and v.endswith("]"):
            inner = v[1:-1].strip()
            return [float(x.strip()) for x in inner.split(",") if x.strip()] if inner else []
        if v.startswith("{") and "/" in v:
            body, _, dim_str = v.rpartition("/")
            if body.startswith("{") and body.endswith("}") and dim_str.strip().isdigit():
                dim = int(dim_str.strip())
                dense = [0.0] * dim
                inner = body[1:-1].strip()
                if inner:
                    for entry in inner.split(","):
                        idx_str, sep, val_str = entry.partition(":")
                        if not sep or not idx_str.strip().isdigit():
                            return None
                        idx = int(idx_str.strip()) - 1
                        if 0 <= idx < dim:
                            dense[idx] = float(val_str.strip())
                return dense
    return None


def _decode_exported_vector_value(value: Any, data_type: str, family: str = "") -> Any:
    """Normalize vector representations to a JSON-serializable list of floats."""
    if value is None:
        return None
    items = _vector_items(value)
    if items is not None:
        return items
    if isinstance(value, (bytes, bytearray, memoryview)):
        b = bytes(value)
        if family == "mysql" or "f32" in data_type or "float32" in data_type:
            n = len(b) // _FLOAT32_BYTES
            return list(struct.unpack(f"<{n}f", b[: n * _FLOAT32_BYTES]))
        if len(b) >= _PG_VECTOR_HEADER_BYTES:
            dim, _ = struct.unpack(">HH", b[:_PG_VECTOR_HEADER_BYTES])
            if _PG_VECTOR_HEADER_BYTES + dim * _FLOAT32_BYTES == len(b):
                return list(struct.unpack(f">{dim}f", b[_PG_VECTOR_HEADER_BYTES:]))
    return value


def _without_generated_values(
    rows: "list[dict[str, Any]]", columns: "list[_TableColumn]", family: str = ""
) -> "list[dict[str, Any]]":
    """Return exported rows without generated columns and with string JSON/vector cells normalized."""
    generated = _generated_column_names(columns)
    json_columns = {
        column.name
        for column in columns
        if column.data_type in _JSON_TYPE_NAMES
        or (family == "snowflake" and column.data_type in {"variant", "object", "array"})
    }
    vector_columns = {column.name: column.data_type for column in columns if _is_vector_column(column.data_type)}
    if not generated and not json_columns and not vector_columns:
        return rows
    result: list[dict[str, Any]] = []
    for row in rows:
        row_dict: dict[str, Any] = {}
        for key, value in row.items():
            if key in generated:
                continue
            if key in json_columns:
                row_dict[key] = _decode_exported_json_value(value)
            elif key in vector_columns:
                row_dict[key] = _decode_exported_vector_value(value, vector_columns[key], family)
            else:
                row_dict[key] = value
        result.append(row_dict)
    return result


def _decode_bytes(value: Any) -> Any:
    """Decode a base64 string to bytes."""
    return base64.b64decode(value, validate=True) if isinstance(value, str) else value


def _decode_datetime(value: Any) -> Any:
    """Decode an ISO 8601 string to a datetime."""
    return convert_iso_datetime(value) if isinstance(value, str) else value


def _decode_date(value: Any) -> Any:
    """Decode an ISO 8601 string to a date."""
    return convert_iso_date(value) if isinstance(value, str) else value


def _decode_time(value: Any) -> Any:
    """Decode an ISO 8601 string to a time."""
    if not isinstance(value, str):
        return value
    return time.fromisoformat(f"{value[:-1]}+00:00" if value.endswith("Z") else value)


def _decode_interval(value: Any) -> Any:
    """Decode an ISO 8601 duration string or a number of seconds to a timedelta."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return timedelta(seconds=value)
    if not isinstance(value, str):
        return value
    match = _ISO_DURATION_PATTERN.fullmatch(value)
    if match is None:
        return value
    sign, weeks, days, hours, minutes, seconds = match.groups()
    if not (weeks or days or hours or minutes or seconds):
        return value
    whole_seconds, _, fraction = (seconds or "0").partition(".")
    duration = timedelta(
        weeks=float(weeks or 0),
        days=float(days or 0),
        hours=float(hours or 0),
        minutes=float(minutes or 0),
        seconds=int(whole_seconds),
        microseconds=round(float(f"0.{fraction or 0}") * 1_000_000),
    )
    return -duration if sign else duration


def _decode_duckdb_interval(value: Any) -> Any:
    """Decode a ``[months, days, nanoseconds]`` list to DuckDB interval text and other values to a timedelta."""
    if (
        isinstance(value, list)
        and len(value) == _DUCKDB_INTERVAL_PARTS
        and all(isinstance(part, int) and not isinstance(part, bool) for part in value)
    ):
        months, days, nanoseconds = value
        return f"{months} months {days} days {nanoseconds // _NANOSECONDS_PER_MICROSECOND} microseconds"
    return _decode_interval(value)


def _decode_decimal(value: Any) -> Any:
    """Decode a numeric string or JSON number to a Decimal."""
    if isinstance(value, str):
        return Decimal(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return Decimal(str(value))
    return value


def _decode_uuid(value: Any) -> Any:
    """Decode a UUID string to a UUID."""
    return convert_uuid(value) if isinstance(value, str) else value


def _format_sparsevec(items: "Sequence[float]", data_type: str = "") -> str:
    """Format a dense float sequence as a pgvector ``sparsevec`` literal ``{i:v}/dim``."""
    dim = len(items)
    if not dim and "(" in data_type and ")" in data_type:
        dim_text = data_type.partition("(")[2].partition(")")[0].strip()
        if dim_text.isdigit():
            dim = int(dim_text)
    entries = ",".join(f"{index}:{float(val)}" for index, val in enumerate(items, start=1) if float(val) != 0.0)
    return f"{{{entries}}}/{dim}"


def _decode_pg_vector(value: Any, data_type: str = "vector") -> Any:
    """Format vector values as a PostgreSQL/pgvector string literal."""
    if value is None:
        return None
    is_sparse = _postgres_vector_kind(data_type) == "sparsevec"
    if isinstance(value, str):
        v = value.strip()
        if is_sparse and v.startswith("[") and v.endswith("]"):
            items = _vector_items(v)
            if items is not None:
                return _format_sparsevec(items, data_type)
        return value
    if hasattr(value, "to_text"):
        text = str(value.to_text())
        if is_sparse and text.startswith("{"):
            return text
        if not is_sparse and text.startswith("["):
            return text
    items = _vector_items(value)
    if items is not None:
        if is_sparse:
            return _format_sparsevec(items, data_type)
        return f"[{','.join(str(x) for x in items)}]"
    return str(value)


def _pg_vector_decoder(data_type: str) -> "Callable[[Any], Any]":
    """Return a decoder formatting vector values for a PostgreSQL pgvector column."""
    if _postgres_vector_kind(data_type) == "sparsevec":

        def _sparse_converter(value: Any) -> Any:
            return _decode_pg_vector(value, data_type)

        return _sparse_converter
    return _decode_pg_vector


def _decode_mysql_vector(value: Any) -> Any:
    """Format vector values as MySQL string literal."""
    return _decode_pg_vector(value)


def _decode_oracle_vector(data_type: str) -> "Callable[[Any], Any]":
    """Return decoder converting vector values to array.array for Oracle."""
    typecode = "f" if "32" in data_type else "d"

    def _oracle_vector_converter(value: Any) -> Any:
        if value is None or isinstance(value, array.array):
            return value
        if hasattr(value, "indices") and hasattr(value, "values"):
            return value
        items = _vector_items(value)
        return array.array(typecode, items) if items is not None else value

    return _oracle_vector_converter


def _decode_spanner_vector(data_type: str) -> "Callable[[Any], Any]":
    """Return decoder binding Spanner vector arrays with proper type hints."""
    is_float32 = "32" in data_type or data_type in {"real[]", "float4[]"}

    def _spanner_vector_converter(value: Any) -> Any:
        if value is None:
            return None
        items = _vector_items(value)
        if items is None:
            if isinstance(value, str):
                items = []
            else:
                return value
        if is_float32:
            return TypedParameter(items, list, semantic_name="ARRAY<FLOAT32>")
        return items

    return _spanner_vector_converter


def _decode_sqlite_vector(data_type: str) -> "Callable[[Any], Any]":
    """Return decoder converting vector values for SQLite."""
    is_blob = "blob" in data_type or "f32" in data_type

    def _sqlite_vector_converter(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, (bytes, bytearray, memoryview)):
            return bytes(value)
        items = _vector_items(value)
        if items is None:
            return value
        if is_blob:
            return struct.pack(f"<{len(items)}f", *items)
        return to_json(items)

    return _sqlite_vector_converter


def _decode_generic_vector(value: Any) -> Any:
    """Normalize vector values to a list of floats."""
    if value is None:
        return None
    items = _vector_items(value)
    return items if items is not None else value


def _column_value_decoder(family: str, data_type: str) -> "Callable[[Any], Any] | None":
    """Return the converter from a JSON value to the driver value for a column type, if any.

    Oracle ``DATE`` columns store a time of day, so their values decode to datetimes.
    """
    normalized_type = data_type.lower()
    if family == "snowflake" and normalized_type in {"variant", "object", "array"}:
        return to_json
    if _is_vector_column(normalized_type):
        if family == "postgres":
            return _pg_vector_decoder(normalized_type)
        if family == "mysql":
            return _decode_mysql_vector
        if family == "oracle":
            return _decode_oracle_vector(normalized_type)
        if family in {"spanner", "spangres"}:
            return _decode_spanner_vector(normalized_type)
        if family == "sqlite":
            return _decode_sqlite_vector(normalized_type)
        if family == "duckdb":
            return _decode_pg_vector
        return _decode_generic_vector
    if data_type.endswith("]"):
        return None
    if _is_binary_type_info(data_type):
        return _decode_bytes
    if data_type in _JSON_TYPE_NAMES:
        return to_json if family in _JSON_VALUE_FAMILIES else None
    if family == "sqlite":
        return None
    if data_type.startswith(("timestamp", "datetime", "bigdatetime", "smalldatetime", "datetimetz")):
        return _decode_datetime
    if data_type == "date":
        return _decode_datetime if family == "oracle" else _decode_date
    if data_type.startswith(("time", "bigtime")) and family != "mysql":
        return _decode_time
    if data_type.startswith("interval"):
        return _decode_duckdb_interval if family == "duckdb" else _decode_interval
    if data_type.startswith(("numeric", "decimal", "money", "smallmoney")):
        return _decode_decimal
    if data_type in {"uuid", "uniqueidentifier"}:
        return _decode_uuid
    return None


def _decode_row_values(rows: "list[dict[str, Any]]", family: str, columns: "list[_TableColumn]") -> None:
    """Convert the JSON values of typed columns in place."""
    decoders: list[tuple[str, Callable[[Any], Any]]] = []
    for column in columns:
        decoder = _column_value_decoder(family, column.data_type)
        if decoder is not None:
            decoders.append((column.name, decoder))
    if not decoders:
        return
    for row in rows:
        for name, decoder in decoders:
            value = row.get(name)
            if value is not None:
                row[name] = decoder(value)


def _prepare_table_insert(
    dialect: "DialectType",
    family: str,
    table: str,
    rows: "list[dict[str, Any]]",
    columns: "list[_TableColumn]",
    conflict_keys: "tuple[tuple[str, ...], ...]",
    excluded_updates: "set[str]",
    *,
    ignore_unknown_columns: bool = False,
) -> "tuple[str, list[dict[str, Any]], tuple[str, str] | None] | None":
    if not rows:
        return None
    _drop_generated_values(rows, columns, ignore_unknown_columns=ignore_unknown_columns)
    if not rows:
        return None
    _decode_row_values(rows, family, columns)
    inserted_columns = list(rows[0])
    builder = _FixtureStatementBuilder(dialect, family)
    param_map = builder.placeholder_map(inserted_columns)
    statement = builder.insert_statement(
        table, inserted_columns, conflict_keys, columns, excluded_updates, placeholder_names=param_map
    )
    bound_rows = (
        [{param_map.get(key, key): value for key, value in row.items()} for row in rows]
        if any(key != value for key, value in param_map.items())
        else rows
    )
    identity_insert = builder.identity_insert_statements(table, inserted_columns, columns)
    return statement, bound_rows, identity_insert


def _insert_table_rows_sync(
    driver: "SyncDriverAdapterBase",
    dialect: "DialectType",
    family: str,
    table: str,
    rows: "list[dict[str, Any]]",
    columns: "list[_TableColumn]",
    conflict_keys: "tuple[tuple[str, ...], ...]",
    excluded_updates: "set[str]",
    batch_size: int,
    *,
    ignore_unknown_columns: bool = False,
) -> int:
    """Prepare and insert fixture rows for a single table synchronously, returning the loaded row count."""
    prepared = _prepare_table_insert(
        dialect,
        family,
        table,
        rows,
        columns,
        conflict_keys,
        excluded_updates,
        ignore_unknown_columns=ignore_unknown_columns,
    )
    if prepared is None:
        return 0
    statement, bound_rows, identity_insert = prepared
    if identity_insert is not None:
        driver.execute(identity_insert[0])
    try:
        for start in range(0, len(bound_rows), batch_size):
            driver.execute_many(statement, bound_rows[start : start + batch_size])
    finally:
        if identity_insert is not None:
            driver.execute(identity_insert[1])
    return len(bound_rows)


async def _insert_table_rows_async(
    driver: "AsyncDriverAdapterBase",
    dialect: "DialectType",
    family: str,
    table: str,
    rows: "list[dict[str, Any]]",
    columns: "list[_TableColumn]",
    conflict_keys: "tuple[tuple[str, ...], ...]",
    excluded_updates: "set[str]",
    batch_size: int,
    *,
    ignore_unknown_columns: bool = False,
) -> int:
    """Prepare and insert fixture rows for a single table asynchronously, returning the loaded row count."""
    prepared = _prepare_table_insert(
        dialect,
        family,
        table,
        rows,
        columns,
        conflict_keys,
        excluded_updates,
        ignore_unknown_columns=ignore_unknown_columns,
    )
    if prepared is None:
        return 0
    statement, bound_rows, identity_insert = prepared
    if identity_insert is not None:
        await driver.execute(identity_insert[0])
    insert_error: BaseException | None = None
    try:
        for start in range(0, len(bound_rows), batch_size):
            await driver.execute_many(statement, bound_rows[start : start + batch_size])
    except BaseException as exc:
        insert_error = exc
    if identity_insert is not None:
        await driver.execute(identity_insert[1])
    if insert_error is not None:
        raise insert_error
    return len(bound_rows)


def _sequence_resync_enabled(resync_sequences: bool, dialect_name: str, family: str) -> bool:
    """Return whether sequence resync applies, logging when it is skipped for the dialect."""
    if not resync_sequences:
        return False
    if dialect_name in _SEQUENCE_RESYNC_DIALECTS or family in _SEQUENCE_RESYNC_DIALECTS:
        return True
    logger.debug("Skipping table fixture sequence resync for unsupported dialect %r", dialect_name or None)
    return False


def _sequence_resync_statements(
    table: str, table_columns: "list[_TableColumn]", dialect_name: str = "postgres", family: str = "postgres"
) -> "list[tuple[str, dict[str, Any]]]":
    """Return statements aligning each owned sequence or identity column of a table with its maximum value."""
    statements: list[tuple[str, dict[str, Any]]] = []

    if family == "postgres" and dialect_name not in {"cockroach", "cockroachdb"}:
        quoted_table = _quoted_table_name(table)
        for column in table_columns:
            quoted_column = _quoted_identifier_sql(column.name)
            if column.sequence_name is not None:
                statement = (
                    "WITH seq_info AS ("
                    "SELECT to_regclass(:sequence_name) AS relid, seqmin "
                    "FROM pg_catalog.pg_sequence "
                    "WHERE seqrelid = to_regclass(:sequence_name)"
                    "), table_max AS ("
                    f"SELECT max({quoted_column}) AS max_val FROM {quoted_table}"
                    ") "
                    "SELECT setval("
                    "s.relid, coalesce(m.max_val, s.seqmin), m.max_val IS NOT NULL"
                    ") FROM seq_info s CROSS JOIN table_max m"
                )
                statements.append((statement, {"sequence_name": column.sequence_name}))
            elif column.is_identity:
                statement = (
                    "WITH seq_info AS ("
                    "SELECT to_regclass(pg_catalog.pg_get_serial_sequence(:table_name, :column_name)) AS relid, s.seqmin "
                    "FROM pg_catalog.pg_sequence s "
                    "WHERE s.seqrelid = to_regclass(pg_catalog.pg_get_serial_sequence(:table_name, :column_name))"
                    "), table_max AS ("
                    f"SELECT max({quoted_column}) AS max_val FROM {quoted_table}"
                    ") "
                    "SELECT setval("
                    "s.relid, coalesce(m.max_val, s.seqmin), m.max_val IS NOT NULL"
                    ") FROM seq_info s CROSS JOIN table_max m"
                )
                statements.append((statement, {"table_name": quoted_table, "column_name": column.name}))
        return statements

    if dialect_name in {"cockroach", "cockroachdb"} or family in {"cockroach", "cockroachdb"}:
        for column in table_columns:
            if column.sequence_name is None:
                continue
            quoted_column = _quoted_identifier_sql(column.name)
            statement = (
                f"SELECT setval(CAST(:sequence_name AS text), coalesce(max({quoted_column}), 1), "
                f"max({quoted_column}) IS NOT NULL) FROM {_quoted_table_name(table)}"
            )
            statements.append((statement, {"sequence_name": column.sequence_name}))
        return statements

    if dialect_name == "duckdb" or family == "duckdb":
        for column in table_columns:
            if column.sequence_name is None:
                continue
            quoted_column = _quoted_identifier_sql(column.name)
            sequence_schema, _, sequence_name = column.sequence_name.rpartition(".")
            if not sequence_schema:
                table_schema, _, _ = table.rpartition(".")
                sequence_schema = table_schema or "main"
            quoted_seq = f"{_quoted_identifier_sql(sequence_schema)}.{_quoted_identifier_sql(sequence_name)}"
            statement = (
                f"WITH seq_info AS ("
                f"SELECT coalesce(last_value, start_value - increment_by) AS cur_val, increment_by "
                f"FROM duckdb_sequences() "
                f"WHERE database_name = current_database() "
                f"AND schema_name = :sequence_schema AND sequence_name = :sequence_name"
                f"), "
                f"table_max AS ("
                f"SELECT coalesce(max({quoted_column}), 0) AS max_val FROM {_quoted_table_name(table)}"
                f"), "
                f"calc AS ("
                f"SELECT CASE "
                f"WHEN table_max.max_val > seq_info.cur_val AND seq_info.increment_by > 0 "
                f"THEN cast(ceil((table_max.max_val - seq_info.cur_val) * 1.0 / seq_info.increment_by) AS bigint) "
                f"ELSE 0 "
                f"END AS steps "
                f"FROM seq_info CROSS JOIN table_max"
                f") "
                f"SELECT count(nextval(:quoted_seq)) FROM calc, range(calc.steps)"
            )
            statements.append((
                statement,
                {"sequence_schema": sequence_schema, "sequence_name": sequence_name, "quoted_seq": quoted_seq},
            ))
        return statements

    if family == "oracle":
        for column in table_columns:
            if column.is_identity:
                quoted_column = _quoted_identifier_sql(column.name)
                if column.identity_always:
                    generation_clause = "GENERATED ALWAYS AS IDENTITY"
                elif column.identity_on_null:
                    generation_clause = "GENERATED BY DEFAULT ON NULL AS IDENTITY"
                else:
                    generation_clause = "GENERATED BY DEFAULT AS IDENTITY"
                statement = (
                    f"ALTER TABLE {_quoted_table_name(table)} MODIFY ("
                    f"{quoted_column} {generation_clause} (START WITH LIMIT VALUE))"
                )
                statements.append((statement, {}))
        return statements

    if family == "sqlite":
        primary_columns = [
            col
            for col in table_columns
            if col.is_primary and (col.is_identity or "int" in col.data_type or col.data_type == "")
        ]
        if primary_columns:
            quoted_column = _quoted_identifier_sql(primary_columns[0].name)
            schema_name, _, table_base = table.rpartition(".")
            seq_table = f"{_quoted_identifier_sql(schema_name)}.sqlite_sequence" if schema_name else "sqlite_sequence"
            statement = (
                "WITH max_val AS ("
                f"SELECT coalesce(max({quoted_column}), 0) AS val "
                f"FROM {_quoted_table_name(table)}"
                ") "
                f"UPDATE {seq_table} SET seq = max_val.val "
                f"FROM max_val WHERE {seq_table}.name = :table_name"
            )
            statements.append((statement, {"table_name": table_base}))
        return statements

    return statements


def _plan_sequence_resync_steps(
    table: str, columns: "list[_TableColumn]", dialect_name: str = "postgres", family: str = "postgres"
) -> "list[_ResyncStep]":
    """Plan the ordered SQL execution steps to resynchronize sequences or identity columns for a table."""
    if family == "sybase":
        escaped_table = table.replace("'", "''")
        return [
            _ResyncStep(
                statement=f"EXEC sp_chgattribute '{escaped_table}', 'identity_burn_max', 0, '{_NEXT_VAL_PLACEHOLDER}'",
                parameters={},
                max_query=f"SELECT coalesce(max({_quoted_identifier_sql(column.name)}), 0) FROM {_quoted_table_name(table)}",
                default_next=0,
                skip_when_zero=True,
            )
            for column in columns
            if column.is_identity
        ]

    if family == "sqlanywhere":
        schema_part, _, table_part = table.rpartition(".")
        escaped_table = table_part.replace("'", "''")
        escaped_schema = schema_part.replace("'", "''")
        schema_sql = f"'{escaped_schema}'" if schema_part else "NULL"
        return [
            _ResyncStep(
                statement=f"CALL sa_reset_identity('{escaped_table}', {schema_sql}, {_NEXT_VAL_PLACEHOLDER})",
                parameters={},
                max_query=f"SELECT coalesce(max({_quoted_identifier_sql(column.name)}), 0) FROM {_quoted_table_name(table)}",
                default_next=0,
            )
            for column in columns
            if column.is_identity
        ]

    if family == "db2":
        quoted_table = _quoted_table_name(table)
        steps: list[_ResyncStep] = []
        for column in columns:
            quoted_col = _quoted_identifier_sql(column.name)
            if column.is_identity:
                steps.append(
                    _ResyncStep(
                        statement=f"ALTER TABLE {quoted_table} ALTER COLUMN {quoted_col} RESTART WITH {_NEXT_VAL_PLACEHOLDER}",
                        parameters={},
                        max_query=f"SELECT coalesce(max({quoted_col}), 0) + 1 FROM {quoted_table}",
                    )
                )
            elif column.sequence_name is not None:
                quoted_seq = _quoted_table_name(_validated_sequence_identifier(column.sequence_name))
                steps.append(
                    _ResyncStep(
                        statement=f"ALTER SEQUENCE {quoted_seq} RESTART WITH {_NEXT_VAL_PLACEHOLDER}",
                        parameters={},
                        max_query=f"SELECT coalesce(max({quoted_col}), 0) + 1 FROM {quoted_table}",
                    )
                )
        return steps

    if family == "oracle":
        steps = [
            _ResyncStep(statement=stmt, parameters=params)
            for stmt, params in _sequence_resync_statements(table, columns, dialect_name=dialect_name, family=family)
        ]
        quoted_table = _quoted_table_name(table)
        for column in columns:
            if not column.is_identity and column.sequence_name is not None:
                quoted_col = _quoted_identifier_sql(column.name)
                quoted_seq = _quoted_table_name(_validated_sequence_identifier(column.sequence_name))
                steps.append(
                    _ResyncStep(
                        statement=f"ALTER SEQUENCE {quoted_seq} RESTART START WITH {_NEXT_VAL_PLACEHOLDER}",
                        parameters={},
                        max_query=f"SELECT coalesce(max({quoted_col}), 0) + 1 FROM {quoted_table}",
                    )
                )
        return steps

    if family == "tsql":
        steps = []
        builder = _FixtureStatementBuilder(family, family)
        quoted_table = builder.quoted_table_sql(table)
        escaped_table_sql = quoted_table.replace("'", "''")
        identity_columns = [column for column in columns if column.is_identity]
        if identity_columns:
            identity_col = builder.quoted_column_sql(identity_columns[0].name)
            steps.append(
                _ResyncStep(
                    statement=f"DBCC CHECKIDENT ('{escaped_table_sql}', RESEED, {_NEXT_VAL_PLACEHOLDER})",
                    parameters={},
                    max_query=f"SELECT coalesce(max({identity_col}), 0) FROM {quoted_table}",
                    default_next=0,
                    skip_when_zero=True,
                )
            )
        for column in columns:
            if not column.is_identity and column.sequence_name is not None:
                quoted_col = builder.quoted_column_sql(column.name)
                quoted_seq = builder.quoted_table_sql(_validated_sequence_identifier(column.sequence_name))
                steps.append(
                    _ResyncStep(
                        statement=f"ALTER SEQUENCE {quoted_seq} RESTART WITH {_NEXT_VAL_PLACEHOLDER}",
                        parameters={},
                        max_query=f"SELECT coalesce(max({quoted_col}), 0) + 1 FROM {quoted_table}",
                    )
                )
        return steps

    if family == "mysql":
        builder = _FixtureStatementBuilder(family, family)
        quoted_table = builder.quoted_table_sql(table)
        steps = []
        for column in columns:
            if not column.is_identity and column.sequence_name is not None:
                quoted_col = builder.quoted_column_sql(column.name)
                quoted_seq = builder.quoted_table_sql(_validated_sequence_identifier(column.sequence_name))
                steps.append(
                    _ResyncStep(
                        statement=f"ALTER SEQUENCE {quoted_seq} RESTART WITH {_NEXT_VAL_PLACEHOLDER}",
                        parameters={},
                        max_query=f"SELECT coalesce(max({quoted_col}), 0) + 1 FROM {quoted_table}",
                    )
                )
        auto_columns = [col for col in columns if col.is_identity]
        if auto_columns:
            column = auto_columns[0]
            quoted_col = builder.quoted_column_sql(column.name)
            steps.append(
                _ResyncStep(
                    statement=f"ALTER TABLE {quoted_table} AUTO_INCREMENT = {_NEXT_VAL_PLACEHOLDER}",
                    parameters={},
                    max_query=f"SELECT coalesce(max({quoted_col}), 0) + 1 FROM {quoted_table}",
                )
            )
        return steps

    is_sqlite = family == "sqlite"
    return [
        _ResyncStep(statement=stmt, parameters=params, ignore_missing_sqlite_sequence=is_sqlite)
        for stmt, params in _sequence_resync_statements(table, columns, dialect_name=dialect_name, family=family)
    ]


def _resync_table_sequences_sync(
    driver: "SyncDriverAdapterBase", family: str, dialect_name: str, table: str, columns: "list[_TableColumn]"
) -> None:
    """Resynchronize sequences, identity columns, or auto-increment counters for a table synchronously."""
    steps = _plan_sequence_resync_steps(table, columns, dialect_name=dialect_name, family=family)
    if not steps:
        if family not in {"sybase", "sqlanywhere", "db2", "oracle", "tsql", "mysql", "sqlite"}:
            logger.debug("Skipping table fixture sequence resync for table %r: no sequence or identity columns", table)
        return
    for step in steps:
        if step.max_query is not None:
            max_val = driver.select_value(step.max_query)
            next_val = int(max_val or step.default_next)
            if step.skip_when_zero and next_val <= 0:
                continue
            driver.execute(step.statement.replace(_NEXT_VAL_PLACEHOLDER, str(next_val)))
        elif step.ignore_missing_sqlite_sequence:
            try:
                driver.execute(step.statement, step.parameters)
            except Exception as exc:
                err = str(exc).lower()
                if "no such table:" in err and "sqlite_sequence" in err:
                    logger.debug("Skipping sqlite_sequence update: sqlite_sequence table does not exist")
                else:
                    raise
        else:
            driver.execute(step.statement, step.parameters)


async def _resync_table_sequences_async(
    driver: "AsyncDriverAdapterBase", family: str, dialect_name: str, table: str, columns: "list[_TableColumn]"
) -> None:
    """Resynchronize sequences, identity columns, or auto-increment counters for a table asynchronously."""
    steps = _plan_sequence_resync_steps(table, columns, dialect_name=dialect_name, family=family)
    if not steps:
        if family not in {"sybase", "sqlanywhere", "db2", "oracle", "tsql", "mysql", "sqlite"}:
            logger.debug("Skipping table fixture sequence resync for table %r: no sequence or identity columns", table)
        return
    for step in steps:
        if step.max_query is not None:
            max_val = await driver.select_value(step.max_query)
            next_val = int(max_val or step.default_next)
            if step.skip_when_zero and next_val <= 0:
                continue
            await driver.execute(step.statement.replace(_NEXT_VAL_PLACEHOLDER, str(next_val)))
        elif step.ignore_missing_sqlite_sequence:
            try:
                await driver.execute(step.statement, step.parameters)
            except Exception as exc:
                err = str(exc).lower()
                if "no such table:" in err and "sqlite_sequence" in err:
                    logger.debug("Skipping sqlite_sequence update: sqlite_sequence table does not exist")
                else:
                    raise
        else:
            await driver.execute(step.statement, step.parameters)


def _exportable_value(value: Any) -> Any:
    """Return a JSON-ready value, encoding bytes as base64 text and vectors as lists."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = value if type(value) is bytes else bytes(value)
        return _b64encode(raw).decode("ascii")
    if isinstance(value, array.array):
        return [float(x) for x in value]
    if hasattr(value, "tolist"):
        return [float(x) for x in value.tolist()]
    if hasattr(value, "to_list"):
        return [float(x) for x in value.to_list()]
    return value


def _table_fixture_text(rows: "list[dict[str, Any]]", jsonl: bool) -> str:
    """Serialize table rows as a JSON array or as JSON lines, encoding bytes as base64 text."""
    exportable = [{key: _exportable_value(value) for key, value in row.items()} for row in rows]
    if not jsonl:
        return to_json(exportable)
    return to_jsonl(exportable).decode("utf-8")


def _partition_table_fixture_shards(
    rows: "list[dict[str, Any]]",
    jsonl: bool,
    max_shard_bytes: "int | None" = None,
    max_rows_per_shard: "int | None" = None,
) -> "list[str]":
    """Partition table rows into serialized shard text strings."""
    if not rows:
        return ["" if jsonl else "[]"]
    if max_shard_bytes is None and max_rows_per_shard is None:
        return [_table_fixture_text(rows, jsonl)]

    exportable = [{key: _exportable_value(value) for key, value in row.items()} for row in rows]
    shards: list[str] = []

    base_bytes = 0 if jsonl else 2
    current: list[str] = []
    current_bytes = base_bytes
    for row in exportable:
        item = f"{to_json(row)}\n" if jsonl else to_json(row)
        item_bytes = len(item.encode("utf-8"))
        item_cost = item_bytes if jsonl or not current else 1 + item_bytes
        if current and (
            (max_rows_per_shard is not None and len(current) >= max_rows_per_shard)
            or (max_shard_bytes is not None and current_bytes + item_cost > max_shard_bytes)
        ):
            shards.append("".join(current) if jsonl else f"[{','.join(current)}]")
            current = [item]
            current_bytes = base_bytes + item_bytes
        else:
            current.append(item)
            current_bytes += item_cost
    if current:
        shards.append("".join(current) if jsonl else f"[{','.join(current)}]")

    return shards


def _write_table_fixture(
    base_path: Path,
    table: str,
    rows: "list[dict[str, Any]]",
    compress: bool,
    jsonl: bool,
    max_shard_bytes: "int | None" = None,
    max_rows_per_shard: "int | None" = None,
) -> None:
    """Atomically write table rows to fixture files, removing other fixture files of the table."""
    base_path.mkdir(parents=True, exist_ok=True)
    extension = (".jsonl" if jsonl else ".json") + (".gz" if compress else "")
    shards = _partition_table_fixture_shards(rows, jsonl, max_shard_bytes, max_rows_per_shard)

    temp_paths: list[Path] = []
    final_paths: list[Path] = []
    try:
        target_names = (
            [f"{table}{extension}"]
            if len(shards) == 1
            else [f"{table}.{index:03d}{extension}" for index in range(1, len(shards) + 1)]
        )
        for target_name, shard_text in zip(target_names, shards, strict=True):
            final_paths.append(base_path / target_name)
            temp_path = base_path / f".{table}.{secrets.token_hex(8)}.tmp"
            temp_paths.append(temp_path)
            payload = _compress_text(shard_text) if compress else shard_text.encode("utf-8")
            descriptor = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, _TEMPORARY_FILE_MODE)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(payload)

        written_paths = set(final_paths)
        for entry in base_path.iterdir():
            if not entry.is_file():
                continue
            parsed = _FixtureFileReader.parse_table_fixture_filename(entry.name)
            if (
                parsed is not None
                and parsed[0] == table
                and entry not in written_paths
                and (parsed[1] is not None or len(shards) > 1)
            ):
                entry.unlink(missing_ok=True)

        for temp_path, final_path in zip(temp_paths, final_paths, strict=True):
            temp_path.replace(final_path)
    except BaseException:
        for temp_path in temp_paths:
            temp_path.unlink(missing_ok=True)
        raise

    for entry in base_path.iterdir():
        if not entry.is_file():
            continue
        parsed = _FixtureFileReader.parse_table_fixture_filename(entry.name)
        if parsed is not None and parsed[0] == table and entry not in written_paths:
            entry.unlink(missing_ok=True)


_async_read_text = async_(_read_text_sync)
_async_read_compressed = async_(_FixtureFileReader.read_compressed_file)
_async_serialize = async_(_serialize_data)
_async_compress = async_(_compress_text)
_async_ordered_table_files = async_(_FixtureFileReader.ordered_table_files_for)
_async_read_table_fixture_text = async_(_FixtureFileReader.read_table_fixture_text)
_async_write_table_fixture = async_(_write_table_fixture)
