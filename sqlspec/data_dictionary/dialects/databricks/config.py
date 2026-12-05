"""Databricks dialect configuration and Unity Catalog reflection helpers."""

import re
from collections.abc import Mapping, Sequence
from typing import Any, Final

from sqlspec.data_dictionary._registry import register_dialect
from sqlspec.data_dictionary._types import (
    ColumnMetadata,
    DialectConfig,
    FeatureFlags,
    FeatureVersions,
    ForeignKeyMetadata,
    TableMetadata,
)
from sqlspec.exceptions import SQLSpecError
from sqlspec.utils.text import quote_backtick_identifier, split_qualified_identifier

__all__ = (
    "DATABRICKS_CONFIG",
    "DATABRICKS_FEATURE_FLAGS",
    "DATABRICKS_FEATURE_VERSIONS",
    "DATABRICKS_TYPE_MAPPINGS",
    "DATABRICKS_VERSION_PATTERN",
    "format_databricks_identifier",
    "parse_databricks_catalog_scope",
    "parse_databricks_constraints",
    "parse_databricks_describe_columns",
    "parse_databricks_foreign_keys",
    "parse_databricks_show_tables",
    "quote_databricks_identifier",
)

_MAX_SCHEMA_PARTS: Final[int] = 2
_MAX_TABLE_PARTS: Final[int] = 3
_TRUTHY_STRINGS: Final[frozenset[str]] = frozenset({"1", "t", "true", "y", "yes"})

DATABRICKS_VERSION_PATTERN: Final[re.Pattern[str]] = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?")
DATABRICKS_FEATURE_VERSIONS: Final[FeatureVersions] = {}

DATABRICKS_FEATURE_FLAGS: Final[FeatureFlags] = {
    "supports_arrays": True,
    "supports_clustering": True,
    "supports_cte": True,
    "supports_for_update": False,
    "supports_generated_columns": True,
    "supports_geography": False,
    "supports_json": True,
    "supports_maps": True,
    "supports_merge": True,
    "supports_on_conflict": False,
    "supports_partitioning": True,
    "supports_prepared_statements": True,
    "supports_returning": False,
    "supports_roles": True,
    "supports_schemas": True,
    "supports_sequences": False,
    "supports_skip_locked": False,
    "supports_structs": True,
    "supports_time_travel": True,
    "supports_transactional_ddl": False,
    "supports_transactions": False,
    "supports_update_from": False,
    "supports_upsert": True,
    "supports_uuid": False,
    "supports_vectors": False,
    "supports_window_functions": True,
}

DATABRICKS_TYPE_MAPPINGS: Final[dict[str, str]] = {
    "array": "ARRAY",
    "bigint": "BIGINT",
    "binary": "BINARY",
    "blob": "BINARY",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "datetime": "TIMESTAMP",
    "decimal": "DECIMAL",
    "double": "DOUBLE",
    "float": "DOUBLE",
    "integer": "INT",
    "json": "STRING",
    "map": "MAP",
    "numeric": "DECIMAL",
    "smallint": "SMALLINT",
    "struct": "STRUCT",
    "text": "STRING",
    "time": "STRING",
    "timestamp": "TIMESTAMP_NTZ",
    "timestamptz": "TIMESTAMP",
    "uuid": "STRING",
    "varchar": "STRING",
}

DATABRICKS_CONFIG: Final[DialectConfig] = DialectConfig(
    name="databricks",
    parameter_style="qmark",
    version_pattern=DATABRICKS_VERSION_PATTERN,
    feature_versions=DATABRICKS_FEATURE_VERSIONS,
    feature_flags=DATABRICKS_FEATURE_FLAGS,
    type_mappings=DATABRICKS_TYPE_MAPPINGS,
)

register_dialect(DATABRICKS_CONFIG)


def quote_databricks_identifier(name: str) -> str:
    """Validate and backtick-quote a single Databricks SQL identifier.

    Args:
        name: Unquoted catalog, schema, table, or column identifier.

    Returns:
        Backtick-quoted identifier with embedded backticks doubled.

    Raises:
        SQLSpecError: If ``name`` is blank or contains a NUL byte.
    """
    if not name.strip() or "\x00" in name:
        msg = "Databricks identifier must not be empty or contain NUL"
        raise SQLSpecError(msg)
    return quote_backtick_identifier(name)


def format_databricks_identifier(identifier: str) -> str:
    """Validate a 1- to 3-part Databricks identifier and quote each segment.

    Supports bare and backtick-quoted segments using doubled backticks for
    escaped backticks inside quoted parts.

    Args:
        identifier: Table, schema-qualified, or catalog-qualified identifier.

    Returns:
        Dot-joined identifier with every segment wrapped in backticks.

    Raises:
        SQLSpecError: If ``identifier`` is blank, contains NUL, has empty dot
            segments, leading or trailing dots, unclosed backticks, or more
            than three segments.
    """
    parts, _ = _split_databricks_identifier(identifier, max_parts=_MAX_TABLE_PARTS)
    return ".".join(quote_databricks_identifier(part) for part in parts)


def parse_databricks_catalog_scope(schema: str | None, table: str | None) -> tuple[str | None, str | None, str | None]:
    """Resolve catalog, schema, and table names from qualified Databricks inputs.

    Supports 1- or 2-part ``schema`` (``schema`` or ``catalog.schema``) and 1-,
    2-, or 3-part ``table`` (``table``, ``schema.table``, or
    ``catalog.schema.table``). Table-embedded catalog and schema segments take
    precedence over ``schema``. Unquoted segments fold to lowercase while
    backtick-quoted segments keep their inner text unchanged.

    Args:
        schema: Optional schema or ``catalog.schema`` scope.
        table: Optional table, ``schema.table``, or ``catalog.schema.table`` name.

    Returns:
        Tuple of ``(catalog_name, schema_name, table_name)``.

    Raises:
        SQLSpecError: If ``schema`` exceeds two parts, ``table`` exceeds three
            parts, or either input is malformed.
    """
    schema_catalog: str | None = None
    schema_name: str | None = None
    if schema is not None:
        schema_parts = _normalize_scope_parts(schema, max_parts=_MAX_SCHEMA_PARTS)
        if len(schema_parts) == _MAX_SCHEMA_PARTS:
            schema_catalog, schema_name = schema_parts
        else:
            schema_name = schema_parts[0]

    table_catalog: str | None = None
    table_schema: str | None = None
    table_name: str | None = None
    if table is not None:
        table_parts = _normalize_scope_parts(table, max_parts=_MAX_TABLE_PARTS)
        if len(table_parts) == _MAX_TABLE_PARTS:
            table_catalog, table_schema, table_name = table_parts
        elif len(table_parts) == _MAX_SCHEMA_PARTS:
            table_schema, table_name = table_parts
        else:
            table_name = table_parts[0]

    resolved_catalog = table_catalog if table_catalog is not None else schema_catalog
    resolved_schema = table_schema if table_schema is not None else schema_name
    return resolved_catalog, resolved_schema, table_name


def parse_databricks_show_tables(
    rows: Sequence[Mapping[str, Any]], *, catalog_name: str | None, schema_name: str | None
) -> list[TableMetadata]:
    """Parse ``SHOW TABLES`` rows into ``TableMetadata`` records.

    Normalizes column keys case-insensitively, skips temporary views and rows
    without a table name, and maps ``database`` or ``namespace`` (falling back
    to ``schema_name``) alongside ``tablename``.

    Args:
        rows: Result rows from ``SHOW TABLES``.
        catalog_name: Optional Unity Catalog or metastore catalog name.
        schema_name: Fallback schema name when rows omit ``database``/``namespace``.

    Returns:
        List of ``TableMetadata`` dictionaries.
    """
    tables: list[TableMetadata] = []
    for source in rows:
        row = _normalize_row(source)
        if _is_truthy_flag(row.get("istemporary")):
            continue
        raw_table = row.get("tablename")
        if raw_table is None:
            raw_table = row.get("table_name")
        table_name = str(raw_table).strip() if raw_table is not None else ""
        if not table_name:
            continue
        raw_schema = row.get("database")
        if raw_schema is None or not str(raw_schema).strip():
            raw_schema = row.get("namespace")
        resolved_schema = str(raw_schema).strip() if raw_schema is not None and str(raw_schema).strip() else schema_name
        entry: TableMetadata = {"table_name": table_name, "table_type": "TABLE", "dependency_level": 0, "level": 0}
        if catalog_name is not None:
            entry["table_catalog"] = catalog_name
        if resolved_schema is not None:
            entry["schema_name"] = resolved_schema
            entry["table_schema"] = resolved_schema
        tables.append(entry)
    return tables


def parse_databricks_describe_columns(
    rows: Sequence[Mapping[str, Any]], *, catalog_name: str | None, schema_name: str | None, table_name: str
) -> list[ColumnMetadata]:
    """Parse ``DESCRIBE TABLE`` rows into ``ColumnMetadata`` records.

    Reads ``col_name``, ``data_type``, and ``comment`` sequentially, stopping
    at the first blank column name or ``#``-prefixed metadata section header
    (such as ``# Partition Information`` or ``# Detailed Table Information``).

    Args:
        rows: Result rows from ``DESCRIBE TABLE``.
        catalog_name: Optional catalog name owning the described table.
        schema_name: Optional schema name owning the described table.
        table_name: Unquoted name of the described table.

    Returns:
        Ordered ``ColumnMetadata`` entries with 1-based ``ordinal_position``.
    """
    _ = catalog_name
    columns: list[ColumnMetadata] = []
    for source in rows:
        row = _normalize_row(source)
        raw_col = row.get("col_name")
        col_name = str(raw_col).strip() if raw_col is not None else ""
        if not col_name or col_name.startswith("#"):
            break
        raw_type = row.get("data_type")
        data_type = str(raw_type).strip() if raw_type is not None else ""
        raw_comment = row.get("comment")
        column_comment = str(raw_comment) if raw_comment is not None and str(raw_comment) != "" else None
        entry: ColumnMetadata = {
            "table_name": table_name,
            "column_name": col_name,
            "data_type": data_type,
            "is_nullable": None,
            "ordinal_position": len(columns) + 1,
            "column_comment": column_comment,
        }
        if schema_name is not None:
            entry["schema_name"] = schema_name
        columns.append(entry)
    return columns


def parse_databricks_constraints(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Group Unity Catalog constraint rows into composite constraint records.

    Groups rows by ``(catalog_name, schema_name, table_name, constraint_name,
    constraint_type)`` and orders ``column_names`` and ``columns`` by ascending
    ``ordinal_position``.

    Args:
        rows: Constraint rows from ``system.information_schema`` joins.

    Returns:
        Constraint dictionaries with ordered column lists and referential details.
    """
    groups: dict[tuple[str | None, str | None, str, str, str], list[dict[str, Any]]] = {}
    for source in rows:
        row = _normalize_row(source)
        table_name = str(row.get("table_name") or "").strip()
        constraint_name = str(row.get("constraint_name") or "").strip()
        if not table_name or not constraint_name:
            continue
        raw_catalog = row.get("catalog_name")
        if raw_catalog is None:
            raw_catalog = row.get("table_catalog")
        raw_schema = row.get("schema_name")
        if raw_schema is None:
            raw_schema = row.get("table_schema")
        constraint_type = str(row.get("constraint_type") or "").strip()
        key = (
            str(raw_catalog) if raw_catalog is not None else None,
            str(raw_schema) if raw_schema is not None else None,
            table_name,
            constraint_name,
            constraint_type,
        )
        groups.setdefault(key, []).append(row)

    constraints: list[dict[str, Any]] = []
    for key, entries in groups.items():
        ordered = sorted(entries, key=_ordinal_position)
        columns = list(dict.fromkeys(str(entry["column_name"]) for entry in ordered if entry.get("column_name")))
        first = ordered[0]
        constraints.append({
            "catalog_name": key[0],
            "schema_name": key[1],
            "table_name": key[2],
            "constraint_name": key[3],
            "constraint_type": key[4],
            "column_names": columns,
            "columns": columns.copy(),
            "is_deferrable": first.get("is_deferrable"),
            "initially_deferred": first.get("initially_deferred"),
            "enforced": first.get("enforced"),
            "referenced_catalog": first.get("referenced_catalog"),
            "referenced_schema": first.get("referenced_schema"),
            "referenced_constraint_name": first.get("referenced_constraint_name"),
            "update_rule": _referential_action(first.get("update_rule")),
            "delete_rule": _referential_action(first.get("delete_rule")),
        })
    return constraints


def parse_databricks_foreign_keys(rows: Sequence[Mapping[str, Any]]) -> list[ForeignKeyMetadata]:
    """Parse Unity Catalog foreign key rows into ``ForeignKeyMetadata`` objects.

    Orders rows by catalog, schema, table, constraint name, and ascending
    ``ordinal_position``, omitting incomplete rows that lack source or target
    identifiers.

    Args:
        rows: Foreign key rows from ``system.information_schema`` joins.

    Returns:
        Ordered list of ``ForeignKeyMetadata`` objects.
    """
    normalized = [_normalize_row(source) for source in rows]
    normalized.sort(
        key=lambda row: (
            str(row.get("catalog_name") or ""),
            str(row.get("schema_name") or row.get("table_schema") or ""),
            str(row.get("table_name") or ""),
            str(row.get("constraint_name") or ""),
            _ordinal_position(row),
        )
    )
    keys: list[ForeignKeyMetadata] = []
    for row in normalized:
        table_name = str(row.get("table_name") or "").strip()
        column_name = str(row.get("column_name") or "").strip()
        referenced_table = str(row.get("referenced_table") or row.get("referenced_table_name") or "").strip()
        referenced_column = str(row.get("referenced_column") or row.get("referenced_column_name") or "").strip()
        if not (table_name and column_name and referenced_table and referenced_column):
            continue
        constraint_val = row.get("constraint_name")
        schema_val = row.get("schema_name") or row.get("table_schema") or row.get("schema")
        referenced_schema_val = row.get("referenced_schema") or row.get("referenced_table_schema")
        keys.append(
            ForeignKeyMetadata(
                table_name=table_name,
                column_name=column_name,
                referenced_table=referenced_table,
                referenced_column=referenced_column,
                constraint_name=str(constraint_val) if constraint_val else None,
                schema=str(schema_val) if schema_val else None,
                referenced_schema=str(referenced_schema_val) if referenced_schema_val else None,
                on_delete=_referential_action(row.get("delete_rule") or row.get("on_delete")),
                on_update=_referential_action(row.get("update_rule") or row.get("on_update")),
            )
        )
    return keys


def _normalize_row(source: Mapping[str, Any]) -> dict[str, Any]:
    return {str(key).lower(): value for key, value in source.items()}


def _is_truthy_flag(value: object) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in _TRUTHY_STRINGS
    return bool(value)


def _ordinal_position(row: Mapping[str, Any]) -> int:
    value = row.get("ordinal_position")
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value
    try:
        return int(str(value))
    except ValueError:
        return 0


def _referential_action(value: object) -> str | None:
    if value is None or value == "":
        return None
    return str(value).upper().replace("_", " ")


def _normalize_scope_parts(identifier: str, *, max_parts: int) -> tuple[str, ...]:
    parts, quoted_flags = _split_databricks_identifier(identifier, max_parts=max_parts)
    return tuple(part if is_quoted else part.lower() for part, is_quoted in zip(parts, quoted_flags, strict=True))


def _split_databricks_identifier(identifier: str, *, max_parts: int) -> tuple[tuple[str, ...], tuple[bool, ...]]:
    if not identifier or not identifier.strip() or "\x00" in identifier:
        msg = "Databricks identifier must not be empty or contain NUL"
        raise SQLSpecError(msg)
    cleaned = identifier.strip()
    quoted_flags = _validate_databricks_segments(cleaned)
    parts = split_qualified_identifier(cleaned, quote_chars="`", allow_bracket_quotes=False)
    if not parts or len(parts) != len(quoted_flags) or len(parts) > max_parts:
        msg = f"Invalid Databricks identifier: {identifier!r}"
        raise SQLSpecError(msg)
    return parts, quoted_flags


def _validate_databricks_segments(cleaned: str) -> tuple[bool, ...]:
    flags: list[bool] = []
    index = 0
    length = len(cleaned)
    while True:
        while index < length and cleaned[index].isspace():
            index += 1
        if index >= length:
            msg = f"Invalid Databricks identifier: {cleaned!r}"
            raise SQLSpecError(msg)
        if cleaned[index] == ".":
            msg = f"Invalid Databricks identifier: {cleaned!r}"
            raise SQLSpecError(msg)
        if cleaned[index] == "`":
            index += 1
            inner_chars: list[str] = []
            closed = False
            while index < length:
                char = cleaned[index]
                if char == "`":
                    if index + 1 < length and cleaned[index + 1] == "`":
                        inner_chars.append("`")
                        index += 2
                        continue
                    closed = True
                    index += 1
                    break
                inner_chars.append(char)
                index += 1
            if not closed or not "".join(inner_chars).strip():
                msg = f"Invalid Databricks identifier: {cleaned!r}"
                raise SQLSpecError(msg)
            flags.append(True)
            while index < length and cleaned[index].isspace():
                index += 1
            if index == length:
                return tuple(flags)
            if cleaned[index] != ".":
                msg = f"Invalid Databricks identifier: {cleaned!r}"
                raise SQLSpecError(msg)
            index += 1
            continue

        start = index
        while index < length and cleaned[index] != ".":
            if cleaned[index] == "`":
                msg = f"Invalid Databricks identifier: {cleaned!r}"
                raise SQLSpecError(msg)
            index += 1
        segment = cleaned[start:index].strip()
        if not segment:
            msg = f"Invalid Databricks identifier: {cleaned!r}"
            raise SQLSpecError(msg)
        flags.append(False)
        if index == length:
            return tuple(flags)
        index += 1
