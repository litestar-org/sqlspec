"""BigQuery dialect static configuration and reflection helpers."""

import re
from typing import Final

from sqlspec.data_dictionary._registry import register_dialect
from sqlspec.data_dictionary._types import DialectConfig, FeatureFlags, FeatureVersions

__all__ = (
    "BIGQUERY_CONFIG",
    "BIGQUERY_FEATURE_FLAGS",
    "BIGQUERY_FEATURE_VERSIONS",
    "BIGQUERY_TYPE_MAPPINGS",
    "BIGQUERY_VERSION_PATTERN",
    "format_bigquery_information_schema_tables",
    "format_bigquery_schema_prefix",
)


BIGQUERY_VERSION_PATTERN: Final = re.compile(r".*")
_ASCII_CONTROL_MAX: Final = 32
_ASCII_DEL: Final = 127

BIGQUERY_FEATURE_VERSIONS: Final["FeatureVersions"] = {}

BIGQUERY_FEATURE_FLAGS: Final["FeatureFlags"] = {
    "supports_json": True,
    "supports_arrays": True,
    "supports_structs": True,
    "supports_geography": True,
    "supports_vectors": True,
    "supports_returning": False,
    "supports_upsert": True,
    "supports_window_functions": True,
    "supports_cte": True,
    "supports_transactions": True,
    "supports_prepared_statements": True,
    "supports_schemas": True,
    "supports_partitioning": True,
    "supports_clustering": True,
    "supports_uuid": False,
    "supports_for_update": False,
    "supports_skip_locked": False,
    "supports_on_conflict": False,
    "supports_update_from": True,
}

BIGQUERY_TYPE_MAPPINGS: Final[dict[str, str]] = {
    "json": "JSON",
    "uuid": "STRING",
    "boolean": "BOOL",
    "timestamp": "TIMESTAMP",
    "text": "STRING",
    "blob": "BYTES",
    "array": "ARRAY",
    "struct": "STRUCT",
    "geography": "GEOGRAPHY",
    "numeric": "NUMERIC",
    "bignumeric": "BIGNUMERIC",
    "integer": "INT64",
    "bigint": "INT64",
    "float": "FLOAT64",
    "varchar": "STRING",
}


BIGQUERY_CONFIG: Final = DialectConfig(
    name="bigquery",
    feature_versions=BIGQUERY_FEATURE_VERSIONS,
    feature_flags=BIGQUERY_FEATURE_FLAGS,
    type_mappings=BIGQUERY_TYPE_MAPPINGS,
    version_pattern=BIGQUERY_VERSION_PATTERN,
)

register_dialect(BIGQUERY_CONFIG)


def format_bigquery_information_schema_tables(schema: "str | None") -> "tuple[str, str, str]":
    """Format BigQuery INFORMATION_SCHEMA table identifiers for metadata queries.

    Args:
        schema: Optional BigQuery project.dataset schema qualifier.

    Returns:
        TABLES, KEY_COLUMN_USAGE, and REFERENTIAL_CONSTRAINTS identifiers.
    """
    cleaned = _clean_bigquery_schema_qualifier(schema)
    if cleaned:
        return (
            f"`{cleaned}.INFORMATION_SCHEMA.TABLES`",
            f"`{cleaned}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE`",
            f"`{cleaned}.INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS`",
        )
    return (
        "INFORMATION_SCHEMA.TABLES",
        "INFORMATION_SCHEMA.KEY_COLUMN_USAGE",
        "INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS",
    )


def format_bigquery_schema_prefix(schema: "str | None") -> str:
    """Format a BigQuery schema prefix for INFORMATION_SCHEMA queries."""
    cleaned = _clean_bigquery_schema_qualifier(schema)
    if cleaned:
        return f"`{cleaned}`."
    return ""


def _clean_bigquery_schema_qualifier(schema: "str | None") -> "str | None":
    """Validate and clean a BigQuery dataset or project.dataset qualifier for backtick interpolation."""
    if schema is None:
        return None
    stripped = schema.strip()
    if stripped.startswith("`") and stripped.endswith("`"):
        stripped = stripped[1:-1]
    if not stripped:
        return None
    if (
        "`" in stripped
        or "\x00" in stripped
        or any(ord(ch) < _ASCII_CONTROL_MAX or ord(ch) == _ASCII_DEL for ch in stripped)
    ):
        msg = f"Invalid BigQuery schema qualifier: {schema!r}"
        raise ValueError(msg)
    parts = stripped.split(".")
    if len(parts) not in {1, 2} or any(not part or " " in part or ";" in part for part in parts):
        msg = f"Invalid BigQuery schema qualifier: {schema!r}"
        raise ValueError(msg)
    return stripped
