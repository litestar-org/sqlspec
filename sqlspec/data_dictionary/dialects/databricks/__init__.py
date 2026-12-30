"""Shared Databricks dialect configuration and Unity Catalog reflection helpers."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.databricks.config import (
    DATABRICKS_CONFIG,
    DATABRICKS_FEATURE_FLAGS,
    DATABRICKS_FEATURE_VERSIONS,
    DATABRICKS_TYPE_MAPPINGS,
    DATABRICKS_VERSION_PATTERN,
    format_databricks_identifier,
    parse_databricks_catalog_scope,
    parse_databricks_constraints,
    parse_databricks_describe_columns,
    parse_databricks_foreign_keys,
    parse_databricks_show_tables,
    quote_databricks_identifier,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.databricks.dictionary import DatabricksSyncDataDictionary

__all__ = (
    "DATABRICKS_CONFIG",
    "DATABRICKS_FEATURE_FLAGS",
    "DATABRICKS_FEATURE_VERSIONS",
    "DATABRICKS_TYPE_MAPPINGS",
    "DATABRICKS_VERSION_PATTERN",
    "DatabricksSyncDataDictionary",
    "format_databricks_identifier",
    "parse_databricks_catalog_scope",
    "parse_databricks_constraints",
    "parse_databricks_describe_columns",
    "parse_databricks_foreign_keys",
    "parse_databricks_show_tables",
    "quote_databricks_identifier",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "DatabricksSyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.databricks.dictionary",
        "DatabricksSyncDataDictionary",
    )
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
