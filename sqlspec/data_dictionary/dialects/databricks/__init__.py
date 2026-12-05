"""Shared Databricks dialect configuration and Unity Catalog reflection helpers."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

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


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_path, attr_name = _EXPORTS[name]
    module = import_module(module_path)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))
