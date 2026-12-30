"""SAP SQL Anywhere dialect static configuration and reflection helpers."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.sqlanywhere.config import (
    SQLANYWHERE_CONFIG,
    SQLANYWHERE_FEATURE_FLAGS,
    SQLANYWHERE_FEATURE_VERSIONS,
    SQLANYWHERE_METADATA_DOMAINS,
    SQLANYWHERE_TYPE_MAPPINGS,
    SQLANYWHERE_VERSION_PATTERN,
    SqlanywhereVersionInfo,
    build_sqlanywhere_metadata_capability_profile,
    extract_sqlanywhere_version_value,
    list_sqlanywhere_available_features,
    merge_sqlanywhere_table_lists,
    resolve_sqlanywhere_feature_flag,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.sqlanywhere.dictionary import (
        SqlanywhereSyncDataDictionary,
        build_column_metadata,
        build_foreign_key_metadata,
        build_index_metadata,
        parse_sqlanywhere_version,
    )

__all__ = (
    "SQLANYWHERE_CONFIG",
    "SQLANYWHERE_FEATURE_FLAGS",
    "SQLANYWHERE_FEATURE_VERSIONS",
    "SQLANYWHERE_METADATA_DOMAINS",
    "SQLANYWHERE_TYPE_MAPPINGS",
    "SQLANYWHERE_VERSION_PATTERN",
    "SqlanywhereSyncDataDictionary",
    "SqlanywhereVersionInfo",
    "build_column_metadata",
    "build_foreign_key_metadata",
    "build_index_metadata",
    "build_sqlanywhere_metadata_capability_profile",
    "extract_sqlanywhere_version_value",
    "list_sqlanywhere_available_features",
    "merge_sqlanywhere_table_lists",
    "parse_sqlanywhere_version",
    "resolve_sqlanywhere_feature_flag",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "SqlanywhereSyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.sqlanywhere.dictionary",
        "SqlanywhereSyncDataDictionary",
    ),
    "build_column_metadata": ("sqlspec.data_dictionary.dialects.sqlanywhere.dictionary", "build_column_metadata"),
    "build_foreign_key_metadata": (
        "sqlspec.data_dictionary.dialects.sqlanywhere.dictionary",
        "build_foreign_key_metadata",
    ),
    "build_index_metadata": ("sqlspec.data_dictionary.dialects.sqlanywhere.dictionary", "build_index_metadata"),
    "parse_sqlanywhere_version": (
        "sqlspec.data_dictionary.dialects.sqlanywhere.dictionary",
        "parse_sqlanywhere_version",
    ),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
