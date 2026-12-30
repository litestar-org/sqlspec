"""Dialect configuration for Teradata."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.teradata.config import (
    TERADATA_COLUMN_TYPE_CODES,
    TERADATA_CONFIG,
    TERADATA_FEATURE_FLAGS,
    TERADATA_FEATURE_VERSIONS,
    TERADATA_METADATA_DOMAINS,
    TERADATA_TYPE_MAPPINGS,
    TERADATA_VERSION_PATTERN,
    TeradataVersionInfo,
    build_teradata_metadata_capability_profile,
    extract_teradata_version_value,
    list_teradata_available_features,
    merge_teradata_table_lists,
    resolve_teradata_feature_flag,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.teradata.dictionary import (
        TeradataSyncDataDictionary,
        build_column_metadata,
        build_foreign_key_metadata,
        build_index_metadata,
        parse_teradata_version,
    )

__all__ = (
    "TERADATA_COLUMN_TYPE_CODES",
    "TERADATA_CONFIG",
    "TERADATA_FEATURE_FLAGS",
    "TERADATA_FEATURE_VERSIONS",
    "TERADATA_METADATA_DOMAINS",
    "TERADATA_TYPE_MAPPINGS",
    "TERADATA_VERSION_PATTERN",
    "TeradataSyncDataDictionary",
    "TeradataVersionInfo",
    "build_column_metadata",
    "build_foreign_key_metadata",
    "build_index_metadata",
    "build_teradata_metadata_capability_profile",
    "extract_teradata_version_value",
    "list_teradata_available_features",
    "merge_teradata_table_lists",
    "parse_teradata_version",
    "resolve_teradata_feature_flag",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "TeradataSyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.teradata.dictionary",
        "TeradataSyncDataDictionary",
    ),
    "build_column_metadata": ("sqlspec.data_dictionary.dialects.teradata.dictionary", "build_column_metadata"),
    "build_foreign_key_metadata": (
        "sqlspec.data_dictionary.dialects.teradata.dictionary",
        "build_foreign_key_metadata",
    ),
    "build_index_metadata": ("sqlspec.data_dictionary.dialects.teradata.dictionary", "build_index_metadata"),
    "parse_teradata_version": ("sqlspec.data_dictionary.dialects.teradata.dictionary", "parse_teradata_version"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
