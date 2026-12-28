"""DuckDB dialect static configuration and reflection helpers."""

import re
from typing import Final

from sqlspec.data_dictionary._registry import register_dialect
from sqlspec.data_dictionary._types import DialectConfig, FeatureFlags, FeatureVersions, VersionInfo

__all__ = (
    "DUCKDB_CONFIG",
    "DUCKDB_FEATURE_FLAGS",
    "DUCKDB_FEATURE_VERSIONS",
    "DUCKDB_TYPE_MAPPINGS",
    "DUCKDB_VERSION_PATTERN",
)

DUCKDB_VERSION_PATTERN: Final = re.compile(r"v?(\d+)\.(\d+)\.(\d+)")

DUCKDB_FEATURE_VERSIONS: Final["FeatureVersions"] = {
    "supports_returning": VersionInfo(0, 8, 0),
    "supports_upsert": VersionInfo(0, 8, 0),
    "supports_vectors": VersionInfo(0, 10, 0),
}

DUCKDB_FEATURE_FLAGS: Final["FeatureFlags"] = {
    "supports_json": True,
    "supports_arrays": True,
    "supports_maps": True,
    "supports_structs": True,
    "supports_window_functions": True,
    "supports_cte": True,
    "supports_transactions": True,
    "supports_prepared_statements": True,
    "supports_schemas": True,
    "supports_uuid": True,
    "supports_for_update": False,
    "supports_skip_locked": False,
    "supports_on_conflict": True,
    "supports_update_from": True,
}

DUCKDB_TYPE_MAPPINGS: Final[dict[str, str]] = {
    "json": "JSON",
    "uuid": "UUID",
    "boolean": "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "text": "TEXT",
    "blob": "BLOB",
    "array": "LIST",
    "map": "MAP",
    "struct": "STRUCT",
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "float": "DOUBLE",
    "varchar": "TEXT",
}


DUCKDB_CONFIG: Final = DialectConfig(
    name="duckdb",
    feature_versions=DUCKDB_FEATURE_VERSIONS,
    feature_flags=DUCKDB_FEATURE_FLAGS,
    type_mappings=DUCKDB_TYPE_MAPPINGS,
    version_pattern=DUCKDB_VERSION_PATTERN,
)

register_dialect(DUCKDB_CONFIG)
