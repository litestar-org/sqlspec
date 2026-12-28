"""Cloud Spanner dialect static configuration and reflection helpers."""

import re
from typing import Final

from sqlspec.data_dictionary._registry import register_dialect
from sqlspec.data_dictionary._types import DialectConfig, FeatureFlags, FeatureVersions

__all__ = (
    "SPANNER_CONFIG",
    "SPANNER_FEATURE_FLAGS",
    "SPANNER_FEATURE_VERSIONS",
    "SPANNER_TYPE_MAPPINGS",
    "SPANNER_VERSION_PATTERN",
)

SPANNER_VERSION_PATTERN: Final = re.compile(r".*")

SPANNER_FEATURE_VERSIONS: Final["FeatureVersions"] = {}

SPANNER_FEATURE_FLAGS: Final["FeatureFlags"] = {
    "supports_schemas": True,
    "supports_returning": True,
    "supports_upsert": True,
    "supports_window_functions": True,
    "supports_cte": True,
    "supports_json": True,
    "supports_arrays": True,
    "supports_vectors": True,
    "supports_transactions": True,
    "supports_generators": False,
    "supports_index_clustering": True,
    "supports_interleaved_tables": True,
    "supports_for_update": False,
    "supports_skip_locked": False,
    "supports_on_conflict": True,
    "supports_update_from": False,
}

SPANNER_TYPE_MAPPINGS: Final[dict[str, str]] = {
    "json": "JSON",
    "uuid": "BYTES(16)",
    "boolean": "BOOL",
    "timestamp": "TIMESTAMP",
    "text": "STRING(MAX)",
    "blob": "BYTES(MAX)",
    "numeric": "NUMERIC",
    "bignumeric": "NUMERIC",
    "array": "ARRAY",
    "integer": "INT64",
    "bigint": "INT64",
    "float": "FLOAT64",
    "float32": "FLOAT32",
    "tokenlist": "TOKENLIST",
    "varchar": "STRING({length})",
}


SPANNER_CONFIG: Final = DialectConfig(
    name="spanner",
    feature_versions=SPANNER_FEATURE_VERSIONS,
    feature_flags=SPANNER_FEATURE_FLAGS,
    type_mappings=SPANNER_TYPE_MAPPINGS,
    version_pattern=SPANNER_VERSION_PATTERN,
    default_schema="",
)

register_dialect(SPANNER_CONFIG)
