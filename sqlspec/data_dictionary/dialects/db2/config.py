"""IBM Db2 dialect static configuration and reflection helpers."""

import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Final

from sqlspec.data_dictionary._capabilities import (
    build_catalog_metadata_capability_profile,
    extract_version_value,
    list_dialect_available_features,
    merge_catalog_table_lists,
    resolve_dialect_feature_flag,
)
from sqlspec.data_dictionary._registry import register_dialect
from sqlspec.data_dictionary._types import (
    DialectConfig,
    FeatureFlags,
    FeatureVersions,
    MetadataCapabilityProfile,
    VersionInfo,
)
from sqlspec.utils.deprecation import warn_deprecation

if TYPE_CHECKING:
    from sqlspec.data_dictionary._types import TableMetadata

__all__ = (
    "DB2_CONFIG",
    "DB2_FEATURE_FLAGS",
    "DB2_FEATURE_VERSIONS",
    "DB2_METADATA_DOMAINS",
    "DB2_TYPE_MAPPINGS",
    "DB2_VERSION_PATTERN",
    "Db2VersionInfo",
    "build_db2_metadata_capability_profile",
    "extract_db2_version_value",
    "list_db2_available_features",
    "merge_db2_table_lists",
    "resolve_db2_feature_flag",
)

DB2_VERSION_PATTERN: Final = re.compile(r"(?:v|V)?(\d+)\.(\d+)(?:\.(\d+))?")

DB2_FEATURE_VERSIONS: Final[FeatureVersions] = {
    "supports_cte": VersionInfo(8, 1, 0),
    "supports_window_functions": VersionInfo(8, 1, 0),
    "supports_generated_columns": VersionInfo(8, 1, 0),
}

DB2_FEATURE_FLAGS: Final[FeatureFlags] = {
    "supports_transactions": True,
    "supports_prepared_statements": True,
    "supports_schemas": True,
    "supports_in_memory": False,
    "supports_for_update": True,
    "supports_skip_locked": True,
    "supports_on_conflict": False,
    "supports_update_from": False,
    "supports_returning": False,
    "supports_sequences": True,
}

DB2_TYPE_MAPPINGS: Final[dict[str, str]] = {
    "uuid": "VARCHAR(36)",
    "boolean": "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "text": "CLOB",
    "blob": "BLOB",
    "json": "CLOB",
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "float": "DOUBLE",
    "decimal": "DECIMAL(31, 10)",
    "varchar": "VARCHAR(255)",
}

DB2_CONFIG: Final = DialectConfig(
    name="db2",
    feature_versions=DB2_FEATURE_VERSIONS,
    feature_flags=DB2_FEATURE_FLAGS,
    type_mappings=DB2_TYPE_MAPPINGS,
    version_pattern=DB2_VERSION_PATTERN,
    parameter_style="qmark",
)

register_dialect(DB2_CONFIG)

DB2_METADATA_DOMAINS: Final[tuple[str, ...]] = (
    "schemas",
    "objects",
    "tables",
    "columns",
    "constraints",
    "indexes",
    "foreign_keys",
    "views",
    "version",
)


class Db2VersionInfo(VersionInfo):
    """Db2 database version info with service level."""

    __slots__ = ("service_level",)

    def __init__(self, major: int, minor: int = 0, patch: int = 0, service_level: str | None = None) -> None:
        """Initialize Db2 version info."""
        super().__init__(major, minor, patch)
        self.service_level = service_level

    def __str__(self) -> str:
        """Format version string including service level if present."""
        base = f"{self.major}.{self.minor}.{self.patch}"
        return f"{base} ({self.service_level})" if self.service_level else base


_DB2_VERSION_KEYS: Final[tuple[str, ...]] = ("SERVICE_LEVEL", "service_level", "version", "VERSION")


def extract_db2_version_value(row: object) -> str | None:
    """Extract a Db2 version string from a row-like object."""
    return extract_version_value(row, _DB2_VERSION_KEYS)


def resolve_db2_feature_flag(feature: str, version_info: VersionInfo | None) -> bool:
    """Resolve a Db2 feature flag using config and version details."""
    return resolve_dialect_feature_flag(DB2_CONFIG, feature, version_info)


def list_db2_available_features() -> list[str]:
    """List static and versioned Db2 data-dictionary feature flags."""
    return list_dialect_available_features(DB2_CONFIG)


def merge_db2_table_lists(ordered: list["TableMetadata"], all_tables: list["TableMetadata"]) -> list["TableMetadata"]:
    """Merge dependency-ordered Db2 tables with catalog remainder rows.

    Deprecated alias for :func:`merge_catalog_table_lists`.
    """
    warn_deprecation(
        "0.80.0", "merge_db2_table_lists", "function", removal_in="0.81.0", alternative="merge_catalog_table_lists"
    )
    return merge_catalog_table_lists(ordered, all_tables)


def build_db2_metadata_capability_profile(
    adapter: str | None, domains: Sequence[str] | None = None
) -> MetadataCapabilityProfile:
    """Build Db2 data-dictionary capability metadata."""
    return build_catalog_metadata_capability_profile("db2", DB2_METADATA_DOMAINS, adapter, domains)
