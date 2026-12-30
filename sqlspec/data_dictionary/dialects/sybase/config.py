"""Sybase ASE dialect static configuration and reflection helpers."""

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

if TYPE_CHECKING:
    from sqlspec.data_dictionary._types import TableMetadata

__all__ = (
    "SYBASE_CONFIG",
    "SYBASE_FEATURE_FLAGS",
    "SYBASE_FEATURE_VERSIONS",
    "SYBASE_METADATA_DOMAINS",
    "SYBASE_TYPE_MAPPINGS",
    "SYBASE_VERSION_PATTERN",
    "SybaseVersionInfo",
    "build_sybase_metadata_capability_profile",
    "extract_sybase_version_value",
    "list_sybase_available_features",
    "merge_sybase_table_lists",
    "resolve_sybase_feature_flag",
)

SYBASE_VERSION_PATTERN: Final = re.compile(
    r"Adaptive Server Enterprise/(\d+)\.(\d+)(?:\s+SP(\d+)|\.\d+)?", re.IGNORECASE
)

SYBASE_FEATURE_VERSIONS: Final[FeatureVersions] = {}

SYBASE_FEATURE_FLAGS: Final[FeatureFlags] = {
    "supports_clustering": False,
    "supports_returning": False,
    "supports_upsert": False,
    "supports_on_conflict": False,
    "supports_window_functions": False,
    "supports_cte": False,
    "supports_json": False,
    "supports_arrays": False,
    "supports_uuid": False,
    "supports_schemas": True,
    "supports_merge": False,
    "supports_for_update": False,
    "supports_skip_locked": False,
    "supports_transactional_ddl": False,
    "supports_transactions": True,
    "supports_prepared_statements": True,
    "supports_in_memory": False,
    "supports_update_from": True,
    "supports_sequences": False,
}

SYBASE_TYPE_MAPPINGS: Final[dict[str, str]] = {
    "uuid": "VARCHAR(36)",
    "boolean": "BIT",
    "timestamp": "BIGDATETIME",
    "datetime": "BIGDATETIME",
    "date": "DATE",
    "time": "BIGTIME",
    "text": "TEXT",
    "blob": "IMAGE",
    "bytes": "VARBINARY(16384)",
    "json": "TEXT",
    "decimal": "DECIMAL",
    "float": "FLOAT",
    "integer": "INT",
    "bigint": "BIGINT",
    "smallint": "SMALLINT",
    "string": "VARCHAR(255)",
    "varchar": "VARCHAR(255)",
    "AutoIncrement": "INT IDENTITY",
}

SYBASE_CONFIG: Final = DialectConfig(
    name="sybase",
    feature_versions=SYBASE_FEATURE_VERSIONS,
    feature_flags=SYBASE_FEATURE_FLAGS,
    type_mappings=SYBASE_TYPE_MAPPINGS,
    version_pattern=SYBASE_VERSION_PATTERN,
    default_schema="dbo",
    parameter_style="pyformat_named",
)

register_dialect(SYBASE_CONFIG)

SYBASE_METADATA_DOMAINS: Final[tuple[str, ...]] = (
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


class SybaseVersionInfo(VersionInfo):
    """Sybase ASE database version info with optional service pack string."""

    __slots__ = ("service_pack",)

    def __init__(self, major: int, minor: int = 0, patch: int = 0, service_pack: str | None = None) -> None:
        """Initialize Sybase ASE version info."""
        super().__init__(major, minor, patch)
        self.service_pack = service_pack

    def __str__(self) -> str:
        """Format version string including service pack when present."""
        base = f"{self.major}.{self.minor}.{self.patch}"
        return f"{base} ({self.service_pack})" if self.service_pack else base


_SYBASE_VERSION_KEYS: Final[tuple[str, ...]] = ("version_string", "VERSION_STRING", "version", "VERSION")


def extract_sybase_version_value(row: object) -> str | None:
    """Extract a Sybase ASE version string from a row-like object."""
    return extract_version_value(row, _SYBASE_VERSION_KEYS)


def resolve_sybase_feature_flag(feature: str, version_info: VersionInfo | None) -> bool:
    """Resolve a Sybase ASE feature flag using config and version details."""
    return resolve_dialect_feature_flag(SYBASE_CONFIG, feature, version_info)


def list_sybase_available_features() -> list[str]:
    """List static and versioned Sybase ASE data-dictionary feature flags."""
    return list_dialect_available_features(SYBASE_CONFIG)


def merge_sybase_table_lists(
    ordered: list["TableMetadata"], all_tables: list["TableMetadata"]
) -> list["TableMetadata"]:
    """Merge dependency-ordered Sybase ASE tables with catalog remainder rows."""
    return merge_catalog_table_lists(ordered, all_tables)


def build_sybase_metadata_capability_profile(
    adapter: str | None, domains: Sequence[str] | None = None
) -> MetadataCapabilityProfile:
    """Build Sybase ASE data-dictionary capability metadata."""
    return build_catalog_metadata_capability_profile("sybase", SYBASE_METADATA_DOMAINS, adapter, domains)
