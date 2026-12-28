"""Oracle dialect static configuration and reflection helpers."""

import re
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary._registry import register_dialect
from sqlspec.data_dictionary._types import DialectConfig, FeatureFlags, FeatureVersions, VersionInfo

if TYPE_CHECKING:
    from sqlspec.data_dictionary._types import TableMetadata

__all__ = (
    "ORACLE_CONFIG",
    "ORACLE_DYNAMIC_FEATURES",
    "ORACLE_FEATURE_FLAGS",
    "ORACLE_FEATURE_VERSIONS",
    "ORACLE_JSON_STORAGE_BLOB_JSON",
    "ORACLE_JSON_STORAGE_BLOB_PLAIN",
    "ORACLE_JSON_STORAGE_NATIVE",
    "ORACLE_MIN_JSON_BLOB_VERSION",
    "ORACLE_MIN_JSON_NATIVE_COMPATIBLE",
    "ORACLE_MIN_JSON_NATIVE_VERSION",
    "ORACLE_MIN_OSON_VERSION",
    "ORACLE_MIN_UPDATE_FROM_VERSION",
    "ORACLE_TYPE_MAPPINGS",
    "ORACLE_VERSION_PARTS_COUNT",
    "ORACLE_VERSION_PATTERN",
    "OracleVersionCache",
    "extract_oracle_version_value",
    "list_oracle_available_features",
    "merge_oracle_table_lists",
    "oracle_supports_json_blob",
    "oracle_supports_native_json",
    "oracle_supports_oson_blob",
    "parse_oracle_compatible_major",
    "parse_oracle_version_components",
    "resolve_oracle_connection_compatible_major",
    "resolve_oracle_connection_major",
    "resolve_oracle_feature_flag",
    "resolve_oracle_json_storage",
    "resolve_oracle_json_type",
)


ORACLE_VERSION_PATTERN: Final = re.compile(r"(\d+)")
ORACLE_VERSION_PARTS_COUNT: Final[int] = 3
ORACLE_MIN_JSON_NATIVE_VERSION: Final[int] = 21
ORACLE_MIN_JSON_NATIVE_COMPATIBLE: Final[int] = 20
ORACLE_MIN_JSON_BLOB_VERSION: Final[int] = 12
ORACLE_MIN_OSON_VERSION: Final[int] = 19
ORACLE_MIN_UPDATE_FROM_VERSION: Final[int] = 23

ORACLE_JSON_STORAGE_NATIVE: Final[str] = "json"
ORACLE_JSON_STORAGE_BLOB_JSON: Final[str] = "blob_json"
ORACLE_JSON_STORAGE_BLOB_PLAIN: Final[str] = "blob_plain"

ORACLE_DYNAMIC_FEATURES: Final[tuple[str, ...]] = (
    "is_autonomous",
    "supports_native_json",
    "supports_oson_blob",
    "supports_json_blob",
    "supports_json",
)

ORACLE_FEATURE_VERSIONS: Final["FeatureVersions"] = {
    "supports_json": VersionInfo(12, 1, 0),
    "supports_vectors": VersionInfo(23, 4, 0),
}

ORACLE_FEATURE_FLAGS: Final["FeatureFlags"] = {
    "supports_transactions": True,
    "supports_prepared_statements": True,
    "supports_schemas": True,
    "supports_in_memory": True,
    "supports_for_update": True,
    "supports_skip_locked": True,
    "supports_on_conflict": False,
    "supports_update_from": False,
    "supports_returning": True,
    "supports_upsert": True,
    "supports_window_functions": True,
    "supports_cte": True,
    "supports_arrays": False,
}

ORACLE_TYPE_MAPPINGS: Final[dict[str, str]] = {
    "uuid": "RAW(16)",
    "boolean": "NUMBER(1)",
    "timestamp": "TIMESTAMP",
    "text": "CLOB",
    "blob": "BLOB",
    "json": "JSON",
    "integer": "NUMBER(10)",
    "bigint": "NUMBER(19)",
    "float": "BINARY_DOUBLE",
    "varchar": "VARCHAR2({length})",
}


ORACLE_CONFIG: Final = DialectConfig(
    name="oracle",
    feature_versions=ORACLE_FEATURE_VERSIONS,
    feature_flags=ORACLE_FEATURE_FLAGS,
    type_mappings=ORACLE_TYPE_MAPPINGS,
    version_pattern=ORACLE_VERSION_PATTERN,
)

register_dialect(ORACLE_CONFIG)


@mypyc_attr(allow_interpreted_subclasses=False)
class OracleVersionCache:
    """Pool-scoped cache for the resolved Oracle server version.

    One instance is created per config and shared with every driver spawned from
    that config's pool, so the server version is resolved once per pool lifetime
    rather than once per acquired session. The cache lives and dies with the
    pool; a server upgrade under a live pool is out of scope and picked up on the
    next pool restart.
    """

    __slots__ = ("resolved", "version")

    def __init__(self) -> None:
        self.resolved: bool = False
        self.version: Any | None = None

    def reset(self) -> None:
        """Clear the cached version so the next resolution re-queries the server."""
        self.resolved = False
        self.version = None


def parse_oracle_compatible_major(compatible: "str | None") -> "int | None":
    """Parse the major version from an Oracle compatible parameter value.

    Args:
        compatible: Oracle compatible parameter value.

    Returns:
        Compatible major version or None when unavailable.
    """
    if not compatible:
        return None
    parts = compatible.split(".")
    if not parts:
        return None
    return int(parts[0])


def oracle_supports_native_json(major: int, compatible_major: "int | None") -> bool:
    """Return whether an Oracle version supports the native JSON data type."""
    return major >= ORACLE_MIN_JSON_NATIVE_VERSION and (compatible_major or 0) >= ORACLE_MIN_JSON_NATIVE_COMPATIBLE


def oracle_supports_oson_blob(major: int, is_autonomous: bool) -> bool:
    """Return whether an Oracle version supports BLOB with OSON format."""
    if major >= ORACLE_MIN_JSON_NATIVE_VERSION:
        return True
    return major >= ORACLE_MIN_OSON_VERSION and is_autonomous


def oracle_supports_json_blob(major: int) -> bool:
    """Return whether an Oracle version supports BLOB with JSON validation."""
    return major >= ORACLE_MIN_JSON_BLOB_VERSION


def resolve_oracle_json_storage(major: int, compatible_major: "int | None" = None) -> str:
    """Return the JSON storage rung for an Oracle major version.

    Delegates to the same predicates that back ``OracleVersionInfo`` so the
    connection-setup type handlers and the extension stores share one ladder.

    Rungs and their trigger versions:

    * ``ORACLE_JSON_STORAGE_NATIVE`` — native ``JSON`` type / OSON binary, 21c+
      (``oracle_supports_native_json``; also requires ``COMPATIBLE`` >= 20).
    * ``ORACLE_JSON_STORAGE_BLOB_JSON`` — ``BLOB`` validated by an ``IS JSON``
      check constraint holding textual UTF-8 JSON, 12.1.0.2+
      (``oracle_supports_json_blob``).
    * ``ORACLE_JSON_STORAGE_BLOB_PLAIN`` — plain ``BLOB``/``CLOB`` fallback for
      servers older than 12c.

    When ``compatible_major`` is unknown the server major is assumed to track the
    release, matching the connection handlers that only carry the major.
    """
    effective_compatible = compatible_major if compatible_major is not None else major
    if oracle_supports_native_json(major, effective_compatible):
        return ORACLE_JSON_STORAGE_NATIVE
    if oracle_supports_json_blob(major):
        return ORACLE_JSON_STORAGE_BLOB_JSON
    return ORACLE_JSON_STORAGE_BLOB_PLAIN


def extract_oracle_version_value(row: object) -> "str | None":
    """Extract an Oracle version string from a row-like object.

    Args:
        row: Row value returned by an Oracle version query.

    Returns:
        Version string when one can be found, otherwise None.
    """
    if isinstance(row, Mapping):
        for key in ("version_full", "VERSION_FULL", "Version_Full", "version", "VERSION", "Version"):
            value = row.get(key)
            if value:
                return str(value)
    if isinstance(row, (list, tuple)) and row:
        return str(row[0])
    if row is not None:
        return str(row)
    return None


def parse_oracle_version_components(version_str: str) -> "tuple[int, int, int] | None":
    """Parse Oracle version text into major, minor, patch components."""
    parts = [int(value) for value in ORACLE_VERSION_PATTERN.findall(version_str)]
    if not parts:
        return None
    while len(parts) < ORACLE_VERSION_PARTS_COUNT:
        parts.append(0)
    return parts[0], parts[1], parts[2]


def resolve_oracle_json_type(
    version_info: "VersionInfo | None", *, compatible_major: "int | None", is_autonomous: bool
) -> str:
    """Resolve the best Oracle JSON storage type for a database version."""
    if version_info is None:
        return "CLOB"
    if oracle_supports_native_json(version_info.major, compatible_major):
        return "JSON"
    if oracle_supports_oson_blob(version_info.major, is_autonomous):
        return "BLOB"
    if oracle_supports_json_blob(version_info.major):
        return "BLOB"
    return "CLOB"


def resolve_oracle_feature_flag(
    config: DialectConfig,
    version_info: "VersionInfo | None",
    feature: str,
    *,
    compatible_major: "int | None",
    is_autonomous: bool,
) -> bool:
    """Resolve an Oracle feature flag from static config and version details."""
    if feature == "is_autonomous":
        return bool(version_info and is_autonomous)
    if version_info is None:
        return False
    if feature == "supports_update_from":
        return version_info.major >= ORACLE_MIN_UPDATE_FROM_VERSION
    if feature == "supports_native_json":
        return oracle_supports_native_json(version_info.major, compatible_major)
    if feature == "supports_oson_blob":
        return oracle_supports_oson_blob(version_info.major, is_autonomous)
    if feature == "supports_json_blob":
        return oracle_supports_json_blob(version_info.major)
    if feature == "supports_json":
        return oracle_supports_json_blob(version_info.major)

    flag = config.get_feature_flag(feature)
    if flag is not None:
        return flag
    required_version = config.get_feature_version(feature)
    if required_version is None:
        return False
    return bool(version_info >= required_version)


def list_oracle_available_features(config: DialectConfig) -> "list[str]":
    """List static and dynamic Oracle data-dictionary feature flags."""
    features: set[str] = set()
    features.update(config.feature_flags.keys())
    features.update(config.feature_versions.keys())
    features.update(ORACLE_DYNAMIC_FEATURES)
    return sorted(features)


def merge_oracle_table_lists(
    ordered: "list[TableMetadata]", all_tables: "list[TableMetadata]"
) -> "list[TableMetadata]":
    """Merge dependency-ordered Oracle tables with unordered remainder rows."""
    if not ordered:
        return sorted(all_tables, key=lambda item: item.get("table_name") or "")
    ordered_names = {item.get("table_name") for item in ordered if item.get("table_name")}
    remainder = [item for item in all_tables if item.get("table_name") not in ordered_names]
    return ordered + remainder


def resolve_oracle_connection_major(connection: Any, version_cache: "OracleVersionCache | None" = None) -> "int | None":
    """Resolve an Oracle server major without issuing a metadata query.

    Pool-scoped data-dictionary metadata is authoritative when it has already
    been resolved. Otherwise, use the connection callback cache and finally
    python-oracledb's connection ``version`` string. The final fallback matters
    for reacquired pool wrappers that do not retain dynamic attributes.
    """
    if version_cache is not None and version_cache.resolved and version_cache.version is not None:
        return int(version_cache.version.major)
    cached_major = getattr(connection, "_sqlspec_oracle_major", None)
    if isinstance(cached_major, int) and not isinstance(cached_major, bool):
        return cached_major
    version = getattr(connection, "version", None)
    if not version:
        return None
    components = parse_oracle_version_components(str(version))
    return components[0] if components is not None else None


def resolve_oracle_connection_compatible_major(
    connection: Any, version_cache: "OracleVersionCache | None" = None
) -> "int | None":
    """Resolve an Oracle server compatible major version without issuing a metadata query."""
    if version_cache is not None and version_cache.resolved and version_cache.version is not None:
        comp = version_cache.version.compatible_major
        return int(comp) if comp is not None else None
    cached_compatible = getattr(connection, "_sqlspec_oracle_compatible_major", None)
    if isinstance(cached_compatible, int) and not isinstance(cached_compatible, bool):
        return cached_compatible
    return None
