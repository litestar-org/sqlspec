"""Dialect configuration for mysql."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.mysql.config import (
    MARIADB_CONFIG,
    MYSQL_CONFIG,
    MYSQL_VERSION_PATTERN,
    MySQLEngineVersion,
    build_mysql_metadata_capability_profile,
    build_mysql_show_create_statement,
    build_mysql_system_metadata_capability,
    format_mysql_identifier,
    make_mysql_ddl_result,
    mysql_system_metadata_query_name,
    parse_mysql_engine_version,
    resolve_mysql_json_type,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.mysql.dictionary import MySQLAsyncDataDictionary, MySQLSyncDataDictionary

__all__ = (
    "MARIADB_CONFIG",
    "MYSQL_CONFIG",
    "MYSQL_VERSION_PATTERN",
    "MySQLAsyncDataDictionary",
    "MySQLEngineVersion",
    "MySQLSyncDataDictionary",
    "build_mysql_metadata_capability_profile",
    "build_mysql_show_create_statement",
    "build_mysql_system_metadata_capability",
    "format_mysql_identifier",
    "make_mysql_ddl_result",
    "mysql_system_metadata_query_name",
    "parse_mysql_engine_version",
    "resolve_mysql_json_type",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "MySQLAsyncDataDictionary": ("sqlspec.data_dictionary.dialects.mysql.dictionary", "MySQLAsyncDataDictionary"),
    "MySQLSyncDataDictionary": ("sqlspec.data_dictionary.dialects.mysql.dictionary", "MySQLSyncDataDictionary"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
