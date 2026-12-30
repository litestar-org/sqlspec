"""Dialect configuration for sqlite."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.sqlite.config import (
    SQLITE_CONFIG,
    SQLITE_VERSION_PATTERN,
    format_sqlite_schema_prefix,
    list_sqlite_available_features,
    normalize_sqlite_schema_name,
    resolve_sqlite_json_type,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.sqlite.dictionary import SqliteAsyncDataDictionary, SqliteSyncDataDictionary

__all__ = (
    "SQLITE_CONFIG",
    "SQLITE_VERSION_PATTERN",
    "SqliteAsyncDataDictionary",
    "SqliteSyncDataDictionary",
    "format_sqlite_schema_prefix",
    "list_sqlite_available_features",
    "normalize_sqlite_schema_name",
    "resolve_sqlite_json_type",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "SqliteAsyncDataDictionary": ("sqlspec.data_dictionary.dialects.sqlite.dictionary", "SqliteAsyncDataDictionary"),
    "SqliteSyncDataDictionary": ("sqlspec.data_dictionary.dialects.sqlite.dictionary", "SqliteSyncDataDictionary"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
