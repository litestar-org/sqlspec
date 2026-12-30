"""Dialect configuration for duckdb."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.duckdb.config import DUCKDB_CONFIG, DUCKDB_VERSION_PATTERN
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.duckdb.dictionary import DuckDBAsyncDataDictionary, DuckDBSyncDataDictionary

__all__ = ("DUCKDB_CONFIG", "DUCKDB_VERSION_PATTERN", "DuckDBAsyncDataDictionary", "DuckDBSyncDataDictionary")

_EXPORTS: dict[str, tuple[str, str]] = {
    "DuckDBAsyncDataDictionary": ("sqlspec.data_dictionary.dialects.duckdb.dictionary", "DuckDBAsyncDataDictionary"),
    "DuckDBSyncDataDictionary": ("sqlspec.data_dictionary.dialects.duckdb.dictionary", "DuckDBSyncDataDictionary"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
