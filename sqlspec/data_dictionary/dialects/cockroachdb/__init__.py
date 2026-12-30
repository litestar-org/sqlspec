"""Dialect configuration for cockroachdb."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.cockroachdb.config import (
    COCKROACH_METADATA_DOMAINS,
    COCKROACH_SUPPORTED_DOMAINS,
    COCKROACHDB_CONFIG,
    COCKROACHDB_VERSION_PATTERN,
    resolve_cockroachdb_json_type,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.cockroachdb.dictionary import (
        CockroachDBAsyncDataDictionary,
        CockroachDBSyncDataDictionary,
    )

__all__ = (
    "COCKROACHDB_CONFIG",
    "COCKROACHDB_VERSION_PATTERN",
    "COCKROACH_METADATA_DOMAINS",
    "COCKROACH_SUPPORTED_DOMAINS",
    "CockroachDBAsyncDataDictionary",
    "CockroachDBSyncDataDictionary",
    "resolve_cockroachdb_json_type",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "CockroachDBAsyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.cockroachdb.dictionary",
        "CockroachDBAsyncDataDictionary",
    ),
    "CockroachDBSyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.cockroachdb.dictionary",
        "CockroachDBSyncDataDictionary",
    ),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
