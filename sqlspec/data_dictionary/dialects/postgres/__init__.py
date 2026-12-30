"""Dialect configuration for postgres."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.postgres.config import (
    POSTGRES_CONFIG,
    POSTGRES_METADATA_DOMAINS,
    POSTGRES_SUPPORTED_DOMAINS,
    POSTGRES_SYSTEM_METADATA_QUERIES,
    POSTGRES_VERSION_PATTERN,
    resolve_postgres_json_type,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.postgres.dictionary import (
        PostgresAsyncDataDictionary,
        PostgresSyncDataDictionary,
    )

__all__ = (
    "POSTGRES_CONFIG",
    "POSTGRES_METADATA_DOMAINS",
    "POSTGRES_SUPPORTED_DOMAINS",
    "POSTGRES_SYSTEM_METADATA_QUERIES",
    "POSTGRES_VERSION_PATTERN",
    "PostgresAsyncDataDictionary",
    "PostgresSyncDataDictionary",
    "resolve_postgres_json_type",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "PostgresAsyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.postgres.dictionary",
        "PostgresAsyncDataDictionary",
    ),
    "PostgresSyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.postgres.dictionary",
        "PostgresSyncDataDictionary",
    ),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
