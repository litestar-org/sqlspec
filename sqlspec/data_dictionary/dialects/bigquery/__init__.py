"""Dialect configuration for bigquery."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.bigquery.config import (
    BIGQUERY_CONFIG,
    BIGQUERY_VERSION_PATTERN,
    format_bigquery_information_schema_tables,
    format_bigquery_schema_prefix,
)
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.bigquery.dictionary import (
        BigQueryAsyncDataDictionary,
        BigQueryMetadataScope,
        BigQuerySyncDataDictionary,
    )

__all__ = (
    "BIGQUERY_CONFIG",
    "BIGQUERY_VERSION_PATTERN",
    "BigQueryAsyncDataDictionary",
    "BigQueryMetadataScope",
    "BigQuerySyncDataDictionary",
    "format_bigquery_information_schema_tables",
    "format_bigquery_schema_prefix",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "BigQueryAsyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.bigquery.dictionary",
        "BigQueryAsyncDataDictionary",
    ),
    "BigQueryMetadataScope": ("sqlspec.data_dictionary.dialects.bigquery.dictionary", "BigQueryMetadataScope"),
    "BigQuerySyncDataDictionary": (
        "sqlspec.data_dictionary.dialects.bigquery.dictionary",
        "BigQuerySyncDataDictionary",
    ),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
