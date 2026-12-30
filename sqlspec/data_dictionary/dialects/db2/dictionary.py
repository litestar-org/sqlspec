"""Shared IBM Db2 data dictionary implementations for sync and async drivers."""

import logging
from typing import TYPE_CHECKING, Any, ClassVar, Final

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary.dialects._enterprise import (
    EnterpriseAsyncDataDictionaryBase,
    EnterpriseSyncDataDictionaryBase,
    build_enterprise_column_metadata,
    build_enterprise_foreign_key_metadata,
    build_enterprise_index_metadata,
)
from sqlspec.data_dictionary.dialects.db2.config import (
    DB2_METADATA_DOMAINS,
    DB2_VERSION_PATTERN,
    Db2VersionInfo,
    extract_db2_version_value,
)
from sqlspec.utils.logging import get_logger, log_with_context

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlspec.data_dictionary import ColumnMetadata, ForeignKeyMetadata, IndexMetadata

__all__ = (
    "Db2AsyncDataDictionary",
    "Db2SyncDataDictionary",
    "build_column_metadata",
    "build_foreign_key_metadata",
    "build_index_metadata",
    "parse_db2_version",
)

logger: Final = get_logger("sqlspec.data_dictionary.dialects.db2.dictionary")


def parse_db2_version(row: "dict[str, Any] | None") -> "Db2VersionInfo | None":
    """Parse the instance service level returned by the version query.

    Args:
        row: Version query row, or ``None`` when the query returned nothing.

    Returns:
        The parsed version, or ``None`` when the service level cannot be parsed.
    """
    service_level = extract_db2_version_value(row)
    match = DB2_VERSION_PATTERN.search(service_level) if service_level else None
    if match is None:
        log_with_context(logger, logging.DEBUG, "data_dictionary.version.unparsed", dialect="db2", value=service_level)
        return None
    return Db2VersionInfo(
        int(match.group(1)),
        int(match.group(2)) if match.group(2) else 0,
        int(match.group(3)) if match.group(3) else 0,
        service_level=service_level,
    )


def build_column_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
    """Convert SYSCAT.COLUMNS query rows to column metadata.

    Args:
        rows: Column query rows.

    Returns:
        Column metadata in row order.
    """
    return build_enterprise_column_metadata(rows, include_extended_fields=False)


def build_index_metadata(rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
    """Group per-column SYSCAT.INDEXES / SYSCAT.INDEXCOLUSE rows into index metadata.

    Args:
        rows: Index column query rows, one per indexed column.

    Returns:
        One entry per index, in first-seen order, with columns in row order.
    """
    return build_enterprise_index_metadata(rows)


def build_foreign_key_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
    """Convert SYSCAT.REFERENCES / SYSCAT.KEYCOLUSE query rows to foreign key metadata.

    Args:
        rows: Foreign key query rows, one per referencing column.

    Returns:
        Foreign key metadata in row order.
    """
    return build_enterprise_foreign_key_metadata(rows)


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class Db2SyncDataDictionary(EnterpriseSyncDataDictionaryBase):
    """IBM Db2 sync data dictionary base for metadata reflection."""

    dialect: ClassVar[str] = "db2"
    _supported_domains: ClassVar[tuple[str, ...]] = DB2_METADATA_DOMAINS

    def _parse_version_row(self, row: "dict[str, Any] | None") -> "Db2VersionInfo | None":
        return parse_db2_version(row)

    def _build_columns(self, rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
        return build_column_metadata(rows)

    def _build_indexes(self, rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
        return build_index_metadata(rows)

    def _build_foreign_keys(self, rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
        return build_foreign_key_metadata(rows)


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class Db2AsyncDataDictionary(EnterpriseAsyncDataDictionaryBase):
    """IBM Db2 async data dictionary base for metadata reflection."""

    dialect: ClassVar[str] = "db2"
    _supported_domains: ClassVar[tuple[str, ...]] = DB2_METADATA_DOMAINS

    def _parse_version_row(self, row: "dict[str, Any] | None") -> "Db2VersionInfo | None":
        return parse_db2_version(row)

    def _build_columns(self, rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
        return build_column_metadata(rows)

    def _build_indexes(self, rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
        return build_index_metadata(rows)

    def _build_foreign_keys(self, rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
        return build_foreign_key_metadata(rows)
