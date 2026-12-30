"""Shared SAP SQL Anywhere database data dictionary implementation."""

import logging
from typing import TYPE_CHECKING, Any, ClassVar, Final

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary.dialects._enterprise import (
    EnterpriseSyncDataDictionaryBase,
    build_enterprise_column_metadata,
    build_enterprise_foreign_key_metadata,
    build_enterprise_index_metadata,
)
from sqlspec.data_dictionary.dialects.sqlanywhere.config import (
    SQLANYWHERE_METADATA_DOMAINS,
    SQLANYWHERE_VERSION_PATTERN,
    SqlanywhereVersionInfo,
    extract_sqlanywhere_version_value,
)
from sqlspec.utils.logging import get_logger, log_with_context

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlspec.data_dictionary import ColumnMetadata, ForeignKeyMetadata, IndexMetadata

__all__ = (
    "SqlanywhereSyncDataDictionary",
    "build_column_metadata",
    "build_foreign_key_metadata",
    "build_index_metadata",
    "parse_sqlanywhere_version",
)

logger: Final = get_logger("sqlspec.data_dictionary.dialects.sqlanywhere.dictionary")
_VERSION_PARTS_WITH_BUILD: Final = 4


def parse_sqlanywhere_version(row: "dict[str, Any] | None") -> "SqlanywhereVersionInfo | None":
    """Parse the SQL Anywhere version string returned by the version query."""
    version_str = extract_sqlanywhere_version_value(row)
    match = SQLANYWHERE_VERSION_PATTERN.search(version_str) if version_str else None
    if match is None:
        log_with_context(
            logger, logging.DEBUG, "data_dictionary.version.unparsed", dialect="sqlanywhere", value=version_str
        )
        return None
    patch_val = int(match.group(3)) if match.group(3) else 0
    parts = version_str.split(".") if version_str else []
    build_number = parts[3].split()[0] if len(parts) >= _VERSION_PARTS_WITH_BUILD else None
    return SqlanywhereVersionInfo(int(match.group(1)), int(match.group(2)), patch_val, build_number=build_number)


def build_column_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
    """Convert SQL Anywhere SYS.SYSTABCOL query rows to column metadata."""
    return build_enterprise_column_metadata(rows)


def build_index_metadata(rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
    """Group per-column SQL Anywhere SYS.SYSIDX rows into index metadata."""
    return build_enterprise_index_metadata(rows)


def build_foreign_key_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
    """Convert SQL Anywhere SYS.SYSFOREIGNKEY query rows to foreign key metadata."""
    return build_enterprise_foreign_key_metadata(rows, nullable_schemas=True)


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class SqlanywhereSyncDataDictionary(EnterpriseSyncDataDictionaryBase):
    """Synchronous SAP SQL Anywhere data dictionary."""

    dialect: ClassVar[str] = "sqlanywhere"
    _supported_domains: ClassVar[tuple[str, ...]] = SQLANYWHERE_METADATA_DOMAINS
    _log_version_detection: ClassVar[bool] = True

    def _parse_version_row(self, row: "dict[str, Any] | None") -> "SqlanywhereVersionInfo | None":
        return parse_sqlanywhere_version(row)

    def _build_columns(self, rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
        return build_column_metadata(rows)

    def _build_indexes(self, rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
        return build_index_metadata(rows)

    def _build_foreign_keys(self, rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
        return build_foreign_key_metadata(rows)
