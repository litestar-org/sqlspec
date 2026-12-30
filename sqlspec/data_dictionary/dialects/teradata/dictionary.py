"""Shared Teradata Vantage data dictionary implementation."""

from typing import TYPE_CHECKING, Any, ClassVar, Final

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary import ColumnMetadata, ForeignKeyMetadata, IndexMetadata, MetadataResult
from sqlspec.data_dictionary.dialects._enterprise import (
    EnterpriseSyncDataDictionaryBase,
    build_enterprise_column_metadata,
    build_enterprise_foreign_key_metadata,
    build_enterprise_index_metadata,
)
from sqlspec.data_dictionary.dialects.teradata.config import (
    TERADATA_COLUMN_TYPE_CODES,
    TERADATA_METADATA_DOMAINS,
    TeradataVersionInfo,
    extract_teradata_version_value,
)
from sqlspec.exceptions import SQLSpecError
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlspec.driver import SyncDriverAdapterBase

__all__ = (
    "TeradataSyncDataDictionary",
    "build_column_metadata",
    "build_foreign_key_metadata",
    "build_index_metadata",
    "parse_teradata_version",
)

logger: Final = get_logger("sqlspec.data_dictionary.dialects.teradata.dictionary")
_UNICODE_CHAR_TYPE: Final = 2


def parse_teradata_version(row: "dict[str, Any] | None") -> "TeradataVersionInfo | None":
    """Parse the Teradata version string returned by the version query."""
    value = extract_teradata_version_value(row)
    return TeradataVersionInfo.from_version_string(value) if value else None


def build_column_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
    """Convert Teradata DBC.ColumnsV query rows to column metadata."""
    return build_enterprise_column_metadata(rows, default_data_type="UNKNOWN")


def build_index_metadata(rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
    """Group per-column Teradata DBC.IndicesV rows into index metadata."""
    return build_enterprise_index_metadata(rows, include_catalog_name_generated=True)


def build_foreign_key_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
    """Convert Teradata DBC.All_RI_ChildrenV query rows to foreign key metadata."""
    return build_enterprise_foreign_key_metadata(rows, nullable_schemas=True)


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class TeradataSyncDataDictionary(EnterpriseSyncDataDictionaryBase):
    """Synchronous Teradata Vantage data dictionary."""

    dialect: ClassVar[str] = "teradata"
    _supported_domains: ClassVar[tuple[str, ...]] = TERADATA_METADATA_DOMAINS
    _log_version_detection: ClassVar[bool] = True
    _feature_prefer_version: ClassVar[bool] = True

    def get_columns(
        self, driver: "SyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ColumnMetadata]":
        """Return column metadata for a table or entire Teradata schema."""
        schema_name = self.resolve_schema(schema)
        rows = self._select_table_or_schema_rows(driver, "columns", table, schema)
        if table is not None and rows and any(row.get("data_type") in (None, "", "UNKNOWN") for row in rows):
            try:
                details = driver.select(
                    self.get_query("columns", "qv_by_table"),
                    schema_name=schema_name,
                    table_name=self.resolve_identifier(table),
                )
            except SQLSpecError as error:
                logger.debug("Teradata DBC.ColumnsQV type enrichment unavailable: %s", error)
                details = []
            by_name = {str(row["column_name"]).strip().upper(): row for row in details}
            enriched = []
            for row in rows:
                item = dict(row)
                detail = by_name.get(str(row["column_name"]).strip().upper())
                if detail and row.get("data_type") in (None, "", "UNKNOWN"):
                    item.update(detail)
                    code = str(detail.get("raw_type_code", "")).strip()
                    if code == "UT":
                        item["data_type"] = str(detail.get("column_udt_name") or "").strip() or "UDT"
                    else:
                        item["data_type"] = TERADATA_COLUMN_TYPE_CODES.get(code, "UNKNOWN")
                    item["is_nullable"] = detail.get("is_nullable") in (True, 1, "Y", "YES")
                    if (
                        item["data_type"] in {"VARCHAR", "CHAR"}
                        and detail.get("char_type") == _UNICODE_CHAR_TYPE
                        and isinstance(detail.get("max_length"), int)
                    ):
                        item["max_length"] = detail["max_length"] // _UNICODE_CHAR_TYPE
                enriched.append(item)
            rows = enriched
        return build_column_metadata(rows)

    def get_views(self, driver: "SyncDriverAdapterBase", schema: "str | None" = None) -> MetadataResult:
        """Get Teradata view metadata."""
        schema_name = self.resolve_schema(schema)
        rows = driver.select(self.get_query("views", "by_schema"), schema_name=schema_name, view_name=None)
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for row in rows:
            identity = (str(row.get("schema_name", "")), str(row.get("view_name", "")))
            grouped.setdefault(identity, []).append(row)
        views = []
        for chunks in grouped.values():
            chunks.sort(key=lambda row: int(row.get("line_no", 1)))
            view = dict(chunks[0])
            view["definition"] = "".join(str(row.get("definition") or "") for row in chunks)
            views.append(view)
        return MetadataResult("views", items=tuple(views))

    def _parse_version_row(self, row: "dict[str, Any] | None") -> "TeradataVersionInfo | None":
        return parse_teradata_version(row)

    def _build_columns(self, rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
        return build_column_metadata(rows)

    def _build_indexes(self, rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
        return build_index_metadata(rows)

    def _build_foreign_keys(self, rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
        return build_foreign_key_metadata(rows)
