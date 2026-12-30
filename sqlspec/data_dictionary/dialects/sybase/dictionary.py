"""Shared Sybase ASE data dictionary implementation for sync drivers."""

import logging
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary import (
    ColumnMetadata,
    ForeignKeyMetadata,
    IndexMetadata,
    MetadataResult,
    MetadataSource,
    ObjectIdentity,
    TableMetadata,
    dependency_edges_from_foreign_keys,
    sort_dependencies,
)
from sqlspec.data_dictionary.dialects._enterprise import (
    EnterpriseSyncDataDictionaryBase,
    build_enterprise_column_metadata,
    build_enterprise_foreign_key_metadata,
    build_enterprise_index_metadata,
    merge_definition_rows,
)
from sqlspec.data_dictionary.dialects.sybase.config import (
    SYBASE_METADATA_DOMAINS,
    SYBASE_VERSION_PATTERN,
    SybaseVersionInfo,
    extract_sybase_version_value,
)
from sqlspec.utils.logging import get_logger, log_with_context

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlspec.driver import SyncDriverAdapterBase

__all__ = (
    "SybaseSyncDataDictionary",
    "build_column_metadata",
    "build_foreign_key_metadata",
    "build_index_metadata",
    "parse_sybase_version",
)

logger: Final = get_logger("sqlspec.data_dictionary.dialects.sybase.dictionary")


def parse_sybase_version(row: "dict[str, Any] | None") -> "SybaseVersionInfo | None":
    """Parse the Sybase ASE version banner returned by the version query."""
    version_str = extract_sybase_version_value(row)
    match = SYBASE_VERSION_PATTERN.search(version_str) if version_str else None
    if match is None:
        log_with_context(logger, logging.DEBUG, "data_dictionary.version.unparsed", dialect="sybase", value=version_str)
        return None
    sp_num = int(match.group(3)) if match.group(3) else 0
    sp_label = f"SP{sp_num:02d}" if match.group(3) else None
    return SybaseVersionInfo(int(match.group(1)), int(match.group(2)), sp_num, service_pack=sp_label)


def build_column_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
    """Convert Sybase syscolumns query rows to column metadata."""
    return build_enterprise_column_metadata(rows, use_catalog_flag=True, merge_chunks=True)


def build_index_metadata(rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
    """Group per-column Sybase sysindexes rows into index metadata."""
    return build_enterprise_index_metadata(rows)


def build_foreign_key_metadata(rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
    """Convert Sybase sysreferences query rows to foreign key metadata."""
    return build_enterprise_foreign_key_metadata(rows)


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class SybaseSyncDataDictionary(EnterpriseSyncDataDictionaryBase):
    """Sybase ASE sync data dictionary for metadata reflection."""

    dialect: ClassVar[str] = "sybase"
    _supported_domains: ClassVar[tuple[str, ...]] = SYBASE_METADATA_DOMAINS

    def get_tables(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> list[TableMetadata]:
        """Get base tables sorted by dependency order from a single table catalog query."""
        schema_name = self.resolve_schema(schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")
        rows = cast(
            "list[TableMetadata]",
            driver.select(
                self.get_query("tables", "by_schema"),
                schema_name=schema_name,
                table_name=None,
                schema_type=TableMetadata,
            ),
        )
        table_rows = {
            ObjectIdentity(
                row["table_name"],
                "table",
                schema=row.get("schema_name"),
                dialect="sybase",
                source=MetadataSource.CATALOG,
            ): row
            for row in rows
            if row.get("table_name") and row.get("table_type", "TABLE").upper() != "VIEW"
        }
        if not table_rows:
            return rows
        identities = sorted(table_rows, key=lambda node: (node.schema or "", node.name))
        edges = tuple(
            edge
            for edge in dependency_edges_from_foreign_keys(
                self.get_foreign_keys(driver, schema=schema_name), dialect="sybase"
            )
            if edge.from_object in table_rows and edge.to_object in table_rows
        )
        dependencies: dict[ObjectIdentity, set[ObjectIdentity]] = {node: set() for node in identities}
        for edge in edges:
            dependencies[edge.from_object].add(edge.to_object)
        ordered = sort_dependencies(identities, edges).ordered
        levels: dict[ObjectIdentity, int] = {}
        result: list[TableMetadata] = []
        for node in ordered:
            level = max((levels[parent] + 1 for parent in dependencies[node]), default=0)
            levels[node] = level
            result.append({**table_rows[node], "dependency_level": level, "level": level})
        result.extend(
            {**table_rows[node], "dependency_level": 0, "level": 0} for node in identities if node not in levels
        )
        result.extend(row for row in rows if row.get("table_type", "TABLE").upper() == "VIEW")
        return result

    def get_constraints(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Get Sybase ASE constraint metadata."""
        schema_name = self.resolve_schema(schema)
        table_name = self.resolve_identifier(table) if table is not None else None
        query = self.get_query("constraints", "by_table" if table_name else "by_schema")
        rows = driver.select(query, schema_name=schema_name, table_name=table_name)
        return MetadataResult(
            "constraints",
            items=tuple(
                merge_definition_rows(
                    rows, ("schema_name", "table_name", "constraint_name", "constraint_type"), ("check_clause",)
                )
            ),
        )

    def get_views(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get Sybase ASE view metadata."""
        schema_name = self.resolve_schema(schema)
        rows = driver.select(self.get_query("views", "by_schema"), schema_name=schema_name, view_name=None)
        return MetadataResult(
            "views", items=tuple(merge_definition_rows(rows, ("schema_name", "view_name"), ("definition",)))
        )

    def _parse_version_row(self, row: "dict[str, Any] | None") -> "SybaseVersionInfo | None":
        return parse_sybase_version(row)

    def _build_columns(self, rows: "Iterable[dict[str, Any]]") -> "list[ColumnMetadata]":
        return build_column_metadata(rows)

    def _build_indexes(self, rows: "Iterable[dict[str, Any]]") -> "list[IndexMetadata]":
        return build_index_metadata(rows)

    def _build_foreign_keys(self, rows: "Iterable[dict[str, Any]]") -> "list[ForeignKeyMetadata]":
        return build_foreign_key_metadata(rows)
