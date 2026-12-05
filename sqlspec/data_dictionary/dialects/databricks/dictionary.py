"""Databricks Unity Catalog data dictionary with SHOW and DESCRIBE fallback."""

from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary import (
    ColumnMetadata,
    DDLResult,
    ForeignKeyMetadata,
    IndexMetadata,
    MetadataCapability,
    MetadataCapabilityProfile,
    MetadataFidelity,
    MetadataResult,
    MetadataSource,
    MetadataSupport,
    ObjectIdentity,
    TableMetadata,
    VersionInfo,
)
from sqlspec.data_dictionary.dialects.databricks.config import (
    DATABRICKS_CONFIG,
    format_databricks_identifier,
    parse_databricks_catalog_scope,
    parse_databricks_constraints,
    parse_databricks_describe_columns,
    parse_databricks_foreign_keys,
    parse_databricks_show_tables,
    quote_databricks_identifier,
)
from sqlspec.driver import SyncDataDictionaryBase
from sqlspec.exceptions import NotFoundError, OperationalError, PermissionDeniedError, SQLParsingError
from sqlspec.utils.text import split_qualified_identifier

__all__ = ("DatabricksSyncDataDictionary",)

_SUPPORTED: Final[frozenset[str]] = frozenset({
    "schemas",
    "objects",
    "tables",
    "columns",
    "constraints",
    "foreign_keys",
    "views",
    "routines",
    "ddl",
})
_UNSUPPORTED_DOMAINS: Final[frozenset[str]] = frozenset({"indexes", "sequences", "privileges", "dependencies"})
_DDL_OBJECT_TYPES: Final[frozenset[str]] = frozenset({
    "table",
    "base table",
    "view",
    "materialized_view",
    "materialized view",
    "streaming_table",
    "streaming table",
})
_FALLBACK_ERROR_MARKERS: Final[tuple[str, ...]] = (
    "system.information_schema",
    "information_schema",
    "table_or_view_not_found",
    "insufficient_permissions",
    "insufficient_privileges",
    "permission_denied",
    "uc_not_enabled",
    "hive_metastore",
)
_TRUTHY_STRINGS: Final[frozenset[str]] = frozenset({"1", "t", "true", "y", "yes"})


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class DatabricksSyncDataDictionary(SyncDataDictionaryBase):
    """Reflect Unity Catalog metadata with SHOW and DESCRIBE fallback for legacy catalogs."""

    dialect: ClassVar[str] = "databricks"
    _SUPPORTED: Final[frozenset[str]] = _SUPPORTED

    def get_metadata_capabilities(self, driver: Any, domains: Sequence[str] | None = None) -> MetadataCapabilityProfile:
        """Report supported Unity Catalog domains and unsupported catalog features."""
        _ = driver
        requested = tuple(domains) if domains is not None else tuple(sorted(self._SUPPORTED | _UNSUPPORTED_DOMAINS))
        return MetadataCapabilityProfile(
            self.dialect, adapter=type(self).__name__, capabilities=tuple(_capability(domain) for domain in requested)
        )

    def get_version(self, driver: Any) -> VersionInfo | None:
        """Read and cache the Databricks Runtime version for the driver."""
        key = id(driver)
        if key in self._version_fetch_attempted:
            return self._version_cache.get(key)
        value = driver.select_value_or_none(self.get_query("version", "current"))
        version = self.parse_version_with_pattern(DATABRICKS_CONFIG.version_pattern, str(value)) if value else None
        self.cache_version(key, version)
        return version

    def get_feature_flag(self, driver: Any, feature: str) -> bool:
        """Resolve static Databricks feature flags locally and probe versions only when gated."""
        static_flag = DATABRICKS_CONFIG.get_feature_flag(feature)
        if static_flag is not None:
            return static_flag
        if DATABRICKS_CONFIG.get_feature_version(feature) is None:
            return False
        return self.resolve_feature_flag(feature, self.get_version(driver))

    def get_optimal_type(self, driver: Any, type_category: str) -> str:
        """Choose the Databricks SQL type for a logical type category."""
        _ = driver
        return DATABRICKS_CONFIG.get_optimal_type(type_category)

    def list_available_features(self) -> list[str]:
        """List advertised Databricks feature flag names."""
        return list(DATABRICKS_CONFIG.feature_flags)

    def get_schemas(self, driver: Any, *, catalog: str | None = None) -> MetadataResult:
        """List schemas in a catalog with SHOW SCHEMAS fallback."""
        self._log_schema_introspect(driver, schema_name=None, table_name=None, operation="schemas")
        if _is_hive_metastore(catalog):
            hive_rows = _parse_show_schemas(driver.select(_format_show_schemas_sql(catalog)), catalog_name=catalog)
            return MetadataResult("schemas", capability=_capability("schemas"), items=tuple(hive_rows))
        should_fallback = False
        rows: list[Any] = []
        try:
            rows = driver.select(self.get_query("schemas", "list"), catalog_name=catalog)
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            rows = _parse_show_schemas(driver.select(_format_show_schemas_sql(catalog)), catalog_name=catalog)
        return MetadataResult("schemas", capability=_capability("schemas"), items=tuple(rows))

    def get_objects(self, driver: Any, schema: str | None = None) -> MetadataResult:
        """List Unity Catalog objects in a schema with SHOW TABLES fallback."""
        catalog_name, schema_name, _ = self._catalog_scope(driver, schema, None, operation="objects")
        if _is_hive_metastore(catalog_name):
            items = self._show_objects(driver, catalog_name=catalog_name, schema_name=schema_name)
            return MetadataResult("objects", capability=_capability("objects"), items=tuple(items))
        should_fallback = False
        rows: list[Any] = []
        try:
            rows = driver.select(
                self.get_query("objects", "by_schema"), catalog_name=catalog_name, schema_name=schema_name
            )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            rows = self._show_objects(driver, catalog_name=catalog_name, schema_name=schema_name)
        return MetadataResult("objects", capability=_capability("objects"), items=tuple(rows))

    def get_tables(self, driver: Any, schema: str | None = None) -> list[TableMetadata]:
        """List tables from system.information_schema with SHOW TABLES fallback."""
        catalog_name, schema_name, _ = self._catalog_scope(driver, schema, None, operation="tables")
        if _is_hive_metastore(catalog_name):
            return self._show_tables(driver, catalog_name=catalog_name, schema_name=schema_name)
        should_fallback = False
        tables: list[TableMetadata] = []
        try:
            tables = cast(
                "list[TableMetadata]",
                driver.select(
                    self.get_query("tables", "by_schema"),
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                    schema_type=TableMetadata,
                ),
            )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            return self._show_tables(driver, catalog_name=catalog_name, schema_name=schema_name)
        return tables

    def get_columns(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[ColumnMetadata]:
        """List columns from system.information_schema with DESCRIBE TABLE fallback."""
        catalog_name, schema_name, table_name = self._catalog_scope(driver, schema, table, operation="columns")
        if _is_hive_metastore(catalog_name):
            return self._describe_columns(
                driver, catalog_name=catalog_name, schema_name=schema_name, table_name=table_name
            )
        should_fallback = False
        columns: list[ColumnMetadata] = []
        try:
            if table_name is not None:
                columns = cast(
                    "list[ColumnMetadata]",
                    driver.select(
                        self.get_query("columns", "by_table"),
                        catalog_name=catalog_name,
                        schema_name=schema_name,
                        table_name=table_name,
                        schema_type=ColumnMetadata,
                    ),
                )
            else:
                columns = cast(
                    "list[ColumnMetadata]",
                    driver.select(
                        self.get_query("columns", "by_schema"),
                        catalog_name=catalog_name,
                        schema_name=schema_name,
                        schema_type=ColumnMetadata,
                    ),
                )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            return self._describe_columns(
                driver, catalog_name=catalog_name, schema_name=schema_name, table_name=table_name
            )
        return columns

    def get_indexes(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[IndexMetadata]:
        """Return no secondary indexes for Delta Lake tables."""
        _ = driver, table, schema
        return []

    def get_foreign_keys(
        self, driver: Any, table: str | None = None, schema: str | None = None
    ) -> list[ForeignKeyMetadata]:
        """List Unity Catalog foreign key metadata, returning empty for legacy catalogs."""
        catalog_name, schema_name, table_name = self._catalog_scope(driver, schema, table, operation="foreign_keys")
        if _is_hive_metastore(catalog_name):
            return []
        try:
            if table_name is not None:
                rows = driver.select(
                    self.get_query("foreign_keys", "by_table"),
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                    table_name=table_name,
                )
            else:
                rows = driver.select(
                    self.get_query("foreign_keys", "by_schema"), catalog_name=catalog_name, schema_name=schema_name
                )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            return []
        return parse_databricks_foreign_keys(rows)

    def get_constraints(self, driver: Any, table: str | None = None, schema: str | None = None) -> MetadataResult:
        """List grouped Unity Catalog constraints, returning empty for legacy catalogs."""
        catalog_name, schema_name, table_name = self._catalog_scope(driver, schema, table, operation="constraints")
        if _is_hive_metastore(catalog_name):
            return MetadataResult("constraints", capability=_capability("constraints"), items=())
        try:
            if table_name is not None:
                rows = driver.select(
                    self.get_query("constraints", "by_table"),
                    catalog_name=catalog_name,
                    schema_name=schema_name,
                    table_name=table_name,
                )
            else:
                rows = driver.select(
                    self.get_query("constraints", "by_schema"), catalog_name=catalog_name, schema_name=schema_name
                )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            return MetadataResult("constraints", capability=_capability("constraints"), items=())
        return MetadataResult(
            "constraints", capability=_capability("constraints"), items=tuple(parse_databricks_constraints(rows))
        )

    def get_views(self, driver: Any, schema: str | None = None) -> MetadataResult:
        """List Unity Catalog view definitions in a schema with SHOW VIEWS fallback."""
        catalog_name, schema_name, _ = self._catalog_scope(driver, schema, None, operation="views")
        if _is_hive_metastore(catalog_name):
            items = self._show_views(driver, catalog_name=catalog_name, schema_name=schema_name)
            return MetadataResult("views", capability=_capability("views"), items=tuple(items))
        should_fallback = False
        rows: list[Any] = []
        try:
            rows = driver.select(
                self.get_query("views", "by_schema"), catalog_name=catalog_name, schema_name=schema_name
            )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            rows = self._show_views(driver, catalog_name=catalog_name, schema_name=schema_name)
        return MetadataResult("views", capability=_capability("views"), items=tuple(rows))

    def get_routines(self, driver: Any, schema: str | None = None) -> MetadataResult:
        """List Unity Catalog routines in a schema, returning empty on legacy or restricted catalogs."""
        catalog_name, schema_name, _ = self._catalog_scope(driver, schema, None, operation="routines")
        if _is_hive_metastore(catalog_name):
            return MetadataResult("routines", capability=_capability("routines"), items=())
        should_fallback = False
        rows: list[Any] = []
        try:
            rows = driver.select(
                self.get_query("routines", "by_schema"), catalog_name=catalog_name, schema_name=schema_name
            )
        except Exception as exc:
            if not _should_fallback_to_show(exc):
                raise
            should_fallback = True
        if should_fallback:
            return MetadataResult("routines", capability=_capability("routines"), items=())
        return MetadataResult("routines", capability=_capability("routines"), items=tuple(rows))

    def resolve_ddl_object_name(self, driver: Any, object_name: str, schema: str | None) -> tuple[str, str | None]:
        """Resolve 1-, 2-, and 3-part Databricks identifiers into exact table and schema qualifiers."""
        _ = driver
        catalog_name, schema_name, table_name = parse_databricks_catalog_scope(schema, object_name)
        resolved_name = table_name if table_name is not None else object_name
        if catalog_name is not None and schema_name is not None:
            return (
                resolved_name,
                f"{quote_databricks_identifier(catalog_name)}.{quote_databricks_identifier(schema_name)}",
            )
        if schema_name is not None:
            return resolved_name, schema_name
        return resolved_name, self.resolve_schema(None)

    def exact_catalog_identifier(self, driver: Any, name: str) -> str:
        """Return ``name`` formatted so Databricks metadata getters preserve exact casing and scope."""
        _ = driver
        if _is_multi_part_backtick_identifier(name):
            return name
        if name == name.lower() and "." not in name and "`" not in name:
            return name
        return quote_databricks_identifier(name)

    def _catalog_scope(
        self, driver: Any, schema: str | None, table: str | None, *, operation: str
    ) -> tuple[str | None, str | None, str | None]:
        catalog_name, schema_name, table_name = parse_databricks_catalog_scope(schema, table)
        if catalog_name is None or schema_name is None:
            session = driver.select_one_or_none(self.get_query("schemas", "current"))
            if isinstance(session, Mapping):
                normalized = {str(key).lower(): value for key, value in session.items()}
                if catalog_name is None and normalized.get("catalog_name") is not None:
                    catalog_name = str(normalized["catalog_name"])
                if schema_name is None and normalized.get("schema_name") is not None:
                    schema_name = str(normalized["schema_name"])
        self._log_catalog_read(driver, schema_name, table_name, operation)
        return catalog_name, schema_name, table_name

    def _log_catalog_read(self, driver: Any, schema_name: str | None, table_name: str | None, operation: str) -> None:
        if table_name is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation=operation)
        else:
            self._log_table_describe(driver, schema_name=schema_name, table_name=table_name, operation=operation)

    def _show_tables(self, driver: Any, *, catalog_name: str | None, schema_name: str | None) -> list[TableMetadata]:
        rows = driver.select(_format_show_tables_sql(catalog_name, schema_name))
        return parse_databricks_show_tables(rows, catalog_name=catalog_name, schema_name=schema_name)

    def _show_objects(self, driver: Any, *, catalog_name: str | None, schema_name: str | None) -> list[dict[str, Any]]:
        tables = self._show_tables(driver, catalog_name=catalog_name, schema_name=schema_name)
        return [
            {
                "catalog_name": entry.get("table_catalog", catalog_name),
                "schema_name": entry.get("schema_name", schema_name),
                "object_name": entry.get("table_name", ""),
                "object_type": entry.get("table_type", "TABLE"),
                "owner_name": None,
                "comment": None,
            }
            for entry in tables
        ]

    def _show_views(self, driver: Any, *, catalog_name: str | None, schema_name: str | None) -> list[dict[str, Any]]:
        rows = driver.select(_format_show_views_sql(catalog_name, schema_name))
        return _parse_show_views(rows, catalog_name=catalog_name, schema_name=schema_name)

    def _describe_columns(
        self, driver: Any, *, catalog_name: str | None, schema_name: str | None, table_name: str | None
    ) -> list[ColumnMetadata]:
        if table_name is not None:
            qualified = _format_qualified_table(catalog_name, schema_name, table_name)
            rows = driver.select(f"DESCRIBE TABLE {qualified}")
            return parse_databricks_describe_columns(
                rows, catalog_name=catalog_name, schema_name=schema_name, table_name=table_name
            )
        lookup_schema = _format_schema_scope(catalog_name, schema_name)
        discovered_tables = self.get_tables(driver, schema=lookup_schema)
        columns: list[ColumnMetadata] = []
        for entry in discovered_tables:
            entry_table = str(entry.get("table_name") or "").strip()
            if not entry_table:
                continue
            raw_catalog = entry.get("table_catalog")
            entry_catalog = str(raw_catalog) if raw_catalog is not None else catalog_name
            raw_schema = entry.get("schema_name") or entry.get("table_schema")
            entry_schema = str(raw_schema) if raw_schema is not None else schema_name
            qualified = _format_qualified_table(entry_catalog, entry_schema, entry_table)
            rows = driver.select(f"DESCRIBE TABLE {qualified}")
            columns.extend(
                parse_databricks_describe_columns(
                    rows, catalog_name=entry_catalog, schema_name=entry_schema, table_name=entry_table
                )
            )
        return columns

    def _get_native_object_ddl(
        self,
        driver: Any,
        object_name: str,
        *,
        schema: str | None,
        object_type: str,
        include_dependencies: bool,
        redact: bool,
    ) -> DDLResult | None:
        _ = include_dependencies, redact
        if object_type.lower() not in _DDL_OBJECT_TYPES:
            return None
        if schema is not None:
            prefix = schema if _is_multi_part_backtick_identifier(schema) else quote_databricks_identifier(schema)
            target = f"{prefix}.{quote_databricks_identifier(object_name)}"
        else:
            target = quote_databricks_identifier(object_name)
        qualified = format_databricks_identifier(target)
        rows = driver.select(f"SHOW CREATE TABLE {qualified}")
        ddl = _extract_show_create_table_ddl(rows)
        identity = ObjectIdentity(object_name, object_type, schema=schema, dialect=self.dialect)
        if not ddl:
            return DDLResult(
                identity, MetadataSupport.UNSUPPORTED, warnings=("SHOW CREATE TABLE returned no definition",)
            )
        return DDLResult(
            identity,
            MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.NATIVE,
            source=MetadataSource.CATALOG,
            ddl=ddl,
        )


def _capability(domain: str) -> MetadataCapability:
    if domain in _SUPPORTED:
        return MetadataCapability(
            domain=domain,
            support=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.NATIVE,
            source=MetadataSource.CATALOG,
        )
    return MetadataCapability.unsupported(domain)


def _is_hive_metastore(catalog_name: str | None) -> bool:
    return catalog_name is not None and catalog_name.strip().lower() == "hive_metastore"


def _should_fallback_to_show(exc: Exception) -> bool:
    if isinstance(exc, (PermissionDeniedError, NotFoundError)):
        return True
    if isinstance(exc, (SQLParsingError, OperationalError)):
        message = str(exc).lower()
        return any(marker in message for marker in _FALLBACK_ERROR_MARKERS)
    return False


def _is_multi_part_backtick_identifier(name: str) -> bool:
    if not (name.startswith("`") and name.endswith("`")):
        return False
    return len(split_qualified_identifier(name, quote_chars="`", allow_bracket_quotes=False)) > 1


def _format_show_schemas_sql(catalog_name: str | None) -> str:
    if catalog_name is not None:
        return f"SHOW SCHEMAS IN {quote_databricks_identifier(catalog_name)}"
    return "SHOW SCHEMAS"


def _format_show_tables_sql(catalog_name: str | None, schema_name: str | None) -> str:
    if catalog_name is not None and schema_name is not None:
        return f"SHOW TABLES IN {quote_databricks_identifier(catalog_name)}.{quote_databricks_identifier(schema_name)}"
    if schema_name is not None:
        return f"SHOW TABLES IN {quote_databricks_identifier(schema_name)}"
    return "SHOW TABLES"


def _format_show_views_sql(catalog_name: str | None, schema_name: str | None) -> str:
    if catalog_name is not None and schema_name is not None:
        return f"SHOW VIEWS IN {quote_databricks_identifier(catalog_name)}.{quote_databricks_identifier(schema_name)}"
    if schema_name is not None:
        return f"SHOW VIEWS IN {quote_databricks_identifier(schema_name)}"
    return "SHOW VIEWS"


def _format_schema_scope(catalog_name: str | None, schema_name: str | None) -> str | None:
    if catalog_name is not None and schema_name is not None:
        return f"{quote_databricks_identifier(catalog_name)}.{quote_databricks_identifier(schema_name)}"
    if schema_name is not None:
        return quote_databricks_identifier(schema_name)
    return None


def _format_qualified_table(catalog_name: str | None, schema_name: str | None, table_name: str) -> str:
    parts = [part for part in (catalog_name, schema_name, table_name) if part is not None]
    return ".".join(quote_databricks_identifier(part) for part in parts)


def _parse_show_schemas(rows: Sequence[Mapping[str, Any]], *, catalog_name: str | None) -> list[dict[str, Any]]:
    schemas: list[dict[str, Any]] = []
    for source in rows:
        row = {str(key).lower(): value for key, value in source.items()}
        raw_schema = row.get("schema_name")
        if raw_schema is None:
            raw_schema = row.get("databasename")
        if raw_schema is None:
            raw_schema = row.get("namespace")
        if raw_schema is None and row:
            raw_schema = next(iter(row.values()))
        schema_name = str(raw_schema).strip() if raw_schema is not None else ""
        if not schema_name or schema_name.lower() == "information_schema":
            continue
        schemas.append({
            "catalog_name": catalog_name,
            "schema_name": schema_name,
            "owner_name": row.get("owner_name"),
            "comment": row.get("comment"),
        })
    return schemas


def _parse_show_views(
    rows: Sequence[Mapping[str, Any]], *, catalog_name: str | None, schema_name: str | None
) -> list[dict[str, Any]]:
    views: list[dict[str, Any]] = []
    for source in rows:
        row = {str(key).lower(): value for key, value in source.items()}
        raw_temp = row.get("istemporary")
        if raw_temp is None:
            raw_temp = row.get("is_temporary")
        if _is_truthy(raw_temp):
            continue
        raw_name = row.get("viewname")
        if raw_name is None:
            raw_name = row.get("view_name")
        if raw_name is None:
            raw_name = row.get("tablename")
        view_name = str(raw_name).strip() if raw_name is not None else ""
        if not view_name:
            continue
        raw_ns = row.get("namespace")
        if raw_ns is None:
            raw_ns = row.get("database")
        resolved_schema = str(raw_ns).strip() if raw_ns is not None and str(raw_ns).strip() else schema_name
        views.append({
            "catalog_name": catalog_name,
            "schema_name": resolved_schema,
            "view_name": view_name,
            "view_definition": None,
            "definition": None,
            "check_option": "NONE",
            "is_updatable": "NO",
        })
    return views


def _is_truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in _TRUTHY_STRINGS


def _extract_show_create_table_ddl(rows: Sequence[Any]) -> str | None:
    if not rows:
        return None
    first = rows[0]
    if isinstance(first, Mapping):
        normalized = {str(key).lower(): value for key, value in first.items()}
        value = normalized.get("createtab_stmt")
        if value is None and normalized:
            value = next(iter(normalized.values()))
    elif isinstance(first, (list, tuple)):
        value = first[0] if first else None
    else:
        value = first
    text = str(value).strip() if value is not None else ""
    return text or None
