"""Shared enterprise bases and cross-family dispatch helpers for dialect data dictionaries."""

from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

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
    get_data_dictionary_loader,
)
from sqlspec.data_dictionary._capabilities import (
    build_catalog_metadata_capability_profile,
    list_dialect_available_features,
    resolve_dialect_feature_flag,
)
from sqlspec.driver import AsyncDataDictionaryBase, SyncDataDictionaryBase

if TYPE_CHECKING:
    from sqlspec.core import SQL
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

__all__ = (
    "EnterpriseAsyncDataDictionaryBase",
    "EnterpriseSyncDataDictionaryBase",
    "build_ddl_result_from_rows",
    "build_enterprise_column_metadata",
    "build_enterprise_foreign_key_metadata",
    "build_enterprise_index_metadata",
    "build_metadata_result",
    "catalog_flag",
    "detect_cached_version_async",
    "detect_cached_version_sync",
    "merge_definition_rows",
    "prepare_scoped_lookup",
    "require_domain_query_text",
    "require_domain_sql",
    "row_value",
    "rows_as_mappings",
)

_DEFINITION_CHUNK_FIELDS: tuple[str, ...] = (
    "_definition_id",
    "_definition_number",
    "_definition_colid2",
    "_definition_colid",
)
_DB2_IDENTITY_TRUE_VALUES: frozenset[str] = frozenset({"1", "TRUE", "T", "YES", "Y", "ALWAYS"})
_CATALOG_TRUE_VALUES: frozenset[str] = frozenset({"YES", "Y", "TRUE", "1"})


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class EnterpriseSyncDataDictionaryBase(SyncDataDictionaryBase):
    """Shared sync data-dictionary base for enterprise catalog dialects."""

    _supported_domains: ClassVar[tuple[str, ...]] = ()
    _log_version_detection: ClassVar[bool] = False
    _feature_prefer_version: ClassVar[bool] = False

    def get_metadata_capabilities(
        self, driver: "SyncDriverAdapterBase", domains: Sequence[str] | None = None
    ) -> MetadataCapabilityProfile:
        """Build the dialect capability profile for this dictionary."""
        _ = driver
        return build_catalog_metadata_capability_profile(
            type(self).dialect, type(self)._supported_domains, type(self).__name__, domains
        )

    def get_version(self, driver: "SyncDriverAdapterBase") -> VersionInfo | None:
        """Detect and cache the database server version on the driver."""
        cached, cached_version = self._get_driver_cached_version(driver)
        if cached:
            return cached_version

        version_info = self._parse_version_row(driver.select_one_or_none(self.get_query("version", "current")))
        if type(self)._log_version_detection:
            if version_info is None:
                self._log_version_unavailable(type(self).dialect, "missing")
            else:
                self._log_version_detected(type(self).dialect, version_info)
        self._cache_driver_version(driver, version_info)
        return version_info

    def get_feature_flag(self, driver: "SyncDriverAdapterBase", feature: str) -> bool:
        """Check whether the connected database supports ``feature``."""
        version_info = self.get_version(driver)
        return resolve_dialect_feature_flag(
            self.get_dialect_config(),
            feature,
            version_info,
            prefer_version_when_available=type(self)._feature_prefer_version,
        )

    def get_optimal_type(self, driver: "SyncDriverAdapterBase", type_category: str) -> str:
        """Return the optimal SQL type for ``type_category``."""
        _ = driver
        return self.get_dialect_config().get_optimal_type(type_category)

    def list_available_features(self) -> list[str]:
        """List static and version-gated feature flags for this dialect."""
        return list_dialect_available_features(self.get_dialect_config())

    def get_tables(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> list[TableMetadata]:
        """Return tables in topological dependency order from a single catalog query."""
        schema_name = self.resolve_schema(schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")
        return cast(
            "list[TableMetadata]",
            driver.select(
                self.get_query("tables", "by_schema"),
                schema_name=schema_name,
                table_name=None,
                schema_type=TableMetadata,
            ),
        )

    def get_columns(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ColumnMetadata]:
        """Return column metadata for a table or entire schema."""
        rows = self._select_table_or_schema_rows(driver, "columns", table, schema)
        return self._build_columns(rows)

    def get_indexes(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[IndexMetadata]:
        """Return index metadata for a table or entire schema."""
        rows = self._select_table_or_schema_rows(driver, "indexes", table, schema)
        return self._build_indexes(rows)

    def get_foreign_keys(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ForeignKeyMetadata]:
        """Return foreign key metadata for a table or entire schema."""
        rows = self._select_table_or_schema_rows(driver, "foreign_keys", table, schema)
        return self._build_foreign_keys(rows)

    def get_constraints(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Return constraint metadata for a table or entire schema."""
        schema_name = self.resolve_schema(schema)
        table_name = self.resolve_identifier(table) if table is not None else None
        query = self.get_query("constraints", "by_table" if table_name else "by_schema")
        rows = driver.select(query, schema_name=schema_name, table_name=table_name)
        return MetadataResult("constraints", items=tuple(rows))

    def get_views(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Return view metadata for a schema."""
        schema_name = self.resolve_schema(schema)
        rows = driver.select(self.get_query("views", "by_schema"), schema_name=schema_name, view_name=None)
        return MetadataResult("views", items=tuple(rows))

    def get_objects(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Return catalog object metadata for a schema."""
        rows = driver.select(
            self.get_query("objects", "by_schema"), schema_name=self.resolve_schema(schema), object_name=None
        )
        return MetadataResult("objects", items=tuple(rows))

    def get_schemas(self, driver: "SyncDriverAdapterBase") -> MetadataResult:
        """Return catalog schema metadata."""
        rows = driver.select(self.get_query("schemas", "by_schema"), schema_name=None)
        return MetadataResult("schemas", items=tuple(rows))

    def _select_table_or_schema_rows(
        self, driver: "SyncDriverAdapterBase", domain: str, table: str | None, schema: str | None
    ) -> list[dict[str, Any]]:
        schema_name, table_name, query_name = prepare_scoped_lookup(self, driver, domain, table, schema)
        return driver.select(self.get_query(domain, query_name), schema_name=schema_name, table_name=table_name)

    def _parse_version_row(self, row: dict[str, Any] | None) -> VersionInfo | None:
        raise NotImplementedError

    def _build_columns(self, rows: Iterable[dict[str, Any]]) -> list[ColumnMetadata]:
        raise NotImplementedError

    def _build_indexes(self, rows: Iterable[dict[str, Any]]) -> list[IndexMetadata]:
        raise NotImplementedError

    def _build_foreign_keys(self, rows: Iterable[dict[str, Any]]) -> list[ForeignKeyMetadata]:
        raise NotImplementedError


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class EnterpriseAsyncDataDictionaryBase(AsyncDataDictionaryBase):
    """Shared async data-dictionary base for enterprise catalog dialects."""

    _supported_domains: ClassVar[tuple[str, ...]] = ()
    _log_version_detection: ClassVar[bool] = False
    _feature_prefer_version: ClassVar[bool] = False

    async def get_metadata_capabilities(
        self, driver: "AsyncDriverAdapterBase", domains: Sequence[str] | None = None
    ) -> MetadataCapabilityProfile:
        """Build the dialect capability profile for this dictionary."""
        _ = driver
        return build_catalog_metadata_capability_profile(
            type(self).dialect, type(self)._supported_domains, type(self).__name__, domains
        )

    async def get_version(self, driver: "AsyncDriverAdapterBase") -> VersionInfo | None:
        """Detect and cache the database server version on the driver."""
        cached, cached_version = self._get_driver_cached_version(driver)
        if cached:
            return cached_version

        version_info = self._parse_version_row(await driver.select_one_or_none(self.get_query("version", "current")))
        if type(self)._log_version_detection:
            if version_info is None:
                self._log_version_unavailable(type(self).dialect, "missing")
            else:
                self._log_version_detected(type(self).dialect, version_info)
        self._cache_driver_version(driver, version_info)
        return version_info

    async def get_feature_flag(self, driver: "AsyncDriverAdapterBase", feature: str) -> bool:
        """Check whether the connected database supports ``feature``."""
        version_info = await self.get_version(driver)
        return resolve_dialect_feature_flag(
            self.get_dialect_config(),
            feature,
            version_info,
            prefer_version_when_available=type(self)._feature_prefer_version,
        )

    async def get_optimal_type(self, driver: "AsyncDriverAdapterBase", type_category: str) -> str:
        """Return the optimal SQL type for ``type_category``."""
        _ = driver
        return self.get_dialect_config().get_optimal_type(type_category)

    def list_available_features(self) -> list[str]:
        """List static and version-gated feature flags for this dialect."""
        return list_dialect_available_features(self.get_dialect_config())

    async def get_tables(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> list[TableMetadata]:
        """Return tables in topological dependency order from a single catalog query."""
        schema_name = self.resolve_schema(schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")
        return cast(
            "list[TableMetadata]",
            await driver.select(
                self.get_query("tables", "by_schema"),
                schema_name=schema_name,
                table_name=None,
                schema_type=TableMetadata,
            ),
        )

    async def get_columns(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ColumnMetadata]:
        """Return column metadata for a table or entire schema."""
        rows = await self._select_table_or_schema_rows(driver, "columns", table, schema)
        return self._build_columns(rows)

    async def get_indexes(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[IndexMetadata]:
        """Return index metadata for a table or entire schema."""
        rows = await self._select_table_or_schema_rows(driver, "indexes", table, schema)
        return self._build_indexes(rows)

    async def get_foreign_keys(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ForeignKeyMetadata]:
        """Return foreign key metadata for a table or entire schema."""
        rows = await self._select_table_or_schema_rows(driver, "foreign_keys", table, schema)
        return self._build_foreign_keys(rows)

    async def get_constraints(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Return constraint metadata for a table or entire schema."""
        schema_name = self.resolve_schema(schema)
        table_name = self.resolve_identifier(table) if table is not None else None
        query = self.get_query("constraints", "by_table" if table_name else "by_schema")
        rows = await driver.select(query, schema_name=schema_name, table_name=table_name)
        return MetadataResult("constraints", items=tuple(rows))

    async def get_views(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Return view metadata for a schema."""
        schema_name = self.resolve_schema(schema)
        rows = await driver.select(self.get_query("views", "by_schema"), schema_name=schema_name, view_name=None)
        return MetadataResult("views", items=tuple(rows))

    async def get_objects(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Return catalog object metadata for a schema."""
        rows = await driver.select(
            self.get_query("objects", "by_schema"), schema_name=self.resolve_schema(schema), object_name=None
        )
        return MetadataResult("objects", items=tuple(rows))

    async def get_schemas(self, driver: "AsyncDriverAdapterBase") -> MetadataResult:
        """Return catalog schema metadata."""
        rows = await driver.select(self.get_query("schemas", "by_schema"), schema_name=None)
        return MetadataResult("schemas", items=tuple(rows))

    async def _select_table_or_schema_rows(
        self, driver: "AsyncDriverAdapterBase", domain: str, table: str | None, schema: str | None
    ) -> list[dict[str, Any]]:
        schema_name, table_name, query_name = prepare_scoped_lookup(self, driver, domain, table, schema)
        return await driver.select(self.get_query(domain, query_name), schema_name=schema_name, table_name=table_name)

    def _parse_version_row(self, row: dict[str, Any] | None) -> VersionInfo | None:
        raise NotImplementedError

    def _build_columns(self, rows: Iterable[dict[str, Any]]) -> list[ColumnMetadata]:
        raise NotImplementedError

    def _build_indexes(self, rows: Iterable[dict[str, Any]]) -> list[IndexMetadata]:
        raise NotImplementedError

    def _build_foreign_keys(self, rows: Iterable[dict[str, Any]]) -> list[ForeignKeyMetadata]:
        raise NotImplementedError


def catalog_flag(value: object) -> bool:
    """Interpret string or scalar catalog boolean flags."""
    if isinstance(value, str):
        return value.strip().upper() in _CATALOG_TRUE_VALUES
    return bool(value)


def merge_definition_rows(
    rows: Iterable[dict[str, Any]], identity_fields: tuple[str, ...], text_fields: tuple[str, ...]
) -> list[dict[str, Any]]:
    """Assemble chunked catalog definition rows without altering whitespace or multiplicity."""
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        key = tuple(row.get(field) for field in identity_fields)
        grouped.setdefault(key, []).append(row)
    result: list[dict[str, Any]] = []
    for chunks in grouped.values():
        ordered = sorted(chunks, key=lambda row: tuple(int(row.get(field) or 0) for field in _DEFINITION_CHUNK_FIELDS))
        merged = {field: value for field, value in ordered[0].items() if field not in _DEFINITION_CHUNK_FIELDS}
        for field in text_fields:
            parts = [str(row[field]) for row in ordered if row.get(field) is not None]
            merged[field] = "".join(parts) if parts else None
        result.append(merged)
    return result


def build_enterprise_column_metadata(
    rows: Iterable[dict[str, Any]],
    *,
    default_data_type: str = "",
    include_extended_fields: bool = True,
    use_catalog_flag: bool = False,
    merge_chunks: bool = False,
) -> list[ColumnMetadata]:
    """Convert enterprise catalog column rows into ``ColumnMetadata`` entries."""
    source_rows = (
        merge_definition_rows(
            rows, ("schema_name", "table_name", "column_name"), ("column_default", "generation_expression")
        )
        if merge_chunks
        else rows
    )
    if not include_extended_fields:
        db2_result: list[ColumnMetadata] = []
        for r in source_rows:
            meta = ColumnMetadata(
                schema_name=str(r.get("schema_name", "")),
                table_name=str(r.get("table_name", "")),
                column_name=str(r.get("column_name", "")),
                data_type=str(r.get("data_type", "")),
                is_nullable=bool(r.get("is_nullable", True)),
                column_default=str(r["column_default"]) if r.get("column_default") is not None else None,
                ordinal_position=int(r.get("ordinal_position", 1)),
                max_length=int(r.get("max_length", 0)) if r.get("max_length") is not None else 0,
                numeric_scale=int(r.get("numeric_scale", 0)) if r.get("numeric_scale") is not None else 0,
                is_primary=bool(r.get("is_primary")),
                is_unique=bool(r.get("is_unique")),
                identity_generation=(
                    str(r["identity_generation"]).strip()
                    if r.get("identity_generation") and str(r["identity_generation"]).strip().upper() != "N"
                    else None
                ),
                is_generated=bool(r.get("is_generated")),
            )
            if (raw_is_identity := r.get("is_identity")) is not None:
                meta["is_identity"] = (
                    raw_is_identity.strip().upper() in _DB2_IDENTITY_TRUE_VALUES
                    if isinstance(raw_is_identity, str)
                    else bool(raw_is_identity)
                )
            if r.get("generation_expression") is not None:
                meta["generation_expression"] = str(r["generation_expression"])
            if r.get("column_comment") is not None:
                meta["column_comment"] = str(r["column_comment"])
            db2_result.append(meta)
        return db2_result

    flag = catalog_flag if use_catalog_flag else bool
    result: list[ColumnMetadata] = []
    for r in source_rows:
        is_identity = flag(r.get("is_identity"))
        data_type = str(r.get("data_type") or default_data_type) if default_data_type else str(r.get("data_type", ""))
        result.append(
            ColumnMetadata(
                schema_name=str(r.get("schema_name", "")),
                table_name=str(r.get("table_name", "")),
                column_name=str(r.get("column_name", "")),
                data_type=data_type,
                is_nullable=catalog_flag(r.get("is_nullable", True))
                if use_catalog_flag
                else r.get("is_nullable") in (True, 1, "YES", "yes"),
                column_default=str(r["column_default"]) if r.get("column_default") is not None else None,
                ordinal_position=int(r.get("ordinal_position", 1)),
                max_length=int(r.get("max_length", 0)) if r.get("max_length") is not None else 0,
                numeric_precision=int(r.get("numeric_precision", 0)) if r.get("numeric_precision") is not None else 0,
                numeric_scale=int(r.get("numeric_scale", 0)) if r.get("numeric_scale") is not None else 0,
                is_primary=flag(r.get("is_primary")),
                is_unique=flag(r.get("is_unique")),
                is_identity=is_identity,
                identity_generation=str(r["identity_generation"])
                if r.get("identity_generation")
                else ("ALWAYS" if is_identity else None),
                is_generated=flag(r.get("is_generated")),
                generation_expression=str(r["generation_expression"])
                if r.get("generation_expression") is not None
                else None,
                is_hidden=flag(r.get("is_hidden")),
            )
        )
    return result


def build_enterprise_index_metadata(
    rows: Iterable[dict[str, Any]], *, include_catalog_name_generated: bool = False
) -> list[IndexMetadata]:
    """Group per-column enterprise index rows into ``IndexMetadata`` entries."""
    indexes_map: dict[tuple[str, str, str], dict[str, Any]] = {}
    for r in rows:
        key = (str(r.get("schema_name", "")), str(r.get("table_name", "")), str(r.get("index_name", "")))
        if key not in indexes_map:
            entry: dict[str, Any] = {
                "schema_name": key[0],
                "table_name": key[1],
                "index_name": key[2],
                "columns": [],
                "is_unique": bool(r.get("is_unique", 0)),
                "is_primary": bool(r.get("is_primary", 0)),
            }
            if include_catalog_name_generated:
                entry["catalog_name_generated"] = bool(r.get("catalog_name_generated", 0))
            indexes_map[key] = entry
        col_name = str(r.get("column_name", ""))
        if col_name:
            indexes_map[key]["columns"].append(col_name)
    return cast("list[IndexMetadata]", list(indexes_map.values()))


def build_enterprise_foreign_key_metadata(
    rows: Iterable[dict[str, Any]], *, nullable_schemas: bool = False
) -> list[ForeignKeyMetadata]:
    """Convert enterprise foreign-key catalog rows into ``ForeignKeyMetadata`` entries."""
    if nullable_schemas:
        return [
            ForeignKeyMetadata(
                table_name=str(r.get("table_name", "")),
                column_name=str(r.get("column_name", "")),
                referenced_table=str(r.get("referenced_table", r.get("referenced_table_name", ""))),
                referenced_column=str(r.get("referenced_column", r.get("referenced_column_name", ""))),
                constraint_name=str(r.get("constraint_name", "")),
                schema=str(r["schema_name"]) if r.get("schema_name") else None,
                referenced_schema=str(r["referenced_schema"]) if r.get("referenced_schema") else None,
            )
            for r in rows
        ]
    return [
        ForeignKeyMetadata(
            schema=str(r.get("schema_name", "")),
            table_name=str(r.get("table_name", "")),
            constraint_name=str(r.get("constraint_name", "")),
            column_name=str(r.get("column_name", "")),
            referenced_schema=str(r.get("referenced_schema", "")),
            referenced_table=str(r.get("referenced_table", "")),
            referenced_column=str(r.get("referenced_column", "")),
        )
        for r in rows
    ]


def prepare_scoped_lookup(
    dictionary: Any,
    driver: Any,
    operation: str,
    table: str | None,
    schema: str | None,
    *,
    schema_name: str | None = None,
    resolve_table: bool = True,
    clear_schema_for_table: bool = False,
) -> tuple[str | None, str | None, str]:
    """Resolve schema/table scope, emit introspect or describe logging, and pick query name."""
    resolved_schema = dictionary.resolve_schema(schema) if schema_name is None else schema_name
    if table is None:
        dictionary._log_schema_introspect(driver, schema_name=resolved_schema, table_name=None, operation=operation)
        return resolved_schema, None, "by_schema"
    table_name = dictionary.resolve_identifier(table) if resolve_table else table
    table_schema = None if (clear_schema_for_table and schema is None) else resolved_schema
    dictionary._log_table_describe(driver, schema_name=table_schema, table_name=table_name, operation=operation)
    return table_schema, table_name, "by_table"


def detect_cached_version_sync(
    dictionary: Any, driver: "SyncDriverAdapterBase", *, key_by_connection: bool = False
) -> VersionInfo | None:
    """Fetch, parse, log, and cache a server version for sync data dictionaries."""
    cached, cached_version = dictionary._get_driver_cached_version(driver, key_by_connection=key_by_connection)
    if cached:
        return cast("VersionInfo | None", cached_version)

    version_value = driver.select_value_or_none(dictionary.get_query("version", "current"))
    if not version_value:
        dictionary._log_version_unavailable(type(dictionary).dialect, "missing")
        dictionary._cache_driver_version(driver, None, key_by_connection=key_by_connection)
        return None

    version_info = dictionary.parse_version_with_pattern(
        dictionary.get_dialect_config().version_pattern, str(version_value)
    )
    if version_info is None:
        dictionary._log_version_unavailable(type(dictionary).dialect, "parse_failed")
        dictionary._cache_driver_version(driver, None, key_by_connection=key_by_connection)
        return None

    dictionary._log_version_detected(type(dictionary).dialect, version_info)
    dictionary._cache_driver_version(driver, version_info, key_by_connection=key_by_connection)
    return cast("VersionInfo", version_info)


async def detect_cached_version_async(
    dictionary: Any, driver: "AsyncDriverAdapterBase", *, key_by_connection: bool = False
) -> VersionInfo | None:
    """Fetch, parse, log, and cache a server version for async data dictionaries."""
    cached, cached_version = dictionary._get_driver_cached_version(driver, key_by_connection=key_by_connection)
    if cached:
        return cast("VersionInfo | None", cached_version)

    version_value = await driver.select_value_or_none(dictionary.get_query("version", "current"))
    if not version_value:
        dictionary._log_version_unavailable(type(dictionary).dialect, "missing")
        dictionary._cache_driver_version(driver, None, key_by_connection=key_by_connection)
        return None

    version_info = dictionary.parse_version_with_pattern(
        dictionary.get_dialect_config().version_pattern, str(version_value)
    )
    if version_info is None:
        dictionary._log_version_unavailable(type(dictionary).dialect, "parse_failed")
        dictionary._cache_driver_version(driver, None, key_by_connection=key_by_connection)
        return None

    dictionary._log_version_detected(type(dictionary).dialect, version_info)
    dictionary._cache_driver_version(driver, version_info, key_by_connection=key_by_connection)
    return cast("VersionInfo", version_info)


def build_metadata_result(
    domain: str, capability: MetadataCapability, rows: list[Any] | tuple[Any, ...] = ()
) -> MetadataResult:
    """Wrap domain query rows and capability warnings into a ``MetadataResult``."""
    return MetadataResult(domain, capability=capability, items=tuple(rows), warnings=capability.warnings)


def row_value(row: object, key: str) -> object | None:
    """Read a field from a mapping row or attribute-bearing row object."""
    if isinstance(row, Mapping):
        return row.get(key)
    return getattr(row, key, None)


def rows_as_mappings(rows: list[Any] | tuple[Any, ...]) -> tuple[Mapping[str, object], ...]:
    """Filter sequence items down to mapping rows."""
    return tuple(cast("Mapping[str, object]", row) for row in rows if isinstance(row, Mapping))


def build_ddl_result_from_rows(
    *,
    dialect: str,
    object_name: str,
    object_type: str,
    schema: str | None,
    rows: list[Any] | tuple[Any, ...],
    source: MetadataSource,
    lossy_on_missing: bool = False,
    warnings: tuple[str, ...] = (),
) -> DDLResult:
    """Build a ``DDLResult`` from catalog ``ddl/by_object`` query rows."""
    row = rows[0] if rows else None
    resolved_schema = row_value(row, "schema_name") if row is not None else schema
    ddl = row_value(row, "ddl") if row is not None else None
    row_warning = row_value(row, "warning") if row is not None else None
    result_warnings = warnings + ((str(row_warning),) if row_warning else ())
    identity = ObjectIdentity(
        name=object_name,
        object_type=object_type,
        schema=str(resolved_schema) if resolved_schema is not None else None,
        dialect=dialect,
        source=source,
    )
    if ddl is None:
        if lossy_on_missing:
            return DDLResult.lossy(identity, ddl=None, source=source, warnings=result_warnings)
        return DDLResult.unsupported(identity, source=source, warnings=result_warnings)
    row_fidelity = row_value(row, "fidelity") if row is not None else None
    default_fidelity = MetadataFidelity.NATIVE if lossy_on_missing else MetadataFidelity.UNSUPPORTED
    return DDLResult(
        identity=identity,
        status=MetadataSupport.SUPPORTED,
        fidelity=str(row_fidelity) if row_fidelity is not None else default_fidelity,
        source=source,
        ddl=str(ddl),
        warnings=result_warnings,
    )


def require_domain_sql(dialect: str, domain: str, query_name: str, *, label: str) -> "SQL":
    """Load a required domain ``SQL`` object or raise ``RuntimeError``."""
    query = get_data_dictionary_loader().get_domain_query(dialect, domain, query_name)
    if query.sql is None:
        msg = f"Missing {label} data-dictionary query: {domain}/{query_name}"
        raise RuntimeError(msg)
    return query.sql


def require_domain_query_text(dialect: str, domain: str, query_name: str, *, label: str) -> str:
    """Load required domain query text or raise ``RuntimeError``."""
    query_text = get_data_dictionary_loader().get_domain_query_text(dialect, domain, query_name)
    if query_text is None:
        msg = f"Missing {label} data-dictionary query: {domain}/{query_name}"
        raise RuntimeError(msg)
    return query_text
