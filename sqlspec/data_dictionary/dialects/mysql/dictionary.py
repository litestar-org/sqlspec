"""Shared MySQL-family data dictionary implementations for sync and async drivers."""

from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary import (
    ColumnMetadata,
    DDLResult,
    ForeignKeyMetadata,
    IndexMetadata,
    MetadataCapabilityProfile,
    MetadataResult,
    MetadataSource,
    MetadataSupport,
    ObjectIdentity,
    SystemMetadataResult,
    TableMetadata,
    VersionInfo,
    ensure_system_metadata_request,
    get_data_dictionary_loader,
    system_metadata_gated_result,
)
from sqlspec.data_dictionary.dialects.mysql.config import (
    MYSQL_SHOW_CREATE_OBJECT_TYPES,
    MySQLEngineVersion,
    build_mysql_metadata_capability_profile,
    build_mysql_show_create_statement,
    build_mysql_system_metadata_capability,
    format_mysql_identifier,
    make_mysql_ddl_result,
    mysql_system_metadata_query_name,
    parse_mysql_engine_version,
    resolve_mysql_json_type,
)
from sqlspec.driver import AsyncDataDictionaryBase, SyncDataDictionaryBase
from sqlspec.exceptions import SQLSpecError

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.data_dictionary import SystemMetadataRequest
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

__all__ = ("MySQLAsyncDataDictionary", "MySQLSyncDataDictionary")

_MAX_ENGINE_VERSION_CACHE_SIZE: Final = 256


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class MySQLAsyncDataDictionary(AsyncDataDictionaryBase):
    """MySQL-specific async data dictionary base."""

    dialect: ClassVar[str] = "mysql"

    def __init__(self) -> None:
        super().__init__()
        self._engine_version_cache: dict[int, MySQLEngineVersion | None] = {}

    async def get_version(self, driver: "AsyncDriverAdapterBase") -> "VersionInfo | None":
        """Get MySQL database version information."""
        cache_key = id(driver)
        if cache_key in self._version_fetch_attempted:
            return self._version_cache.get(cache_key)

        engine_version = await self._get_engine_version(driver)
        if engine_version is None:
            self._log_version_unavailable(type(self).dialect, "missing")
            self.cache_version(cache_key, None)
            return None

        self._log_version_detected(type(self).dialect, engine_version.version)
        self.cache_version(cache_key, engine_version.version)
        return engine_version.version

    async def get_feature_flag(self, driver: "AsyncDriverAdapterBase", feature: str) -> bool:
        """Check if MySQL database supports a specific feature."""
        version_info = await self.get_version(driver)
        return self.resolve_feature_flag(feature, version_info)

    async def get_metadata_capabilities(
        self, driver: "AsyncDriverAdapterBase", domains: "Sequence[str] | None" = None
    ) -> "MetadataCapabilityProfile":
        """Get data-dictionary capability profile."""
        dialect = await self._get_metadata_dialect(driver)
        requested_domains = None if domains is None else tuple(domains)
        return build_mysql_metadata_capability_profile(dialect, type(self).__name__, requested_domains)

    async def get_schemas(self, driver: "AsyncDriverAdapterBase") -> "MetadataResult":
        """Get schema metadata from INFORMATION_SCHEMA."""
        dialect = await self._get_metadata_dialect(driver)
        return await self._select_domain_result(driver, dialect, "schemas", "list", schema_name=None)

    async def get_objects(self, driver: "AsyncDriverAdapterBase", schema: "str | None" = None) -> "MetadataResult":
        """Get object metadata from INFORMATION_SCHEMA."""
        dialect = await self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return await self._select_domain_result(driver, dialect, "objects", "by_schema", schema_name=schema_name)

    async def get_table_details(
        self, driver: "AsyncDriverAdapterBase", table: str, schema: "str | None" = None
    ) -> "MetadataResult":
        """Get rich table metadata from INFORMATION_SCHEMA."""
        dialect = await self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        table_name = self.resolve_identifier(table)
        return await self._select_domain_result(
            driver, dialect, "tables", "by_schema", schema_name=schema_name, table_name=table_name
        )

    async def get_constraints(
        self, driver: "AsyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult":
        """Get constraint metadata from INFORMATION_SCHEMA."""
        dialect = await self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        table_name = self.resolve_identifier(table) if table is not None else None
        return await self._select_domain_result(
            driver, dialect, "constraints", "by_schema", schema_name=schema_name, table_name=table_name
        )

    async def get_views(self, driver: "AsyncDriverAdapterBase", schema: "str | None" = None) -> "MetadataResult":
        """Get view metadata from INFORMATION_SCHEMA."""
        dialect = await self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return await self._select_domain_result(driver, dialect, "views", "by_schema", schema_name=schema_name)

    async def get_routines(self, driver: "AsyncDriverAdapterBase", schema: "str | None" = None) -> "MetadataResult":
        """Get routine metadata from INFORMATION_SCHEMA."""
        dialect = await self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return await self._select_domain_result(driver, dialect, "routines", "by_schema", schema_name=schema_name)

    async def get_privileges(
        self, driver: "AsyncDriverAdapterBase", object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult":
        """Get privilege metadata from INFORMATION_SCHEMA."""
        dialect = await self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return await self._select_domain_result(
            driver, dialect, "privileges", "by_schema", schema_name=schema_name, object_name=object_name
        )

    async def get_system_metadata(
        self, driver: "AsyncDriverAdapterBase", request: "SystemMetadataRequest | str | None" = None, **kwargs: Any
    ) -> "SystemMetadataResult":
        """Get opt-in system metadata from performance_schema or sys."""
        metadata_request = ensure_system_metadata_request(request, **kwargs)
        dialect = await self._get_metadata_dialect(driver)
        capability = build_mysql_system_metadata_capability(metadata_request.domain)
        gate_result = system_metadata_gated_result(metadata_request, capability)
        if gate_result.capability.support != MetadataSupport.SUPPORTED:
            return gate_result
        query_name = mysql_system_metadata_query_name(metadata_request.domain)
        if query_name is None:
            return gate_result
        query = get_data_dictionary_loader().get_domain_query(dialect, "system", query_name)
        if not query.is_supported or query.sql is None:
            return gate_result
        if query_name == "sys_schema_table_statistics":
            rows = await driver.select(query.sql, schema_name=metadata_request.schema)
        else:
            rows = await driver.select(query.sql)
        return SystemMetadataResult.from_rows(
            metadata_request,
            capability,
            rows=tuple(cast("dict[str, object]", row) for row in rows),
            source=capability.source,
        )

    async def get_optimal_type(self, driver: "AsyncDriverAdapterBase", type_category: str) -> str:
        """Get optimal MySQL type for a category."""
        config = self.get_dialect_config()
        version_info = await self.get_version(driver)

        if type_category == "json":
            return resolve_mysql_json_type(version_info, config=config)

        return config.get_optimal_type(type_category)

    async def get_tables(self, driver: "AsyncDriverAdapterBase", schema: "str | None" = None) -> "list[TableMetadata]":
        """Get tables sorted by topological dependency order using the MySQL catalog."""
        schema_name = self._resolve_metadata_schema(schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")
        return await driver.select(
            self.get_query("tables", "by_schema"), schema_name=schema_name, table_name=None, schema_type=TableMetadata
        )

    async def get_columns(
        self, driver: "AsyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ColumnMetadata]":
        """Get column information for a table or schema."""
        schema_name = self._resolve_metadata_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="columns")
            return await driver.select(
                self.get_query("columns", "by_schema"), schema_name=schema_name, schema_type=ColumnMetadata
            )

        self._log_table_describe(driver, schema_name=schema_name, table_name=table, operation="columns")
        return await driver.select(
            self.get_query("columns", "by_table"), table_name=table, schema_name=schema_name, schema_type=ColumnMetadata
        )

    async def get_indexes(
        self, driver: "AsyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[IndexMetadata]":
        """Get index metadata for a table or schema."""
        engine_version = await self._get_engine_version(driver)
        dialect = engine_version.engine_family if engine_version is not None else type(self).dialect
        schema_name = self._resolve_metadata_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="indexes")
            query_name = (
                "by_schema_legacy"
                if (
                    engine_version is not None
                    and (
                        (dialect == "mysql" and engine_version.version < VersionInfo(8, 0, 13))
                        or (dialect == "mariadb" and engine_version.version < VersionInfo(10, 6, 0))
                    )
                )
                else "by_schema"
            )
            query = get_data_dictionary_loader().get_domain_query(dialect, "indexes", query_name)
            return await driver.select(
                query.sql if query.sql is not None else self.get_query("indexes", query_name),
                schema_name=schema_name,
                table_name=None,
                schema_type=IndexMetadata,
            )

        table_dialect = (
            "mariadb"
            if dialect == "mariadb"
            or (engine_version is not None and dialect == "mysql" and engine_version.version < VersionInfo(8, 0, 13))
            else dialect
        )
        self._log_table_describe(driver, schema_name=schema_name, table_name=table, operation="indexes")
        query = get_data_dictionary_loader().get_domain_query(table_dialect, "indexes", "by_table")
        return await driver.select(
            query.sql if query.sql is not None else self.get_query("indexes", "by_table"),
            table_name=table,
            schema_name=schema_name,
            schema_type=IndexMetadata,
        )

    async def get_foreign_keys(
        self, driver: "AsyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ForeignKeyMetadata]":
        """Get foreign key metadata."""
        schema_name = self._resolve_metadata_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="foreign_keys")
            return await driver.select(
                self.get_query("foreign_keys", "by_schema"), schema_name=schema_name, schema_type=ForeignKeyMetadata
            )

        self._log_table_describe(driver, schema_name=schema_name, table_name=table, operation="foreign_keys")
        return await driver.select(
            self.get_query("foreign_keys", "by_table"),
            table_name=table,
            schema_name=schema_name,
            schema_type=ForeignKeyMetadata,
        )

    async def _get_native_object_ddl(
        self,
        driver: "AsyncDriverAdapterBase",
        object_name: str,
        *,
        schema: "str | None",
        object_type: str,
        include_dependencies: bool,
        redact: bool,
    ) -> "DDLResult | None":
        """Return native SHOW CREATE output and replay-sensitive context for an object."""
        _ = include_dependencies, redact
        if object_type.strip().upper() not in MYSQL_SHOW_CREATE_OBJECT_TYPES:
            return None
        try:
            row_ctx = await driver.select_one(
                "SELECT VERSION() AS raw_version, @@sql_mode AS sql_mode, @@sql_quote_show_create AS sql_quote_show_create",
                schema_type=dict,
            )
            raw_version = row_ctx.get("raw_version")
            sql_mode = row_ctx.get("sql_mode")
            sql_quote_show_create = row_ctx.get("sql_quote_show_create")
        except Exception:
            raw_version = await driver.select_value_or_none(self.get_query_text("version", "current"))
            sql_mode = await driver.select_value_or_none("SELECT @@sql_mode")
            sql_quote_show_create = await driver.select_value_or_none("SELECT @@sql_quote_show_create")
        statement = build_mysql_show_create_statement(object_name, schema, object_type)
        try:
            row = await driver.select_one(statement, schema_type=dict)
        except SQLSpecError:
            parsed_version = parse_mysql_engine_version(str(raw_version) if raw_version is not None else "")
            engine_family = parsed_version.engine_family if parsed_version is not None else type(self).dialect
            identity = ObjectIdentity(
                name=object_name,
                object_type=object_type.lower(),
                schema=schema,
                dialect=engine_family,
                quoted_name=format_mysql_identifier(f"{schema}.{object_name}" if schema else object_name),
                source=MetadataSource.NATIVE_API,
            )
            return DDLResult.unsupported(
                identity,
                source=MetadataSource.NATIVE_API,
                warnings=(f"No SHOW CREATE {object_type.upper()} output available for {object_name}",),
            )
        return make_mysql_ddl_result(
            object_name,
            schema,
            object_type,
            row,
            str(raw_version) if raw_version is not None else None,
            str(sql_mode) if sql_mode is not None else None,
            str(sql_quote_show_create) if sql_quote_show_create is not None else None,
            default_dialect=type(self).dialect,
        )

    def _resolve_metadata_schema(self, schema: "str | None") -> "str | None":
        schema_name = self.resolve_schema(schema)
        return schema_name or None

    async def _get_engine_version(self, driver: "AsyncDriverAdapterBase") -> "MySQLEngineVersion | None":
        cache_key = id(driver)
        if cache_key in self._engine_version_cache:
            return self._engine_version_cache[cache_key]
        if len(self._engine_version_cache) >= _MAX_ENGINE_VERSION_CACHE_SIZE:
            self._engine_version_cache.pop(next(iter(self._engine_version_cache)))
        try:
            version_value = await driver.select_value_or_none(self.get_query_text("version", "current"))
        except Exception:
            self._engine_version_cache[cache_key] = None
            return None
        if not version_value:
            self._engine_version_cache[cache_key] = None
            return None
        engine_version = parse_mysql_engine_version(str(version_value))
        self._engine_version_cache[cache_key] = engine_version
        return engine_version

    async def _get_metadata_dialect(self, driver: "AsyncDriverAdapterBase") -> str:
        engine_version = await self._get_engine_version(driver)
        return engine_version.engine_family if engine_version is not None else type(self).dialect

    async def _select_domain_result(
        self,
        driver: "AsyncDriverAdapterBase",
        dialect: str,
        domain: str,
        query_name: str,
        *,
        schema_name: "str | None",
        table_name: "str | None" = None,
        object_name: "str | None" = None,
    ) -> "MetadataResult":
        query = get_data_dictionary_loader().get_domain_query(dialect, domain, query_name)
        if not query.is_supported or query.sql is None:
            return MetadataResult.unsupported(domain)
        capability = build_mysql_metadata_capability_profile(dialect, type(self).__name__).get(domain)
        params: dict[str, Any] = {"schema_name": schema_name}
        if table_name is not None or domain in {"tables", "constraints"}:
            params["table_name"] = table_name
        if domain == "privileges":
            params["object_name"] = object_name
        rows = await driver.select(query.sql, **params)
        return MetadataResult(domain, capability=capability, items=tuple(rows))


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class MySQLSyncDataDictionary(SyncDataDictionaryBase):
    """MySQL-specific sync data dictionary base."""

    dialect: ClassVar[str] = "mysql"

    def __init__(self) -> None:
        super().__init__()
        self._engine_version_cache: dict[int, MySQLEngineVersion | None] = {}

    def get_version(self, driver: "SyncDriverAdapterBase") -> "VersionInfo | None":
        """Get MySQL database version information."""
        cache_key = id(driver)
        if cache_key in self._version_fetch_attempted:
            return self._version_cache.get(cache_key)

        engine_version = self._get_engine_version(driver)
        if engine_version is None:
            self._log_version_unavailable(type(self).dialect, "missing")
            self.cache_version(cache_key, None)
            return None

        self._log_version_detected(type(self).dialect, engine_version.version)
        self.cache_version(cache_key, engine_version.version)
        return engine_version.version

    def get_feature_flag(self, driver: "SyncDriverAdapterBase", feature: str) -> bool:
        """Check if MySQL database supports a specific feature."""
        version_info = self.get_version(driver)
        return self.resolve_feature_flag(feature, version_info)

    def get_metadata_capabilities(
        self, driver: "SyncDriverAdapterBase", domains: "Sequence[str] | None" = None
    ) -> "MetadataCapabilityProfile":
        """Get data-dictionary capability profile."""
        dialect = self._get_metadata_dialect(driver)
        requested_domains = None if domains is None else tuple(domains)
        return build_mysql_metadata_capability_profile(dialect, type(self).__name__, requested_domains)

    def get_schemas(self, driver: "SyncDriverAdapterBase") -> "MetadataResult":
        """Get schema metadata from INFORMATION_SCHEMA."""
        dialect = self._get_metadata_dialect(driver)
        return self._select_domain_result(driver, dialect, "schemas", "list", schema_name=None)

    def get_objects(self, driver: "SyncDriverAdapterBase", schema: "str | None" = None) -> "MetadataResult":
        """Get object metadata from INFORMATION_SCHEMA."""
        dialect = self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return self._select_domain_result(driver, dialect, "objects", "by_schema", schema_name=schema_name)

    def get_table_details(
        self, driver: "SyncDriverAdapterBase", table: str, schema: "str | None" = None
    ) -> "MetadataResult":
        """Get rich table metadata from INFORMATION_SCHEMA."""
        dialect = self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        table_name = self.resolve_identifier(table)
        return self._select_domain_result(
            driver, dialect, "tables", "by_schema", schema_name=schema_name, table_name=table_name
        )

    def get_constraints(
        self, driver: "SyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult":
        """Get constraint metadata from INFORMATION_SCHEMA."""
        dialect = self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        table_name = self.resolve_identifier(table) if table is not None else None
        return self._select_domain_result(
            driver, dialect, "constraints", "by_schema", schema_name=schema_name, table_name=table_name
        )

    def get_views(self, driver: "SyncDriverAdapterBase", schema: "str | None" = None) -> "MetadataResult":
        """Get view metadata from INFORMATION_SCHEMA."""
        dialect = self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return self._select_domain_result(driver, dialect, "views", "by_schema", schema_name=schema_name)

    def get_routines(self, driver: "SyncDriverAdapterBase", schema: "str | None" = None) -> "MetadataResult":
        """Get routine metadata from INFORMATION_SCHEMA."""
        dialect = self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return self._select_domain_result(driver, dialect, "routines", "by_schema", schema_name=schema_name)

    def get_privileges(
        self, driver: "SyncDriverAdapterBase", object_name: "str | None" = None, schema: "str | None" = None
    ) -> "MetadataResult":
        """Get privilege metadata from INFORMATION_SCHEMA."""
        dialect = self._get_metadata_dialect(driver)
        schema_name = self._resolve_metadata_schema(schema)
        return self._select_domain_result(
            driver, dialect, "privileges", "by_schema", schema_name=schema_name, object_name=object_name
        )

    def get_system_metadata(
        self, driver: "SyncDriverAdapterBase", request: "SystemMetadataRequest | str | None" = None, **kwargs: Any
    ) -> "SystemMetadataResult":
        """Get opt-in system metadata from performance_schema or sys."""
        metadata_request = ensure_system_metadata_request(request, **kwargs)
        dialect = self._get_metadata_dialect(driver)
        capability = build_mysql_system_metadata_capability(metadata_request.domain)
        gate_result = system_metadata_gated_result(metadata_request, capability)
        if gate_result.capability.support != MetadataSupport.SUPPORTED:
            return gate_result
        query_name = mysql_system_metadata_query_name(metadata_request.domain)
        if query_name is None:
            return gate_result
        query = get_data_dictionary_loader().get_domain_query(dialect, "system", query_name)
        if not query.is_supported or query.sql is None:
            return gate_result
        if query_name == "sys_schema_table_statistics":
            rows = driver.select(query.sql, schema_name=metadata_request.schema)
        else:
            rows = driver.select(query.sql)
        return SystemMetadataResult.from_rows(
            metadata_request,
            capability,
            rows=tuple(cast("dict[str, object]", row) for row in rows),
            source=capability.source,
        )

    def get_optimal_type(self, driver: "SyncDriverAdapterBase", type_category: str) -> str:
        """Get optimal MySQL type for a category."""
        config = self.get_dialect_config()
        version_info = self.get_version(driver)

        if type_category == "json":
            return resolve_mysql_json_type(version_info, config=config)

        return config.get_optimal_type(type_category)

    def get_tables(self, driver: "SyncDriverAdapterBase", schema: "str | None" = None) -> "list[TableMetadata]":
        """Get tables sorted by topological dependency order using the MySQL catalog."""
        schema_name = self._resolve_metadata_schema(schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")
        return driver.select(
            self.get_query("tables", "by_schema"), schema_name=schema_name, table_name=None, schema_type=TableMetadata
        )

    def get_columns(
        self, driver: "SyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ColumnMetadata]":
        """Get column information for a table or schema."""
        schema_name = self._resolve_metadata_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="columns")
            return driver.select(
                self.get_query("columns", "by_schema"), schema_name=schema_name, schema_type=ColumnMetadata
            )

        self._log_table_describe(driver, schema_name=schema_name, table_name=table, operation="columns")
        return driver.select(
            self.get_query("columns", "by_table"), table_name=table, schema_name=schema_name, schema_type=ColumnMetadata
        )

    def get_indexes(
        self, driver: "SyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[IndexMetadata]":
        """Get index metadata for a table or schema."""
        engine_version = self._get_engine_version(driver)
        dialect = engine_version.engine_family if engine_version is not None else type(self).dialect
        schema_name = self._resolve_metadata_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="indexes")
            query_name = (
                "by_schema_legacy"
                if (
                    engine_version is not None
                    and (
                        (dialect == "mysql" and engine_version.version < VersionInfo(8, 0, 13))
                        or (dialect == "mariadb" and engine_version.version < VersionInfo(10, 6, 0))
                    )
                )
                else "by_schema"
            )
            query = get_data_dictionary_loader().get_domain_query(dialect, "indexes", query_name)
            return driver.select(
                query.sql if query.sql is not None else self.get_query("indexes", query_name),
                schema_name=schema_name,
                table_name=None,
                schema_type=IndexMetadata,
            )

        table_dialect = (
            "mariadb"
            if dialect == "mariadb"
            or (engine_version is not None and dialect == "mysql" and engine_version.version < VersionInfo(8, 0, 13))
            else dialect
        )
        self._log_table_describe(driver, schema_name=schema_name, table_name=table, operation="indexes")
        query = get_data_dictionary_loader().get_domain_query(table_dialect, "indexes", "by_table")
        return driver.select(
            query.sql if query.sql is not None else self.get_query("indexes", "by_table"),
            table_name=table,
            schema_name=schema_name,
            schema_type=IndexMetadata,
        )

    def get_foreign_keys(
        self, driver: "SyncDriverAdapterBase", table: "str | None" = None, schema: "str | None" = None
    ) -> "list[ForeignKeyMetadata]":
        """Get foreign key metadata."""
        schema_name = self._resolve_metadata_schema(schema)
        if table is None:
            self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="foreign_keys")
            return driver.select(
                self.get_query("foreign_keys", "by_schema"), schema_name=schema_name, schema_type=ForeignKeyMetadata
            )

        self._log_table_describe(driver, schema_name=schema_name, table_name=table, operation="foreign_keys")
        return driver.select(
            self.get_query("foreign_keys", "by_table"),
            table_name=table,
            schema_name=schema_name,
            schema_type=ForeignKeyMetadata,
        )

    def _get_native_object_ddl(
        self,
        driver: "SyncDriverAdapterBase",
        object_name: str,
        *,
        schema: "str | None",
        object_type: str,
        include_dependencies: bool,
        redact: bool,
    ) -> "DDLResult | None":
        """Return native SHOW CREATE output and replay-sensitive context for an object."""
        _ = include_dependencies, redact
        if object_type.strip().upper() not in MYSQL_SHOW_CREATE_OBJECT_TYPES:
            return None
        try:
            row_ctx = driver.select_one(
                "SELECT VERSION() AS raw_version, @@sql_mode AS sql_mode, @@sql_quote_show_create AS sql_quote_show_create",
                schema_type=dict,
            )
            raw_version = row_ctx.get("raw_version")
            sql_mode = row_ctx.get("sql_mode")
            sql_quote_show_create = row_ctx.get("sql_quote_show_create")
        except Exception:
            raw_version = driver.select_value_or_none(self.get_query_text("version", "current"))
            sql_mode = driver.select_value_or_none("SELECT @@sql_mode")
            sql_quote_show_create = driver.select_value_or_none("SELECT @@sql_quote_show_create")
        statement = build_mysql_show_create_statement(object_name, schema, object_type)
        try:
            row = driver.select_one(statement, schema_type=dict)
        except SQLSpecError:
            parsed_version = parse_mysql_engine_version(str(raw_version) if raw_version is not None else "")
            engine_family = parsed_version.engine_family if parsed_version is not None else type(self).dialect
            identity = ObjectIdentity(
                name=object_name,
                object_type=object_type.lower(),
                schema=schema,
                dialect=engine_family,
                quoted_name=format_mysql_identifier(f"{schema}.{object_name}" if schema else object_name),
                source=MetadataSource.NATIVE_API,
            )
            return DDLResult.unsupported(
                identity,
                source=MetadataSource.NATIVE_API,
                warnings=(f"No SHOW CREATE {object_type.upper()} output available for {object_name}",),
            )
        return make_mysql_ddl_result(
            object_name,
            schema,
            object_type,
            row,
            str(raw_version) if raw_version is not None else None,
            str(sql_mode) if sql_mode is not None else None,
            str(sql_quote_show_create) if sql_quote_show_create is not None else None,
            default_dialect=type(self).dialect,
        )

    def _resolve_metadata_schema(self, schema: "str | None") -> "str | None":
        schema_name = self.resolve_schema(schema)
        return schema_name or None

    def _get_engine_version(self, driver: "SyncDriverAdapterBase") -> "MySQLEngineVersion | None":
        cache_key = id(driver)
        if cache_key in self._engine_version_cache:
            return self._engine_version_cache[cache_key]
        if len(self._engine_version_cache) >= _MAX_ENGINE_VERSION_CACHE_SIZE:
            self._engine_version_cache.pop(next(iter(self._engine_version_cache)))
        try:
            version_value = driver.select_value_or_none(self.get_query_text("version", "current"))
        except Exception:
            self._engine_version_cache[cache_key] = None
            return None
        if not version_value:
            self._engine_version_cache[cache_key] = None
            return None
        engine_version = parse_mysql_engine_version(str(version_value))
        self._engine_version_cache[cache_key] = engine_version
        return engine_version

    def _get_metadata_dialect(self, driver: "SyncDriverAdapterBase") -> str:
        engine_version = self._get_engine_version(driver)
        return engine_version.engine_family if engine_version is not None else type(self).dialect

    def _select_domain_result(
        self,
        driver: "SyncDriverAdapterBase",
        dialect: str,
        domain: str,
        query_name: str,
        *,
        schema_name: "str | None",
        table_name: "str | None" = None,
        object_name: "str | None" = None,
    ) -> "MetadataResult":
        query = get_data_dictionary_loader().get_domain_query(dialect, domain, query_name)
        if not query.is_supported or query.sql is None:
            return MetadataResult.unsupported(domain)
        capability = build_mysql_metadata_capability_profile(dialect, type(self).__name__).get(domain)
        params: dict[str, Any] = {"schema_name": schema_name}
        if table_name is not None or domain in {"tables", "constraints"}:
            params["table_name"] = table_name
        if domain == "privileges":
            params["object_name"] = object_name
        rows = driver.select(query.sql, **params)
        return MetadataResult(domain, capability=capability, items=tuple(rows))
