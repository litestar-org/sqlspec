"""Shared MSSQL data dictionary implementations for sync and async drivers."""

from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary import (
    ColumnMetadata,
    DDLResult,
    ForeignKeyMetadata,
    IndexMetadata,
    MetadataResult,
    MetadataSupport,
    SystemMetadataCapability,
    SystemMetadataRequest,
    SystemMetadataResult,
    TableMetadata,
    ensure_system_metadata_request,
    get_data_dictionary_loader,
    system_metadata_gated_result,
)
from sqlspec.data_dictionary.dialects._enterprise import prepare_scoped_lookup
from sqlspec.data_dictionary.dialects.mssql.config import (
    MssqlVersionInfo,
    build_mssql_metadata_capability_profile,
    build_mssql_system_metadata_capability,
    build_mssql_system_metadata_result,
    build_mssql_table_ddl_result,
    extract_mssql_version_value,
    get_mssql_data_dictionary_options,
    list_mssql_available_features,
    parse_mssql_engine_edition,
    parse_mssql_version_components,
    resolve_mssql_feature_flag,
    validate_mssql_system_metadata_options,
)
from sqlspec.driver import AsyncDataDictionaryBase, SyncDataDictionaryBase
from sqlspec.utils.text import normalize_identifier

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.core import SQL
    from sqlspec.data_dictionary import ColumnProfileMetadata, MetadataCapabilityProfile
    from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase

__all__ = ("MssqlAsyncDataDictionary", "MssqlSyncDataDictionary")


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class MssqlSyncDataDictionary(SyncDataDictionaryBase):
    """MSSQL-specific sync data dictionary base."""

    dialect: ClassVar[str] = "mssql"

    def resolve_connection_schema(self, driver: Any, schema: str | None) -> str | None:
        """Resolve the schema to introspect, defaulting to the connection's current schema."""
        if schema is not None:
            return schema
        current_schema = driver.select_value_or_none(self.get_domain_query("schemas", "current"))
        return str(current_schema) if current_schema else self.get_dialect_config().default_schema

    def resolve_ddl_object_name(self, driver: Any, object_name: str, schema: str | None) -> tuple[str, str | None]:
        """Resolve a DDL object name, defaulting the schema to the connection's current schema."""
        return (
            normalize_identifier(object_name, self.get_dialect_config().name),
            self.resolve_connection_schema(driver, schema),
        )

    def list_available_features(self) -> list[str]:
        """List available feature flags for this dialect."""
        return list_mssql_available_features(self.get_dialect_config())

    def get_domain_query(self, domain: str, name: str) -> "SQL":
        """Return a SQL Server domain query."""
        query = get_data_dictionary_loader().get_domain_query(type(self).dialect, domain, name)
        return cast("SQL", query.sql)

    def get_metadata_capabilities(
        self, driver: "SyncDriverAdapterBase", domains: "Sequence[str] | None" = None
    ) -> "MetadataCapabilityProfile":
        """Get SQL Server data-dictionary capability profile."""
        return build_mssql_metadata_capability_profile(type(self).__name__, domains)

    def get_system_metadata_capabilities(
        self, driver: "SyncDriverAdapterBase", domains: "Sequence[str] | None" = None
    ) -> tuple[SystemMetadataCapability, ...]:
        """Get SQL Server opt-in system metadata capability disclosures."""
        _ = driver
        requested_domains = ("dmv_exec_requests", "query_store_runtime") if domains is None else tuple(domains)
        return tuple(build_mssql_system_metadata_capability(domain) for domain in requested_domains)

    def get_version(self, driver: "SyncDriverAdapterBase") -> MssqlVersionInfo | None:
        """Get SQL Server version information."""
        cached, cached_version = self._get_driver_cached_version(driver)
        if cached:
            return cast("MssqlVersionInfo | None", cached_version)

        row = driver.select_one_or_none(self.get_query_text("version", "current"))
        if not row:
            self._log_version_unavailable(type(self).dialect, "missing")
            self._cache_driver_version(driver, None)
            return None

        version_info = _mssql_version_from_row(row)
        if version_info is None:
            self._log_version_unavailable(type(self).dialect, "parse_failed")
            self._cache_driver_version(driver, None)
            return None

        self._log_version_detected(type(self).dialect, version_info)
        self._cache_driver_version(driver, version_info)
        return version_info

    def get_feature_flag(self, driver: "SyncDriverAdapterBase", feature: str) -> bool:
        """Check whether SQL Server supports a feature."""
        version_info = self.get_version(driver)
        return resolve_mssql_feature_flag(
            feature,
            major=version_info.major if version_info is not None else 0,
            is_azure_sql=bool(version_info and version_info.is_azure_sql),
            config=self.get_dialect_config(),
            version_info=version_info,
        )

    def get_optimal_type(self, driver: "SyncDriverAdapterBase", type_category: str) -> str:
        """Get optimal SQL Server type for a category."""
        version_info = self.get_version(driver)
        if type_category in {"json", "jsonb"} and version_info is not None and version_info.supports_native_json():
            return "JSON"
        return self.get_dialect_config().get_optimal_type(type_category)

    def get_tables(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> list[TableMetadata]:
        """Get tables sorted by dependency order from a single catalog query."""
        schema_name = self.resolve_connection_schema(driver, schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")
        return cast(
            "list[TableMetadata]",
            driver.select(
                self.get_domain_query("tables", "by_schema"), schema_name=schema_name, schema_type=TableMetadata
            ),
        )

    def get_columns(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ColumnMetadata]:
        """Get column information for a table or schema."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "columns",
            table,
            self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        if table_name is None:
            return cast(
                "list[ColumnMetadata]",
                driver.select(
                    self.get_domain_query("columns", query_name), schema_name=schema_name, schema_type=ColumnMetadata
                ),
            )
        return cast(
            "list[ColumnMetadata]",
            driver.select(
                self.get_domain_query("columns", query_name),
                schema_name=schema_name,
                table_name=table_name,
                schema_type=ColumnMetadata,
            ),
        )

    def get_indexes(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[IndexMetadata]:
        """Get index metadata for a table or schema."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "indexes",
            table,
            self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        if table_name is None:
            return cast(
                "list[IndexMetadata]",
                driver.select(
                    self.get_domain_query("indexes", query_name), schema_name=schema_name, schema_type=IndexMetadata
                ),
            )
        return cast(
            "list[IndexMetadata]",
            driver.select(
                self.get_domain_query("indexes", query_name),
                schema_name=schema_name,
                table_name=table_name,
                schema_type=IndexMetadata,
            ),
        )

    def get_foreign_keys(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ForeignKeyMetadata]:
        """Get foreign key metadata."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "foreign_keys",
            table,
            self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        if table_name is None:
            return cast(
                "list[ForeignKeyMetadata]",
                driver.select(
                    self.get_domain_query("foreign_keys", query_name),
                    schema_name=schema_name,
                    schema_type=ForeignKeyMetadata,
                ),
            )
        return cast(
            "list[ForeignKeyMetadata]",
            driver.select(
                self.get_domain_query("foreign_keys", query_name),
                schema_name=schema_name,
                table_name=table_name,
                schema_type=ForeignKeyMetadata,
            ),
        )

    def get_constraints(
        self, driver: "SyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Get constraint metadata for a table or schema."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "constraints",
            table,
            self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        capability = self.get_metadata_capabilities(driver, ("constraints",)).get("constraints")
        if table_name is None:
            rows = driver.select(self.get_domain_query("constraints", query_name), schema_name=schema_name)
        else:
            rows = driver.select(
                self.get_domain_query("constraints", query_name), schema_name=schema_name, table_name=table_name
            )
        return MetadataResult("constraints", capability=capability, items=tuple(rows))

    def get_schemas(self, driver: "SyncDriverAdapterBase") -> MetadataResult:
        """Get schema metadata."""
        capability = self.get_metadata_capabilities(driver, ("schemas",)).get("schemas")
        self._log_schema_introspect(driver, schema_name=None, table_name=None, operation="schemas")
        rows = driver.select(self.get_domain_query("schemas", "list"))
        return MetadataResult("schemas", capability=capability, items=tuple(rows))

    def get_objects(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get database object metadata."""
        schema_name = self.resolve_connection_schema(driver, schema)
        capability = self.get_metadata_capabilities(driver, ("objects",)).get("objects")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="objects")
        rows = driver.select(self.get_domain_query("objects", "by_schema"), schema_name=schema_name)
        return MetadataResult("objects", capability=capability, items=tuple(rows))

    def get_table_details(
        self, driver: "SyncDriverAdapterBase", table: str, schema: str | None = None
    ) -> MetadataResult:
        """Get rich table metadata."""
        schema_name = self.resolve_connection_schema(driver, schema)
        capability = self.get_metadata_capabilities(driver, ("tables",)).get("tables")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=table, operation="table_details")
        rows = driver.select(
            self.get_domain_query("tables", "details_by_table"), schema_name=schema_name, table_name=table
        )
        return MetadataResult("tables", capability=capability, items=tuple(rows))

    def get_routines(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get routine metadata."""
        schema_name = self.resolve_connection_schema(driver, schema)
        capability = self.get_metadata_capabilities(driver, ("routines",)).get("routines")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="routines")
        rows = driver.select(self.get_domain_query("routines", "by_schema"), schema_name=schema_name)
        return MetadataResult("routines", capability=capability, items=tuple(rows))

    def get_privileges(
        self, driver: "SyncDriverAdapterBase", object_name: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Get privilege metadata."""
        schema_name = self.resolve_connection_schema(driver, schema)
        capability = self.get_metadata_capabilities(driver, ("privileges",)).get("privileges")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=object_name, operation="privileges")
        rows = driver.select(self.get_domain_query("permissions", "by_schema"), schema_name=schema_name)
        if object_name is not None:
            rows = [r for r in rows if _row_value(r, "object_name") == object_name]
        return MetadataResult("privileges", capability=capability, items=tuple(rows))

    def get_views(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get view metadata for a schema."""
        schema_name = self.resolve_connection_schema(driver, schema)
        capability = self.get_metadata_capabilities(driver, ("views",)).get("views")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="views")
        rows = driver.select(self.get_domain_query("views", "by_schema"), schema_name=schema_name)
        return MetadataResult("views", capability=capability, items=tuple(rows))

    def get_sequences(self, driver: "SyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get sequence metadata for a schema."""
        schema_name = self.resolve_connection_schema(driver, schema)
        capability = self.get_metadata_capabilities(driver, ("sequences",)).get("sequences")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="sequences")
        rows = driver.select(self.get_domain_query("sequences", "by_schema"), schema_name=schema_name)
        return MetadataResult("sequences", capability=capability, items=tuple(rows))

    def get_dependencies(
        self, driver: "SyncDriverAdapterBase", object_name: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Get SQL expression dependency metadata for a schema."""
        schema_name = self.resolve_connection_schema(driver, schema)
        capability = self.get_metadata_capabilities(driver, ("dependencies",)).get("dependencies")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=object_name, operation="dependencies")
        rows = driver.select(self.get_domain_query("dependencies", "by_schema"), schema_name=schema_name)
        if object_name is not None:
            rows = [r for r in rows if _row_value(r, "referencing_object_name") == object_name]
        return MetadataResult("dependencies", capability=capability, items=tuple(rows))

    def get_system_metadata(
        self, driver: "SyncDriverAdapterBase", request: SystemMetadataRequest | str | None = None, **kwargs: Any
    ) -> SystemMetadataResult:
        """Get opt-in SQL Server system metadata with sensitive columns redacted by default."""
        metadata_request = ensure_system_metadata_request(request, **kwargs)
        capability = build_mssql_system_metadata_capability(metadata_request.domain)
        gate_result = system_metadata_gated_result(metadata_request, capability)
        if gate_result.capability.support != MetadataSupport.SUPPORTED:
            return gate_result
        options = get_mssql_data_dictionary_options(driver)
        denied = validate_mssql_system_metadata_options(metadata_request, options)
        if denied is not None:
            return denied
        query = self.get_domain_query("system", metadata_request.domain)
        rows = driver.select(query)
        return build_mssql_system_metadata_result(metadata_request, rows)

    def get_object_ddl(
        self,
        driver: Any,
        object_name: str,
        *,
        schema: "str | None" = None,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult":
        """Get one object's DDL, defaulting schema to the connection's current schema."""
        resolved_schema = self.resolve_connection_schema(driver, schema)
        return super().get_object_ddl(
            driver,
            object_name,
            schema=resolved_schema,
            object_type=object_type,
            include_dependencies=include_dependencies,
            prefer_native=prefer_native,
            redact=redact,
            target_dialect=target_dialect,
        )

    def get_schema_ddl(
        self,
        driver: Any,
        schema: "str | None" = None,
        *,
        include_domains: "Sequence[str] | None" = None,
        exclude_domains: "Sequence[str] | None" = None,
        exclude_tables: "Sequence[str] | None" = (),
        direction: "Literal['create', 'drop']" = "create",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "MetadataResult":
        """Get schema DDL items, defaulting schema to the connection's current schema."""
        resolved_schema = self.resolve_connection_schema(driver, schema)
        return super().get_schema_ddl(
            driver,
            schema=resolved_schema,
            include_domains=include_domains,
            exclude_domains=exclude_domains,
            exclude_tables=exclude_tables,
            direction=direction,
            include_dependencies=include_dependencies,
            prefer_native=prefer_native,
            redact=redact,
            target_dialect=target_dialect,
        )

    def get_table_profile(
        self,
        driver: Any,
        table: str,
        schema: "str | None" = None,
        *,
        sample_size: int = 1000,
        target_dialect: "str | None" = None,
    ) -> "list[ColumnProfileMetadata]":
        """Profile live table columns, defaulting schema to the connection's current schema."""
        resolved_schema = self.resolve_connection_schema(driver, schema)
        return super().get_table_profile(
            driver, table, schema=resolved_schema, sample_size=sample_size, target_dialect=target_dialect
        )

    def infer_table_ddl_from_data(
        self,
        driver: Any,
        table: str,
        schema: "str | None" = None,
        *,
        target_table: "str | None" = None,
        target_dialect: "str | None" = None,
        sample_size: int = 1000,
        primary_key: "str | Sequence[str] | None" = None,
    ) -> "DDLResult":
        """Synthesize a refined table DDLResult, defaulting schema to the connection's current schema."""
        resolved_schema = self.resolve_connection_schema(driver, schema)
        return super().infer_table_ddl_from_data(
            driver,
            table,
            schema=resolved_schema,
            target_table=target_table,
            target_dialect=target_dialect,
            sample_size=sample_size,
            primary_key=primary_key,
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
        """Return SQL Server table DDL generated from sys catalog rows."""
        _ = include_dependencies, redact
        if object_type.lower() != "table":
            return None
        resolved_schema = self.resolve_connection_schema(driver, schema)
        columns = driver.select(
            self.get_domain_query("ddl", "table_inputs_by_table"), schema_name=resolved_schema, table_name=object_name
        )
        if not columns:
            return build_mssql_table_ddl_result(resolved_schema, object_name, columns, object_type=object_type)
        indexes = driver.select(
            self.get_domain_query("ddl", "index_inputs_by_table"), schema_name=resolved_schema, table_name=object_name
        )
        constraints = driver.select(
            self.get_domain_query("constraints", "by_table"), schema_name=resolved_schema, table_name=object_name
        )
        foreign_keys = self.get_foreign_keys(driver, table=object_name, schema=resolved_schema)
        return build_mssql_table_ddl_result(
            resolved_schema,
            object_name,
            columns,
            indexes,
            constraint_rows=constraints,
            foreign_key_rows=foreign_keys,
            object_type=object_type,
        )


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class MssqlAsyncDataDictionary(AsyncDataDictionaryBase):
    """MSSQL-specific async data dictionary base."""

    dialect: ClassVar[str] = "mssql"

    async def resolve_connection_schema(self, driver: Any, schema: str | None) -> str | None:
        """Resolve the schema to introspect, defaulting to the connection's current schema."""
        if schema is not None:
            return schema
        current_schema = await driver.select_value_or_none(self.get_domain_query("schemas", "current"))
        return str(current_schema) if current_schema else self.get_dialect_config().default_schema

    def list_available_features(self) -> list[str]:
        """List available feature flags for this dialect."""
        return list_mssql_available_features(self.get_dialect_config())

    def get_domain_query(self, domain: str, name: str) -> "SQL":
        """Return a SQL Server domain query."""
        query = get_data_dictionary_loader().get_domain_query(type(self).dialect, domain, name)
        return cast("SQL", query.sql)

    async def get_metadata_capabilities(
        self, driver: "AsyncDriverAdapterBase", domains: "Sequence[str] | None" = None
    ) -> "MetadataCapabilityProfile":
        """Get SQL Server data-dictionary capability profile."""
        _ = driver
        return build_mssql_metadata_capability_profile(type(self).__name__, domains)

    async def get_system_metadata_capabilities(
        self, driver: "AsyncDriverAdapterBase", domains: "Sequence[str] | None" = None
    ) -> tuple[SystemMetadataCapability, ...]:
        """Get SQL Server opt-in system metadata capability disclosures."""
        _ = driver
        requested_domains = ("dmv_exec_requests", "query_store_runtime") if domains is None else tuple(domains)
        return tuple(build_mssql_system_metadata_capability(domain) for domain in requested_domains)

    async def get_version(self, driver: "AsyncDriverAdapterBase") -> MssqlVersionInfo | None:
        """Get SQL Server version information."""
        cached, cached_version = self._get_driver_cached_version(driver)
        if cached:
            return cast("MssqlVersionInfo | None", cached_version)

        row = await driver.select_one_or_none(self.get_query_text("version", "current"))
        if not row:
            self._log_version_unavailable(type(self).dialect, "missing")
            self._cache_driver_version(driver, None)
            return None

        version_info = _mssql_version_from_row(row)
        if version_info is None:
            self._log_version_unavailable(type(self).dialect, "parse_failed")
            self._cache_driver_version(driver, None)
            return None

        self._log_version_detected(type(self).dialect, version_info)
        self._cache_driver_version(driver, version_info)
        return version_info

    async def get_feature_flag(self, driver: "AsyncDriverAdapterBase", feature: str) -> bool:
        """Check whether SQL Server supports a feature."""
        version_info = await self.get_version(driver)
        return resolve_mssql_feature_flag(
            feature,
            major=version_info.major if version_info is not None else 0,
            is_azure_sql=bool(version_info and version_info.is_azure_sql),
            config=self.get_dialect_config(),
            version_info=version_info,
        )

    async def get_optimal_type(self, driver: "AsyncDriverAdapterBase", type_category: str) -> str:
        """Get optimal SQL Server type for a category."""
        version_info = await self.get_version(driver)
        if type_category in {"json", "jsonb"} and version_info is not None and version_info.supports_native_json():
            return "JSON"
        return self.get_dialect_config().get_optimal_type(type_category)

    async def get_tables(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> list[TableMetadata]:
        """Get tables sorted by dependency order from a single catalog query."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="tables")
        return cast(
            "list[TableMetadata]",
            await driver.select(
                self.get_domain_query("tables", "by_schema"), schema_name=schema_name, schema_type=TableMetadata
            ),
        )

    async def get_columns(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ColumnMetadata]:
        """Get column information for a table or schema."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "columns",
            table,
            await self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        if table_name is None:
            return cast(
                "list[ColumnMetadata]",
                await driver.select(
                    self.get_domain_query("columns", query_name), schema_name=schema_name, schema_type=ColumnMetadata
                ),
            )
        return cast(
            "list[ColumnMetadata]",
            await driver.select(
                self.get_domain_query("columns", query_name),
                schema_name=schema_name,
                table_name=table_name,
                schema_type=ColumnMetadata,
            ),
        )

    async def get_indexes(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[IndexMetadata]:
        """Get index metadata for a table or schema."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "indexes",
            table,
            await self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        if table_name is None:
            return cast(
                "list[IndexMetadata]",
                await driver.select(
                    self.get_domain_query("indexes", query_name), schema_name=schema_name, schema_type=IndexMetadata
                ),
            )
        return cast(
            "list[IndexMetadata]",
            await driver.select(
                self.get_domain_query("indexes", query_name),
                schema_name=schema_name,
                table_name=table_name,
                schema_type=IndexMetadata,
            ),
        )

    async def get_foreign_keys(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> list[ForeignKeyMetadata]:
        """Get foreign key metadata."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "foreign_keys",
            table,
            await self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        if table_name is None:
            return cast(
                "list[ForeignKeyMetadata]",
                await driver.select(
                    self.get_domain_query("foreign_keys", query_name),
                    schema_name=schema_name,
                    schema_type=ForeignKeyMetadata,
                ),
            )
        return cast(
            "list[ForeignKeyMetadata]",
            await driver.select(
                self.get_domain_query("foreign_keys", query_name),
                schema_name=schema_name,
                table_name=table_name,
                schema_type=ForeignKeyMetadata,
            ),
        )

    async def get_constraints(
        self, driver: "AsyncDriverAdapterBase", table: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Get constraint metadata for a table or schema."""
        schema_name, table_name, query_name = prepare_scoped_lookup(
            self,
            driver,
            "constraints",
            table,
            await self.resolve_connection_schema(driver, schema),
            resolve_schema=False,
            resolve_table=False,
        )
        capability = (await self.get_metadata_capabilities(driver, ("constraints",))).get("constraints")
        if table_name is None:
            rows = await driver.select(self.get_domain_query("constraints", query_name), schema_name=schema_name)
        else:
            rows = await driver.select(
                self.get_domain_query("constraints", query_name), schema_name=schema_name, table_name=table_name
            )
        return MetadataResult("constraints", capability=capability, items=tuple(rows))

    async def get_schemas(self, driver: "AsyncDriverAdapterBase") -> MetadataResult:
        """Get schema metadata."""
        capability = (await self.get_metadata_capabilities(driver, ("schemas",))).get("schemas")
        self._log_schema_introspect(driver, schema_name=None, table_name=None, operation="schemas")
        rows = await driver.select(self.get_domain_query("schemas", "list"))
        return MetadataResult("schemas", capability=capability, items=tuple(rows))

    async def get_objects(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get database object metadata."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        capability = (await self.get_metadata_capabilities(driver, ("objects",))).get("objects")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="objects")
        rows = await driver.select(self.get_domain_query("objects", "by_schema"), schema_name=schema_name)
        return MetadataResult("objects", capability=capability, items=tuple(rows))

    async def get_table_details(
        self, driver: "AsyncDriverAdapterBase", table: str, schema: str | None = None
    ) -> MetadataResult:
        """Get rich table metadata."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        capability = (await self.get_metadata_capabilities(driver, ("tables",))).get("tables")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=table, operation="table_details")
        rows = await driver.select(
            self.get_domain_query("tables", "details_by_table"), schema_name=schema_name, table_name=table
        )
        return MetadataResult("tables", capability=capability, items=tuple(rows))

    async def get_routines(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get routine metadata."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        capability = (await self.get_metadata_capabilities(driver, ("routines",))).get("routines")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="routines")
        rows = await driver.select(self.get_domain_query("routines", "by_schema"), schema_name=schema_name)
        return MetadataResult("routines", capability=capability, items=tuple(rows))

    async def get_privileges(
        self, driver: "AsyncDriverAdapterBase", object_name: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Get privilege metadata."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        capability = (await self.get_metadata_capabilities(driver, ("privileges",))).get("privileges")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=object_name, operation="privileges")
        rows = await driver.select(self.get_domain_query("permissions", "by_schema"), schema_name=schema_name)
        if object_name is not None:
            rows = [r for r in rows if _row_value(r, "object_name") == object_name]
        return MetadataResult("privileges", capability=capability, items=tuple(rows))

    async def get_views(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get view metadata for a schema."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        capability = (await self.get_metadata_capabilities(driver, ("views",))).get("views")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="views")
        rows = await driver.select(self.get_domain_query("views", "by_schema"), schema_name=schema_name)
        return MetadataResult("views", capability=capability, items=tuple(rows))

    async def get_sequences(self, driver: "AsyncDriverAdapterBase", schema: str | None = None) -> MetadataResult:
        """Get sequence metadata for a schema."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        capability = (await self.get_metadata_capabilities(driver, ("sequences",))).get("sequences")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=None, operation="sequences")
        rows = await driver.select(self.get_domain_query("sequences", "by_schema"), schema_name=schema_name)
        return MetadataResult("sequences", capability=capability, items=tuple(rows))

    async def get_dependencies(
        self, driver: "AsyncDriverAdapterBase", object_name: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        """Get SQL expression dependency metadata for a schema."""
        schema_name = await self.resolve_connection_schema(driver, schema)
        capability = (await self.get_metadata_capabilities(driver, ("dependencies",))).get("dependencies")
        self._log_schema_introspect(driver, schema_name=schema_name, table_name=object_name, operation="dependencies")
        rows = await driver.select(self.get_domain_query("dependencies", "by_schema"), schema_name=schema_name)
        if object_name is not None:
            rows = [r for r in rows if _row_value(r, "referencing_object_name") == object_name]
        return MetadataResult("dependencies", capability=capability, items=tuple(rows))

    async def get_system_metadata(
        self, driver: "AsyncDriverAdapterBase", request: SystemMetadataRequest | str | None = None, **kwargs: Any
    ) -> SystemMetadataResult:
        """Get opt-in SQL Server system metadata with sensitive columns redacted by default."""
        metadata_request = ensure_system_metadata_request(request, **kwargs)
        capability = build_mssql_system_metadata_capability(metadata_request.domain)
        gate_result = system_metadata_gated_result(metadata_request, capability)
        if gate_result.capability.support != MetadataSupport.SUPPORTED:
            return gate_result
        options = get_mssql_data_dictionary_options(driver)
        denied = validate_mssql_system_metadata_options(metadata_request, options)
        if denied is not None:
            return denied
        query = self.get_domain_query("system", metadata_request.domain)
        rows = await driver.select(query)
        return build_mssql_system_metadata_result(metadata_request, rows)

    async def get_object_ddl(
        self,
        driver: Any,
        object_name: str,
        *,
        schema: "str | None" = None,
        object_type: str = "table",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "DDLResult":
        """Get one object's DDL, defaulting schema to the connection's current schema."""
        resolved_schema = await self.resolve_connection_schema(driver, schema)
        return await super().get_object_ddl(
            driver,
            object_name,
            schema=resolved_schema,
            object_type=object_type,
            include_dependencies=include_dependencies,
            prefer_native=prefer_native,
            redact=redact,
            target_dialect=target_dialect,
        )

    async def get_schema_ddl(
        self,
        driver: Any,
        schema: "str | None" = None,
        *,
        include_domains: "Sequence[str] | None" = None,
        exclude_domains: "Sequence[str] | None" = None,
        exclude_tables: "Sequence[str] | None" = (),
        direction: "Literal['create', 'drop']" = "create",
        include_dependencies: bool = True,
        prefer_native: bool = True,
        redact: bool = True,
        target_dialect: "str | None" = None,
    ) -> "MetadataResult":
        """Get schema DDL items, defaulting schema to the connection's current schema."""
        resolved_schema = await self.resolve_connection_schema(driver, schema)
        return await super().get_schema_ddl(
            driver,
            schema=resolved_schema,
            include_domains=include_domains,
            exclude_domains=exclude_domains,
            exclude_tables=exclude_tables,
            direction=direction,
            include_dependencies=include_dependencies,
            prefer_native=prefer_native,
            redact=redact,
            target_dialect=target_dialect,
        )

    async def get_table_profile(
        self,
        driver: Any,
        table: str,
        schema: "str | None" = None,
        *,
        sample_size: int = 1000,
        target_dialect: "str | None" = None,
    ) -> "list[ColumnProfileMetadata]":
        """Profile live table columns, defaulting schema to the connection's current schema."""
        resolved_schema = await self.resolve_connection_schema(driver, schema)
        return await super().get_table_profile(
            driver, table, schema=resolved_schema, sample_size=sample_size, target_dialect=target_dialect
        )

    async def infer_table_ddl_from_data(
        self,
        driver: Any,
        table: str,
        schema: "str | None" = None,
        *,
        target_table: "str | None" = None,
        target_dialect: "str | None" = None,
        sample_size: int = 1000,
        primary_key: "str | Sequence[str] | None" = None,
    ) -> "DDLResult":
        """Synthesize a refined table DDLResult, defaulting schema to the connection's current schema."""
        resolved_schema = await self.resolve_connection_schema(driver, schema)
        return await super().infer_table_ddl_from_data(
            driver,
            table,
            schema=resolved_schema,
            target_table=target_table,
            target_dialect=target_dialect,
            sample_size=sample_size,
            primary_key=primary_key,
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
        """Return SQL Server table DDL generated from sys catalog rows."""
        _ = include_dependencies, redact
        if object_type.lower() != "table":
            return None
        resolved_schema = await self.resolve_connection_schema(driver, schema)
        columns = await driver.select(
            self.get_domain_query("ddl", "table_inputs_by_table"), schema_name=resolved_schema, table_name=object_name
        )
        if not columns:
            return build_mssql_table_ddl_result(resolved_schema, object_name, columns, object_type=object_type)
        indexes = await driver.select(
            self.get_domain_query("ddl", "index_inputs_by_table"), schema_name=resolved_schema, table_name=object_name
        )
        constraints = await driver.select(
            self.get_domain_query("constraints", "by_table"), schema_name=resolved_schema, table_name=object_name
        )
        foreign_keys = await self.get_foreign_keys(driver, table=object_name, schema=resolved_schema)
        return build_mssql_table_ddl_result(
            resolved_schema,
            object_name,
            columns,
            indexes,
            constraint_rows=constraints,
            foreign_key_rows=foreign_keys,
            object_type=object_type,
        )


def _mssql_version_from_row(row: object) -> MssqlVersionInfo | None:
    """Build SQL Server version information from a version-query row."""
    version_value = extract_mssql_version_value(
        _row_value(row, "product_version") or _row_value(row, "version_string", "version")
    )
    edition_value = _row_value(row, "edition")
    edition = str(edition_value) if edition_value is not None else None
    engine_edition_value = _row_value(row, "engine_edition")
    if not version_value:
        return None
    major, minor, build, revision = parse_mssql_version_components(version_value)
    return MssqlVersionInfo(
        major, minor, build, revision, edition=edition, engine_edition=parse_mssql_engine_edition(engine_edition_value)
    )


def _row_value(row: object, *names: str) -> Any:
    """Return the first named value from a row-like object."""
    if isinstance(row, dict):
        for name in names:
            if name in row:
                return row[name]
            upper_name = name.upper()
            if upper_name in row:
                return row[upper_name]
        return None
    return getattr(row, names[0], None) if names else None
