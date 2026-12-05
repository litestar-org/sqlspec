"""Databricks Unity Catalog data dictionary and SHOW/DESCRIBE fallback unit tests."""

from collections.abc import Callable
from typing import Any, cast

import pytest

import sqlspec.adapters.databricks.data_dictionary as databricks_adapter_dictionary
import sqlspec.data_dictionary.dialects.databricks as databricks_dialect
from sqlspec.core import SQL
from sqlspec.data_dictionary import MetadataFidelity, MetadataSource, MetadataSupport, VersionInfo
from sqlspec.data_dictionary.dialects.databricks import dictionary as databricks_dialect_dictionary
from sqlspec.exceptions import (
    DatabaseConnectionError,
    NotFoundError,
    OperationalError,
    PermissionDeniedError,
    SQLParsingError,
)


class _RecordingSyncDriver:
    """Fake sync driver recording executed SQL and parameters for data dictionary tests."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.select_handlers: list[tuple[Callable[[str, dict[str, Any]], bool], Any]] = []
        self.one_handlers: list[tuple[Callable[[str, dict[str, Any]], bool], Any]] = []
        self.value_handlers: list[tuple[Callable[[str, dict[str, Any]], bool], Any]] = []
        self.default_select: list[dict[str, Any]] = []
        self.default_one: dict[str, Any] | None = {"catalog_name": "main", "schema_name": "default"}
        self.default_value: Any = None

    def on_select(self, predicate: Callable[[str, dict[str, Any]], bool], outcome: Any) -> None:
        self.select_handlers.append((predicate, outcome))

    def on_select_one(self, predicate: Callable[[str, dict[str, Any]], bool], outcome: Any) -> None:
        self.one_handlers.append((predicate, outcome))

    def on_select_value(self, predicate: Callable[[str, dict[str, Any]], bool], outcome: Any) -> None:
        self.value_handlers.append((predicate, outcome))

    def select(self, statement: SQL | str, /, **kwargs: Any) -> list[Any]:
        sql_text = statement.raw_sql if isinstance(statement, SQL) else str(statement)
        params = {key: value for key, value in kwargs.items() if key != "schema_type"}
        self.calls.append((sql_text, params))
        for predicate, outcome in self.select_handlers:
            if predicate(sql_text, params):
                if isinstance(outcome, BaseException):
                    raise outcome
                if callable(outcome):
                    return cast("list[Any]", outcome(sql_text, params))
                return list(outcome)
        return list(self.default_select)

    def select_one_or_none(self, statement: SQL | str, /, **kwargs: Any) -> dict[str, Any] | None:
        sql_text = statement.raw_sql if isinstance(statement, SQL) else str(statement)
        params = {key: value for key, value in kwargs.items() if key != "schema_type"}
        self.calls.append((sql_text, params))
        for predicate, outcome in self.one_handlers:
            if predicate(sql_text, params):
                if isinstance(outcome, BaseException):
                    raise outcome
                if callable(outcome):
                    return cast("dict[str, Any] | None", outcome(sql_text, params))
                return cast("dict[str, Any] | None", outcome)
        return self.default_one

    def select_value_or_none(self, statement: SQL | str, /, **kwargs: Any) -> Any:
        sql_text = statement.raw_sql if isinstance(statement, SQL) else str(statement)
        params = {key: value for key, value in kwargs.items() if key != "schema_type"}
        self.calls.append((sql_text, params))
        for predicate, outcome in self.value_handlers:
            if predicate(sql_text, params):
                if isinstance(outcome, BaseException):
                    raise outcome
                if callable(outcome):
                    return outcome(sql_text, params)
                return outcome
        return self.default_value


def test_databricks_adapter_wrapper_subclasses_shared_dictionary() -> None:
    adapter_cls = databricks_adapter_dictionary.DatabricksSyncDataDictionary
    shared_cls = databricks_dialect_dictionary.DatabricksSyncDataDictionary

    assert issubclass(adapter_cls, shared_cls)
    assert adapter_cls is not shared_cls
    assert adapter_cls.dialect == "databricks"
    assert databricks_dialect.DatabricksSyncDataDictionary is shared_cls
    assert "DatabricksSyncDataDictionary" in dir(databricks_dialect)
    with pytest.raises(AttributeError):
        getattr(databricks_dialect, "_nonexistent_databricks_export")


def test_databricks_version_caches_across_repeated_calls() -> None:
    driver = _RecordingSyncDriver()
    driver.default_value = "15.4.0"
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    first = dictionary.get_version(driver)
    second = dictionary.get_version(driver)

    assert first == VersionInfo(15, 4, 0)
    assert second is first
    assert len(driver.calls) == 1
    assert "current_version" in driver.calls[0][0].lower()


@pytest.mark.parametrize(
    "supported_domain",
    ["schemas", "objects", "tables", "columns", "constraints", "foreign_keys", "views", "routines", "ddl"],
)
def test_databricks_supported_capabilities(supported_domain: str) -> None:
    driver = _RecordingSyncDriver()
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    capability = dictionary.get_metadata_capabilities(driver).get(supported_domain)

    assert capability.support == MetadataSupport.SUPPORTED
    assert capability.fidelity == MetadataFidelity.NATIVE
    assert capability.source == MetadataSource.CATALOG


@pytest.mark.parametrize("unsupported_domain", ["indexes", "sequences", "privileges", "dependencies"])
def test_databricks_unsupported_capabilities(unsupported_domain: str) -> None:
    driver = _RecordingSyncDriver()
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    capability = dictionary.get_metadata_capabilities(driver).get(unsupported_domain)

    assert capability.support == MetadataSupport.UNSUPPORTED


def test_databricks_types_and_static_features() -> None:
    driver = _RecordingSyncDriver()
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    assert dictionary.get_indexes(driver, "orders") == []
    assert dictionary.get_optimal_type(driver, "text") == "STRING"
    assert dictionary.get_optimal_type(driver, "timestamp") == "TIMESTAMP_NTZ"
    assert dictionary.get_optimal_type(driver, "timestamptz") == "TIMESTAMP"
    assert dictionary.get_feature_flag(driver, "supports_merge") is True
    assert dictionary.get_feature_flag(driver, "supports_returning") is False
    assert dictionary.get_feature_flag(driver, "nonexistent_feature") is False
    assert "supports_time_travel" in dictionary.list_available_features()
    assert driver.calls == []


@pytest.mark.parametrize(
    ("schema", "expected_catalog", "expected_schema", "expects_session_lookup"),
    [
        (None, "main", "default", True),
        ("analytics", "main", "analytics", True),
        ("prod.analytics", "prod", "analytics", False),
        ("`Prod`.`Analytics`", "Prod", "Analytics", False),
    ],
)
def test_get_tables_qualifies_unity_catalog_scopes(
    schema: str | None, expected_catalog: str, expected_schema: str, expects_session_lookup: bool
) -> None:
    driver = _RecordingSyncDriver()
    driver.default_select = [
        {
            "table_catalog": expected_catalog,
            "schema_name": expected_schema,
            "table_name": "orders",
            "table_type": "MANAGED",
        }
    ]
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    tables = dictionary.get_tables(driver, schema=schema)

    assert len(tables) == 1
    assert tables[0]["table_name"] == "orders"
    session_calls = [call for call in driver.calls if call[0].strip().startswith("SELECT current_catalog()")]
    assert bool(session_calls) is expects_session_lookup
    sql_text, params = driver.calls[-1]
    assert "system.information_schema.tables" in sql_text.lower()
    assert params == {"catalog_name": expected_catalog, "schema_name": expected_schema}


@pytest.mark.parametrize(
    ("table", "schema", "expected_params", "expects_session_lookup"),
    [
        ("orders", None, {"catalog_name": "main", "schema_name": "default", "table_name": "orders"}, True),
        ("analytics.orders", None, {"catalog_name": "main", "schema_name": "analytics", "table_name": "orders"}, True),
        (
            "prod.analytics.orders",
            None,
            {"catalog_name": "prod", "schema_name": "analytics", "table_name": "orders"},
            False,
        ),
        (
            "orders",
            "prod.analytics",
            {"catalog_name": "prod", "schema_name": "analytics", "table_name": "orders"},
            False,
        ),
        (None, "prod.analytics", {"catalog_name": "prod", "schema_name": "analytics"}, False),
    ],
)
def test_get_columns_qualifies_1_2_and_3_part_identifiers(
    table: str | None, schema: str | None, expected_params: dict[str, Any], expects_session_lookup: bool
) -> None:
    driver = _RecordingSyncDriver()
    driver.default_select = [
        {"table_name": "orders", "column_name": "id", "data_type": "BIGINT", "ordinal_position": 1}
    ]
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    columns = dictionary.get_columns(driver, table=table, schema=schema)

    assert len(columns) == 1
    assert columns[0]["column_name"] == "id"
    session_calls = [call for call in driver.calls if call[0].strip().startswith("SELECT current_catalog()")]
    assert bool(session_calls) is expects_session_lookup
    sql_text, params = driver.calls[-1]
    assert "system.information_schema.columns" in sql_text.lower()
    assert params == expected_params


@pytest.mark.parametrize(
    "fallback_error",
    [
        PermissionDeniedError("INSUFFICIENT_PERMISSIONS on system.information_schema.tables"),
        NotFoundError("TABLE_OR_VIEW_NOT_FOUND"),
        SQLParsingError("UC_NOT_ENABLED for system.information_schema"),
        OperationalError("system.information_schema is unavailable on hive_metastore"),
    ],
)
def test_get_tables_falls_back_to_show_tables_on_catalog_errors(fallback_error: Exception) -> None:
    driver = _RecordingSyncDriver()
    driver.on_select(lambda sql, _params: "system.information_schema.tables" in sql.lower(), fallback_error)
    driver.on_select(
        lambda sql, _params: sql.startswith("SHOW TABLES"),
        [
            {"database": "analytics", "tableName": "orders", "isTemporary": False},
            {"database": "analytics", "tableName": "tmp_stage", "isTemporary": True},
        ],
    )
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    tables = dictionary.get_tables(driver, schema="prod.analytics")

    assert [table["table_name"] for table in tables] == ["orders"]
    assert tables[0]["table_catalog"] == "prod"
    assert tables[0]["schema_name"] == "analytics"
    assert driver.calls[-1][0] == "SHOW TABLES IN `prod`.`analytics`"


def test_hive_metastore_uses_show_tables_and_describe_table_directly() -> None:
    driver = _RecordingSyncDriver()
    driver.on_select(
        lambda sql, _params: sql == "SHOW TABLES IN `hive_metastore`.`legacy`",
        [{"database": "legacy", "tableName": "events", "isTemporary": False}],
    )
    driver.on_select(
        lambda sql, _params: sql == "DESCRIBE TABLE `hive_metastore`.`legacy`.`events`",
        [
            {"col_name": "event_id", "data_type": "bigint", "comment": "primary key"},
            {"col_name": "payload", "data_type": "string", "comment": ""},
            {"col_name": "# Partition Information", "data_type": "", "comment": ""},
            {"col_name": "dt", "data_type": "date", "comment": ""},
        ],
    )
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    tables = dictionary.get_tables(driver, schema="hive_metastore.legacy")
    columns = dictionary.get_columns(driver, table="hive_metastore.legacy.events")

    assert [table["table_name"] for table in tables] == ["events"]
    assert [(col["column_name"], col["data_type"], col["ordinal_position"]) for col in columns] == [
        ("event_id", "bigint", 1),
        ("payload", "string", 2),
    ]
    assert all("system.information_schema" not in call[0].lower() for call in driver.calls)


def test_get_columns_schema_wide_describe_fallback_iterates_discovered_tables() -> None:
    driver = _RecordingSyncDriver()
    driver.on_select(
        lambda sql, _params: "system.information_schema." in sql.lower(),
        PermissionDeniedError("Insufficient permissions for system.information_schema"),
    )
    driver.on_select(
        lambda sql, _params: sql == "SHOW TABLES IN `prod`.`analytics`",
        [
            {"database": "analytics", "tableName": "orders", "isTemporary": False},
            {"database": "analytics", "tableName": "customers", "isTemporary": False},
        ],
    )
    driver.on_select(
        lambda sql, _params: sql == "DESCRIBE TABLE `prod`.`analytics`.`orders`",
        [{"col_name": "order_id", "data_type": "bigint", "comment": None}],
    )
    driver.on_select(
        lambda sql, _params: sql == "DESCRIBE TABLE `prod`.`analytics`.`customers`",
        [{"col_name": "customer_id", "data_type": "bigint", "comment": None}],
    )
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    columns = dictionary.get_columns(driver, schema="prod.analytics")

    assert [(col["table_name"], col["column_name"]) for col in columns] == [
        ("orders", "order_id"),
        ("customers", "customer_id"),
    ]
    executed_sql = [sql for sql, _params in driver.calls]
    assert "SHOW TABLES IN `prod`.`analytics`" in executed_sql
    assert "DESCRIBE TABLE `prod`.`analytics`.`orders`" in executed_sql
    assert "DESCRIBE TABLE `prod`.`analytics`.`customers`" in executed_sql


@pytest.mark.parametrize(
    "unexpected_error",
    [DatabaseConnectionError("warehouse socket closed"), OperationalError("warehouse cluster stopped unexpectedly")],
)
def test_unexpected_errors_propagate_without_fallback(unexpected_error: Exception) -> None:
    driver = _RecordingSyncDriver()
    driver.on_select(lambda sql, _params: "system.information_schema." in sql.lower(), unexpected_error)
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    with pytest.raises(type(unexpected_error)):
        dictionary.get_tables(driver, schema="prod.analytics")
    with pytest.raises(type(unexpected_error)):
        dictionary.get_columns(driver, table="prod.analytics.orders")
    with pytest.raises(type(unexpected_error)):
        dictionary.get_foreign_keys(driver, table="prod.analytics.orders")
    with pytest.raises(type(unexpected_error)):
        dictionary.get_constraints(driver, table="prod.analytics.orders")
    with pytest.raises(type(unexpected_error)):
        dictionary.get_schemas(driver, catalog="prod")


@pytest.mark.parametrize(("catalog", "expected_show_sql"), [(None, "SHOW SCHEMAS"), ("prod", "SHOW SCHEMAS IN `prod`")])
def test_get_schemas_queries_catalog_and_falls_back_to_show_schemas(
    catalog: str | None, expected_show_sql: str
) -> None:
    driver = _RecordingSyncDriver()
    driver.on_select(
        lambda sql, _params: "system.information_schema.schemata" in sql.lower(),
        NotFoundError("system.information_schema.schemata not found"),
    )
    driver.on_select(
        lambda sql, _params: sql == expected_show_sql,
        [{"databaseName": "default"}, {"databaseName": "information_schema"}, {"databaseName": "analytics"}],
    )
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    result = dictionary.get_schemas(driver, catalog=catalog)

    assert result.capability.support == MetadataSupport.SUPPORTED
    items = cast("tuple[dict[str, Any], ...]", result.items)
    assert [row["schema_name"] for row in items] == ["default", "analytics"]
    assert driver.calls[-1][0] == expected_show_sql


def test_get_constraints_and_foreign_keys_parse_unity_catalog_rows_and_skip_hive_metastore() -> None:
    driver = _RecordingSyncDriver()
    driver.on_select(
        lambda sql, _params: "system.information_schema.table_constraints" in sql.lower(),
        [
            {
                "catalog_name": "prod",
                "schema_name": "analytics",
                "table_name": "orders",
                "constraint_name": "pk_orders",
                "constraint_type": "PRIMARY KEY",
                "column_name": "tenant_id",
                "ordinal_position": 2,
                "enforced": "NO",
            },
            {
                "catalog_name": "prod",
                "schema_name": "analytics",
                "table_name": "orders",
                "constraint_name": "pk_orders",
                "constraint_type": "PRIMARY KEY",
                "column_name": "order_id",
                "ordinal_position": 1,
                "enforced": "NO",
            },
        ],
    )
    driver.on_select(
        lambda sql, _params: "system.information_schema.referential_constraints" in sql.lower(),
        [
            {
                "catalog_name": "prod",
                "schema_name": "analytics",
                "table_name": "orders",
                "column_name": "customer_id",
                "referenced_schema": "analytics",
                "referenced_table": "customers",
                "referenced_column": "id",
                "constraint_name": "fk_orders_customer",
                "ordinal_position": 1,
                "delete_rule": "NO_ACTION",
                "update_rule": "NO_ACTION",
            }
        ],
    )
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    constraints = dictionary.get_constraints(driver, table="prod.analytics.orders")
    constraint_items = cast("tuple[dict[str, Any], ...]", constraints.items)
    assert len(constraint_items) == 1
    assert constraint_items[0]["constraint_name"] == "pk_orders"
    assert constraint_items[0]["column_names"] == ["order_id", "tenant_id"]

    foreign_keys = dictionary.get_foreign_keys(driver, table="prod.analytics.orders")
    assert len(foreign_keys) == 1
    assert foreign_keys[0].table_name == "orders"
    assert foreign_keys[0].referenced_table == "customers"
    assert foreign_keys[0].on_delete == "NO ACTION"

    hive_constraints = dictionary.get_constraints(driver, table="hive_metastore.default.orders")
    hive_fks = dictionary.get_foreign_keys(driver, table="hive_metastore.default.orders")
    assert hive_constraints.items == ()
    assert hive_fks == []


@pytest.mark.parametrize(
    ("method_name", "expected_table"),
    [
        ("get_objects", "system.information_schema.tables"),
        ("get_views", "system.information_schema.views"),
        ("get_routines", "system.information_schema.routines"),
    ],
)
def test_metadata_domains_query_unity_catalog(method_name: str, expected_table: str) -> None:
    driver = _RecordingSyncDriver()
    driver.default_select = [{"catalog_name": "prod", "schema_name": "analytics", "object_name": "v_orders"}]
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    result = getattr(dictionary, method_name)(driver, schema="prod.analytics")

    assert result.capability.support == MetadataSupport.SUPPORTED
    assert len(result.items) == 1
    sql_text, params = driver.calls[-1]
    assert expected_table in sql_text.lower()
    assert params == {"catalog_name": "prod", "schema_name": "analytics"}


@pytest.mark.parametrize(
    ("object_name", "schema", "object_type", "expected_sql"),
    [
        ("orders", None, "table", "SHOW CREATE TABLE `orders`"),
        ("analytics.orders", None, "table", "SHOW CREATE TABLE `analytics`.`orders`"),
        ("prod.analytics.orders", None, "table", "SHOW CREATE TABLE `prod`.`analytics`.`orders`"),
        ("orders", "prod.analytics", "base table", "SHOW CREATE TABLE `prod`.`analytics`.`orders`"),
        ("`Prod`.`Sales.Area`.`Order.Items`", None, "view", "SHOW CREATE TABLE `Prod`.`Sales.Area`.`Order.Items`"),
    ],
)
def test_get_object_ddl_uses_show_create_table_with_backtick_qualification(
    object_name: str, schema: str | None, object_type: str, expected_sql: str
) -> None:
    driver = _RecordingSyncDriver()
    ddl_stmt = "CREATE TABLE prod.analytics.orders (id BIGINT) USING DELTA"
    driver.on_select(lambda sql, _params: sql == expected_sql, [{"createtab_stmt": ddl_stmt}])
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    result = dictionary.get_object_ddl(driver, object_name, schema=schema, object_type=object_type)

    assert result.status == MetadataSupport.SUPPORTED
    assert result.fidelity == MetadataFidelity.NATIVE
    assert result.source == MetadataSource.CATALOG
    assert result.ddl == ddl_stmt
    assert driver.calls[-1][0] == expected_sql


def test_get_object_ddl_empty_and_unsupported_types() -> None:
    driver = _RecordingSyncDriver()
    driver.default_select = []
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    empty_view = dictionary.get_object_ddl(driver, "v_missing", schema="prod.analytics", object_type="view")
    assert empty_view.status == MetadataSupport.UNSUPPORTED
    assert empty_view.warnings == ("SHOW CREATE TABLE returned no definition",)

    unsupported = dictionary.get_object_ddl(driver, "trg_orders", object_type="trigger")
    assert unsupported.status == MetadataSupport.UNSUPPORTED


def test_databricks_catalog_sql_matches_unity_catalog_schema() -> None:
    """Verify Databricks SQL templates use valid Unity Catalog columns and table types."""
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    routines_sql = dictionary.get_query("routines", "by_schema").raw_sql.lower()
    assert "routine_owner" not in routines_sql
    assert "created_by as owner_name" in routines_sql
    assert "external_language" in routines_sql

    tables_sql = dictionary.get_query("tables", "by_schema").raw_sql.upper()
    assert "MANAGED_SHALLOW_CLONE" in tables_sql
    assert "EXTERNAL_SHALLOW_CLONE" in tables_sql

    fk_sql = dictionary.get_query("foreign_keys", "by_schema").raw_sql.lower()
    assert "coalesce(fk.position_in_unique_constraint, fk.ordinal_position) = pk.ordinal_position" in fk_sql

    schemas_sql = dictionary.get_query("schemas", "list").raw_sql.lower()
    assert "__databricks_internal" in schemas_sql
    assert "information_schema" in schemas_sql


@pytest.mark.parametrize(
    "fallback_error",
    [
        PermissionDeniedError("INSUFFICIENT_PRIVILEGES on system.information_schema"),
        OperationalError("INSUFFICIENT_PRIVILEGES: cannot read system.information_schema"),
    ],
)
def test_objects_views_and_routines_fall_back_on_privilege_errors_and_hive_metastore(fallback_error: Exception) -> None:
    """get_objects, get_views, and get_routines fall back cleanly on privilege errors and hive_metastore."""
    driver = _RecordingSyncDriver()
    driver.on_select(lambda sql, _params: "system.information_schema." in sql.lower(), fallback_error)
    driver.on_select(
        lambda sql, _params: sql == "SHOW TABLES IN `prod`.`analytics`",
        [{"database": "analytics", "tableName": "orders", "isTemporary": False}],
    )
    driver.on_select(
        lambda sql, _params: sql == "SHOW VIEWS IN `prod`.`analytics`",
        [
            {"namespace": "analytics", "viewName": "v_orders", "isTemporary": False},
            {"namespace": "", "viewName": "tmp_session", "isTemporary": True},
        ],
    )
    dictionary = databricks_adapter_dictionary.DatabricksSyncDataDictionary()

    objects = dictionary.get_objects(driver, schema="prod.analytics")
    object_items = cast("tuple[dict[str, Any], ...]", objects.items)
    assert [item["object_name"] for item in object_items] == ["orders"]

    views = dictionary.get_views(driver, schema="prod.analytics")
    view_items = cast("tuple[dict[str, Any], ...]", views.items)
    assert [item["view_name"] for item in view_items] == ["v_orders"]

    routines = dictionary.get_routines(driver, schema="prod.analytics")
    assert routines.items == ()

    hive_driver = _RecordingSyncDriver()
    hive_driver.on_select(
        lambda sql, _params: sql == "SHOW TABLES IN `hive_metastore`.`legacy`",
        [{"database": "legacy", "tableName": "events", "isTemporary": False}],
    )
    hive_driver.on_select(
        lambda sql, _params: sql == "SHOW VIEWS IN `hive_metastore`.`legacy`",
        [{"namespace": "legacy", "viewName": "v_events", "isTemporary": False}],
    )
    assert [
        item["object_name"]
        for item in cast(
            "tuple[dict[str, Any], ...]", dictionary.get_objects(hive_driver, schema="hive_metastore.legacy").items
        )
    ] == ["events"]
    assert [
        item["view_name"]
        for item in cast(
            "tuple[dict[str, Any], ...]", dictionary.get_views(hive_driver, schema="hive_metastore.legacy").items
        )
    ] == ["v_events"]
    assert dictionary.get_routines(hive_driver, schema="hive_metastore.legacy").items == ()
    assert all("system.information_schema" not in call[0].lower() for call in hive_driver.calls)
