"""Unit tests for BigQuery and Spanner metadata packs."""

from inspect import isawaitable
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pytest
from sqlglot import exp

import sqlspec.data_dictionary.dialects.bigquery as bigquery_dialect_pkg
from sqlspec.adapters.bigquery import data_dictionary as bigquery_data_dictionary
from sqlspec.adapters.spanner.data_dictionary import SpannerAsyncDataDictionary, SpannerSyncDataDictionary
from sqlspec.data_dictionary import (
    MetadataFidelity,
    MetadataRisk,
    MetadataSource,
    MetadataSupport,
    SystemMetadataRedactionPolicy,
    get_data_dictionary_loader,
    get_dialect_config,
)
from sqlspec.data_dictionary.dialects.bigquery import BigQueryAsyncDataDictionary, BigQuerySyncDataDictionary
from sqlspec.data_dictionary.dialects.spanner.config import SPANNER_CONFIG, SPANNER_FEATURE_FLAGS


class _FakeBigQueryDriver:
    """Minimal sync driver recording data-dictionary statements."""

    def __init__(self) -> None:
        self.select_calls: list[tuple[Any, dict[str, Any]]] = []

    def select(self, statement: Any, **kwargs: Any) -> list[dict[str, Any]]:
        """Record SELECT calls and return no rows."""
        self.select_calls.append((statement, kwargs))
        return []


class _FakeDatabaseAdminApi:
    """Minimal Database Admin API returning static DDL statements."""

    def __init__(self) -> None:
        self.requested: list[str] = []

    def get_database_ddl(self, *, database: str) -> SimpleNamespace:
        self.requested.append(database)
        return SimpleNamespace(statements=["CREATE TABLE Singers (SingerId INT64) PRIMARY KEY (SingerId)"])


class _FakeSpannerDatabase:
    """Minimal Spanner database exposing its instance client's Admin API."""

    def __init__(self) -> None:
        self.name = "projects/p/instances/i/databases/d"
        self.admin_api = _FakeDatabaseAdminApi()
        self._instance = SimpleNamespace(_client=SimpleNamespace(database_admin_api=self.admin_api))


class _FakeSpannerDriver:
    """Minimal Spanner driver exposing the database object."""

    def __init__(self) -> None:
        self.database = _FakeSpannerDatabase()


def test_bigquery_qualifier_parses_project_dataset_region() -> None:
    """BigQuery metadata scope keeps project, dataset, and region separate."""
    assert hasattr(bigquery_data_dictionary, "BigQueryMetadataScope")
    BigQueryDataDictionary = bigquery_data_dictionary.BigQueryDataDictionary
    BigQueryMetadataScope = bigquery_data_dictionary.BigQueryMetadataScope

    scope = BigQueryMetadataScope.from_schema("analytics.events", region="us")

    assert scope.project == "analytics"
    assert scope.dataset == "events"
    assert scope.region == "us"
    assert scope.dataset_information_schema_table("TABLES") == "`analytics.events.INFORMATION_SCHEMA.TABLES`"
    assert (
        scope.region_information_schema_table("JOBS_BY_PROJECT")
        == "`analytics.region-us.INFORMATION_SCHEMA.JOBS_BY_PROJECT`"
    )

    dictionary = BigQueryDataDictionary()
    driver = _FakeBigQueryDriver()

    dictionary.get_tables(cast(Any, driver), schema="analytics.events")

    query_text = str(driver.select_calls[0][0])
    assert "`analytics.events.INFORMATION_SCHEMA.TABLES`" in query_text
    assert driver.select_calls[0][1]["schema_name"] == "events"


def test_bigquery_indexes_include_search_and_vector_indexes() -> None:
    """BigQuery exposes search and vector index query packs instead of an empty stub."""
    loader = get_data_dictionary_loader()

    search_query = loader.get_domain_query("bigquery", "indexes", "search_by_dataset")
    vector_query = loader.get_domain_query("bigquery", "indexes", "vector_by_dataset")

    assert search_query.is_supported is True
    assert vector_query.is_supported is True
    assert search_query.query_text is not None
    assert vector_query.query_text is not None
    assert "{search_indexes_table}" in search_query.query_text
    assert "{search_index_columns_table}" in search_query.query_text
    assert "{vector_indexes_table}" in vector_query.query_text
    assert "{vector_index_columns_table}" in vector_query.query_text


def test_bigquery_information_schema_reports_billing_and_region_warnings() -> None:
    """BigQuery metadata capabilities surface billing, cache, region, and IAM caveats."""
    profile = bigquery_data_dictionary.BigQueryDataDictionary().get_metadata_capabilities(cast(Any, object()))

    objects = profile.get("objects")
    system = profile.get("system")
    privileges = profile.get("privileges")

    assert objects.support == MetadataSupport.SUPPORTED
    assert MetadataRisk.BILLED in objects.risks
    assert any("not cached" in warning for warning in objects.warnings)
    assert any("dataset or region" in warning for warning in objects.warnings)
    assert system.source == MetadataSource.SYSTEM_VIEW
    assert MetadataRisk.PRIVILEGED in system.risks
    assert MetadataRisk.BILLED in system.risks
    assert any("region" in warning for warning in system.warnings)
    assert MetadataRisk.REDACTED in privileges.risks
    assert any("inherited IAM" in warning for warning in privileges.warnings)


def test_spanner_mode_does_not_reuse_googlesql_for_postgresql() -> None:
    """PostgreSQL-dialect Spanner metadata routes to PostgreSQL query templates and reports supported."""
    loader = get_data_dictionary_loader()

    googlesql = loader.get_domain_query("spanner", "tables", "by_schema", mode="googlesql")
    postgresql = loader.get_domain_query("spanner", "tables", "by_schema", mode="postgresql")
    dictionary = SpannerSyncDataDictionary()
    profile = dictionary.get_metadata_capabilities(cast(Any, object()), mode="postgresql")
    alias_profile = dictionary.get_metadata_capabilities(cast(Any, object()), mode="spanner_postgresql")
    unknown_profile = dictionary.get_metadata_capabilities(cast(Any, object()), mode="unknown")

    assert googlesql.is_supported is True
    assert googlesql.mode == "googlesql"
    assert postgresql.is_supported is True
    assert postgresql.mode == "postgresql"
    assert postgresql.capability.support == MetadataSupport.SUPPORTED
    assert profile.get("tables").support == MetadataSupport.SUPPORTED
    assert alias_profile.get("tables") == profile.get("tables")
    assert googlesql.sql != postgresql.sql
    assert unknown_profile.get("tables").support == MetadataSupport.UNSUPPORTED
    assert MetadataRisk.VERSION_GATED in unknown_profile.get("tables").risks


def test_spanner_nullable_schema_queries_cast_bind_as_string() -> None:
    """Spanner must not infer a nullable schema bind as both INT64 and STRING."""
    dictionary = SpannerSyncDataDictionary()

    for domain in ("tables", "columns", "indexes", "foreign_keys"):
        query_text = dictionary.get_query_text(domain, "by_schema")

        assert "CAST(:schema_name AS STRING) IS NULL" in query_text
        assert ":schema_name IS NULL" not in query_text


def test_spanner_get_ddl_uses_admin_api_capability() -> None:
    """Spanner native DDL is modeled as Admin API metadata, not SQL text."""
    driver = _FakeSpannerDriver()
    dictionary = SpannerSyncDataDictionary()

    result = dictionary.get_ddl(cast(Any, driver), "Singers")
    ddl_capability = dictionary.get_metadata_capabilities(cast(Any, driver)).get("ddl")

    assert result.status == MetadataSupport.SUPPORTED
    assert result.source == MetadataSource.NATIVE_API
    assert result.fidelity == MetadataFidelity.NATIVE
    assert result.ddl == "CREATE TABLE Singers (SingerId INT64) PRIMARY KEY (SingerId)"
    assert driver.database.admin_api.requested == ["projects/p/instances/i/databases/d"]
    assert ddl_capability.source == MetadataSource.NATIVE_API
    assert MetadataRisk.PRIVILEGED in ddl_capability.risks


def test_spanner_googlesql_queries_use_lowercase_aliases_and_safe_binds() -> None:
    """Spanner GoogleSQL query packs must use lowercase aliases and :schema_name binds."""
    loader = get_data_dictionary_loader()
    objects_sql = loader.get_domain_query_text("spanner", "objects", "by_schema", mode="googlesql")
    constraints_sql = loader.get_domain_query_text("spanner", "constraints", "by_schema", mode="googlesql")
    sequences_sql = loader.get_domain_query_text("spanner", "sequences", "by_schema", mode="googlesql")
    system_sql = loader.get_domain_query_text("spanner", "system", "query_stats_top", mode="googlesql")

    assert objects_sql is not None
    assert "@schema_name" not in objects_sql
    assert "CAST(:schema_name AS STRING) IS NULL" in objects_sql
    assert "AS table_name" in objects_sql
    assert constraints_sql is not None and "AS constraint_name" in constraints_sql
    assert sequences_sql is not None and "AS sequence_name" in sequences_sql
    assert system_sql is not None and "AS query_text" in system_sql

    redacted_row, redacted_fields = SystemMetadataRedactionPolicy(redact_sql_text=True).redact_row({
        "text": "SELECT 1",
        "query_text": "SELECT 2",
    })
    assert redacted_row["text"] == "[REDACTED]"
    assert redacted_row["query_text"] == "[REDACTED]"
    assert set(redacted_fields) == {"text", "query_text"}


def test_bigquery_tables_and_constraints_avoid_self_fk_recursion_and_cartesian_joins() -> None:
    """BigQuery tables and constraints SQL avoid self-FK infinite recursion and composite Cartesian joins."""
    loader = get_data_dictionary_loader()
    tables_sql = loader.get_domain_query_text("bigquery", "tables", "by_schema")
    constraints_sql = loader.get_domain_query_text("bigquery", "constraints", "by_dataset")

    assert tables_sql is not None
    assert "pk_kcu.table_name <> kcu.table_name" in tables_sql
    assert "LEFT JOIN dependency_levels" in tables_sql
    assert constraints_sql is not None
    assert "pk_kcu.ordinal_position" in constraints_sql
    assert "ccu.column_name = kcu.column_name" in constraints_sql


async def test_bigquery_async_data_dictionary_parity() -> None:
    """BigQueryAsyncDataDictionary mirrors BigQuerySyncDataDictionary against async drivers."""
    assert "BigQueryAsyncDataDictionary" in bigquery_dialect_pkg.__all__
    assert "BigQueryAsyncDataDictionary" in dir(bigquery_dialect_pkg)

    sync_dict = BigQuerySyncDataDictionary()
    async_dict = BigQueryAsyncDataDictionary()

    async_driver = Mock()
    async_driver._default_query_job_config = SimpleNamespace(default_dataset="proj.analytics")
    async_driver.select = AsyncMock(
        side_effect=[
            [{"table_name": "events", "schema_name": "analytics"}],
            [{"column_name": "id", "data_type": "INT64", "table_name": "events"}],
            [{"index_name": "idx_search", "table_name": "events", "columns": ["body"]}],
            [{"index_name": "idx_vec", "table_name": "events", "columns": ["embedding"]}],
            [
                {
                    "table_name": "events",
                    "column_name": "user_id",
                    "referenced_table": "users",
                    "referenced_column": "id",
                }
            ],
            [
                {
                    "object_name": "events",
                    "object_type": "table",
                    "schema_name": "analytics",
                    "catalog_name": "proj",
                    "ddl": "CREATE TABLE `proj.analytics.events` (id INT64);",
                }
            ],
            [
                {
                    "object_name": "events",
                    "object_type": "BASE TABLE",
                    "schema_name": "analytics",
                    "ddl": "CREATE TABLE events (id INT64);",
                },
                {
                    "object_name": "active_events",
                    "object_type": "VIEW",
                    "schema_name": "analytics",
                    "ddl": "CREATE VIEW active_events AS SELECT * FROM events;",
                },
            ],
        ]
    )

    assert await async_dict.get_version(async_driver) is None
    assert await async_dict.get_feature_flag(async_driver, "supports_json") is sync_dict.get_feature_flag(
        Mock(), "supports_json"
    )
    assert await async_dict.get_optimal_type(async_driver, "json") == sync_dict.get_optimal_type(Mock(), "json")

    caps = await async_dict.get_metadata_capabilities(async_driver)
    sync_caps = sync_dict.get_metadata_capabilities(Mock())
    assert tuple(c.domain for c in caps.capabilities) == tuple(c.domain for c in sync_caps.capabilities)

    tables = await async_dict.get_tables(async_driver)
    assert tables == [{"table_name": "events", "schema_name": "analytics"}]

    columns = await async_dict.get_columns(async_driver, table="events")
    assert columns == [{"column_name": "id", "data_type": "INT64", "table_name": "events"}]

    indexes = await async_dict.get_indexes(async_driver, table="events")
    assert [idx["index_name"] for idx in indexes] == ["idx_search", "idx_vec"]

    fks = await async_dict.get_foreign_keys(async_driver, table="events")
    assert len(fks) == 1

    ddl = await async_dict._get_native_object_ddl(
        async_driver, "events", schema=None, object_type="table", include_dependencies=False, redact=False
    )
    assert ddl is not None
    assert ddl.status == MetadataSupport.SUPPORTED
    assert ddl.ddl == "CREATE TABLE `proj.analytics.events` (id INT64);"

    schema_ddl = await async_dict._get_native_schema_ddl(async_driver, None, include_dependencies=True, redact=False)
    assert schema_ddl is not None
    assert len(schema_ddl) == 2
    assert len(schema_ddl[1].dependencies) == 1


@pytest.mark.parametrize("object_type", ["table(", ".*", "t.ble"])
def test_spanner_get_ddl_treats_object_type_as_literal_text(object_type: str) -> None:
    """Spanner DDL matching escapes regex metacharacters in object_type."""
    dictionary = SpannerSyncDataDictionary()

    result = dictionary.get_ddl(cast(Any, _FakeSpannerDriver()), "Singers", object_type=object_type)

    assert result.status != MetadataSupport.SUPPORTED
    assert result.ddl is None


@pytest.mark.parametrize("object_type", ["table", "TABLE", " table "])
def test_spanner_get_ddl_matches_object_type_case_insensitively(object_type: str) -> None:
    """Spanner DDL matching preserves case-insensitive and whitespace-trimmed object_type matching."""
    dictionary = SpannerSyncDataDictionary()

    result = dictionary.get_ddl(cast(Any, _FakeSpannerDriver()), "Singers", object_type=object_type)

    assert result.ddl == "CREATE TABLE Singers (SingerId INT64) PRIMARY KEY (SingerId)"


@pytest.mark.parametrize(
    ("object_type", "object_name", "expected_ddl"),
    [
        ("index", "SingersByName", "CREATE INDEX SingersByName ON Singers(Name)"),
        ("search_index", "SingersSearch", "CREATE SEARCH INDEX SingersSearch ON Singers(NameTokens)"),
    ],
)
def test_spanner_get_ddl_matches_index_and_multiword_object_types(
    object_type: str, object_name: str, expected_ddl: str
) -> None:
    """Spanner DDL matching preserves index and underscore-separated multi-word object types."""
    statements = [
        "CREATE TABLE Singers (SingerId INT64) PRIMARY KEY (SingerId)",
        "CREATE INDEX SingersByName ON Singers(Name)",
        "CREATE SEARCH INDEX SingersSearch ON Singers(NameTokens)",
    ]
    admin_api = SimpleNamespace(get_database_ddl=lambda *, database: SimpleNamespace(statements=statements))
    driver = SimpleNamespace(
        database=SimpleNamespace(name="projects/p/instances/i/databases/d", database_admin_api=admin_api)
    )
    dictionary = SpannerSyncDataDictionary()

    result = dictionary.get_ddl(cast(Any, driver), object_name, object_type=object_type)

    assert result.status == MetadataSupport.SUPPORTED
    assert result.ddl == expected_ddl


class _StaticDdlAdminApi:
    """Database Admin API double returning fixed DDL statements."""

    def __init__(self, statements: list[str]) -> None:
        self.statements = statements

    def get_database_ddl(self, *, database: str) -> SimpleNamespace:
        return SimpleNamespace(statements=self.statements)


class _AsyncStaticDdlAdminApi:
    """Awaitable Database Admin API double returning fixed DDL statements."""

    def __init__(self, statements: list[str]) -> None:
        self.statements = statements

    async def get_database_ddl(self, *, database: str) -> SimpleNamespace:
        return SimpleNamespace(statements=self.statements)


_SINGER_NAMES_VIEW_DDL = "CREATE VIEW SingerNames SQL SECURITY INVOKER AS SELECT s.SingerId FROM Singers s"


@pytest.mark.parametrize(
    ("dictionary_type", "admin_api_type"),
    [(SpannerSyncDataDictionary, _StaticDdlAdminApi), (SpannerAsyncDataDictionary, _AsyncStaticDdlAdminApi)],
    ids=["sync", "async"],
)
@pytest.mark.parametrize(
    ("statements", "object_name", "expected_ddl"),
    [
        ([_SINGER_NAMES_VIEW_DDL], "SingerNames", _SINGER_NAMES_VIEW_DDL),
        ([_SINGER_NAMES_VIEW_DDL], "Missing", None),
        ([], "SingerNames", None),
    ],
    ids=["match", "no-match", "no-statements"],
)
async def test_spanner_get_ddl_selects_view_statement(
    dictionary_type: Any, admin_api_type: Any, statements: list[str], object_name: str, expected_ddl: "str | None"
) -> None:
    """Spanner view DDL comes from the matching Admin API statement, or is reported unsupported."""
    database = SimpleNamespace(name="projects/p/instances/i/databases/d", database_admin_api=admin_api_type(statements))
    pending = dictionary_type().get_ddl(cast(Any, SimpleNamespace(database=database)), object_name, object_type="view")
    result = await pending if isawaitable(pending) else pending

    assert result.ddl == expected_ddl
    assert result.source == MetadataSource.NATIVE_API
    assert result.identity.name == object_name
    assert result.identity.object_type == "view"
    assert result.identity.dialect == "spanner"
    assert any("Database Admin API" in warning for warning in result.warnings)
    if expected_ddl is None:
        assert result.status == MetadataSupport.UNSUPPORTED
    else:
        assert result.status == MetadataSupport.SUPPORTED
        assert result.fidelity == MetadataFidelity.NATIVE


def test_spanner_supports_for_update_feature_flag() -> None:
    """Verify that Spanner feature flag supports_for_update evaluates to False."""
    assert SPANNER_FEATURE_FLAGS["supports_for_update"] is False
    assert SPANNER_CONFIG.get_feature_flag("supports_for_update") is False

    dictionary = SpannerSyncDataDictionary()
    assert dictionary.get_feature_flag(None, "supports_for_update") is False


def test_spanner_type_mappings_include_float32_and_tokenlist() -> None:
    """Verify that Spanner config includes float32 and tokenlist mappings."""
    cfg = get_dialect_config("spanner")
    assert cfg.get_optimal_type("float32") == "FLOAT32"
    assert cfg.get_optimal_type("tokenlist") == "TOKENLIST"
    assert isinstance(exp.DataType.build("FLOAT32", dialect="spanner"), exp.DataType)


@pytest.mark.parametrize(
    ("dictionary_type", "mode", "expected"),
    [
        (SpannerSyncDataDictionary, "postgresql", "public"),
        (SpannerSyncDataDictionary, "googlesql", ""),
        (SpannerAsyncDataDictionary, "postgresql", "public"),
        (SpannerAsyncDataDictionary, "googlesql", ""),
    ],
)
def test_spanner_resolve_schema_defaults_by_mode(dictionary_type: type[Any], mode: str, expected: str) -> None:
    """PostgreSQL-dialect Spanner defaults None schema to public while GoogleSQL stays empty."""
    assert dictionary_type(mode=mode).resolve_schema(None) == expected


@pytest.mark.parametrize(
    ("dictionary_type", "is_async"), [(SpannerSyncDataDictionary, False), (SpannerAsyncDataDictionary, True)]
)
async def test_spanner_nullable_binds_use_typed_parameters(dictionary_type: type[Any], is_async: bool) -> None:
    """Spanner sequences, change streams, and system metadata wrap nullable binds in TypedParameter."""
    import datetime as dt

    from sqlspec.core import TypedParameter
    from sqlspec.data_dictionary import SystemMetadataRequest

    driver = Mock(select=AsyncMock(return_value=[]) if is_async else Mock(return_value=[]))
    dictionary = dictionary_type()

    pending_seq = dictionary.get_sequences(driver, schema=None, sequence_name=None)
    if is_async:
        await pending_seq
    seq_kwargs = driver.select.call_args.kwargs
    assert isinstance(seq_kwargs["sequence_name"], TypedParameter)
    assert seq_kwargs["sequence_name"].original_type is str

    pending_cs = dictionary.get_change_streams(driver, schema=None, stream_name=None)
    if is_async:
        await pending_cs
    cs_kwargs = driver.select.call_args.kwargs
    assert isinstance(cs_kwargs["change_stream_name"], TypedParameter)
    assert cs_kwargs["change_stream_name"].original_type is str

    pending_sys = dictionary.get_system_metadata(
        driver, SystemMetadataRequest("table_sizes", include_system=True, table=None)
    )
    if is_async:
        await pending_sys
    sys_kwargs = driver.select.call_args.kwargs
    assert isinstance(sys_kwargs["interval_end_after"], TypedParameter)
    assert sys_kwargs["interval_end_after"].original_type is dt.datetime
    assert isinstance(sys_kwargs["table_name"], TypedParameter)
    assert sys_kwargs["table_name"].original_type is str


@pytest.mark.parametrize(
    ("dialect", "domain", "query_name", "mode", "required_fragments", "forbidden_fragments"),
    [
        (
            "spanner",
            "indexes",
            "by_schema",
            None,
            ("index_type = 'PRIMARY_KEY'", "ordinal_position IS NOT NULL", "IGNORE NULLS"),
            ("is_primary_key",),
        ),
        (
            "spanner",
            "indexes",
            "by_schema",
            "googlesql",
            ("INDEX_TYPE = 'PRIMARY_KEY' AS is_primary", "ic.ORDINAL_POSITION IS NOT NULL", "IGNORE NULLS"),
            (),
        ),
        (
            "spanner",
            "indexes",
            "by_schema",
            "postgresql",
            (
                "index_type = 'PRIMARY_KEY' AS is_primary",
                "ic.ordinal_position IS NOT NULL",
                "FILTER (WHERE ic.column_name IS NOT NULL)",
                "ARRAY[]::text[]",
            ),
            (),
        ),
        (
            "spanner",
            "indexes",
            "by_table",
            "postgresql",
            (
                "index_type = 'PRIMARY_KEY' AS is_primary",
                "ic.ordinal_position IS NOT NULL",
                "FILTER (WHERE ic.column_name IS NOT NULL)",
                "ARRAY[]::text[]",
            ),
            (),
        ),
        ("spanner", "tables", "by_schema", "googlesql", ("TABLE_TYPE = 'BASE TABLE'",), ()),
        ("spanner", "tables", "by_table", "googlesql", ("TABLE_TYPE = 'BASE TABLE'",), ()),
        ("spanner", "tables", "by_schema", "postgresql", ("table_type = 'BASE TABLE'",), ()),
        ("spanner", "tables", "by_table", "postgresql", ("table_type = 'BASE TABLE'",), ()),
        (
            "bigquery",
            "indexes",
            "search_by_dataset",
            None,
            ("si.index_schema AS schema_name", "IGNORE NULLS"),
            ("si.index_catalog AS schema_name",),
        ),
        (
            "bigquery",
            "indexes",
            "vector_by_dataset",
            None,
            ("vi.index_schema AS schema_name", "IGNORE NULLS"),
            ("vi.index_catalog AS schema_name",),
        ),
        (
            "bigquery",
            "foreign_keys",
            "by_schema",
            None,
            (
                "kcu.constraint_catalog = rc.constraint_catalog",
                "kcu.constraint_schema = rc.constraint_schema",
                "ORDER BY",
            ),
            (),
        ),
        (
            "bigquery",
            "foreign_keys",
            "by_table",
            None,
            (
                "rc.unique_constraint_catalog = pk_kcu.constraint_catalog",
                "rc.unique_constraint_schema = pk_kcu.constraint_schema",
                "ORDER BY",
            ),
            (),
        ),
    ],
)
def test_spanner_and_bigquery_catalog_sql_contracts(
    dialect: str,
    domain: str,
    query_name: str,
    mode: str | None,
    required_fragments: tuple[str, ...],
    forbidden_fragments: tuple[str, ...],
) -> None:
    """Spanner and BigQuery catalog SQL filter base tables, storing columns, nulls, and join keys."""
    query_text = get_data_dictionary_loader().get_domain_query_text(dialect, domain, query_name, mode=mode) or ""

    assert query_text
    assert all(fragment in query_text for fragment in required_fragments)
    assert all(fragment not in query_text for fragment in forbidden_fragments)


@pytest.mark.parametrize(
    ("statement", "object_name", "object_type"),
    [
        ("CREATE TABLE `my-schema`.`orders` (id INT64) PRIMARY KEY (id);", "orders", "table"),
        ('CREATE TABLE "my$schema"."orders" (id INT64) PRIMARY KEY (id);', "orders", "table"),
        ("CREATE VIEW `prod-analytics`.`active_orders` AS SELECT 1;", "active_orders", "view"),
    ],
)
def test_select_spanner_ddl_matches_quoted_special_schema_names_and_caches_pattern(
    statement: str, object_name: str, object_type: str
) -> None:
    """_select_spanner_ddl_for_object matches hyphenated and $-containing quoted schemas using cached regexes."""
    from sqlspec.data_dictionary.dialects.spanner.dictionary import (
        _compile_spanner_ddl_pattern,
        _select_spanner_ddl_for_object,
    )

    assert _select_spanner_ddl_for_object((statement,), object_name, object_type=object_type) == statement
    first_pattern = _compile_spanner_ddl_pattern(object_name, object_type)
    second_pattern = _compile_spanner_ddl_pattern(object_name, object_type)
    assert first_pattern is second_pattern


@pytest.mark.parametrize(
    ("project", "dataset", "expected"),
    [(None, None, ""), (None, "events", "`events`."), ("analytics", "events", "`analytics.events`.")],
)
def test_bigquery_metadata_scope_dataset_prefix_warns(project: str | None, dataset: str | None, expected: str) -> None:
    """BigQueryMetadataScope.dataset_prefix warns while preserving its formatted output."""
    scope = bigquery_data_dictionary.BigQueryMetadataScope(project=project, dataset=dataset)

    with pytest.warns(DeprecationWarning, match="BigQueryMetadataScope.dataset_prefix"):
        prefix = scope.dataset_prefix()

    assert prefix == expected
