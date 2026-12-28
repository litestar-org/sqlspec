"""Unit tests for EXPLAIN plan support.

This module tests the EXPLAIN statement building functionality including:
1. ExplainOptions - Configuration options for EXPLAIN statements
2. ExplainFormat - Output format enumeration
3. Explain builder - Fluent interface for building EXPLAIN statements
4. Dialect-specific SQL generation
5. Integration with QueryBuilders (Select, Insert, Update, Delete, Merge)
6. SQLFactory integration
7. SQL class integration
"""

from collections.abc import Callable
from typing import Any

import pytest
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres

from sqlspec.builder import (
    Delete,
    Explain,
    Insert,
    Merge,
    Select,
    SQLFactory,
    Update,
    build_bigquery_explain,
    build_duckdb_explain,
    build_explain_sql,
    build_generic_explain,
    build_mysql_explain,
    build_oracle_explain,
    build_postgres_explain,
    build_sqlite_explain,
    normalize_dialect_name,
    sql,
)
from sqlspec.core import SQL
from sqlspec.core.explain import ExplainFormat, ExplainOptions
from sqlspec.core.statement import StatementConfig
from sqlspec.exceptions import SQLBuilderError

# pyright: reportPrivateUsage=false
# mypy: disable-error-code="comparison-overlap,arg-type"


@pytest.mark.parametrize(
    ("fmt", "expected"),
    [
        pytest.param(ExplainFormat.TEXT, "text", id="text"),
        pytest.param(ExplainFormat.JSON, "json", id="json"),
        pytest.param(ExplainFormat.XML, "xml", id="xml"),
        pytest.param(ExplainFormat.YAML, "yaml", id="yaml"),
        pytest.param(ExplainFormat.TREE, "tree", id="tree"),
        pytest.param(ExplainFormat.TRADITIONAL, "traditional", id="traditional"),
    ],
)
def test_explain_format_values(fmt: ExplainFormat, expected: str) -> None:
    """Verify ExplainFormat enumeration members expose expected string values."""
    assert fmt.value == expected


def test_explain_format_is_string_enum() -> None:
    """Test ExplainFormat inherits from str."""
    assert isinstance(ExplainFormat.TEXT, str)
    assert ExplainFormat.JSON == "json"


def test_explain_format_creation_from_string() -> None:
    """Test ExplainFormat can be created from lowercase string."""
    assert ExplainFormat("json") == ExplainFormat.JSON
    assert ExplainFormat("xml") == ExplainFormat.XML


def test_explain_options_default_values() -> None:
    """Test ExplainOptions has correct default values."""
    options = ExplainOptions()

    assert options.analyze is False
    assert options.verbose is False
    assert options.format is None
    assert options.costs is None
    assert options.buffers is None
    assert options.timing is None
    assert options.summary is None
    assert options.memory is None
    assert options.settings is None
    assert options.wal is None
    assert options.generic_plan is None


@pytest.mark.parametrize(
    ("kwargs", "expected_attrs"),
    [
        pytest.param({"analyze": True}, {"analyze": True, "verbose": False}, id="analyze"),
        pytest.param({"verbose": True}, {"verbose": True, "analyze": False}, id="verbose"),
        pytest.param({"format": ExplainFormat.JSON}, {"format": ExplainFormat.JSON}, id="format-enum"),
        pytest.param({"format": "json"}, {"format": ExplainFormat.JSON}, id="format-lowercase-str"),
        pytest.param({"format": "JSON"}, {"format": ExplainFormat.JSON}, id="format-uppercase-str"),
        pytest.param({"costs": False, "buffers": False}, {"costs": False, "buffers": False}, id="explicit-false"),
    ],
)
def test_explain_options_init_overrides(kwargs: dict[str, Any], expected_attrs: dict[str, Any]) -> None:
    """Verify ExplainOptions normalizes format strings and stores boolean overrides."""
    options = ExplainOptions(**kwargs)
    for attr, expected in expected_attrs.items():
        assert getattr(options, attr) == expected


def test_explain_options_with_all_boolean_options() -> None:
    """Test ExplainOptions with all boolean options set."""
    options = ExplainOptions(
        analyze=True,
        verbose=True,
        costs=True,
        buffers=True,
        timing=True,
        summary=True,
        memory=True,
        settings=True,
        wal=True,
        generic_plan=True,
    )

    assert options.analyze is True
    assert options.verbose is True
    assert options.costs is True
    assert options.buffers is True
    assert options.timing is True
    assert options.summary is True
    assert options.memory is True
    assert options.settings is True
    assert options.wal is True
    assert options.generic_plan is True


@pytest.mark.parametrize(
    ("init_kwargs", "copy_kwargs", "expected_copy", "expected_original"),
    [
        pytest.param(
            {"analyze": True, "format": ExplainFormat.JSON},
            {},
            {"analyze": True, "format": ExplainFormat.JSON},
            {"analyze": True, "format": ExplainFormat.JSON},
            id="no-overrides",
        ),
        pytest.param({"analyze": False}, {"analyze": True}, {"analyze": True}, {"analyze": False}, id="analyze"),
        pytest.param(
            {"format": ExplainFormat.TEXT},
            {"format": ExplainFormat.JSON},
            {"format": ExplainFormat.JSON},
            {"format": ExplainFormat.TEXT},
            id="format",
        ),
        pytest.param(
            {"analyze": False, "verbose": False, "costs": None},
            {"analyze": True, "verbose": True, "buffers": True},
            {"analyze": True, "verbose": True, "buffers": True, "costs": None},
            {"analyze": False, "verbose": False, "buffers": None, "costs": None},
            id="multiple",
        ),
    ],
)
def test_explain_options_copy(
    init_kwargs: dict[str, Any],
    copy_kwargs: dict[str, Any],
    expected_copy: dict[str, Any],
    expected_original: dict[str, Any],
) -> None:
    """Verify ExplainOptions.copy() returns a new instance without mutating the original."""
    original = ExplainOptions(**init_kwargs)
    copied = original.copy(**copy_kwargs)

    assert copied is not original
    if not copy_kwargs:
        assert copied == original
    for attr, expected in expected_copy.items():
        assert getattr(copied, attr) == expected
    for attr, expected in expected_original.items():
        assert getattr(original, attr) == expected


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        pytest.param({}, {}, id="empty"),
        pytest.param({"analyze": True}, {"analyze": True}, id="analyze"),
        pytest.param({"verbose": True}, {"verbose": True}, id="verbose"),
        pytest.param({"format": ExplainFormat.JSON}, {"format": "JSON"}, id="format"),
        pytest.param(
            {"costs": True, "buffers": False, "timing": True},
            {"costs": True, "buffers": False, "timing": True},
            id="booleans",
        ),
        pytest.param(
            {
                "analyze": True,
                "verbose": True,
                "format": ExplainFormat.JSON,
                "costs": True,
                "buffers": True,
                "timing": True,
                "summary": True,
                "memory": True,
                "settings": True,
                "wal": True,
                "generic_plan": True,
            },
            {
                "analyze": True,
                "verbose": True,
                "format": "JSON",
                "costs": True,
                "buffers": True,
                "timing": True,
                "summary": True,
                "memory": True,
                "settings": True,
                "wal": True,
                "generic_plan": True,
            },
            id="full",
        ),
    ],
)
def test_explain_options_to_dict(kwargs: dict[str, Any], expected: dict[str, Any]) -> None:
    """Verify ExplainOptions.to_dict() emits only configured options with uppercase format names."""
    assert ExplainOptions(**kwargs).to_dict() == expected


def test_explain_options_equality_same_values() -> None:
    """Test ExplainOptions equality with same values."""
    assert ExplainOptions(analyze=True, format=ExplainFormat.JSON) == ExplainOptions(
        analyze=True, format=ExplainFormat.JSON
    )


def test_explain_options_equality_different_values() -> None:
    """Test ExplainOptions inequality with different values."""
    assert ExplainOptions(analyze=True) != ExplainOptions(analyze=False)


def test_explain_options_equality_non_explain_options() -> None:
    """Test ExplainOptions inequality with non-ExplainOptions object."""
    options = ExplainOptions()

    assert options != "not an ExplainOptions"
    assert options != 123
    assert options is not None
    assert (options == None) is False  # noqa: E711


def test_explain_options_hash_same_values() -> None:
    """Test ExplainOptions hash is same for equal objects."""
    assert hash(ExplainOptions(analyze=True, format=ExplainFormat.JSON)) == hash(
        ExplainOptions(analyze=True, format=ExplainFormat.JSON)
    )


def test_explain_options_hash_different_values() -> None:
    """Test ExplainOptions hash differs for different objects."""
    assert hash(ExplainOptions(analyze=True)) != hash(ExplainOptions(analyze=False))


def test_explain_options_hash_usable_in_set() -> None:
    """Test ExplainOptions can be used in sets."""
    option_set = {ExplainOptions(analyze=True), ExplainOptions(analyze=True), ExplainOptions(analyze=False)}

    assert len(option_set) == 2


@pytest.mark.parametrize(
    ("kwargs", "expected_exact", "expected_substrings"),
    [
        pytest.param({}, "ExplainOptions()", (), id="empty"),
        pytest.param({"analyze": True}, None, ("analyze=True",), id="analyze"),
        pytest.param({"format": ExplainFormat.JSON}, None, ("format='json'",), id="format"),
        pytest.param(
            {"analyze": True, "verbose": True, "costs": True},
            None,
            ("analyze=True", "verbose=True", "costs=True"),
            id="multiple",
        ),
    ],
)
def test_explain_options_repr(
    kwargs: dict[str, Any], expected_exact: str | None, expected_substrings: tuple[str, ...]
) -> None:
    """Verify ExplainOptions.__repr__ formats empty and populated option sets."""
    repr_str = repr(ExplainOptions(**kwargs))
    if expected_exact is not None:
        assert repr_str == expected_exact
    for token in expected_substrings:
        assert token in repr_str


def test_explain_basic_construction_from_string() -> None:
    """Test Explain construction from SQL string."""
    explain = Explain("SELECT * FROM users")

    assert explain._statement_sql == "SELECT * FROM users"
    assert explain._dialect is None
    assert explain._options == ExplainOptions()


def test_explain_construction_with_dialect() -> None:
    """Test Explain construction with dialect."""
    explain = Explain("SELECT * FROM users", dialect="postgres")

    assert explain._dialect == "postgres"


def test_explain_construction_with_options() -> None:
    """Test Explain construction with ExplainOptions."""
    options = ExplainOptions(analyze=True, verbose=True)
    explain = Explain("SELECT * FROM users", options=options)

    assert explain._options == options


def test_explain_construction_from_sql_object() -> None:
    """Test Explain construction from SQL object."""
    sql_obj = SQL("SELECT * FROM users WHERE id = :id", {"id": 1})
    explain = Explain(sql_obj)

    assert "SELECT * FROM users" in explain._statement_sql
    assert explain._parameters == {"id": 1}


def test_explain_construction_from_sqlglot_expression() -> None:
    """Test Explain construction from sqlglot expression."""
    expression = exp.Select().select("*").from_("users")
    explain = Explain(expression, dialect="postgres")

    assert "USERS" in explain._statement_sql.upper()
    assert "SELECT" in explain._statement_sql.upper()


def test_explain_construction_from_query_builder() -> None:
    """Test Explain construction from QueryBuilder."""
    builder = Select("*").from_("users").where_eq("id", 1)
    explain = Explain(builder)  # pyright: ignore[reportArgumentType]

    assert "USERS" in explain._statement_sql.upper()
    assert "SELECT" in explain._statement_sql.upper()


@pytest.mark.parametrize(
    "option_name",
    ["analyze", "verbose", "costs", "buffers", "timing", "summary", "memory", "settings", "wal", "generic_plan"],
)
def test_explain_boolean_method_chaining(option_name: str) -> None:
    """Verify every boolean Explain builder method returns self and enables the corresponding option."""
    explain = Explain("SELECT * FROM users")
    result = getattr(explain, option_name)()

    assert result is explain
    assert getattr(explain._options, option_name) is True


def test_explain_analyze_disabled() -> None:
    """Test Explain.analyze(False) disables analyze."""
    explain = Explain("SELECT * FROM users").analyze(True).analyze(False)

    assert explain._options.analyze is False


@pytest.mark.parametrize("fmt", [ExplainFormat.JSON, "json"], ids=["enum", "string"])
def test_explain_format_method_chaining(fmt: ExplainFormat | str) -> None:
    """Test Explain.format() accepts both ExplainFormat enum values and strings."""
    explain = Explain("SELECT * FROM users").format(fmt)

    assert explain._options.format == ExplainFormat.JSON


def test_explain_with_options_method() -> None:
    """Test Explain.with_options() replaces all options."""
    new_options = ExplainOptions(analyze=True, format=ExplainFormat.JSON)
    explain = Explain("SELECT * FROM users").with_options(new_options)

    assert explain._options is new_options


def test_explain_full_chaining() -> None:
    """Test full method chaining on Explain builder."""
    explain = (
        Explain("SELECT * FROM users", dialect="postgres")
        .analyze()
        .verbose()
        .format(ExplainFormat.JSON)
        .costs()
        .buffers()
        .timing()
    )

    assert explain._options.analyze is True
    assert explain._options.verbose is True
    assert explain._options.format == ExplainFormat.JSON
    assert explain._options.costs is True
    assert explain._options.buffers is True
    assert explain._options.timing is True


def test_explain_options_property() -> None:
    """Test Explain.options property returns current options."""
    options = ExplainOptions(analyze=True)
    explain = Explain("SELECT * FROM users", options=options)

    assert explain.options == options


def test_explain_dialect_property() -> None:
    """Test Explain.dialect property returns current dialect."""
    explain = Explain("SELECT * FROM users", dialect="postgres")

    assert explain.dialect == "postgres"


def test_explain_parameters_property_empty() -> None:
    """Test Explain.parameters returns empty dict when no parameters."""
    explain = Explain("SELECT * FROM users")

    assert explain.parameters == {}


def test_explain_parameters_property_from_sql_object() -> None:
    """Test Explain.parameters returns parameters from SQL object."""
    sql_obj = SQL("SELECT * FROM users WHERE id = :id", {"id": 1})
    explain = Explain(sql_obj)

    assert explain.parameters == {"id": 1}


def test_explain_parameters_property_is_copy() -> None:
    """Test Explain.parameters returns a copy."""
    sql_obj = SQL("SELECT * FROM users WHERE id = :id", {"id": 1})
    explain = Explain(sql_obj)

    params = explain.parameters
    params["new_key"] = "new_value"

    assert "new_key" not in explain._parameters


def test_explain_build_returns_sql_object() -> None:
    """Test Explain.build() returns SQL object."""
    assert isinstance(Explain("SELECT * FROM users").build(), SQL)


def test_explain_build_with_dialect_override() -> None:
    """Test Explain.build() respects dialect override."""
    explain = Explain("SELECT * FROM users", dialect="postgres")
    result = explain.build(dialect="mysql")

    assert "EXPLAIN" in result.raw_sql.upper()


def test_explain_build_preserves_parameters() -> None:
    """Test Explain.build() preserves parameters from SQL object."""
    explain = Explain(SQL("SELECT * FROM users WHERE id = :id", {"id": 1}))

    assert explain.build().named_parameters == {"id": 1}


def test_explain_to_sql_returns_string() -> None:
    """Test Explain.to_sql() returns SQL string."""
    result = Explain("SELECT * FROM users").to_sql()

    assert isinstance(result, str)
    assert "EXPLAIN" in result.upper()


def test_explain_to_sql_with_dialect_override() -> None:
    """Test Explain.to_sql() respects dialect override."""
    explain = Explain("SELECT * FROM users", dialect="postgres")

    assert "EXPLAIN" in explain.to_sql().upper()
    assert "EXPLAIN" in explain.to_sql(dialect="mysql").upper()


def test_explain_repr() -> None:
    """Test Explain.__repr__() returns useful string."""
    repr_str = repr(Explain("SELECT * FROM users", dialect="postgres"))

    assert "Explain" in repr_str
    assert "SELECT * FROM users" in repr_str
    assert "postgres" in repr_str


@pytest.mark.parametrize(
    ("kwargs", "expected_exact", "expected_substrings"),
    [
        pytest.param({}, "EXPLAIN SELECT * FROM users", (), id="basic"),
        pytest.param({"analyze": True}, None, ("EXPLAIN (ANALYZE)", "SELECT * FROM users"), id="analyze"),
        pytest.param({"verbose": True}, None, ("EXPLAIN (VERBOSE)",), id="verbose"),
        pytest.param({"format": ExplainFormat.JSON}, None, ("EXPLAIN (FORMAT JSON)",), id="format-json"),
        pytest.param({"format": ExplainFormat.XML}, None, ("FORMAT XML",), id="format-xml"),
        pytest.param({"format": ExplainFormat.YAML}, None, ("FORMAT YAML",), id="format-yaml"),
        pytest.param({"costs": True}, None, ("COSTS TRUE",), id="costs-true"),
        pytest.param({"costs": False}, None, ("COSTS FALSE",), id="costs-false"),
        pytest.param({"buffers": True}, None, ("BUFFERS TRUE",), id="buffers"),
        pytest.param({"timing": True}, None, ("TIMING TRUE",), id="timing"),
        pytest.param({"summary": True}, None, ("SUMMARY TRUE",), id="summary"),
        pytest.param({"memory": True}, None, ("MEMORY TRUE",), id="memory"),
        pytest.param({"settings": True}, None, ("SETTINGS TRUE",), id="settings"),
        pytest.param({"wal": True}, None, ("WAL TRUE",), id="wal"),
        pytest.param({"generic_plan": True}, None, ("GENERIC_PLAN TRUE",), id="generic-plan"),
        pytest.param(
            {"analyze": True, "verbose": True, "format": ExplainFormat.JSON, "costs": True, "buffers": True},
            None,
            ("EXPLAIN (", "ANALYZE", "VERBOSE", "FORMAT JSON", "COSTS TRUE", "BUFFERS TRUE"),
            id="full-options",
        ),
        pytest.param(
            {"costs": False, "buffers": False, "timing": False},
            None,
            ("COSTS FALSE", "BUFFERS FALSE", "TIMING FALSE"),
            id="all-false-booleans",
        ),
    ],
)
def test_build_postgres_explain(
    kwargs: dict[str, Any], expected_exact: str | None, expected_substrings: tuple[str, ...]
) -> None:
    """Verify PostgreSQL EXPLAIN SQL generation for single, combined, and false boolean options."""
    result = build_postgres_explain("SELECT * FROM users", ExplainOptions(**kwargs))
    if expected_exact is not None:
        assert result == expected_exact
    for token in expected_substrings:
        assert token in result


@pytest.mark.parametrize(
    ("kwargs", "expected_exact", "expected_substring"),
    [
        pytest.param({}, "EXPLAIN SELECT * FROM users", None, id="basic"),
        pytest.param({"analyze": True}, "EXPLAIN ANALYZE SELECT * FROM users", None, id="analyze"),
        pytest.param({"format": ExplainFormat.JSON}, None, "EXPLAIN FORMAT = JSON", id="format-json"),
        pytest.param({"format": ExplainFormat.TREE}, None, "EXPLAIN FORMAT = TREE", id="format-tree"),
        pytest.param(
            {"format": ExplainFormat.TRADITIONAL}, None, "EXPLAIN FORMAT = TRADITIONAL", id="format-traditional"
        ),
        pytest.param(
            {"format": ExplainFormat.TEXT}, None, "EXPLAIN FORMAT = TRADITIONAL", id="format-text-maps-to-traditional"
        ),
        pytest.param(
            {"analyze": True, "format": ExplainFormat.JSON},
            "EXPLAIN ANALYZE SELECT * FROM users",
            None,
            id="analyze-ignores-format",
        ),
    ],
)
def test_build_mysql_explain(
    kwargs: dict[str, Any], expected_exact: str | None, expected_substring: str | None
) -> None:
    """Verify MySQL EXPLAIN SQL generation across formats and ANALYZE precedence."""
    result = build_mysql_explain("SELECT * FROM users", ExplainOptions(**kwargs))
    if expected_exact is not None:
        assert result == expected_exact
    if expected_substring is not None:
        assert expected_substring in result


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({}, id="basic"),
        pytest.param({"analyze": True}, id="ignores-analyze"),
        pytest.param({"format": ExplainFormat.JSON}, id="ignores-format"),
    ],
)
def test_build_sqlite_explain(kwargs: dict[str, Any]) -> None:
    """Verify SQLite always renders EXPLAIN QUERY PLAN regardless of unsupported options."""
    assert (
        build_sqlite_explain("SELECT * FROM users", ExplainOptions(**kwargs))
        == "EXPLAIN QUERY PLAN SELECT * FROM users"
    )


@pytest.mark.parametrize(
    ("kwargs", "expected_exact", "expected_substring"),
    [
        pytest.param({}, "EXPLAIN SELECT * FROM users", None, id="basic"),
        pytest.param({"analyze": True}, "EXPLAIN ANALYZE SELECT * FROM users", None, id="analyze"),
        pytest.param({"format": ExplainFormat.JSON}, None, "EXPLAIN (FORMAT JSON)", id="format-json"),
        pytest.param({"format": ExplainFormat.TEXT}, "EXPLAIN SELECT * FROM users", None, id="format-text-plain"),
    ],
)
def test_build_duckdb_explain(
    kwargs: dict[str, Any], expected_exact: str | None, expected_substring: str | None
) -> None:
    """Verify DuckDB EXPLAIN SQL generation across analyze and format options."""
    result = build_duckdb_explain("SELECT * FROM users", ExplainOptions(**kwargs))
    if expected_exact is not None:
        assert result == expected_exact
    if expected_substring is not None:
        assert expected_substring in result


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({}, id="basic"),
        pytest.param({"analyze": True}, id="ignores-analyze"),
        pytest.param({"format": ExplainFormat.JSON}, id="ignores-format"),
    ],
)
def test_build_oracle_explain(kwargs: dict[str, Any]) -> None:
    """Verify Oracle always renders EXPLAIN PLAN FOR regardless of unsupported options."""
    assert (
        build_oracle_explain("SELECT * FROM users", ExplainOptions(**kwargs)) == "EXPLAIN PLAN FOR SELECT * FROM users"
    )


@pytest.mark.parametrize(
    ("builder_fn", "kwargs", "expected"),
    [
        pytest.param(build_bigquery_explain, {}, "EXPLAIN SELECT * FROM users", id="bigquery-basic"),
        pytest.param(
            build_bigquery_explain, {"analyze": True}, "EXPLAIN ANALYZE SELECT * FROM users", id="bigquery-analyze"
        ),
        pytest.param(build_generic_explain, {}, "EXPLAIN SELECT * FROM users", id="generic-basic"),
        pytest.param(
            build_generic_explain, {"analyze": True}, "EXPLAIN ANALYZE SELECT * FROM users", id="generic-analyze"
        ),
    ],
)
def test_build_bigquery_and_generic_explain(
    builder_fn: Callable[[str, ExplainOptions], str], kwargs: dict[str, Any], expected: str
) -> None:
    """Verify BigQuery and generic EXPLAIN builders honor basic and ANALYZE modes."""
    assert builder_fn("SELECT * FROM users", ExplainOptions(**kwargs)) == expected


@pytest.mark.parametrize(
    ("kwargs", "dialect", "expected_exact", "expected_substring"),
    [
        pytest.param({"analyze": True}, "postgres", None, "EXPLAIN (ANALYZE)", id="postgres"),
        pytest.param({"analyze": True}, "postgresql", None, "EXPLAIN (ANALYZE)", id="postgresql"),
        pytest.param({"format": ExplainFormat.JSON}, "mysql", None, "FORMAT = JSON", id="mysql"),
        pytest.param({"analyze": True}, "mariadb", None, "EXPLAIN ANALYZE", id="mariadb"),
        pytest.param({}, "sqlite", None, "EXPLAIN QUERY PLAN", id="sqlite"),
        pytest.param({"format": ExplainFormat.JSON}, "duckdb", None, "FORMAT JSON", id="duckdb"),
        pytest.param({}, "oracle", None, "EXPLAIN PLAN FOR", id="oracle"),
        pytest.param({"analyze": True}, "bigquery", None, "EXPLAIN ANALYZE", id="bigquery"),
        pytest.param({"analyze": True}, "unknown_db", None, "EXPLAIN ANALYZE", id="unknown-dialect"),
        pytest.param({}, None, "EXPLAIN SELECT 1", None, id="none-dialect"),
        pytest.param({"analyze": True}, Postgres, "EXPLAIN (ANALYZE) SELECT 1", None, id="postgres-class"),
    ],
)
def test_build_explain_sql_dispatch(
    kwargs: dict[str, Any], dialect: Any, expected_exact: str | None, expected_substring: str | None
) -> None:
    """Verify build_explain_sql dispatches dialect names, classes, aliases, and None to expected builders."""
    result = build_explain_sql("SELECT 1", ExplainOptions(**kwargs), dialect=dialect)
    if expected_exact is not None:
        assert result == expected_exact
    if expected_substring is not None:
        assert expected_substring in result


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("postgres", "postgres"),
        ("POSTGRES", "postgres"),
        ("PostgreSQL", "postgresql"),
        (Postgres, "postgres"),
        (Postgres(), "postgres"),
        (None, None),
    ],
)
def test_normalize_dialect_name_handles_postgres_dialect_inputs(dialect: Any, expected: str | None) -> None:
    """Test normalize_dialect_name handles dialect strings, classes, instances, and None."""
    assert normalize_dialect_name(dialect) == expected


@pytest.mark.parametrize(
    "builder_factory",
    [
        pytest.param(lambda: Select("*").from_("users"), id="select"),
        pytest.param(lambda: Insert().into("users"), id="insert"),
        pytest.param(lambda: Update("users"), id="update"),
        pytest.param(lambda: Delete("users"), id="delete"),
        pytest.param(lambda: Merge("products"), id="merge"),
    ],
)
def test_query_builder_has_explain_method(builder_factory: Callable[[], Any]) -> None:
    """Verify every ExplainMixin query builder exposes a callable explain() method."""
    query = builder_factory()

    assert hasattr(query, "explain")
    assert callable(query.explain)


def test_select_explain_returns_explain_builder() -> None:
    """Test Select.explain() returns Explain builder."""
    assert isinstance(Select("*").from_("users").explain(), Explain)


def test_select_explain_with_options() -> None:
    """Test Select.explain() accepts options."""
    explain = Select("*").from_("users").explain(analyze=True, verbose=True, format="json")

    assert explain._options.analyze is True
    assert explain._options.verbose is True
    assert explain._options.format == ExplainFormat.JSON


def test_select_explain_preserves_parameters() -> None:
    """Test Select.explain() preserves query parameters."""
    explain = Select("*").from_("users").where_eq("id", 1).explain()

    assert explain._parameters.get("id") == 1


@pytest.mark.parametrize(
    ("builder_factory", "expected_keyword"),
    [
        pytest.param(lambda: Select("*", dialect="postgres").from_("users"), "SELECT", id="select"),
        pytest.param(
            lambda: (
                Insert(dialect="postgres").into("users").columns("name", "email").values("John", "john@example.com")
            ),
            "INSERT",
            id="insert",
        ),
        pytest.param(
            lambda: Update("users", dialect="postgres").set("name", "John").where_eq("id", 1), "UPDATE", id="update"
        ),
        pytest.param(lambda: Delete("users", dialect="postgres").where_eq("id", 1), "DELETE", id="delete"),
    ],
)
def test_query_builder_explain_build_generates_sql(builder_factory: Callable[[], Any], expected_keyword: str) -> None:
    """Verify Select, Insert, Update, and Delete builders generate EXPLAIN SQL statements."""
    explain_sql = builder_factory().explain().build()

    assert "EXPLAIN" in explain_sql.raw_sql.upper()
    assert expected_keyword in explain_sql.raw_sql.upper()


@pytest.mark.parametrize(
    ("dialect", "kwargs", "expected"),
    [
        pytest.param("postgres", {"analyze": True}, "EXPLAIN (ANALYZE)", id="postgres"),
        pytest.param("mysql", {"format": "json"}, "FORMAT = JSON", id="mysql"),
    ],
)
def test_select_explain_with_dialect(dialect: str, kwargs: dict[str, Any], expected: str) -> None:
    """Test Select.explain() uses the query dialect when building EXPLAIN SQL."""
    explain_sql = Select("*", dialect=dialect).from_("users").explain(**kwargs).build()

    assert expected in explain_sql.raw_sql


def test_sqlfactory_explain_with_string() -> None:
    """Test SQLFactory.explain() with SQL string."""
    assert isinstance(SQLFactory(dialect="postgres").explain("SELECT * FROM users"), Explain)


def test_sqlfactory_explain_with_options() -> None:
    """Test SQLFactory.explain() with options."""
    explain = SQLFactory(dialect="postgres").explain("SELECT * FROM users", analyze=True, verbose=True, format="json")

    assert explain._options.analyze is True
    assert explain._options.verbose is True
    assert explain._options.format == ExplainFormat.JSON


def test_sqlfactory_explain_with_query_builder() -> None:
    """Test SQLFactory.explain() with QueryBuilder."""
    factory = SQLFactory(dialect="postgres")
    query = factory.select("*").from_("users")
    explain = factory.explain(query, analyze=True)  # pyright: ignore[reportArgumentType]

    assert isinstance(explain, Explain)


def test_sqlfactory_explain_with_sql_object() -> None:
    """Test SQLFactory.explain() with SQL object."""
    factory = SQLFactory(dialect="postgres")
    sql_obj = SQL("SELECT * FROM users WHERE id = :id", {"id": 1})
    result = factory.explain(sql_obj, analyze=True).build()

    assert result.named_parameters == {"id": 1}


def test_sqlfactory_explain_with_dialect_override() -> None:
    """Test SQLFactory.explain() with dialect override."""
    assert SQLFactory(dialect="postgres").explain("SELECT * FROM users", dialect="mysql")._dialect == "mysql"


def test_sqlfactory_explain_uses_factory_dialect() -> None:
    """Test SQLFactory.explain() uses factory dialect when not overridden."""
    assert SQLFactory(dialect="postgres").explain("SELECT * FROM users")._dialect == "postgres"


def test_sql_global_instance_explain() -> None:
    """Test global sql instance has explain() method."""
    assert isinstance(sql.explain("SELECT * FROM users"), Explain)


def test_sql_global_instance_explain_with_builder() -> None:
    """Test global sql instance explain() with builder."""
    query = sql.select("*").from_("users")
    result = sql.explain(query, analyze=True).build()  # pyright: ignore[reportArgumentType]

    assert "EXPLAIN" in result.raw_sql.upper()


def test_sql_class_explain_method() -> None:
    """Test SQL class has explain() method."""
    stmt = SQL("SELECT * FROM users")

    assert hasattr(stmt, "explain")
    assert callable(stmt.explain)


def test_sql_class_explain_returns_sql_object() -> None:
    """Test SQL.explain() returns SQL object."""
    assert isinstance(SQL("SELECT * FROM users").explain(), SQL)


@pytest.mark.parametrize(
    ("statement_config", "kwargs"),
    [
        pytest.param(None, {"analyze": True}, id="analyze"),
        pytest.param(None, {"verbose": True}, id="verbose"),
        pytest.param(None, {"format": "json"}, id="format"),
        pytest.param(StatementConfig(dialect="postgres"), {"analyze": True}, id="with-dialect"),
    ],
)
def test_sql_class_explain_options(statement_config: StatementConfig | None, kwargs: dict[str, Any]) -> None:
    """Verify SQL.explain() generates EXPLAIN SQL across option flags and explicit statement configs."""
    stmt = SQL("SELECT * FROM users", statement_config=statement_config)
    assert "EXPLAIN" in stmt.explain(**kwargs).raw_sql.upper()


def test_sql_class_explain_preserves_parameters() -> None:
    """Test SQL.explain() preserves parameters."""
    result = SQL("SELECT * FROM users WHERE id = :id", {"id": 1}).explain()

    assert result.named_parameters == {"id": 1}


def test_explain_empty_parameters_dict() -> None:
    """Test Explain handles empty parameters dict."""
    assert Explain(SQL("SELECT * FROM users", {})).build().named_parameters == {}


def test_explain_complex_sql_with_joins() -> None:
    """Test Explain handles complex SQL with joins."""
    sql_str = """
    SELECT u.name, o.order_id
    FROM users u
    JOIN orders o ON u.id = o.user_id
    WHERE u.active = true
    """
    result = Explain(sql_str, dialect="postgres").analyze().build()

    assert "EXPLAIN (ANALYZE)" in result.raw_sql


def test_explain_with_cte() -> None:
    """Test Explain handles SQL with CTEs."""
    sql_str = """
    WITH active_users AS (SELECT * FROM users WHERE active = true)
    SELECT * FROM active_users
    """
    result = Explain(sql_str, dialect="postgres").build()

    assert "EXPLAIN" in result.raw_sql.upper()


def test_explain_builder_dialect_case_insensitive() -> None:
    """Test Explain handles mixed case dialect names."""
    assert "EXPLAIN" in Explain("SELECT 1", dialect="PostgreSQL").to_sql().upper()


def test_explain_builder_from_select_with_subquery() -> None:
    """Test Explain handles Select with subquery."""
    subquery = Select("id").from_("users").where("active = true")
    result = Select("*").from_(subquery, alias="active_users").explain().build()

    assert "EXPLAIN" in result.raw_sql.upper()


def test_explain_construction_invalid_statement_raises() -> None:
    """Test Explain raises SQLBuilderError for unsupported statement type."""

    class UnsupportedType:
        pass

    with pytest.raises(SQLBuilderError, match="Cannot resolve statement to SQL"):
        Explain(UnsupportedType())  # pyright: ignore[reportArgumentType]


def test_explain_construction_with_has_expression_and_sql() -> None:
    """Test Explain construction from object with expression and sql attributes."""

    class MockSQLObject:
        expression = exp.Select()
        sql = "SELECT * FROM mock_table"

    explain = Explain(MockSQLObject())  # pyright: ignore[reportArgumentType]

    assert "SELECT * FROM mock_table" in explain._statement_sql


def test_build_duckdb_explain_combines_analyze_and_format_json() -> None:
    """build_duckdb_explain combines ANALYZE and FORMAT JSON into EXPLAIN (ANALYZE, FORMAT JSON)."""
    options = ExplainOptions(analyze=True, format=ExplainFormat.JSON)
    sql_str = build_duckdb_explain("SELECT * FROM users", options)
    assert sql_str == "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM users"

    stmt = SQL("SELECT * FROM users", statement_config=StatementConfig(dialect="duckdb"))
    explained = stmt.explain(analyze=True, format="json")
    assert explained.raw_sql == "EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM users"


def test_explain_sql_preserves_positional_parameters() -> None:
    """sql.explain(SQL) preserves positional parameters on the generated EXPLAIN SQL object."""
    source = SQL("SELECT * FROM users WHERE id = ? AND active = ?", 42, True)
    explained = sql.explain(source, dialect="sqlite").build()
    assert explained.positional_parameters == [42, True]
    assert explained.named_parameters == {}
    assert "EXPLAIN" in explained.raw_sql
