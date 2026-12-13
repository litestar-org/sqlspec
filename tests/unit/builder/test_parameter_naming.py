"""Unit tests for SQL builder parameter naming.

This module tests that all SQL builder operations use descriptive, column-based
parameter names instead of generic param_1, param_2, etc.

Tests cover:
- WHERE clause methods with column name preservation
- UPDATE operations with SET clauses
- INSERT operations with values and columns
- MERGE operations
- Complex queries with multiple parameter types
- Parameter collision handling
- Edge cases and error conditions
"""

import string
from typing import Any

import pytest
from sqlglot import exp

from sqlspec import sql
from sqlspec.builder import _parsing_utils, _select, parse_condition_expression
from sqlspec.core import ParameterValidator
from sqlspec.exceptions import SQLBuilderError


def test_where_eq_uses_column_name_as_parameter() -> None:
    """Test that where_eq uses column name as parameter name."""
    query = sql.select("*").from_("users").where_eq("email", "test@example.com")
    stmt = query.build()
    assert "email" in stmt.parameters
    assert stmt.parameters["email"] == "test@example.com"
    assert ":email" in stmt.sql


def test_where_in_uses_column_name_with_numbering() -> None:
    """Test that where_in uses column name with numbering for multiple values."""
    query = sql.select("*").from_("posts").where_in("category", ["tech", "science", "business"])
    stmt = query.build()
    assert "category_1" in stmt.parameters
    assert "category_2" in stmt.parameters
    assert "category_3" in stmt.parameters
    assert stmt.parameters["category_1"] == "tech"
    assert stmt.parameters["category_2"] == "science"
    assert stmt.parameters["category_3"] == "business"


def test_where_between_uses_descriptive_suffixes() -> None:
    """Test that where_between uses descriptive low/high suffixes."""
    query = sql.select("*").from_("events").where_between("date", "2023-01-01", "2023-12-31")
    stmt = query.build()
    assert "date_low" in stmt.parameters
    assert "date_high" in stmt.parameters
    assert stmt.parameters["date_low"] == "2023-01-01"
    assert stmt.parameters["date_high"] == "2023-12-31"


def test_where_any_uses_column_name_with_any_suffix() -> None:
    """Test that where_any uses column name with any suffix."""
    query = sql.select("*").from_("users").where_any("role", ["admin", "moderator"])
    stmt = query.build()
    assert "role_any_1" in stmt.parameters
    assert "role_any_2" in stmt.parameters
    assert stmt.parameters["role_any_1"] == "admin"
    assert stmt.parameters["role_any_2"] == "moderator"


def test_multiple_where_conditions_preserve_column_names() -> None:
    """Test that multiple WHERE conditions preserve individual column names."""
    query = (
        sql
        .select("*")
        .from_("orders")
        .where_eq("status", "pending")
        .where_gt("total", 100.0)
        .where_like("customer_email", "%@company.com")
    )
    stmt = query.build()
    assert "status" in stmt.parameters
    assert "total" in stmt.parameters
    assert "customer_email" in stmt.parameters
    assert stmt.parameters["status"] == "pending"
    assert stmt.parameters["total"] == 100.0
    assert stmt.parameters["customer_email"] == "%@company.com"


def test_parameter_collision_handling() -> None:
    """Test that parameter name collisions are resolved with numbering."""
    query = sql.select("*").from_("products").where_gt("price", 10).where_lt("price", 100)
    stmt = query.build()
    price_params = [key for key in stmt.parameters.keys() if "price" in key]
    assert len(price_params) == 2
    assert "price" in stmt.parameters
    assert "price_1" in stmt.parameters
    assert 10 in stmt.parameters.values()
    assert 100 in stmt.parameters.values()


def test_table_prefixed_columns_extract_column_name() -> None:
    """Test that table-prefixed columns extract just the column name."""
    query = (
        sql
        .select("*")
        .from_("users u")
        .join("profiles p", "u.id = p.user_id")
        .where_eq("u.email", "test@example.com")
        .where_eq("p.status", "active")
    )
    stmt = query.build()
    assert "email" in stmt.parameters
    assert "status" in stmt.parameters
    assert stmt.parameters["email"] == "test@example.com"
    assert stmt.parameters["status"] == "active"


def test_update_set_single_column_uses_column_name() -> None:
    """Test that UPDATE SET with single column uses column name."""
    query = sql.update("users").set("last_login", "2023-01-01 10:00:00")
    stmt = query.build()
    assert "last_login" in stmt.parameters
    assert stmt.parameters["last_login"] == "2023-01-01 10:00:00"
    assert ":last_login" in stmt.sql


def test_update_set_multiple_columns_preserve_names() -> None:
    """Test that UPDATE SET with multiple columns preserves all names."""
    query = sql.update("products").set("name", "Updated Product").set("price", 49.99).set("in_stock", True)
    stmt = query.build()
    assert "name" in stmt.parameters
    assert "price" in stmt.parameters
    assert "in_stock" in stmt.parameters
    assert stmt.parameters["name"] == "Updated Product"
    assert stmt.parameters["price"] == 49.99
    assert stmt.parameters["in_stock"] is True


def test_update_set_with_dict_uses_column_names() -> None:
    """Test that UPDATE SET with dictionary uses column names."""
    query = sql.update("accounts").set({"balance": 1500.75, "last_transaction": "2023-01-15", "is_verified": True})
    stmt = query.build()
    expected_keys = ["balance", "last_transaction", "is_verified"]
    for key in expected_keys:
        assert any(key in param_key for param_key in stmt.parameters.keys())
    assert 1500.75 in stmt.parameters.values()
    assert "2023-01-15" in stmt.parameters.values()
    assert True in stmt.parameters.values()


def test_insert_with_columns_uses_column_names() -> None:
    """Test that INSERT with specified columns uses column names."""
    query = (
        sql.insert("employees").columns("first_name", "last_name", "department").values("John", "Smith", "Engineering")
    )
    stmt = query.build()
    assert "first_name" in stmt.parameters
    assert "last_name" in stmt.parameters
    assert "department" in stmt.parameters
    assert stmt.parameters["first_name"] == "John"
    assert stmt.parameters["last_name"] == "Smith"
    assert stmt.parameters["department"] == "Engineering"


def test_insert_values_from_dict_preserves_keys() -> None:
    """Test that INSERT values_from preserves dictionary keys."""
    query = sql.insert("orders").values_from({
        "customer_id": 12345,
        "product_name": "Widget",
        "quantity": 3,
        "order_date": "2023-01-01",
    })
    stmt = query.build()
    expected_keys = ["customer_id", "product_name", "quantity", "order_date"]
    for key in expected_keys:
        assert key in stmt.parameters or any(key in param_key for param_key in stmt.parameters.keys())


def test_insert_without_columns_uses_positional_names() -> None:
    """Test that INSERT without specified columns uses descriptive positional names."""
    query = sql.insert("logs").values("INFO", "User login", "2023-01-01")
    stmt = query.build()
    param_keys = list(stmt.parameters.keys())
    assert len(param_keys) == 3
    assert any("value" in key for key in param_keys)


def test_case_when_uses_descriptive_names() -> None:
    """Test that CASE WHEN expressions work correctly with new property syntax."""
    case_expr = sql.case_.when("age > 65", "Senior").when("age > 18", "Adult").else_("Minor").end()
    query = sql.select("name", case_expr).from_("users")
    stmt = query.build()
    assert "CASE" in stmt.sql
    assert "Senior" in stmt.sql
    assert "Adult" in stmt.sql
    assert "Minor" in stmt.sql
    assert "> 65" in stmt.sql
    assert "> 18" in stmt.sql


def test_complex_query_preserves_all_column_names() -> None:
    """Test that complex queries preserve column names across all operations."""
    query = (
        sql
        .select("u.username", "p.title")
        .from_("users u")
        .join("posts p", "u.id = p.author_id")
        .where_eq("u.status", "active")
        .where_in("p.category", ["tech", "science"])
        .where_between("p.views", 100, 10000)
        .where_like("p.title", "%python%")
    )
    stmt = query.build()
    params = stmt.parameters
    assert "status" in params
    assert params["status"] == "active"
    category_params = [key for key in params.keys() if "category" in key]
    assert len(category_params) == 2
    assert "tech" in params.values()
    assert "science" in params.values()
    views_params = [key for key in params.keys() if "views" in key]
    assert len(views_params) == 2
    assert 100 in params.values()
    assert 10000 in params.values()
    assert "title" in params
    assert params["title"] == "%python%"


def test_subquery_parameters_are_preserved() -> None:
    """Test that subquery parameters maintain their names."""
    subquery = sql.select("user_id").from_("subscriptions").where_eq("plan_type", "premium")
    query = sql.select("name", "email").from_("users").where_in("id", subquery)
    stmt = query.build()
    assert "plan_type" in stmt.parameters
    assert stmt.parameters["plan_type"] == "premium"


def test_mixed_parameter_types_preserve_names() -> None:
    """Test that mixed parameter types preserve proper column names."""
    query = (
        sql
        .update("user_profiles")
        .set({"username": "john_doe", "age": 28, "salary": 75000.5, "is_active": True, "last_seen": None})
        .where_eq("user_id", 12345)
    )
    stmt = query.build()
    params = stmt.parameters
    expected_columns = ["username", "age", "salary", "is_active", "last_seen", "user_id"]
    for col in expected_columns:
        assert any(col in param_key for param_key in params.keys())
    assert "john_doe" in params.values()
    assert 28 in params.values()
    assert 75000.5 in params.values()
    assert True in params.values()
    assert None in params.values()
    assert 12345 in params.values()


def test_no_generic_param_names_in_where_clauses() -> None:
    """Test that WHERE clauses never use generic param_1, param_2 names."""
    test_cases = [
        sql.select("*").from_("users").where_eq("name", "John"),
        sql.select("*").from_("posts").where_in("status", ["draft", "published"]),
        sql.select("*").from_("events").where_between("date", "2023-01-01", "2023-12-31"),
        sql.select("*").from_("products").where_like("name", "%widget%"),
        sql.select("*").from_("orders").where_gt("total", 100),
    ]
    for query in test_cases:
        stmt = query.build()
        generic_params = [key for key in stmt.parameters.keys() if key.startswith("param_")]
        assert len(generic_params) == 0, f"Found generic parameters {generic_params} in: {stmt.sql}"


def test_no_generic_param_names_in_update_operations() -> None:
    """Test that UPDATE operations never use generic parameter names."""
    test_cases = [
        sql.update("users").set("email", "new@email.com"),
        sql.update("posts").set({"title": "New Title", "content": "New content"}),
        sql.update("products").set("price", 29.99).where_eq("id", 123),
    ]
    for query in test_cases:
        stmt = query.build()
        generic_params = [key for key in stmt.parameters.keys() if key.startswith("param_")]
        assert len(generic_params) == 0, f"Found generic parameters {generic_params} in: {stmt.sql}"


def test_no_generic_param_names_in_insert_operations() -> None:
    """Test that INSERT operations use descriptive parameter names."""
    test_cases = [
        sql.insert("users").values_from({"name": "John", "email": "john@test.com"}),
        sql.insert("posts").columns("title", "content").values("Hello", "World"),
    ]
    for query in test_cases:
        stmt = query.build()
        generic_params = [key for key in stmt.parameters.keys() if key.startswith("param_")]
        assert len(generic_params) == 0, f"Found generic parameters {generic_params} in: {stmt.sql}"


def test_parameter_names_are_sql_safe() -> None:
    """Test that generated parameter names are safe for SQL usage."""
    query = (
        sql.select("*").from_("test_table").where_eq("column_name", "value").where_in("other_column", ["a", "b", "c"])
    )
    stmt = query.build()
    for param_name in stmt.parameters.keys():
        assert "'" not in param_name
        assert '"' not in param_name
        assert ";" not in param_name
        assert "--" not in param_name
        assert param_name.replace("_", "").replace(string.digits, "").isalpha() or "_" in param_name


def test_empty_and_null_values_preserve_column_names() -> None:
    """Test that empty and null values still preserve column names."""
    query = sql.update("users").set({"middle_name": "", "phone": None, "notes": "   "}).where_eq("id", 1)
    stmt = query.build()
    params = stmt.parameters
    expected_columns = ["middle_name", "phone", "notes", "id"]
    for col in expected_columns:
        assert any(col in param_key for param_key in params.keys())
    assert "" in params.values()
    assert None in params.values()
    assert "   " in params.values()
    assert 1 in params.values()


def test_original_user_example_works_correctly() -> None:
    """Test the exact user example that was originally failing."""
    query = sql.select("id", "name", "slug").from_("test_table").where_eq("slug", "test-item")
    stmt = query.build()
    assert "slug" in stmt.parameters
    assert stmt.parameters["slug"] == "test-item"
    assert ":slug" in stmt.sql
    assert not any(key.startswith("param_") for key in stmt.parameters.keys())


def test_parameter_naming_with_special_characters_in_values() -> None:
    """Test that parameter naming works with special characters in values."""
    query = (
        sql
        .select("*")
        .from_("logs")
        .where_eq("message", "Error: Connection failed!")
        .where_like("details", "%SQL injection attempt: DROP TABLE%")
    )
    stmt = query.build()
    assert "message" in stmt.parameters
    assert "details" in stmt.parameters
    assert stmt.parameters["message"] == "Error: Connection failed!"
    assert stmt.parameters["details"] == "%SQL injection attempt: DROP TABLE%"


def test_where_string_condition_with_dollar_sign_parameters() -> None:
    """Test that WHERE string conditions with $1, $2 style parameters work correctly."""
    query = sql.select("*").from_("products").where("category = $1", "Electronics")
    stmt = query.build()
    assert len(stmt.parameters) == 1
    assert "Electronics" in stmt.parameters.values()
    assert "WHERE" in stmt.sql
    assert "category" in stmt.sql


def test_where_string_condition_parameter_parsing() -> None:
    """Test that WHERE string conditions parse parameters correctly through _parsing_utils."""
    expr1 = parse_condition_expression("category = $1")
    assert expr1 is not None
    expr2 = parse_condition_expression("name = ?")
    assert expr2 is not None
    expr3 = parse_condition_expression("id = :1")
    assert expr3 is not None


def test_where_string_condition_with_colon_numeric_parameters() -> None:
    """Test that WHERE string conditions with :1, :2 style parameters work correctly."""
    query = sql.select("*").from_("orders").where("status = :1", "pending")
    stmt = query.build()
    assert len(stmt.parameters) == 1
    assert "pending" in stmt.parameters.values()
    assert "WHERE" in stmt.sql
    assert "status" in stmt.sql


def test_where_string_condition_with_named_parameters() -> None:
    """Test that WHERE string conditions with :name style parameters work correctly."""
    query = sql.select("*").from_("events").where("type = :event_type", event_type="click")
    stmt = query.build()
    assert len(stmt.parameters) == 1
    assert "click" in stmt.parameters.values()
    assert "WHERE" in stmt.sql
    assert "type" in stmt.sql


def test_where_string_condition_mixed_parameter_styles() -> None:
    """Test that WHERE string conditions handle mixed parameter styles correctly."""
    query = sql.select("*").from_("mixed_table").where("col1 = $1 AND col2 = :named", "value1", named="value2")
    stmt = query.build()
    assert len(stmt.parameters) == 2
    assert "value1" in stmt.parameters.values()
    assert "value2" in stmt.parameters.values()
    assert "WHERE" in stmt.sql


def test_where_string_condition_no_parameters() -> None:
    """Test that WHERE string conditions without parameters work correctly."""
    query = sql.select("*").from_("users").where("active = TRUE")
    stmt = query.build()
    assert len(stmt.parameters) == 0
    assert "WHERE" in stmt.sql
    assert "active" in stmt.sql and "TRUE" in stmt.sql.upper()


def test_querybuilder_parameter_regression_test() -> None:
    """Regression test for the specific QueryBuilder parameter issue that was fixed."""
    query = sql.select("id", "name", "price").from_("products").where("category = $1", "Electronics")
    stmt = query.build()
    assert "WHERE" in stmt.sql
    assert "category" in stmt.sql
    assert len(stmt.parameters) == 1
    assert "Electronics" in stmt.parameters.values()
    assert stmt.sql.count("$") == 0


def test_parameter_style_conversion_in_parsing_utils() -> None:
    """Test that _parsing_utils correctly converts parameter styles."""
    condition_expr = parse_condition_expression("category = $1")
    assert condition_expr is not None
    condition_expr2 = parse_condition_expression("name = %s")
    assert condition_expr2 is not None
    condition_expr3 = parse_condition_expression("id = :1")
    assert condition_expr3 is not None


def test_parameter_validator_singleton_parsing_utils_exposes_parameter_validator_singleton() -> None:
    assert isinstance(_parsing_utils._PARAMETER_VALIDATOR, ParameterValidator)


class CountingValidator:
    """Patchable stand-in for the singleton validator."""

    def __init__(self, original: ParameterValidator) -> None:
        self.calls = 0
        self.original = original

    def extract_parameters(self, condition: str):
        self.calls += 1
        return self.original.extract_parameters(condition)


def test_parameter_validator_singleton_parse_condition_expression_uses_parameter_validator_singleton(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    validator = CountingValidator(_parsing_utils._PARAMETER_VALIDATOR)
    monkeypatch.setattr(_parsing_utils, "_PARAMETER_VALIDATOR", validator)
    _parsing_utils._parse_condition_expression_cached.cache_clear()
    _parsing_utils.parse_condition_expression("id = :id")
    assert validator.calls == 1


def test_parameter_validator_singleton_select_where_uses_parameter_validator_singleton(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    validator = CountingValidator(_parsing_utils._PARAMETER_VALIDATOR)
    monkeypatch.setattr(_select, "_PARAMETER_VALIDATOR", validator)
    sql.select("*").from_("users").where("id = :id", id=1)
    assert validator.calls == 1


def test_parameter_validator_singleton_parameter_validator_singleton_reuses_scan_cache() -> None:
    first = _parsing_utils._PARAMETER_VALIDATOR.extract_parameters("id = :id")
    second = _parsing_utils._PARAMETER_VALIDATOR.extract_parameters("id = :id")
    assert second == first


@pytest.mark.parametrize(
    ("column_key", "expected_param"),
    [("first-name", "first_name"), ("123col", "p_123col"), ("user.email-addr", "email_addr")],
)
def test_builder_sanitizes_non_identifier_parameter_names(column_key: str, expected_param: str) -> None:
    """Hyphenated and digit-leading column keys produce sanitized parameter names."""
    stmt = sql.insert("users").values({column_key: "val"}).build()
    assert expected_param in stmt.parameters
    assert stmt.parameters[expected_param] == "val"
    assert f":{expected_param}" in stmt.sql


@pytest.mark.parametrize(
    ("existing_name", "expected_next_index"),
    [("param_1", 2), ("where_param_1", 2), ("having_param_2", 3), ("cte_where_param_3", 4)],
)
def test_update_parameter_counter_recognizes_prefixed_param_names(existing_name: str, expected_next_index: int) -> None:
    """_update_parameter_counter advances _parameter_counter past <prefix>_param_<N> names."""
    builder = sql.select("*").from_("tasks")
    builder.add_parameter(100, name=existing_name)

    next_name = builder._add_parameter(200, context="where")

    assert next_name == f"where_param_{expected_next_index}"
    assert builder.parameters == {existing_name: 100, next_name: 200}


def test_add_parameter_never_overwrites_existing_key_when_counter_lags() -> None:
    """Both add_parameter and _add_parameter skip pre-existing keys even if counter lags behind."""
    builder = sql.select("*").from_("tasks")
    builder._parameters["where_param_1"] = 100
    builder._parameters["param_1"] = 300

    next_where = builder._add_parameter(200, context="where")
    _, next_plain = builder.add_parameter(400)

    assert next_where != "where_param_1"
    assert next_plain != "param_1"
    assert builder.parameters["where_param_1"] == 100
    assert builder.parameters["param_1"] == 300
    assert builder.parameters[next_where] == 200
    assert builder.parameters[next_plain] == 400


@pytest.mark.parametrize("name", ["x) OR 1=1 --", "na\u00efve", "a b"])
def test_add_parameter_rejects_non_identifier_name(name: str) -> None:
    query = sql.select("*").from_("t")
    with pytest.raises(SQLBuilderError, match="ASCII identifier"):
        query.add_parameter(1, name=name)


@pytest.mark.parametrize("name", ["tenant_id", "1", "_x"])
def test_add_parameter_accepts_identifier_and_numeric_names(name: str) -> None:
    _, actual = sql.select("*").from_("t").add_parameter(1, name=name)
    assert actual == name


def test_load_parameters_rejects_non_identifier_key() -> None:
    query = sql.select("*").from_("t")
    with pytest.raises(SQLBuilderError, match="ASCII identifier"):
        query.load_parameters({"a b": 1})


def test_build_reports_generation_recursion_as_builder_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """A recursion overflow while generating SQL raises ``SQLBuilderError``, not ``RecursionError``.

    Whether a given chain overflows depends on the interpreter and on whether sqlglot's generator is
    compiled, so the generation step raises the overflow directly.
    """

    def overflow(self: Any, sql_string: str, dialect: object = None) -> str:
        raise RecursionError("maximum recursion depth exceeded")

    query = sql.select("*").from_("t").where_eq("a", 1)
    monkeypatch.setattr(type(query), "_postprocess_built_sql", overflow)

    with pytest.raises(SQLBuilderError, match="recursion"):
        query.build()


def test_build_rejects_hand_built_placeholder_with_sql_text() -> None:
    query = sql.select("*").from_("t").where(exp.EQ(this=exp.column("a"), expression=exp.Placeholder(this="x OR 1=1")))

    with pytest.raises(SQLBuilderError, match="Invalid placeholder name"):
        query.build()


@pytest.mark.parametrize(
    "name", ["statement", "statement_config", "is_many", "declared_parameters", "is_script", "dialect"]
)
def test_to_statement_binds_parameter_named_like_sql_keyword(name: str) -> None:
    statement = sql.select("id").from_("t").where_eq(name, 1).to_statement()

    assert statement.named_parameters == {name: 1}
    assert statement.original_parameters == ()
    assert statement.is_script is False
    assert list(statement.compile()[1]) == [1]


def test_update_set_is_script_column_is_bound() -> None:
    statement = sql.update("jobs").set(is_script=True).where_eq("id", 5).to_statement()

    compiled_sql, parameters = statement.compile()

    assert statement.is_script is False
    assert statement.named_parameters == {"is_script": True, "id": 5}
    assert compiled_sql == 'UPDATE "jobs" SET "is_script" = ? WHERE "id" = ?'
    assert len(parameters) == 2
