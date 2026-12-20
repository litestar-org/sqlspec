"""Unit tests for shared query modification utilities.

This module tests the pure functions in query_modifiers.py that provide
expression factories, condition builders, and expression modifiers for
both the SQL class and builder classes.
"""

from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from sqlspec.core.cache import get_cache
from sqlspec.core.query_modifiers import (
    apply_column_pruning,
    apply_limit,
    apply_offset,
    apply_or_where,
    apply_select_only,
    apply_where,
    create_between_condition,
    create_condition,
    create_exists_condition,
    create_in_condition,
    create_not_exists_condition,
    create_not_in_condition,
    expr_eq,
    expr_gt,
    expr_gte,
    expr_ilike,
    expr_is_not_null,
    expr_is_null,
    expr_like,
    expr_lt,
    expr_lte,
    expr_neq,
    expr_not_like,
    extract_column_name,
    is_valid_parameter_name,
    parse_column_for_condition,
    safe_modify_with_cte,
    sanitize_parameter_name,
)
from sqlspec.exceptions import SQLSpecError


def test_expression_factories_expr_eq_creates_equality() -> None:
    """Test expr_eq creates EQ expression."""
    col = exp.column("status")
    placeholder = exp.Placeholder(this="status_param")
    result = expr_eq(col, placeholder)
    assert isinstance(result, exp.EQ)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_neq_creates_not_equal() -> None:
    """Test expr_neq creates NEQ expression."""
    col = exp.column("status")
    placeholder = exp.Placeholder(this="status_param")
    result = expr_neq(col, placeholder)
    assert isinstance(result, exp.NEQ)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_lt_creates_less_than() -> None:
    """Test expr_lt creates LT expression."""
    col = exp.column("age")
    placeholder = exp.Placeholder(this="age_param")
    result = expr_lt(col, placeholder)
    assert isinstance(result, exp.LT)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_lte_creates_less_than_or_equal() -> None:
    """Test expr_lte creates LTE expression."""
    col = exp.column("age")
    placeholder = exp.Placeholder(this="age_param")
    result = expr_lte(col, placeholder)
    assert isinstance(result, exp.LTE)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_gt_creates_greater_than() -> None:
    """Test expr_gt creates GT expression."""
    col = exp.column("score")
    placeholder = exp.Placeholder(this="score_param")
    result = expr_gt(col, placeholder)
    assert isinstance(result, exp.GT)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_gte_creates_greater_than_or_equal() -> None:
    """Test expr_gte creates GTE expression."""
    col = exp.column("score")
    placeholder = exp.Placeholder(this="score_param")
    result = expr_gte(col, placeholder)
    assert isinstance(result, exp.GTE)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_like_creates_like() -> None:
    """Test expr_like creates Like expression."""
    col = exp.column("name")
    placeholder = exp.Placeholder(this="name_param")
    result = expr_like(col, placeholder)
    assert isinstance(result, exp.Like)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_not_like_creates_not_like() -> None:
    """Test expr_not_like creates NOT(Like) expression."""
    col = exp.column("name")
    placeholder = exp.Placeholder(this="name_param")
    result = expr_not_like(col, placeholder)
    assert isinstance(result, exp.Not)
    assert isinstance(result.this, exp.Like)


def test_expression_factories_expr_ilike_creates_ilike() -> None:
    """Test expr_ilike creates ILike expression."""
    col = exp.column("name")
    placeholder = exp.Placeholder(this="name_param")
    result = expr_ilike(col, placeholder)
    assert isinstance(result, exp.ILike)
    assert result.this == col
    assert result.expression == placeholder


def test_expression_factories_expr_is_null_creates_is_null() -> None:
    """Test expr_is_null creates IS NULL expression."""
    col = exp.column("deleted_at")
    placeholder = exp.Placeholder(this="ignored")
    result = expr_is_null(col, placeholder)
    assert isinstance(result, exp.Is)
    assert result.this == col
    assert isinstance(result.expression, exp.Null)


def test_expression_factories_expr_is_not_null_creates_is_not_null() -> None:
    """Test expr_is_not_null creates IS NOT NULL expression."""
    col = exp.column("deleted_at")
    placeholder = exp.Placeholder(this="ignored")
    result = expr_is_not_null(col, placeholder)
    assert isinstance(result, exp.Not)
    assert isinstance(result.this, exp.Is)


def test_column_parsing_parse_column_string() -> None:
    """Test parsing simple column string."""
    result = parse_column_for_condition("name")
    assert isinstance(result, exp.Column)
    assert result.name == "name"


def test_column_parsing_parse_column_table_qualified() -> None:
    """Test parsing table.column notation."""
    result = parse_column_for_condition("users.name")
    assert isinstance(result, exp.Column)
    assert result.name == "name"
    assert result.table == "users"


def test_column_parsing_parse_column_expression_passthrough() -> None:
    """Test that Expression is passed through unchanged."""
    col = exp.column("status")
    result = parse_column_for_condition(col)
    assert result is col


def test_column_parsing_extract_column_name_simple() -> None:
    """Test extracting name from simple string."""
    result = extract_column_name("status")
    assert result == "status"


def test_column_parsing_extract_column_name_table_qualified() -> None:
    """Test extracting name from table.column notation."""
    result = extract_column_name("users.status")
    assert result == "status"


def test_column_parsing_extract_column_name_from_column_expression() -> None:
    """Test extracting name from Column expression."""
    col = exp.column("status")
    result = extract_column_name(col)
    assert result == "status"


def test_column_parsing_extract_column_name_fallback() -> None:
    """Test fallback when column name cannot be determined."""
    bool_expr = exp.true()
    result = extract_column_name(bool_expr)
    assert result == "column"


def test_parse_column_for_condition_three_part_name() -> None:
    """Test parsing db.table.column notation without quoting table.column."""
    result = parse_column_for_condition("analytics.users.name")
    assert isinstance(result, exp.Column)
    assert result.name == "name"
    assert result.table == "users"
    assert result.args["db"].name == "analytics"
    assert '"users.name"' not in result.sql()


def test_condition_builders_create_condition_with_eq() -> None:
    """Test creating equality condition."""
    result = create_condition("status", "status_param", expr_eq)
    assert isinstance(result, exp.EQ)
    assert isinstance(result.this, exp.Column)
    assert isinstance(result.expression, exp.Placeholder)
    assert result.expression.this == "status_param"


def test_condition_builders_create_condition_with_table_qualified_column() -> None:
    """Test creating condition with table.column."""
    result = create_condition("users.status", "status_param", expr_eq)
    assert isinstance(result, exp.EQ)
    assert isinstance(result.this, exp.Column)
    assert result.this.table == "users"
    assert result.this.name == "status"


def test_condition_builders_create_in_condition() -> None:
    """Test creating IN condition."""
    param_names = ["p1", "p2", "p3"]
    result = create_in_condition("status", param_names)
    assert isinstance(result, exp.In)
    assert isinstance(result.this, exp.Column)
    assert len(result.expressions) == 3
    for i, expr in enumerate(result.expressions):
        assert isinstance(expr, exp.Placeholder)
        assert expr.this == param_names[i]


def test_condition_builders_create_not_in_condition() -> None:
    """Test creating NOT IN condition."""
    param_names = ["p1", "p2"]
    result = create_not_in_condition("status", param_names)
    assert isinstance(result, exp.Not)
    assert isinstance(result.this, exp.In)


def test_condition_builders_create_between_condition() -> None:
    """Test creating BETWEEN condition."""
    result = create_between_condition("age", "low_param", "high_param")
    assert isinstance(result, exp.Between)
    assert isinstance(result.this, exp.Column)
    assert isinstance(result.args["low"], exp.Placeholder)
    assert isinstance(result.args["high"], exp.Placeholder)
    assert result.args["low"].this == "low_param"
    assert result.args["high"].this == "high_param"


def test_condition_builders_create_exists_condition() -> None:
    """Test creating EXISTS condition."""
    subquery = exp.select("1").from_("users")
    result = create_exists_condition(subquery)
    assert isinstance(result, exp.Exists)
    assert result.this == subquery


def test_condition_builders_create_not_exists_condition() -> None:
    """Test creating NOT EXISTS condition."""
    subquery = exp.select("1").from_("users")
    result = create_not_exists_condition(subquery)
    assert isinstance(result, exp.Not)
    assert isinstance(result.this, exp.Exists)


def test_expression_modifiers_apply_where_to_select() -> None:
    """Test applying WHERE to SELECT."""
    select_expr = exp.select("*").from_("users")
    condition = exp.EQ(this=exp.column("status"), expression=exp.Literal.string("active"))
    result = apply_where(select_expr, condition)
    assert isinstance(result, exp.Select)
    assert result.args.get("where") is not None
    sql = result.sql()
    assert "WHERE" in sql


def test_expression_modifiers_apply_where_to_update() -> None:
    """Test applying WHERE to UPDATE."""
    update_expr = exp.update("users", {"name": exp.Literal.string("new_name")})
    condition = exp.EQ(this=exp.column("id"), expression=exp.Literal.number(1))
    result = apply_where(update_expr, condition)
    assert isinstance(result, exp.Update)
    assert result.args.get("where") is not None


def test_expression_modifiers_apply_where_to_delete() -> None:
    """Test applying WHERE to DELETE."""
    delete_expr = exp.delete("users")
    condition = exp.EQ(this=exp.column("id"), expression=exp.Literal.number(1))
    result = apply_where(delete_expr, condition)
    assert isinstance(result, exp.Delete)
    assert result.args.get("where") is not None


def test_expression_modifiers_apply_where_invalid_type() -> None:
    """Test applying WHERE to unsupported type raises error."""
    insert_expr = exp.Insert(
        this=exp.to_table("users"), expression=exp.Values(expressions=[exp.Tuple(expressions=[exp.Literal.number(1)])])
    )
    with pytest.raises(SQLSpecError, match="Cannot apply WHERE"):
        apply_where(insert_expr, exp.true())


def test_expression_modifiers_apply_or_where() -> None:
    """Test applying WHERE with OR."""
    select_expr = exp.select("*").from_("users")
    first_condition = exp.EQ(this=exp.column("status"), expression=exp.Literal.string("active"))
    select_expr = apply_where(select_expr, first_condition)
    second_condition = exp.EQ(this=exp.column("status"), expression=exp.Literal.string("pending"))
    result = apply_or_where(select_expr, second_condition)
    where_clause = result.args.get("where")
    assert where_clause is not None
    assert isinstance(where_clause.this, exp.Or)


def test_expression_modifiers_apply_or_where_without_existing_where_raises() -> None:
    """Test OR WHERE without existing WHERE raises error."""
    select_expr = exp.select("*").from_("users")
    condition = exp.EQ(this=exp.column("status"), expression=exp.Literal.string("active"))
    with pytest.raises(SQLSpecError, match="Cannot use OR without existing WHERE"):
        apply_or_where(select_expr, condition)


def test_expression_modifiers_apply_limit() -> None:
    """Test applying LIMIT."""
    select_expr = exp.select("*").from_("users")
    result = apply_limit(select_expr, 10)
    assert result.args.get("limit") is not None
    sql = result.sql()
    assert "LIMIT 10" in sql


def test_expression_modifiers_apply_limit_invalid_type() -> None:
    """Test LIMIT on non-SELECT raises error."""
    update_expr = exp.update("users", {"name": exp.Literal.string("test")})
    with pytest.raises(SQLSpecError, match="LIMIT only valid for SELECT"):
        apply_limit(update_expr, 10)


def test_expression_modifiers_apply_offset() -> None:
    """Test applying OFFSET."""
    select_expr = exp.select("*").from_("users")
    result = apply_offset(select_expr, 20)
    assert result.args.get("offset") is not None
    sql = result.sql()
    assert "OFFSET 20" in sql


def test_expression_modifiers_apply_offset_invalid_type() -> None:
    """Test OFFSET on non-SELECT raises error."""
    update_expr = exp.update("users", {"name": exp.Literal.string("test")})
    with pytest.raises(SQLSpecError, match="OFFSET only valid for SELECT"):
        apply_offset(update_expr, 20)


def test_expression_modifiers_apply_select_only() -> None:
    """Test replacing SELECT columns."""
    select_expr = exp.select("*").from_("users")
    result = apply_select_only(select_expr, ("id", "name", "email"))
    sql = result.sql()
    assert "id" in sql
    assert "name" in sql
    assert "email" in sql
    assert "*" not in sql


def test_expression_modifiers_apply_select_only_with_expressions() -> None:
    """Test replacing SELECT with expression objects."""
    select_expr = exp.select("*").from_("users")
    count_expr = exp.func("COUNT", exp.Star())
    result = apply_select_only(select_expr, (count_expr,))
    sql = result.sql()
    assert "COUNT(*)" in sql


def test_expression_modifiers_apply_select_only_invalid_type() -> None:
    """Test select_only on non-SELECT raises error."""
    update_expr = exp.update("users", {"name": exp.Literal.string("test")})
    with pytest.raises(SQLSpecError, match="select_only only valid for SELECT"):
        apply_select_only(update_expr, ("id",))


def test_cte_utilities_safe_modify_preserves_cte() -> None:
    """Test that CTEs are preserved at top level after modification."""
    cte_select = exp.select("id", "name").from_("base_users")
    main_select = exp.select("*").from_("active_users")
    main_select = main_select.with_("active_users", as_=cte_select)

    def add_where(expr: exp.Expr) -> exp.Expr:
        return apply_where(expr, exp.EQ(this=exp.column("id"), expression=exp.Literal.number(1)))

    result = safe_modify_with_cte(main_select, add_where)
    assert isinstance(result, exp.Select)
    assert result.args.get("with_") is not None
    sql = result.sql()
    assert "WITH" in sql
    assert "WHERE" in sql


def test_cte_utilities_safe_modify_without_cte() -> None:
    """Test modification works normally without CTE."""
    select_expr = exp.select("*").from_("users")

    def add_limit(expr: exp.Expr) -> exp.Expr:
        return apply_limit(expr, 10)

    result = safe_modify_with_cte(select_expr, add_limit)
    assert isinstance(result, exp.Select)
    sql = result.sql()
    assert "LIMIT 10" in sql


def test_cte_utilities_safe_modify_non_select_passthrough() -> None:
    """Test that non-SELECT expressions pass through unchanged."""
    update_expr = exp.update("users", {"name": exp.Literal.string("test")})

    def add_where(expr: exp.Expr) -> exp.Expr:
        return apply_where(expr, exp.EQ(this=exp.column("id"), expression=exp.Literal.number(1)))

    result = safe_modify_with_cte(update_expr, add_where)
    assert isinstance(result, exp.Update)


def test_integration_build_complex_where_clause() -> None:
    """Test building a complex WHERE with multiple conditions."""
    select_expr = exp.select("*").from_("orders")
    cond1 = create_condition("status", "status_p", expr_eq)
    select_expr = apply_where(select_expr, cond1)
    cond2 = create_condition("total", "total_p", expr_gt)
    select_expr = apply_where(select_expr, cond2)
    cond3 = create_condition("priority", "priority_p", expr_eq)
    select_expr = apply_or_where(select_expr, cond3)
    sql = select_expr.sql()
    assert "WHERE" in sql
    assert "AND" in sql
    assert "OR" in sql


def test_integration_pagination_with_where() -> None:
    """Test combining WHERE, LIMIT, and OFFSET."""
    select_expr = exp.select("*").from_("products")
    condition = create_condition("category", "cat_p", expr_eq)
    select_expr = apply_where(select_expr, condition)
    select_expr = apply_limit(select_expr, 20)
    select_expr = apply_offset(select_expr, 40)
    sql = select_expr.sql()
    assert "WHERE" in sql
    assert "LIMIT 20" in sql
    assert "OFFSET 40" in sql


def test_integration_select_only_with_cte_preserved() -> None:
    """Test select_only preserves CTE (fixes issue #301)."""
    cte_select = exp.select("id", "name", "total").from_("sales")
    main_select = exp.select("*").from_("top_sales")
    main_select = main_select.with_("top_sales", as_=cte_select)

    def select_columns(expr: exp.Expr) -> exp.Expr:
        return apply_select_only(expr, ("id", "name"))

    result = safe_modify_with_cte(main_select, select_columns)
    sql = result.sql()
    assert "WITH" in sql
    assert "id" in sql
    assert "name" in sql


def test_column_pruning_prune_unused_columns_from_subquery() -> None:
    """Test that unused columns are removed from subqueries."""
    sql = "SELECT id, name FROM (SELECT id, name, email, created_at FROM users) AS u"
    select_expr = sqlglot.parse_one(sql)
    result = apply_column_pruning(select_expr)
    result_sql = result.sql().lower()
    assert "id" in result_sql
    assert "name" in result_sql


def test_column_pruning_prune_columns_returns_unchanged_for_non_select() -> None:
    """Test that non-SELECT expressions are returned unchanged."""
    update_expr = exp.update("users", {"name": exp.Literal.string("test")})
    result = apply_column_pruning(update_expr)
    assert result is update_expr


def test_column_pruning_prune_columns_with_simple_select() -> None:
    """Test pruning on simple SELECT (should return unchanged)."""
    sql = "SELECT id, name FROM users"
    select_expr = sqlglot.parse_one(sql)
    result = apply_column_pruning(select_expr)
    result_sql = result.sql()
    assert "id" in result_sql
    assert "name" in result_sql


def test_column_pruning_prune_columns_with_join() -> None:
    """Test column pruning with JOIN."""
    sql = "\n        SELECT u.id, u.name\n        FROM (SELECT id, name, email FROM users) AS u\n        JOIN (SELECT user_id, role FROM user_roles) AS r ON u.id = r.user_id\n        "
    select_expr = sqlglot.parse_one(sql)
    result = apply_column_pruning(select_expr)
    result_sql = result.sql().lower()
    assert "u.id" in result_sql or "users.id" in result_sql or "id" in result_sql


def test_column_pruning_prune_columns_with_cache() -> None:
    """Test that column pruning uses cache correctly."""
    sql = "SELECT id FROM (SELECT id, name, email FROM users) AS u"
    select_expr = sqlglot.parse_one(sql)
    cache_key = "test_prune_cache_key"
    cache = get_cache()
    cache.delete_optimized(cache_key, None)
    result1 = apply_column_pruning(select_expr.copy(), cache_key=cache_key)
    cached = cache.get_optimized(cache_key, None)
    assert cached is not None
    result2 = apply_column_pruning(select_expr.copy(), cache_key=cache_key)
    assert result1.sql() == result2.sql()


def test_column_pruning_prune_columns_with_dialect() -> None:
    """Test column pruning with specific dialect."""
    sql = "SELECT id FROM (SELECT id, name FROM users) AS u"
    select_expr = sqlglot.parse_one(sql)
    result = apply_column_pruning(select_expr, dialect="postgres")
    assert result is not None
    assert isinstance(result, exp.Select)


def test_column_pruning_prune_columns_handles_qualification_failure() -> None:
    """Test graceful handling when qualification fails."""
    select_expr = exp.select("*").from_("nonexistent_table")
    result = apply_column_pruning(select_expr)
    assert result is not None
    assert isinstance(result, exp.Select)


def test_set_operation_support_apply_limit_with_union_all() -> None:
    """Test applying LIMIT to a UNION ALL expression."""
    union_expr = sqlglot.parse_one("SELECT id FROM a UNION ALL SELECT id FROM b")
    assert isinstance(union_expr, exp.SetOperation)
    result = apply_limit(union_expr, 10)
    sql = result.sql()
    assert "LIMIT 10" in sql
    assert "UNION ALL" in sql.upper()


def test_set_operation_support_apply_limit_with_union() -> None:
    """Test applying LIMIT to a UNION (without ALL) expression."""
    union_expr = sqlglot.parse_one("SELECT id FROM a UNION SELECT id FROM b")
    assert isinstance(union_expr, exp.SetOperation)
    result = apply_limit(union_expr, 5)
    sql = result.sql()
    assert "LIMIT 5" in sql


def test_set_operation_support_apply_limit_with_except() -> None:
    """Test applying LIMIT to an EXCEPT expression."""
    except_expr = sqlglot.parse_one("SELECT id FROM a EXCEPT SELECT id FROM b")
    assert isinstance(except_expr, exp.SetOperation)
    result = apply_limit(except_expr, 15)
    sql = result.sql()
    assert "LIMIT 15" in sql
    assert "EXCEPT" in sql.upper()


def test_set_operation_support_apply_limit_with_intersect() -> None:
    """Test applying LIMIT to an INTERSECT expression."""
    intersect_expr = sqlglot.parse_one("SELECT id FROM a INTERSECT SELECT id FROM b")
    assert isinstance(intersect_expr, exp.SetOperation)
    result = apply_limit(intersect_expr, 3)
    sql = result.sql()
    assert "LIMIT 3" in sql
    assert "INTERSECT" in sql.upper()


def test_set_operation_support_apply_offset_with_union_all() -> None:
    """Test applying OFFSET to a UNION ALL expression."""
    union_expr = sqlglot.parse_one("SELECT id FROM a UNION ALL SELECT id FROM b")
    assert isinstance(union_expr, exp.SetOperation)
    result = apply_offset(union_expr, 5)
    sql = result.sql()
    assert "OFFSET 5" in sql
    assert "UNION ALL" in sql.upper()


def test_set_operation_support_apply_offset_with_except() -> None:
    """Test applying OFFSET to an EXCEPT expression."""
    except_expr = sqlglot.parse_one("SELECT id FROM a EXCEPT SELECT id FROM b")
    assert isinstance(except_expr, exp.SetOperation)
    result = apply_offset(except_expr, 20)
    sql = result.sql()
    assert "OFFSET 20" in sql


def test_set_operation_support_apply_offset_with_intersect() -> None:
    """Test applying OFFSET to an INTERSECT expression."""
    intersect_expr = sqlglot.parse_one("SELECT id FROM a INTERSECT SELECT id FROM b")
    assert isinstance(intersect_expr, exp.SetOperation)
    result = apply_offset(intersect_expr, 7)
    sql = result.sql()
    assert "OFFSET 7" in sql


def test_set_operation_support_apply_limit_and_offset_with_union_all() -> None:
    """Test applying both LIMIT and OFFSET to UNION ALL."""
    union_expr = sqlglot.parse_one("SELECT id FROM a UNION ALL SELECT id FROM b")
    result = apply_limit(union_expr, 10)
    result = apply_offset(result, 20)
    sql = result.sql()
    assert "LIMIT 10" in sql
    assert "OFFSET 20" in sql
    assert "UNION ALL" in sql.upper()


def test_set_operation_support_safe_modify_with_cte_preserves_cte_on_set_operation() -> None:
    """Test that safe_modify_with_cte preserves CTEs on set operations."""
    cte_union = sqlglot.parse_one("WITH cte AS (SELECT 1 AS id) SELECT id FROM cte UNION ALL SELECT id FROM b")

    def add_limit(expr: exp.Expr) -> exp.Expr:
        return apply_limit(expr, 10)

    result = safe_modify_with_cte(cte_union, add_limit)
    sql = result.sql()
    assert "WITH" in sql.upper()
    assert "LIMIT 10" in sql
    assert "UNION ALL" in sql.upper()


def test_set_operation_support_safe_modify_with_cte_preserves_cte_on_except() -> None:
    """Test that safe_modify_with_cte preserves CTEs on EXCEPT operations."""
    cte_except = sqlglot.parse_one("WITH cte AS (SELECT 1 AS id) SELECT id FROM cte EXCEPT SELECT id FROM b")

    def add_offset(expr: exp.Expr) -> exp.Expr:
        return apply_offset(expr, 5)

    result = safe_modify_with_cte(cte_except, add_offset)
    sql = result.sql()
    assert "WITH" in sql.upper()
    assert "OFFSET 5" in sql
    assert "EXCEPT" in sql.upper()


def test_set_operation_support_apply_limit_rejects_non_select_non_set_operation() -> None:
    """Test that LIMIT still raises error for unsupported expression types."""
    update_expr = exp.update("users", {"name": exp.Literal.string("test")})
    with pytest.raises(SQLSpecError, match="LIMIT only valid for SELECT"):
        apply_limit(update_expr, 10)


def test_set_operation_support_apply_offset_rejects_non_select_non_set_operation() -> None:
    """Test that OFFSET still raises error for unsupported expression types."""
    update_expr = exp.update("users", {"name": exp.Literal.string("test")})
    with pytest.raises(SQLSpecError, match="OFFSET only valid for SELECT"):
        apply_offset(update_expr, 5)


@pytest.mark.parametrize("dialect", ["postgres", "sqlite"])
def test_column_pruning_cache_isolates_returned_expression(dialect: str) -> None:
    source = sqlglot.parse_one("SELECT a FROM (SELECT a, b FROM items) AS nested")
    original = source.sql()
    cache_key = "prune-return-isolation"
    cache = get_cache()
    cache.delete_optimized(cache_key, dialect)
    try:
        first = apply_column_pruning(source, dialect=dialect, cache_key=cache_key)
        expected = first.sql(dialect=dialect)
        first.set("limit", exp.Limit(expression=exp.Literal.number(7)))
        second = apply_column_pruning(source, dialect=dialect, cache_key=cache_key)
        assert second.sql(dialect=dialect) == expected
        second.set("offset", exp.Offset(expression=exp.Literal.number(3)))
        assert apply_column_pruning(source, dialect=dialect, cache_key=cache_key).sql(dialect=dialect) == expected
        assert source.sql() == original
    finally:
        cache.delete_optimized(cache_key, dialect)


@pytest.mark.parametrize(
    ("factory", "expected"),
    [
        pytest.param(expr_eq, "a = b", id="eq"),
        pytest.param(expr_neq, "a <> b", id="neq"),
        pytest.param(expr_lt, "a < b", id="lt"),
        pytest.param(expr_lte, "a <= b", id="lte"),
        pytest.param(expr_gt, "a > b", id="gt"),
        pytest.param(expr_gte, "a >= b", id="gte"),
    ],
)
def test_condition_factories_accept_expression_operand(factory: Any, expected: str) -> None:
    """Comparison factories accept any expression as the right operand."""
    assert factory(exp.column("a"), exp.column("b")).sql() == expected


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("user_id", "user_id"),
        ("first-name", "first_name"),
        ("2fa_code", "p_2fa_code"),
        ("---", "p_param"),
        ("", "p_param"),
        ("order total ($)", "order_total"),
        ("foo\u00e9", "foo"),
    ],
)
def test_sanitize_parameter_name(name: str, expected: str) -> None:
    """Labels normalize to ASCII identifiers usable as bind parameter names."""
    assert sanitize_parameter_name(name) == expected


def test_sanitize_parameter_name_returns_identifiers_unchanged() -> None:
    """ASCII identifiers take the allocation-free path."""
    name = "tenant_id"
    assert sanitize_parameter_name(name) is name


@pytest.mark.parametrize(
    ("column", "expected"), [("first-name", "first_name"), ("u.first-name", "first_name"), ("t.col", "col")]
)
def test_extract_column_name_normalizes_parameter_base(column: str, expected: str) -> None:
    """Parameter name bases derived from columns are valid identifiers."""
    assert extract_column_name(column) == expected


@pytest.mark.parametrize("column", ["", "   ", "col\x00", ".col", "t.", "t..col", "a.b.c.d.e"])
def test_parse_column_for_condition_rejects_malformed_names(column: str) -> None:
    """Empty names, empty qualifier segments, and overlong qualifiers are rejected."""
    with pytest.raises(SQLSpecError):
        parse_column_for_condition(column)


@pytest.mark.parametrize(
    ("column", "expected"), [("col", "col"), ("t.col", "t.col"), ("s.t.col", "s.t.col"), ("c.s.t.col", "c.s.t.col")]
)
def test_parse_column_for_condition_accepts_qualified_names(column: str, expected: str) -> None:
    """One to four dotted parts build a qualified column."""
    assert parse_column_for_condition(column).sql() == expected


@pytest.mark.parametrize(
    "column",
    ["a; DROP TABLE users", "bad column", "users.col--comment", "a' OR '1'='1", "col()", 'col"quote', "col/*comment*/"],
)
def test_parse_column_for_condition_rejects_injection_tokens(column: str) -> None:
    """Column names containing SQL operators, whitespace, quotes, or comments raise SQLSpecError."""
    with pytest.raises(SQLSpecError):
        parse_column_for_condition(column)


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        pytest.param("a", True, id="single-ascii-letter"),
        pytest.param("_x", True, id="leading-underscore"),
        pytest.param("user_id", True, id="snake-case-identifier"),
        pytest.param("Col_123", True, id="alphanumeric-identifier"),
        pytest.param("class", True, id="python-keyword-ascii-identifier"),
        pytest.param("0", True, id="single-digit"),
        pytest.param("1", True, id="positional-digit-one"),
        pytest.param("42", True, id="multi-digit"),
        pytest.param("", False, id="empty-string"),
        pytest.param(" ", False, id="whitespace"),
        pytest.param("1abc", False, id="leading-digit-mixed"),
        pytest.param("1_2", False, id="leading-digit-underscore"),
        pytest.param("first-name", False, id="hyphen"),
        pytest.param("a$b", False, id="dollar"),
        pytest.param("a.b", False, id="dot"),
        pytest.param("a b", False, id="embedded-space"),
        pytest.param("name\n", False, id="trailing-newline"),
        pytest.param("name\x00", False, id="nul-byte"),
        pytest.param("\u00b2", False, id="unicode-superscript-digit"),
        pytest.param("\u0663", False, id="arabic-indic-digit"),
        pytest.param("café", False, id="unicode-identifier"),
        pytest.param("\u03b1\u03b2", False, id="greek-identifier"),
        pytest.param(None, False, id="none"),
        pytest.param(123, False, id="int"),
        pytest.param(1.5, False, id="float"),
        pytest.param(b"param", False, id="bytes"),
        pytest.param(["a"], False, id="list"),
        pytest.param({"a": 1}, False, id="dict"),
        pytest.param(True, False, id="bool"),
    ],
)
def test_is_valid_parameter_name_matches_ascii_identifiers_and_digits(candidate: object, expected: bool) -> None:
    """is_valid_parameter_name accepts only ASCII identifiers and ASCII digit strings."""
    assert is_valid_parameter_name(candidate) is expected


@pytest.mark.parametrize(
    ("column", "expected_table", "expected_name"),
    [
        pytest.param("id", "", "id", id="simple-ascii"),
        pytest.param("_private_1", "", "_private_1", id="leading-underscore"),
        pytest.param("SELECT", "", "SELECT", id="sql-keyword-ascii"),
        pytest.param("users.name", "users", "name", id="two-part-ascii"),
        pytest.param("u.created_at", "u", "created_at", id="two-part-alias"),
        pytest.param("first-name", "", "first-name", id="hyphenated-fallback"),
        pytest.param("u.first-name", "u", "first-name", id="qualified-hyphenated-fallback"),
        pytest.param("2fa", "", "2fa", id="leading-digit-fallback"),
        pytest.param("a$b", "", "a$b", id="dollar-fallback"),
        pytest.param("café", "", "café", id="unicode-fallback"),
    ],
)
def test_parse_column_for_condition_fast_path_and_fallback_produce_identical_trees(
    column: str, expected_table: str, expected_name: str
) -> None:
    """ASCII fast path and fallback produce exp.Column trees matching exp.column."""
    result = parse_column_for_condition(column)
    assert isinstance(result, exp.Column)
    assert result.table == expected_table
    assert result.name == expected_name

    if expected_table:
        expected_expr = exp.column(expected_name, table=expected_table, copy=False)
    else:
        expected_expr = exp.column(expected_name, copy=False)
    assert result == expected_expr
    assert hash(result) == hash(expected_expr)
    for dialect in (None, "postgres", "sqlite", "mysql", "duckdb"):
        assert result.sql(dialect=dialect) == expected_expr.sql(dialect=dialect)


def test_parse_column_for_condition_returns_non_column_expr_unchanged() -> None:
    """Arbitrary exp.Expr inputs pass through parse_column_for_condition unchanged."""
    expr = exp.Lower(this=exp.column("email"))
    assert parse_column_for_condition(expr) is expr
