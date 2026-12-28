"""Unit tests for SQL statement filters.

This module tests the filter system that provides dynamic WHERE clauses,
ORDER BY, LIMIT/OFFSET, and other SQL modifications with proper parameter naming.
"""

import sqlite3
import tempfile
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, assert_type, cast
from unittest.mock import patch

import duckdb
import pytest
from sqlglot import exp, parse_one

import sqlspec.core.filters as filters_module
from sqlspec import sql as sql_builder
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteDriver
from sqlspec.base import SQLSpec
from sqlspec.builder import Select
from sqlspec.core import (
    SQL,
    AnyCollectionFilter,
    BeforeAfterFilter,
    BooleanFilter,
    ChoicesFilter,
    CursorFilter,
    CursorPagination,
    InCollectionFilter,
    LimitOffsetFilter,
    NotInCollectionFilter,
    NotNullFilter,
    NullFilter,
    OffsetPagination,
    OrderByFilter,
    SearchFilter,
    StatementConfig,
    StatementFilter,
    apply_filter,
    canonicalize_filters,
)
from sqlspec.core.filters import (
    LIKE_ESCAPE_CHAR,
    NotAnyCollectionFilter,
    NotInSearchFilter,
    OnBeforeAfterFilter,
    PaginationFilter,
)
from sqlspec.core.parameters import TypedParameter
from sqlspec.driver import AsyncDriverAdapterBase, CommonDriverAttributesMixin, SyncDriverAdapterBase
from sqlspec.exceptions import NotFoundError
from sqlspec.service import SQLSpecAsyncService, SQLSpecSyncService
from tests.conftest import requires_interpreted

if TYPE_CHECKING:
    from sqlspec.builder import QueryBuilder
    from sqlspec.core.statement import Statement


def test_public_canonicalize_filters_uses_statement_filter_implementation() -> None:
    """The public core export canonicalizes SQL statement filters."""
    assert canonicalize_filters.__module__ == "sqlspec.core.filters"


def test_public_filters_alias_points_to_core_filters_module() -> None:
    """The top-level filters alias remains a module-level compatibility surface."""
    import sqlspec

    assert sqlspec.filters is filters_module


def test_search_filter_preserves_qualified_column_and_binds_value() -> None:
    """A qualified field remains qualified in the rendered search predicate."""
    result = apply_filter(SQL("SELECT * FROM users"), SearchFilter("users.name", "needle"))
    condition = parse_one(result.raw_sql).find(exp.Like)

    assert isinstance(condition, exp.Like)
    assert condition.this == exp.column("name", table="users")
    assert condition.expression == exp.Placeholder(this="users_name_search")
    assert result.named_parameters == {"users_name_search": "%needle%"}


def test_canonicalize_filters_deduplicates_and_sorts_by_class_and_field() -> None:
    """Duplicate filters collapse while ordering remains class and field aware."""
    filters = [
        OrderByFilter("zeta", "desc"),
        InCollectionFilter("status", ["active"]),
        SearchFilter("name", "needle"),
        OrderByFilter("alpha", "asc"),
        InCollectionFilter("status", ["active"]),
        InCollectionFilter("status", ["pending"]),
    ]

    result = canonicalize_filters(filters)

    assert [filter_.get_cache_key() for filter_ in result] == [
        ("InCollectionFilter", "status", ("active",)),
        ("InCollectionFilter", "status", ("pending",)),
        ("OrderByFilter", "alpha", "asc", None),
        ("OrderByFilter", "zeta", "desc", None),
        ("SearchFilter", "name", "needle", False, False),
    ]


def test_before_after_filter_uses_column_based_parameters() -> None:
    """Test that BeforeAfterFilter uses column-based parameter names."""
    before_date = datetime(2023, 12, 31)
    after_date = datetime(2023, 1, 1)

    filter_obj = BeforeAfterFilter("created_at", before=before_date, after=after_date)

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "created_at_before" in named
    assert "created_at_after" in named
    assert named["created_at_before"] == before_date
    assert named["created_at_after"] == after_date


def test_in_collection_filter_uses_column_based_parameters() -> None:
    """Test that InCollectionFilter uses column-based parameter names."""
    values = ["active", "pending", "completed"]

    filter_obj = InCollectionFilter("status", values)

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "status_in_0" in named
    assert "status_in_1" in named
    assert "status_in_2" in named
    assert named["status_in_0"] == "active"
    assert named["status_in_1"] == "pending"
    assert named["status_in_2"] == "completed"


def test_search_filter_uses_column_based_parameters() -> None:
    """Test that SearchFilter uses column-based parameter names."""
    filter_obj = SearchFilter("name", "john")

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "name_search" in named
    assert named["name_search"] == "%john%"


def test_any_collection_filter_uses_column_based_parameters() -> None:
    """Test that AnyCollectionFilter uses column-based parameter names."""
    values = [1, 2, 3]

    filter_obj = AnyCollectionFilter("user_id", values)

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "user_id_any_0" in named
    assert "user_id_any_1" in named
    assert "user_id_any_2" in named
    assert named["user_id_any_0"] == 1
    assert named["user_id_any_1"] == 2
    assert named["user_id_any_2"] == 3


def test_not_in_collection_filter_uses_column_based_parameters() -> None:
    """Test that NotInCollectionFilter uses column-based parameter names."""
    values = ["deleted", "archived"]

    filter_obj = NotInCollectionFilter("status", values)

    positional, named = filter_obj.extract_parameters()

    assert positional == []

    param_names = list(named.keys())
    assert len(param_names) == 2
    assert all("status_notin_" in name for name in param_names)
    assert "deleted" in named.values()
    assert "archived" in named.values()


def test_limit_offset_filter_uses_descriptive_parameters() -> None:
    """Test that LimitOffsetFilter uses descriptive parameter names."""
    filter_obj = LimitOffsetFilter(limit=25, offset=50)

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "limit" in named
    assert "offset" in named
    assert named["limit"] == 25
    assert named["offset"] == 50


def test_limit_offset_filter_inherits_pagination_filter_base() -> None:
    """LimitOffsetFilter inherits from the public PaginationFilter base (downstream API)."""
    assert issubclass(LimitOffsetFilter, PaginationFilter)
    assert issubclass(PaginationFilter, StatementFilter)
    assert LimitOffsetFilter.__mro__[1] is PaginationFilter


def test_limit_offset_filter_raw_sql_only_path() -> None:
    """LimitOffsetFilter handles statements configured without parsing."""
    statement = SQL("SELECT * FROM users", statement_config=StatementConfig(enable_parsing=False))

    result = apply_filter(statement, LimitOffsetFilter(limit=10, offset=5))

    sql_text = result.raw_sql.upper()
    assert "SELECT" in sql_text
    assert "LIMIT" in sql_text
    assert "OFFSET" in sql_text
    assert result.named_parameters["limit"] == 10
    assert result.named_parameters["offset"] == 5


def test_limit_offset_filter_uses_processed_state_expression() -> None:
    """LimitOffsetFilter can reuse a compiled statement expression."""
    statement = SQL("SELECT * FROM users")
    statement.compile()

    result = apply_filter(statement, LimitOffsetFilter(limit=3, offset=6))

    sql_text = result.raw_sql.upper()
    assert "LIMIT" in sql_text
    assert "OFFSET" in sql_text
    assert result.named_parameters["limit"] == 3
    assert result.named_parameters["offset"] == 6


def test_order_by_filter_no_parameters() -> None:
    """Test that OrderByFilter doesn't use parameters."""
    filter_obj = OrderByFilter("created_at", "desc")

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert named == {}


def test_order_by_filter_raw_sql_only_path() -> None:
    """OrderByFilter handles statements configured without parsing."""
    statement = SQL("SELECT * FROM users", statement_config=StatementConfig(enable_parsing=False))

    result = apply_filter(statement, OrderByFilter("created_at", "desc"))

    sql_text = result.raw_sql.upper()
    assert "SELECT" in sql_text
    assert "ORDER BY" in sql_text
    assert "CREATED_AT DESC" in sql_text


def test_order_by_filter_uses_processed_state_expression() -> None:
    """OrderByFilter can reuse a compiled statement expression."""
    statement = SQL("SELECT * FROM users")
    statement.compile()

    result = apply_filter(statement, OrderByFilter("created_at", "asc"))

    sql_text = result.raw_sql.upper()
    assert "ORDER BY" in sql_text
    assert "CREATED_AT" in sql_text


def test_filter_expression_modification_helper_returns_copy() -> None:
    """Mutating a filter expression copy must not alter cached statement state."""
    statement = SQL("SELECT * FROM users")
    statement.compile()
    original_expression = statement.statement_expression
    assert original_expression is not None
    original_sql = original_expression.sql()

    expression = statement._filter_expression()
    expression.set("limit", exp.Limit(expression=exp.Literal.number(1)))

    current_expression = statement.statement_expression
    assert current_expression is not None
    assert current_expression.sql() == original_sql
    assert "LIMIT" not in current_expression.sql().upper()


def test_filter_parameter_conflict_resolution() -> None:
    """Test that filters resolve parameter name conflicts."""
    sql_stmt = SQL("SELECT * FROM users WHERE name = :name_search", {"name_search": "existing"})

    filter_obj = SearchFilter("name", "new_value")

    result = apply_filter(sql_stmt, filter_obj)

    assert "name_search" in result.parameters
    assert result.parameters["name_search"] == "existing"

    new_param_keys = [k for k in result.parameters.keys() if k.startswith("name_search_") and k != "name_search"]
    assert len(new_param_keys) == 1
    assert result.parameters[new_param_keys[0]] == "%new_value%"


def test_multiple_filters_preserve_column_names() -> None:
    """Test that multiple filters maintain column-based parameter naming and merge properly."""
    sql_stmt = SQL("SELECT * FROM users")

    status_filter = InCollectionFilter("status", ["active", "pending"])
    search_filter = SearchFilter("name", "john")
    limit_filter = LimitOffsetFilter(10, 0)

    result = sql_stmt
    result = apply_filter(result, status_filter)
    result = apply_filter(result, search_filter)
    result = apply_filter(result, limit_filter)

    params = result.parameters

    assert "status_in_0" in params
    assert "status_in_1" in params
    assert params["status_in_0"] == "active"
    assert params["status_in_1"] == "pending"

    assert "name_search" in params
    assert params["name_search"] == "%john%"

    assert "limit" in params
    assert "offset" in params
    assert params["limit"] == 10
    assert params["offset"] == 0

    sql_text = result.raw_sql.upper()
    assert "SELECT" in sql_text
    assert "FROM" in sql_text
    assert "WHERE" in sql_text
    assert "STATUS IN" in sql_text
    assert "NAME LIKE" in sql_text
    assert "LIMIT" in sql_text
    assert "OFFSET" in sql_text


def test_filter_with_empty_values() -> None:
    """Test filters handle empty values correctly."""

    empty_in_filter: InCollectionFilter[str] = InCollectionFilter("status", [])
    positional, named = empty_in_filter.extract_parameters()
    assert positional == []
    assert named == {}

    none_in_filter: InCollectionFilter[str] = InCollectionFilter("status", None)
    positional, named = none_in_filter.extract_parameters()
    assert positional == []
    assert named == {}


def test_search_filter_multiple_fields() -> None:
    """Test SearchFilter with multiple field names."""
    fields: set[str | exp.Expression] = {"first_name", "last_name", "email"}
    filter_obj = SearchFilter(fields, "john")

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "search_value" in named
    assert named["search_value"] == "%john%"


def test_cache_key_generation() -> None:
    """Test that filters generate proper cache keys."""

    before_date = datetime(2023, 12, 31)
    after_date = datetime(2023, 1, 1)
    ba_filter = BeforeAfterFilter("created_at", before=before_date, after=after_date)

    cache_key = ba_filter.get_cache_key()
    assert cache_key[0] == "BeforeAfterFilter"
    assert cache_key[1] == "created_at"
    assert before_date in cache_key
    assert after_date in cache_key

    in_filter = InCollectionFilter("status", ["active", "pending"])
    cache_key = in_filter.get_cache_key()
    assert cache_key[0] == "InCollectionFilter"
    assert cache_key[1] == "status"
    assert cache_key[2] == ("active", "pending")


def test_filter_sql_generation_preserves_parameter_names() -> None:
    """Test that applying filters to SQL generates proper parameter placeholders."""
    sql_stmt = SQL("SELECT * FROM users")

    search_filter = SearchFilter("name", "john")
    result = apply_filter(sql_stmt, search_filter)

    assert ":name_search" in result.raw_sql
    assert "name_search" in result.parameters
    assert result.parameters["name_search"] == "%john%"

    in_filter = InCollectionFilter("status", ["active", "pending"])
    result = apply_filter(result, in_filter)

    assert ":status_in_0" in result.raw_sql
    assert ":status_in_1" in result.raw_sql
    assert "status_in_0" in result.parameters
    assert "status_in_1" in result.parameters
    assert result.parameters["status_in_0"] == "active"
    assert result.parameters["status_in_1"] == "pending"


def test_find_filter_returns_matching_filter() -> None:
    """Test that find_filter returns the first matching filter of the specified type."""

    search_filter = SearchFilter("name", "john")
    limit_filter = LimitOffsetFilter(10, 0)
    in_filter = InCollectionFilter("status", ["active", "pending"])
    order_filter = OrderByFilter("created_at", "desc")

    filters = [search_filter, limit_filter, in_filter, order_filter]

    found_search = CommonDriverAttributesMixin.find_filter(SearchFilter, filters)
    assert found_search is search_filter
    assert found_search is not None
    assert found_search.field_name == "name"
    assert found_search.value == "john"

    found_limit = CommonDriverAttributesMixin.find_filter(LimitOffsetFilter, filters)
    assert found_limit is limit_filter
    assert found_limit is not None
    assert found_limit.limit == 10
    assert found_limit.offset == 0

    found_in = CommonDriverAttributesMixin.find_filter(InCollectionFilter, filters)
    assert found_in is in_filter
    assert found_in is not None
    assert found_in.field_name == "status"
    assert found_in.values == ["active", "pending"]

    found_order = CommonDriverAttributesMixin.find_filter(OrderByFilter, filters)
    assert found_order is order_filter
    assert found_order is not None
    assert found_order.field_name == "created_at"
    assert found_order.sort_order == "desc"


def test_find_filter_returns_none_when_not_found() -> None:
    """Test that find_filter returns None when no matching filter is found."""

    search_filter = SearchFilter("name", "john")
    limit_filter = LimitOffsetFilter(10, 0)

    filters = [search_filter, limit_filter]

    found_filter = CommonDriverAttributesMixin.find_filter(BeforeAfterFilter, filters)
    assert found_filter is None


def test_find_filter_returns_first_match_when_multiple_exist() -> None:
    """Test that find_filter returns the first matching filter when multiple of the same type exist."""

    filter1 = SearchFilter("name", "john")
    filter2 = SearchFilter("email", "test@example.com")
    other_filter = LimitOffsetFilter(10, 0)

    filters = [filter1, other_filter, filter2]

    found_filter = CommonDriverAttributesMixin.find_filter(SearchFilter, filters)
    assert found_filter is filter1
    assert found_filter is not None
    assert found_filter.field_name == "name"
    assert found_filter.value == "john"


def test_find_filter_with_empty_filters_list() -> None:
    """Test that find_filter returns None when given an empty filters list."""
    filters: list[object] = []

    found_filter = CommonDriverAttributesMixin.find_filter(SearchFilter, filters)
    assert found_filter is None


def test_find_filter_with_mixed_parameter_types() -> None:
    """Test that find_filter works with mixed filter and parameter types."""

    search_filter = SearchFilter("name", "john")
    some_parameter = {"key": "value"}
    limit_filter = LimitOffsetFilter(5, 10)

    filters: list[object] = [search_filter, some_parameter, limit_filter]

    found_search = CommonDriverAttributesMixin.find_filter(SearchFilter, filters)
    assert found_search is search_filter

    found_limit = CommonDriverAttributesMixin.find_filter(LimitOffsetFilter, filters)
    assert found_limit is limit_filter

    found_order = CommonDriverAttributesMixin.find_filter(OrderByFilter, filters)
    assert found_order is None


def test_null_filter_generates_is_null_clause() -> None:
    """Test that NullFilter generates correct IS NULL SQL clause."""
    sql_stmt = SQL("SELECT * FROM users")

    null_filter = NullFilter("email")
    result = apply_filter(sql_stmt, null_filter)

    sql_text = result.raw_sql.upper()
    assert "SELECT" in sql_text
    assert "FROM" in sql_text
    assert "WHERE" in sql_text
    assert "EMAIL IS NULL" in sql_text


def test_not_null_filter_generates_is_not_null_clause() -> None:
    """Test that NotNullFilter generates correct IS NOT NULL SQL clause."""
    sql_stmt = SQL("SELECT * FROM users")

    not_null_filter = NotNullFilter("email_verified_at")
    result = apply_filter(sql_stmt, not_null_filter)

    sql_text = result.raw_sql.upper()
    assert "SELECT" in sql_text
    assert "FROM" in sql_text
    assert "WHERE" in sql_text
    # NotNullFilter generates "NOT column IS NULL" which is equivalent to "column IS NOT NULL"
    assert "NOT EMAIL_VERIFIED_AT IS NULL" in sql_text


def test_null_filter_extract_parameters_returns_empty() -> None:
    """Test that NullFilter returns empty parameters since IS NULL needs no values."""
    null_filter = NullFilter("status")

    positional, named = null_filter.extract_parameters()

    assert positional == []
    assert named == {}


def test_not_null_filter_extract_parameters_returns_empty() -> None:
    """Test that NotNullFilter returns empty parameters since IS NOT NULL needs no values."""
    not_null_filter = NotNullFilter("status")

    positional, named = not_null_filter.extract_parameters()

    assert positional == []
    assert named == {}


def test_null_filter_cache_key() -> None:
    """Test that NullFilter generates proper cache key."""
    null_filter = NullFilter("email")

    cache_key = null_filter.get_cache_key()

    assert cache_key[0] == "NullFilter"
    assert cache_key[1] == "email"
    assert len(cache_key) == 2


def test_not_null_filter_cache_key() -> None:
    """Test that NotNullFilter generates proper cache key."""
    not_null_filter = NotNullFilter("email_verified_at")

    cache_key = not_null_filter.get_cache_key()

    assert cache_key[0] == "NotNullFilter"
    assert cache_key[1] == "email_verified_at"
    assert len(cache_key) == 2


def test_null_filter_field_name_property() -> None:
    """Test that NullFilter field_name property works correctly."""
    null_filter = NullFilter("deleted_at")

    assert null_filter.field_name == "deleted_at"


def test_not_null_filter_field_name_property() -> None:
    """Test that NotNullFilter field_name property works correctly."""
    not_null_filter = NotNullFilter("created_at")

    assert not_null_filter.field_name == "created_at"


def test_null_filter_with_other_filters() -> None:
    """Test that NullFilter can be combined with other filters."""
    sql_stmt = SQL("SELECT * FROM users")

    status_filter = InCollectionFilter("status", ["active", "pending"])
    null_filter = NullFilter("deleted_at")

    result = apply_filter(sql_stmt, status_filter)
    result = apply_filter(result, null_filter)

    sql_text = result.raw_sql.upper()
    assert "STATUS IN" in sql_text
    assert "DELETED_AT IS NULL" in sql_text

    params = result.parameters
    assert "status_in_0" in params
    assert "status_in_1" in params
    assert params["status_in_0"] == "active"
    assert params["status_in_1"] == "pending"


def test_not_null_filter_with_other_filters() -> None:
    """Test that NotNullFilter can be combined with other filters."""
    sql_stmt = SQL("SELECT * FROM users")

    search_filter = SearchFilter("name", "john")
    not_null_filter = NotNullFilter("email_verified_at")

    result = apply_filter(sql_stmt, search_filter)
    result = apply_filter(result, not_null_filter)

    sql_text = result.raw_sql.upper()
    assert "NAME LIKE" in sql_text
    # NotNullFilter generates "NOT column IS NULL" which is equivalent to "column IS NOT NULL"
    assert "NOT EMAIL_VERIFIED_AT IS NULL" in sql_text

    params = result.parameters
    assert "name_search" in params
    assert params["name_search"] == "%john%"


def test_null_and_not_null_filters_together() -> None:
    """Test that NullFilter and NotNullFilter can be used together for different columns."""
    sql_stmt = SQL("SELECT * FROM users")

    null_filter = NullFilter("deleted_at")
    not_null_filter = NotNullFilter("email_verified_at")

    result = apply_filter(sql_stmt, null_filter)
    result = apply_filter(result, not_null_filter)

    sql_text = result.raw_sql.upper()
    assert "DELETED_AT IS NULL" in sql_text
    # NotNullFilter generates "NOT column IS NULL" which is equivalent to "column IS NOT NULL"
    assert "NOT EMAIL_VERIFIED_AT IS NULL" in sql_text


def test_null_filter_cache_key_uniqueness() -> None:
    """Test that NullFilter cache keys are unique per field name."""
    filter1 = NullFilter("email")
    filter2 = NullFilter("phone")
    filter3 = NullFilter("email")

    key1 = filter1.get_cache_key()
    key2 = filter2.get_cache_key()
    key3 = filter3.get_cache_key()

    assert key1 != key2
    assert key1 == key3


def test_not_null_filter_cache_key_uniqueness() -> None:
    """Test that NotNullFilter cache keys are unique per field name."""
    filter1 = NotNullFilter("email")
    filter2 = NotNullFilter("phone")
    filter3 = NotNullFilter("email")

    key1 = filter1.get_cache_key()
    key2 = filter2.get_cache_key()
    key3 = filter3.get_cache_key()

    assert key1 != key2
    assert key1 == key3


def _where_condition(statement: SQL) -> exp.Expression:
    expr = statement.expression
    assert isinstance(expr, exp.Select)
    where_expr = expr.args.get("where")
    assert isinstance(where_expr, exp.Where)
    condition = where_expr.this
    assert isinstance(condition, exp.Expression)
    return condition


def test_before_after_filter_col_nodes_are_independent() -> None:
    filter_obj = BeforeAfterFilter("created_at", before=datetime(2023, 12, 31), after=datetime(2023, 1, 1))

    condition = _where_condition(apply_filter(SQL("SELECT * FROM items"), filter_obj))

    assert isinstance(condition, exp.And)
    lt_cond = condition.this
    gt_cond = condition.expression
    assert isinstance(lt_cond, exp.LT)
    assert isinstance(gt_cond, exp.GT)
    lt_col = lt_cond.this
    gt_col = gt_cond.this

    assert lt_col is not gt_col
    lt_col.replace(exp.column("x"))
    assert lt_cond.this.sql() == "x"
    assert gt_cond.this.sql() == "created_at"


def test_on_before_after_filter_col_nodes_are_independent() -> None:
    filter_obj = OnBeforeAfterFilter(
        "created_at", on_or_before=datetime(2023, 12, 31), on_or_after=datetime(2023, 1, 1)
    )

    condition = _where_condition(apply_filter(SQL("SELECT * FROM items"), filter_obj))

    assert isinstance(condition, exp.And)
    lte_cond = condition.this
    gte_cond = condition.expression
    assert isinstance(lte_cond, exp.LTE)
    assert isinstance(gte_cond, exp.GTE)
    lte_col = lte_cond.this
    gte_col = gte_cond.this

    assert lte_col is not gte_col
    lte_col.replace(exp.column("x"))
    assert lte_cond.this.sql() == "x"
    assert gte_cond.this.sql() == "created_at"


def test_search_filter_set_case_placeholder_nodes_are_independent() -> None:
    filter_obj = SearchFilter(field_name={"name", "description"}, value="oracle")

    condition = _where_condition(apply_filter(SQL("SELECT * FROM items"), filter_obj))

    assert isinstance(condition, exp.Or)
    left_like = condition.this
    right_like = condition.expression
    assert isinstance(left_like, exp.Like)
    assert isinstance(right_like, exp.Like)
    left_placeholder = left_like.expression
    right_placeholder = right_like.expression

    assert left_placeholder is not right_placeholder
    left_placeholder.replace(exp.Placeholder(this="replacement"))
    assert left_like.expression.sql() == ":replacement"
    assert right_like.expression.sql() == ":search_value"


def test_not_in_search_filter_set_case_placeholder_nodes_are_independent() -> None:
    filter_obj = NotInSearchFilter(field_name={"name", "description"}, value="oracle")

    condition = _where_condition(apply_filter(SQL("SELECT * FROM items"), filter_obj))

    assert isinstance(condition, exp.And)
    left_not = condition.this
    right_not = condition.expression
    assert isinstance(left_not, exp.Not)
    assert isinstance(right_not, exp.Not)
    left_like = left_not.this
    right_like = right_not.this
    assert isinstance(left_like, exp.Like)
    assert isinstance(right_like, exp.Like)
    left_placeholder = left_like.expression
    right_placeholder = right_like.expression

    assert left_placeholder is not right_placeholder
    left_placeholder.replace(exp.Placeholder(this="replacement"))
    assert left_like.expression.sql() == ":replacement"
    assert right_like.expression.sql() == ":not_search_value"


# --- Bug #379 regression tests: multi-field placeholder independence ---


def test_search_filter_multi_field_placeholder_independence() -> None:
    """Regression test for bug #379: SearchFilter with multiple fields must produce
    independent placeholder nodes for each field condition.

    Previously, a single exp.Placeholder node was reused across multiple field
    conditions. Because sqlglot nodes have mutable parent pointers, the first
    parent would lose its child when the second parent claimed the same node,
    resulting in corrupted SQL output with missing LIKE conditions.
    """
    filter_obj = SearchFilter(field_name={"name", "description"}, value="oracle")
    sql_stmt = SQL("SELECT * FROM items")

    result = apply_filter(sql_stmt, filter_obj)
    rendered = result.raw_sql.upper()

    # Both fields must appear with LIKE conditions
    assert "LIKE" in rendered
    like_count = rendered.count("LIKE")
    assert like_count == 2, f"Expected 2 LIKE conditions for 2 fields, got {like_count}. SQL: {result.raw_sql}"

    # The placeholder should appear for each field condition
    param_name = filter_obj.get_param_name()
    assert param_name is not None
    placeholder_count = result.raw_sql.count(f":{param_name}")
    assert placeholder_count == 2, (
        f"Expected 2 occurrences of :{param_name}, got {placeholder_count}. SQL: {result.raw_sql}"
    )

    # Only 1 named parameter value (shared across both placeholders)
    positional, named = filter_obj.extract_parameters()
    assert positional == []
    assert len(named) == 1
    assert named[param_name] == "%oracle%"


def test_search_filter_three_fields_placeholder_independence() -> None:
    """Regression test for bug #379: SearchFilter with three fields must produce
    three independent LIKE conditions."""
    filter_obj = SearchFilter(field_name={"a", "b", "c"}, value="oracle")
    sql_stmt = SQL("SELECT * FROM items")

    result = apply_filter(sql_stmt, filter_obj)
    rendered = result.raw_sql.upper()

    like_count = rendered.count("LIKE")
    assert like_count == 3, f"Expected 3 LIKE conditions for 3 fields, got {like_count}. SQL: {result.raw_sql}"

    param_name = filter_obj.get_param_name()
    assert param_name is not None
    placeholder_count = result.raw_sql.count(f":{param_name}")
    assert placeholder_count == 3, (
        f"Expected 3 occurrences of :{param_name}, got {placeholder_count}. SQL: {result.raw_sql}"
    )

    positional, named = filter_obj.extract_parameters()
    assert positional == []
    assert len(named) == 1
    assert named[param_name] == "%oracle%"


def test_not_in_search_filter_multi_field_placeholder_independence() -> None:
    """Regression test for bug #379: NotInSearchFilter with multiple fields must
    produce independent placeholder nodes for each field condition."""
    filter_obj = NotInSearchFilter(field_name={"name", "description"}, value="oracle")
    sql_stmt = SQL("SELECT * FROM items")

    result = apply_filter(sql_stmt, filter_obj)
    rendered = result.raw_sql.upper()

    # Both fields must appear with NOT LIKE conditions
    assert "LIKE" in rendered
    like_count = rendered.count("LIKE")
    assert like_count == 2, f"Expected 2 NOT LIKE conditions for 2 fields, got {like_count}. SQL: {result.raw_sql}"

    param_name = filter_obj.get_param_name()
    assert param_name is not None
    placeholder_count = result.raw_sql.count(f":{param_name}")
    assert placeholder_count == 2, (
        f"Expected 2 occurrences of :{param_name}, got {placeholder_count}. SQL: {result.raw_sql}"
    )

    positional, named = filter_obj.extract_parameters()
    assert positional == []
    assert len(named) == 1
    assert named[param_name] == "%oracle%"


def test_search_filter_single_field_unchanged() -> None:
    """Non-regression test: SearchFilter with a single field (string, not set)
    continues to work correctly after the bug #379 fix."""
    filter_obj = SearchFilter(field_name="name", value="oracle")
    sql_stmt = SQL("SELECT * FROM items")

    result = apply_filter(sql_stmt, filter_obj)
    rendered = result.raw_sql.upper()

    assert "LIKE" in rendered
    like_count = rendered.count("LIKE")
    assert like_count == 1, f"Expected 1 LIKE condition for single field, got {like_count}. SQL: {result.raw_sql}"

    param_name = filter_obj.get_param_name()
    assert param_name == "name_search"
    assert f":{param_name}" in result.raw_sql

    positional, named = filter_obj.extract_parameters()
    assert positional == []
    assert len(named) == 1
    assert named["name_search"] == "%oracle%"


# --- Task 1.1: NotInCollectionFilter deterministic param names ---


def test_not_in_collection_filter_deterministic_param_names() -> None:
    """Verify NotInCollectionFilter param names are deterministic (no id())."""
    f1 = NotInCollectionFilter("status", ["a", "b", "c"])
    f2 = NotInCollectionFilter("status", ["a", "b", "c"])

    assert f1.get_param_names() == f2.get_param_names()
    assert f1.get_param_names() == ["status_notin_0", "status_notin_1", "status_notin_2"]


def test_not_in_collection_filter_param_name_pattern() -> None:
    """Verify param names follow {field}_notin_{i} pattern."""
    f = NotInCollectionFilter("col", ["x"])
    names = f.get_param_names()
    assert names == ["col_notin_0"]


def test_not_in_collection_filter_extract_parameters_deterministic() -> None:
    """Verify extract_parameters uses deterministic names."""
    f = NotInCollectionFilter("status", ["deleted", "archived"])
    _, named = f.extract_parameters()
    assert named == {"status_notin_0": "deleted", "status_notin_1": "archived"}


# --- Task 1.2: SearchFilter ignore_case=None normalization ---


def test_search_filter_ignore_case_none_behaves_as_false() -> None:
    """ignore_case=None should normalize to False and use exp.Like."""

    f_none = SearchFilter("name", "test", ignore_case=None)
    f_false = SearchFilter("name", "test", ignore_case=False)

    assert f_none.ignore_case is False
    assert f_false.ignore_case is False

    sql_stmt = SQL("SELECT * FROM t")
    result_none = apply_filter(sql_stmt, f_none)
    result_false = apply_filter(sql_stmt, f_false)

    # Both should produce LIKE, not ILIKE
    assert "ILIKE" not in result_none.raw_sql.upper()
    assert "LIKE" in result_none.raw_sql.upper()
    assert result_none.raw_sql == result_false.raw_sql


def test_search_filter_ignore_case_true_uses_ilike() -> None:
    """ignore_case=True should use ILIKE."""
    f = SearchFilter("name", "test", ignore_case=True)
    assert f.ignore_case is True

    sql_stmt = SQL("SELECT * FROM t")
    result = apply_filter(sql_stmt, f)
    assert "ILIKE" in result.raw_sql.upper()


def test_search_filter_ignore_case_property_is_bool() -> None:
    """ignore_case is normalized at construction and exposed as bool."""

    assert type(SearchFilter("name", "test", ignore_case=None).ignore_case) is bool


def test_order_by_filter_rejects_invalid_sort_order_at_construction() -> None:
    """Invalid sort order should fail before append_to_statement."""

    with pytest.raises(ValueError, match="sort_order"):
        OrderByFilter("name", "BAD")  # type: ignore[arg-type]


def test_not_in_collection_parameter_suffix_is_literal() -> None:
    """The not-in suffix should be the direct literal used in parameter names."""

    assert NotInCollectionFilter._parameter_suffix == "notin"


# --- Task 1.4: InCollectionFilter edge cases ---


def test_in_collection_filter_empty_collection_returns_false() -> None:
    """Empty collection should add WHERE FALSE."""
    sql_stmt = SQL("SELECT * FROM t")
    f: InCollectionFilter[str] = InCollectionFilter("status", [])
    result = apply_filter(sql_stmt, f)
    assert "FALSE" in result.raw_sql.upper()


def test_in_collection_filter_none_values_returns_unchanged() -> None:
    """None values should return statement unchanged."""
    sql_stmt = SQL("SELECT * FROM t")
    f: InCollectionFilter[str] = InCollectionFilter("status", None)
    result = apply_filter(sql_stmt, f)
    assert result.raw_sql == sql_stmt.raw_sql


# --- Task 1.4: NotInCollectionFilter edge cases ---


def test_not_in_collection_filter_empty_values_returns_unchanged() -> None:
    """Empty values should return statement unchanged."""
    sql_stmt = SQL("SELECT * FROM t")
    f: NotInCollectionFilter[str] = NotInCollectionFilter("status", [])
    result = apply_filter(sql_stmt, f)
    assert result.raw_sql == sql_stmt.raw_sql


def test_not_in_collection_filter_none_values_returns_unchanged() -> None:
    """None values should return statement unchanged."""
    sql_stmt = SQL("SELECT * FROM t")
    f: NotInCollectionFilter[str] = NotInCollectionFilter("status", None)
    result = apply_filter(sql_stmt, f)
    assert result.raw_sql == sql_stmt.raw_sql


# --- Task 1.5: Parameter conflict resolution and compound filters ---


def test_two_in_filters_same_column_no_collision() -> None:
    """Two InCollectionFilter instances on the same column should not collide."""
    sql_stmt = SQL("SELECT * FROM t")
    f1 = InCollectionFilter("status", ["a", "b"])
    f2 = InCollectionFilter("status", ["c", "d"])

    result = apply_filter(sql_stmt, f1)
    result = apply_filter(result, f2)

    params = result.parameters
    # First filter gets status_in_0, status_in_1
    assert params["status_in_0"] == "a"
    assert params["status_in_1"] == "b"
    # Second filter should get conflict-resolved names
    conflict_keys = [k for k in params if k.startswith("status_in_0_") or k.startswith("status_in_1_")]
    assert len(conflict_keys) == 2
    conflict_values = {params[k] for k in conflict_keys}
    assert conflict_values == {"c", "d"}


def test_multiple_filters_sequential_compound_where() -> None:
    """Multiple filters applied sequentially produce compound WHERE clauses."""
    sql_stmt = SQL("SELECT * FROM users")

    f1 = InCollectionFilter("status", ["active"])
    f2 = NotInCollectionFilter("role", ["admin"])
    f3 = SearchFilter("name", "john")

    result = apply_filter(sql_stmt, f1)
    result = apply_filter(result, f2)
    result = apply_filter(result, f3)

    sql_upper = result.raw_sql.upper()
    assert "WHERE" in sql_upper
    assert "STATUS IN" in sql_upper
    assert "NOT" in sql_upper
    assert "ROLE" in sql_upper
    assert "LIKE" in sql_upper

    params = result.parameters
    assert params["status_in_0"] == "active"
    assert params["role_notin_0"] == "admin"
    assert params["name_search"] == "%john%"


# --- Task 2.4-2.5: QueryBuilder.apply_filters and prepare_statement with filters ---


def test_query_builder_apply_filters_in_collection() -> None:
    """QueryBuilder.apply_filters applies InCollectionFilter correctly (issue #405)."""
    builder = Select("*").from_("users")
    f = InCollectionFilter("status", ["active", "pending"])

    result = builder.apply_filters(f)

    sql_upper = result.raw_sql.upper()
    assert "WHERE" in sql_upper
    assert "STATUS IN" in sql_upper
    assert result.parameters["status_in_0"] == "active"
    assert result.parameters["status_in_1"] == "pending"


def test_query_builder_apply_filters_multiple() -> None:
    """QueryBuilder.apply_filters handles multiple filters (issue #405)."""
    builder = Select("*").from_("users")
    f1 = InCollectionFilter("status", ["active"])
    f2 = SearchFilter("name", "john")
    f3 = LimitOffsetFilter(10, 0)

    result = builder.apply_filters(f1, f2, f3)

    sql_upper = result.raw_sql.upper()
    assert "STATUS IN" in sql_upper
    assert "LIKE" in sql_upper
    assert "LIMIT" in sql_upper
    assert result.parameters["status_in_0"] == "active"
    assert result.parameters["name_search"] == "%john%"
    assert result.parameters["limit"] == 10


def test_query_builder_apply_filters_not_in_collection() -> None:
    """QueryBuilder.apply_filters applies NotInCollectionFilter correctly (issue #405)."""
    builder = Select("*").from_("users")
    f = NotInCollectionFilter("status", ["deleted", "archived"])

    result = builder.apply_filters(f)

    sql_upper = result.raw_sql.upper()
    assert "WHERE" in sql_upper
    assert "NOT" in sql_upper
    assert "STATUS" in sql_upper
    assert result.parameters["status_notin_0"] == "deleted"
    assert result.parameters["status_notin_1"] == "archived"


def test_query_builder_apply_filters_empty() -> None:
    """QueryBuilder.apply_filters with no filters returns unmodified SQL."""
    builder = Select("*").from_("users")

    result = builder.apply_filters()

    assert "WHERE" not in result.raw_sql.upper()


def test_search_filter_with_qualified_name_uses_sanitized_parameters() -> None:
    """Test that SearchFilter with a dotted name uses sanitized parameter names."""
    filter_obj = SearchFilter("users.name", "john")

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "users_name_search" in named
    assert named["users_name_search"] == "%john%"


def test_search_filter_with_qualified_name_appends_to_statement_correctly() -> None:
    """Test that SearchFilter with a dotted name appends to statement with qualified column."""
    statement = SQL("SELECT * FROM users u JOIN profiles p ON u.id = p.user_id")
    filter_obj = SearchFilter("u.name", "john")

    result = apply_filter(statement, filter_obj)

    sql_upper = result.raw_sql.upper()
    assert "U.NAME LIKE" in sql_upper or '"U"."NAME" LIKE' in sql_upper or 'U."NAME" LIKE' in sql_upper
    assert "u_name_search" in result.named_parameters
    assert result.named_parameters["u_name_search"] == "%john%"


def test_in_collection_filter_with_qualified_name_uses_sanitized_parameters() -> None:
    """Test that InCollectionFilter with a dotted name uses sanitized parameter names."""
    values = ["active", "pending"]
    filter_obj = InCollectionFilter("u.status", values)

    positional, named = filter_obj.extract_parameters()

    assert positional == []
    assert "u_status_in_0" in named
    assert "u_status_in_1" in named


def test_order_by_filter_with_qualified_name_appends_to_statement_correctly() -> None:
    """Test that OrderByFilter with a dotted name appends to statement correctly."""
    statement = SQL("SELECT * FROM users u JOIN profiles p ON u.id = p.user_id")
    filter_obj = OrderByFilter("u.created_at", "desc")

    result = apply_filter(statement, filter_obj)

    sql_upper = result.raw_sql.upper()
    assert "ORDER BY U.CREATED_AT DESC" in sql_upper or 'ORDER BY "U"."CREATED_AT" DESC' in sql_upper


def test_order_by_filter_with_expression_appends_to_statement_correctly() -> None:
    """Test that OrderByFilter with a SQLGlot expression appends to statement correctly."""
    statement = SQL("SELECT id, lines, occurrences FROM stats")
    coalesce_expr = exp.Coalesce(
        this=exp.column("lines"), expressions=[exp.column("occurrences"), exp.Literal.number(0)]
    )
    filter_obj = OrderByFilter(field_name=coalesce_expr, sort_order="desc")

    result = apply_filter(statement, filter_obj)

    sql_upper = result.raw_sql.upper()
    assert "ORDER BY COALESCE(LINES, OCCURRENCES, 0) DESC" in sql_upper


def test_search_filter_with_expression_in_set_appends_to_statement_correctly() -> None:
    """Test that SearchFilter with a SQLGlot expression in a set appends to statement correctly."""
    statement = SQL("SELECT name, email FROM users")
    upper_name = exp.Upper(this=exp.column("name"))
    fields: set[str | exp.Expression] = {upper_name, "email"}
    filter_obj = SearchFilter(field_name=fields, value="john")

    result = apply_filter(statement, filter_obj)

    sql_upper = result.raw_sql.upper()
    assert "UPPER(NAME) LIKE" in sql_upper
    assert "EMAIL LIKE" in sql_upper
    assert "OR" in sql_upper


def test_search_filter_like_pattern() -> None:
    """Test that SearchFilter.like_pattern returns the correct pattern."""
    filter_obj = SearchFilter("name", "john")
    assert filter_obj.like_pattern == "%john%"

    filter_no_value = SearchFilter("name", None)
    assert filter_no_value.like_pattern is None


def test_query_builder_apply_filters_produces_valid_sql_for_execution() -> None:
    """QueryBuilder.apply_filters produces SQL that can be used with prepare_statement (issue #405).

    This verifies the end-to-end path: QueryBuilder -> apply_filters -> SQL with parameters.
    """
    builder = Select("id", "name", "status").from_("users")
    f1 = InCollectionFilter("status", ["active", "pending"])
    f2 = OrderByFilter("name", "asc")
    f3 = LimitOffsetFilter(10, 0)

    result = builder.apply_filters(f1, f2, f3)

    sql_upper = result.raw_sql.upper()
    assert "SELECT" in sql_upper
    assert "FROM USERS" in sql_upper.replace('"', "")
    assert "STATUS IN" in sql_upper
    assert "ORDER BY" in sql_upper
    assert "LIMIT" in sql_upper

    assert result.parameters["status_in_0"] == "active"
    assert result.parameters["status_in_1"] == "pending"
    assert result.parameters["limit"] == 10
    assert result.parameters["offset"] == 0


@dataclass
class User:
    id: int
    name: str


class _AsyncRawPaginateSession:
    @staticmethod
    def find_filter(filter_type: type[LimitOffsetFilter], parameters: tuple[Any, ...]) -> LimitOffsetFilter | None:
        for parameter in parameters:
            if isinstance(parameter, filter_type):
                return parameter
        return None

    async def select_with_total(
        self,
        statement: Any,
        *parameters: Any,
        schema_type: type[Any] | None = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> tuple[list[dict[str, Any]], int]:
        assert statement is not None
        assert parameters
        assert schema_type is None
        assert count_with_window is False
        assert kwargs == {}
        return ([{"id": 1, "name": "alice"}], 1)


class _SyncRawPaginateSession:
    @staticmethod
    def find_filter(filter_type: type[LimitOffsetFilter], parameters: tuple[Any, ...]) -> LimitOffsetFilter | None:
        for parameter in parameters:
            if isinstance(parameter, filter_type):
                return parameter
        return None

    def select_with_total(
        self,
        statement: Any,
        *parameters: Any,
        schema_type: type[Any] | None = None,
        count_with_window: bool = False,
        **kwargs: Any,
    ) -> tuple[list[dict[str, Any]], int]:
        assert statement is not None
        assert parameters
        assert schema_type is None
        assert count_with_window is False
        assert kwargs == {}
        return ([{"id": 1, "name": "alice"}], 1)


async def _assert_async_service_overloads(
    service: SQLSpecAsyncService[AsyncDriverAdapterBase], statement: "Statement | QueryBuilder"
) -> None:
    typed_page = await service.paginate(statement, schema_type=User)
    assert_type(typed_page, OffsetPagination[User] | CursorPagination[User])

    raw_page = await service.paginate(statement)
    assert_type(raw_page, OffsetPagination[dict[str, Any]] | CursorPagination[dict[str, Any]])

    explicit_raw_page = await service.paginate(statement, schema_type=None)
    assert_type(explicit_raw_page, OffsetPagination[dict[str, Any]] | CursorPagination[dict[str, Any]])

    typed_row = await service.get_one(statement, schema_type=User)
    assert_type(typed_row, User)

    raw_row = await service.get_one(statement)
    assert_type(raw_row, dict[str, Any])

    explicit_raw_row = await service.get_one(statement, schema_type=None)
    assert_type(explicit_raw_row, dict[str, Any])


def _assert_sync_service_overloads(
    service: SQLSpecSyncService[SyncDriverAdapterBase], statement: "Statement | QueryBuilder"
) -> None:
    typed_page = service.paginate(statement, schema_type=User)
    assert_type(typed_page, OffsetPagination[User] | CursorPagination[User])

    raw_page = service.paginate(statement)
    assert_type(raw_page, OffsetPagination[dict[str, Any]] | CursorPagination[dict[str, Any]])

    explicit_raw_page = service.paginate(statement, schema_type=None)
    assert_type(explicit_raw_page, OffsetPagination[dict[str, Any]] | CursorPagination[dict[str, Any]])

    typed_row = service.get_one(statement, schema_type=User)
    assert_type(typed_row, User)

    raw_row = service.get_one(statement)
    assert_type(raw_row, dict[str, Any])

    explicit_raw_row = service.get_one(statement, schema_type=None)
    assert_type(explicit_raw_row, dict[str, Any])


class UserService(SQLSpecAsyncService):
    pass


async def test_service_paginate_works() -> None:
    """Test that the base service paginate helper works correctly."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=True) as tmp:
        sqlspec = SQLSpec()
        config = AiosqliteConfig(connection_config={"database": tmp.name})
        try:
            sqlspec.add_config(config)

            async with sqlspec.provide_session(config) as session:
                await session.execute_script("""
                    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
                    INSERT INTO users (id, name) VALUES (1, 'alice');
                    INSERT INTO users (id, name) VALUES (2, 'bob');
                    INSERT INTO users (id, name) VALUES (3, 'charlie');
                """)
                await session.commit()

                service = UserService(session)

                # Query all
                query = sql_builder.select("*").from_("users")

                # Paginate first 2
                pagination_filter = LimitOffsetFilter(limit=2, offset=0)
                result = await service.paginate(query, pagination_filter, schema_type=User)

                assert len(result.items) == 2
                assert result.total == 3
                assert result.limit == 2
                assert result.offset == 0
                assert result.items[0].name == "alice"
                assert result.items[1].name == "bob"

                # Paginate next
                pagination_filter2 = LimitOffsetFilter(limit=2, offset=2)
                result2 = await service.paginate(query, pagination_filter2, schema_type=User)

                assert len(result2.items) == 1
                assert result2.total == 3
                assert result2.limit == 2
                assert result2.offset == 2
                assert result2.items[0].name == "charlie"
        finally:
            await config.close_pool()


async def test_service_paginate_handles_repeated_named_parameters() -> None:
    """Service pagination should execute repeated same-named bind count queries."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=True) as tmp:
        sqlspec = SQLSpec()
        config = AiosqliteConfig(connection_config={"database": tmp.name})
        try:
            sqlspec.add_config(config)

            async with sqlspec.provide_session(config) as session:
                await session.execute_script("""
                    CREATE TABLE users (
                        id INTEGER PRIMARY KEY,
                        name TEXT,
                        workspace TEXT,
                        fallback_workspace TEXT
                    );
                    INSERT INTO users (id, name, workspace, fallback_workspace) VALUES (1, 'alice', 'W', NULL);
                    INSERT INTO users (id, name, workspace, fallback_workspace) VALUES (2, 'bob', 'other', 'W');
                    INSERT INTO users (id, name, workspace, fallback_workspace) VALUES (3, 'charlie', 'other', 'other');
                """)
                await session.commit()

                service = UserService(session)

                result = await service.paginate(
                    """
                    SELECT id, name
                    FROM users
                    WHERE workspace = :wid OR fallback_workspace = :wid
                    ORDER BY id
                    """,
                    LimitOffsetFilter(limit=1, offset=0),
                    schema_type=User,
                    wid="W",
                )

                assert len(result.items) == 1
                assert result.total == 2
                assert result.limit == 1
                assert result.offset == 0
                assert result.items[0].name == "alice"
        finally:
            await config.close_pool()


async def test_service_paginate_returns_raw_rows_without_schema_type() -> None:
    service = SQLSpecAsyncService(cast(Any, _AsyncRawPaginateSession()))

    result = await service.paginate(sql_builder.select("*").from_("users"), LimitOffsetFilter(limit=1, offset=0))

    assert result.items == [{"id": 1, "name": "alice"}]
    assert result.limit == 1
    assert result.offset == 0
    assert result.total == 1


def test_sync_service_paginate_returns_raw_rows_without_schema_type() -> None:
    service = SQLSpecSyncService(cast(Any, _SyncRawPaginateSession()))

    result = service.paginate(sql_builder.select("*").from_("users"), LimitOffsetFilter(limit=1, offset=0))

    assert result.items == [{"id": 1, "name": "alice"}]
    assert result.limit == 1
    assert result.offset == 0
    assert result.total == 1


async def test_service_exists_works() -> None:
    """Test that the base service exists helper works correctly."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=True) as tmp:
        sqlspec = SQLSpec()
        config = AiosqliteConfig(connection_config={"database": tmp.name})
        try:
            sqlspec.add_config(config)

            async with sqlspec.provide_session(config) as session:
                await session.execute_script("""
                    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
                    INSERT INTO users (id, name) VALUES (1, 'alice');
                """)
                await session.commit()

                service = UserService(session)

                # Exists
                query = sql_builder.select("*").from_("users").where_eq("name", "alice")
                assert await service.exists(query) is True

                # Does not exist
                query2 = sql_builder.select("*").from_("users").where_eq("name", "bob")
                assert await service.exists(query2) is False
        finally:
            await config.close_pool()


async def test_service_get_one_returns_row_or_raises() -> None:
    """get_one returns the row when present and raises NotFoundError otherwise."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=True) as tmp:
        sqlspec = SQLSpec()
        config = AiosqliteConfig(connection_config={"database": tmp.name})
        try:
            sqlspec.add_config(config)

            async with sqlspec.provide_session(config) as session:
                await session.execute_script(
                    """
                    CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);
                    INSERT INTO users (id, name) VALUES (1, 'alice');
                    """
                )
                await session.commit()

                service = UserService(session)

                row = await service.get_one(
                    sql_builder.select("id", "name").from_("users").where_eq("name", "alice"), schema_type=User
                )
                assert isinstance(row, User)
                assert row.name == "alice"

                with pytest.raises(NotFoundError, match="missing user"):
                    await service.get_one(
                        sql_builder.select("id", "name").from_("users").where_eq("name", "ghost"),
                        schema_type=User,
                        error_message="missing user",
                    )
        finally:
            await config.close_pool()


async def test_service_begin_transaction_commits_and_rolls_back() -> None:
    """begin_transaction commits on success and rolls back on exception."""

    with tempfile.NamedTemporaryFile(suffix=".db", delete=True) as tmp:
        sqlspec = SQLSpec()
        config = AiosqliteConfig(connection_config={"database": tmp.name})
        try:
            sqlspec.add_config(config)

            async with sqlspec.provide_session(config) as session:
                await session.execute_script("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
                await session.commit()

                service = UserService(session)

                async with service.begin_transaction():
                    await session.execute(sql_builder.insert("users").columns("id", "name").values(1, "alice"))

                count_after_commit = await session.execute(sql_builder.select("COUNT(*) AS n").from_("users"))
                assert count_after_commit.one()["n"] == 1

                with pytest.raises(RuntimeError, match="boom"):
                    async with service.begin_transaction():
                        await session.execute(sql_builder.insert("users").columns("id", "name").values(2, "bob"))
                        raise RuntimeError("boom")

                count_after_rollback = await session.execute(sql_builder.select("COUNT(*) AS n").from_("users"))
                assert count_after_rollback.one()["n"] == 1
        finally:
            await config.close_pool()


def test_search_filter_raises_typeerror_on_invalid_field_name() -> None:
    """SearchFilter raises TypeError instead of silently dropping the WHERE."""
    sql_stmt = SQL("SELECT * FROM things")
    bad: Any = 123
    f = SearchFilter(field_name=bad, value="x")
    with pytest.raises(TypeError, match="field_name must be"):
        f.append_to_statement(sql_stmt)


def test_not_in_search_filter_raises_typeerror_on_invalid_field_name() -> None:
    """NotInSearchFilter raises TypeError instead of silently dropping the WHERE."""
    sql_stmt = SQL("SELECT * FROM things")
    bad: Any = 123
    f = NotInSearchFilter(field_name=bad, value="x")
    with pytest.raises(TypeError, match="field_name must be"):
        f.append_to_statement(sql_stmt)


def test_search_filter_accepts_expression_field_name() -> None:
    """SearchFilter applies a WHERE clause when given a SQLGlot expression."""
    sql_stmt = SQL("SELECT id, name FROM things")
    f = SearchFilter(field_name=exp.Lower(this=exp.column("name")), value="foo")
    result = f.append_to_statement(sql_stmt)
    assert "WHERE" in result.raw_sql.upper()
    assert "LOWER" in result.raw_sql.upper()
    assert any(v == "%foo%" for v in result.parameters.values())


def test_not_in_search_filter_accepts_expression_field_name() -> None:
    """NotInSearchFilter applies WHERE NOT LIKE when given a SQLGlot expression."""
    sql_stmt = SQL("SELECT id, name FROM things")
    f = NotInSearchFilter(field_name=exp.Lower(this=exp.column("name")), value="foo")
    result = f.append_to_statement(sql_stmt)
    sql_upper = result.raw_sql.upper()
    assert "WHERE" in sql_upper
    assert "NOT" in sql_upper and "LIKE" in sql_upper


def test_search_filter_escape_like_value() -> None:
    """escape_like_value escapes escape character, percent, and underscore."""

    assert SearchFilter.escape_like_value("plain") == "plain"
    assert SearchFilter.escape_like_value("50% off") == "50/% off"
    assert SearchFilter.escape_like_value("a_b") == "a/_b"
    assert SearchFilter.escape_like_value("a/b") == "a//b"
    assert SearchFilter.escape_like_value("/%_") == "///%/_"
    assert SearchFilter.escape_like_value("50% off\\a_b", escape_char="\\") == "50\\% off\\\\a\\_b"


def test_boolean_filter_uses_column_based_parameters() -> None:
    """Test that BooleanFilter uses column-based parameter names and builds AST."""
    sql_stmt = SQL("SELECT id, name FROM things")
    filter_obj = BooleanFilter("is_active", True)
    positional, named = filter_obj.extract_parameters()
    assert positional == []
    assert named == {"is_active_boolean": True}
    result = filter_obj.append_to_statement(sql_stmt)
    assert "WHERE" in result.raw_sql.upper()
    assert "is_active_boolean" in result.parameters
    assert result.parameters["is_active_boolean"] is True
    assert filter_obj.get_cache_key() == ("BooleanFilter", "is_active", True)
    assert filter_obj._reconstruction_args() == ("is_active", True)


def test_choices_filter_uses_column_based_parameters() -> None:
    """Test that ChoicesFilter uses column-based parameter names and builds AST."""
    sql_stmt = SQL("SELECT id, name FROM things")
    filter_obj = ChoicesFilter("status", ["active", "pending"])
    positional, named = filter_obj.extract_parameters()
    assert positional == []
    assert named == {"status_choices_0": "active", "status_choices_1": "pending"}
    result = filter_obj.append_to_statement(sql_stmt)
    assert "WHERE" in result.raw_sql.upper()
    assert "status_choices_0" in result.parameters
    assert result.parameters["status_choices_0"] == "active"
    assert result.parameters["status_choices_1"] == "pending"
    assert filter_obj.get_cache_key() == ("ChoicesFilter", "status", ("active", "pending"))
    assert filter_obj._reconstruction_args() == ("status", ["active", "pending"])


@pytest.mark.parametrize(
    ("statement_filter", "expected"),
    [
        (InCollectionFilter("v", [1]), [(1, "a"), (1, "a")]),
        (NullFilter("v"), [(None, "a"), (None, "a")]),
        (BooleanFilter("v", True), [(1, "a"), (1, "a")]),
        (SearchFilter("name", "a"), [(1, "a"), (None, "a"), (1, "a"), (None, "a")]),
        (LimitOffsetFilter(2, 1), [(2, "b"), (None, "a")]),
        (OrderByFilter("v"), [(None, "a"), (None, "a"), (1, "a"), (1, "a"), (2, "b"), (2, "b")]),
    ],
)
def test_filters_on_union_execute_whole_result(
    statement_filter: StatementFilter, expected: list[tuple[Any, ...]]
) -> None:
    import sqlite3

    statement = SQL(
        "SELECT v, name FROM t UNION ALL SELECT v, name FROM t", statement_config=StatementConfig(dialect="sqlite")
    )
    filtered = statement_filter.append_to_statement(statement)
    rendered, parameters = filtered.compile()
    with sqlite3.connect(":memory:") as connection:
        connection.execute("CREATE TABLE t (v INTEGER, name TEXT)")
        connection.executemany("INSERT INTO t VALUES (?, ?)", [(1, "a"), (2, "b"), (None, "a")])
        assert (
            connection.execute(
                rendered, tuple(value.value if isinstance(value, TypedParameter) else value for value in parameters)
            ).fetchall()
            == expected
        )


def test_filters_on_cte_union_keep_cte_and_outer_order() -> None:
    import sqlite3

    statement = SQL(
        "WITH x AS (SELECT 2 AS v UNION ALL SELECT 1 AS v) SELECT v FROM x UNION ALL SELECT v FROM x",
        statement_config=StatementConfig(dialect="sqlite"),
    )
    statement = OrderByFilter("v").append_to_statement(statement)
    statement = InCollectionFilter("v", [1, 2]).append_to_statement(statement)
    rendered, parameters = statement.compile()
    assert rendered.startswith("WITH x AS")
    assert "ORDER BY" in rendered.rsplit(") AS filtered", 1)[-1]
    with sqlite3.connect(":memory:") as connection:
        assert connection.execute(rendered, parameters or ()).fetchall() == [(1,), (1,), (2,), (2,)]


@pytest.mark.parametrize(
    ("filter_cls", "expected_sql"),
    [
        (AnyCollectionFilter, "SELECT id FROM t WHERE tags = ANY(ARRAY[?, ?])"),
        (NotAnyCollectionFilter, "SELECT id FROM t WHERE NOT tags = ANY(ARRAY[?, ?])"),
    ],
)
def test_any_collection_filters_render_valid_postgres_array_syntax(filter_cls: type[Any], expected_sql: str) -> None:
    stmt = filter_cls("tags", ["a", "b"]).append_to_statement(
        SQL("SELECT id FROM t", statement_config=StatementConfig(dialect="postgres"))
    )
    rendered, parameters = stmt.compile()
    assert rendered == expected_sql
    assert tuple(parameters) == ("a", "b")


@pytest.mark.parametrize(("filter_cls", "expected_ids"), [(AnyCollectionFilter, [1, 3]), (NotAnyCollectionFilter, [2])])
def test_any_collection_filters_execute_on_duckdb(filter_cls: type[Any], expected_ids: list[int]) -> None:
    stmt = filter_cls("tag", ["alpha", "gamma"]).append_to_statement(
        SQL("SELECT id FROM items ORDER BY id", statement_config=StatementConfig(dialect="duckdb"))
    )
    rendered, parameters = stmt.compile()
    with duckdb.connect(":memory:") as conn:
        conn.execute("CREATE TABLE items (id INTEGER, tag VARCHAR)")
        conn.executemany("INSERT INTO items VALUES (?, ?)", [(1, "alpha"), (2, "beta"), (3, "gamma")])
        rows = conn.execute(rendered, list(parameters)).fetchall()
    assert [row[0] for row in rows] == expected_ids


@pytest.mark.parametrize(
    ("raw", "escape_char", "expected"),
    [("plain", LIKE_ESCAPE_CHAR, "plain"), ("100%_a/b", LIKE_ESCAPE_CHAR, "100/%/_a//b"), ("50%_x!", "!", "50!%!_x!!")],
)
def test_search_filter_escape_like_value_cases(raw: str, escape_char: str, expected: str) -> None:
    assert SearchFilter.escape_like_value(raw, escape_char=escape_char) == expected


@pytest.mark.parametrize(
    ("filter_cls", "ignore_case", "escape_wildcards", "search_val", "expected_rows"),
    [
        (SearchFilter, False, False, "100%", ["100%", "1000"]),
        (SearchFilter, False, True, "100%", ["100%"]),
        (SearchFilter, True, True, "FOO_BAR", ["foo_bar"]),
        (SearchFilter, False, True, "a/b", ["a/b"]),
        (NotInSearchFilter, False, False, "100%", ["foo_bar", "fooxbar", "a/b"]),
        (NotInSearchFilter, False, True, "100%", ["1000", "foo_bar", "fooxbar", "a/b"]),
        (NotInSearchFilter, True, True, "FOO_BAR", ["100%", "1000", "fooxbar", "a/b"]),
    ],
)
def test_search_filter_wildcard_escaping_executes_against_sqlite(
    filter_cls: type[Any], ignore_case: bool, escape_wildcards: bool, search_val: str, expected_rows: list[str]
) -> None:
    stmt = filter_cls("v", search_val, ignore_case=ignore_case, escape_wildcards=escape_wildcards).append_to_statement(
        SQL("SELECT v FROM t", statement_config=StatementConfig(dialect="sqlite"))
    )
    rendered, parameters = stmt.compile()
    assert ("ESCAPE" in rendered) is escape_wildcards
    with sqlite3.connect(":memory:") as conn:
        conn.execute("CREATE TABLE t (v TEXT)")
        conn.executemany("INSERT INTO t VALUES (?)", [("100%",), ("1000",), ("foo_bar",), ("fooxbar",), ("a/b",)])
        rows = conn.execute(rendered, list(parameters)).fetchall()
    assert [row[0] for row in rows] == expected_rows


def test_search_filter_cache_key_distinguishes_escape_wildcards() -> None:
    f1 = SearchFilter("v", "100%", escape_wildcards=False)
    f2 = SearchFilter("v", "100%", escape_wildcards=True)
    assert f1.get_cache_key() != f2.get_cache_key()


def _make_cursor_filter_with_token() -> CursorFilter:
    seed = CursorFilter(keys=[("created_at", "desc"), ("id", "asc")], limit=15, secret="test-token-placeholder")
    token = seed.encode({"created_at": "2026-01-15", "id": 100}, backward=False)
    return CursorFilter(
        keys=[("created_at", "desc"), ("id", "asc")], limit=15, cursor=token, secret="test-token-placeholder"
    )


@pytest.mark.parametrize(
    ("filter_obj", "expected_named_count", "expected_compiled_count", "expected_sql_fragment"),
    [
        pytest.param(InCollectionFilter("id", list(range(100))), 100, 100, "IN (", id="in-collection-100"),
        pytest.param(
            BeforeAfterFilter("created_at", before=datetime(2026, 2, 1), after=datetime(2026, 1, 1)),
            2,
            2,
            "created_at <",
            id="before-after-both-bounds",
        ),
        pytest.param(LimitOffsetFilter(25, 50), 2, 2, "LIMIT", id="limit-offset"),
        pytest.param(_make_cursor_filter_with_token(), 3, 4, "ORDER BY", id="cursor-with-token"),
        pytest.param(SearchFilter("name", "alice"), 1, 1, "LIKE", id="search-single"),
        pytest.param(SearchFilter({"first_name", "last_name"}, "alice"), 1, 2, "LIKE", id="search-multi-field"),
        pytest.param(BooleanFilter("is_active", True), 1, 1, "is_active =", id="boolean"),
    ],
)
def test_filters_bind_expected_sql_and_parameters_single_pass(
    filter_obj: StatementFilter, expected_named_count: int, expected_compiled_count: int, expected_sql_fragment: str
) -> None:
    """Collection, range, pagination, cursor, search, and boolean filters produce exact SQL and bound params."""
    base = SQL("SELECT id, created_at, name, first_name, last_name, is_active FROM users")
    result = filter_obj.append_to_statement(base)
    assert len(result.named_parameters) == expected_named_count
    compiled_sql, compiled_params = result.compile()
    assert expected_sql_fragment.upper() in compiled_sql.upper()
    assert len(compiled_params) == expected_compiled_count
    if isinstance(filter_obj, InCollectionFilter):
        assert list(result.named_parameters.values()) == list(range(100))


@requires_interpreted
@pytest.mark.parametrize(
    "filter_obj",
    [
        pytest.param(InCollectionFilter("id", list(range(100))), id="in-collection-100"),
        pytest.param(
            BeforeAfterFilter("created_at", before=datetime(2026, 2, 1), after=datetime(2026, 1, 1)),
            id="before-after-both-bounds",
        ),
        pytest.param(LimitOffsetFilter(25, 50), id="limit-offset"),
        pytest.param(_make_cursor_filter_with_token(), id="cursor-with-token"),
        pytest.param(SearchFilter("name", "alice"), id="search-single"),
        pytest.param(SearchFilter({"first_name", "last_name"}, "alice"), id="search-multi-field"),
        pytest.param(BooleanFilter("is_active", True), id="boolean"),
        pytest.param(OrderByFilter("created_at", "desc"), id="order-by"),
    ],
)
def test_filters_allocate_single_sql_copy(filter_obj: StatementFilter) -> None:
    """Each filter applies expression and parameters in exactly one SQL._copy_base call."""
    base = SQL("SELECT id, created_at, name, first_name, last_name, is_active FROM users")
    with patch.object(SQL, "_copy_base", autospec=True, side_effect=SQL._copy_base) as copy_spy:
        result = filter_obj.append_to_statement(base)
    assert result is not base
    assert copy_spy.call_count == 1


def test_filter_conflict_resolution_uses_deterministic_suffix_and_batched_chain_matches_sequential() -> None:
    """Conflict suffixes increment deterministically and batched _apply_filters matches sequential apply_filter."""
    base = SQL("SELECT id, name, status, created_at FROM users WHERE name = :name_search", {"name_search": "existing"})
    filters = [
        SearchFilter("name", "alice"),
        InCollectionFilter("status", ["active", "pending"]),
        BeforeAfterFilter("created_at", before=datetime(2026, 2, 1), after=datetime(2026, 1, 1)),
        OrderByFilter("created_at", "desc"),
        LimitOffsetFilter(25, 50),
    ]

    batched = base._apply_filters(filters)
    conflict_keys = [key for key in batched.named_parameters if key.startswith("name_search_") and key != "name_search"]
    assert conflict_keys == ["name_search_1"]
    assert batched.named_parameters["name_search"] == "existing"
    assert batched.named_parameters["name_search_1"] == "%alice%"

    plain_base = SQL("SELECT id, name, status, created_at FROM users")
    sequential = plain_base
    for filter_obj in filters:
        sequential = apply_filter(sequential, filter_obj)
    plain_batched = plain_base._apply_filters(filters)
    assert plain_batched.compile() == sequential.compile()
    assert plain_batched.raw_sql == sequential.raw_sql
    assert plain_batched.named_parameters == sequential.named_parameters


def test_public_query_builder_and_sqlite_driver_five_filter_chain_clones_once() -> None:
    """QueryBuilder.apply_filters and SqliteDriver prepare_statement clone the AST at most once without mutating base state."""
    from sqlspec.core._pipeline import reset_statement_pipeline_cache
    from sqlspec.core.cache import clear_all_caches

    clear_all_caches()
    reset_statement_pipeline_cache()

    filters: list[StatementFilter] = [
        SearchFilter("name", "alice"),
        InCollectionFilter("status", ["active", "pending"]),
        BeforeAfterFilter("created_at", before=datetime(2026, 2, 1), after=datetime(2026, 1, 1)),
        OrderByFilter("created_at", "desc"),
        LimitOffsetFilter(25, 0),
    ]

    connection = sqlite3.connect(":memory:")
    try:
        driver = SqliteDriver(connection)
        driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, status TEXT, created_at TEXT)")
        driver.execute(
            "INSERT INTO users (id, name, status, created_at) VALUES (?, ?, ?, ?)",
            (1, "alice smith", "active", "2026-01-15 12:00:00"),
        )
        driver.execute(
            "INSERT INTO users (id, name, status, created_at) VALUES (?, ?, ?, ?)",
            (2, "bob jones", "active", "2026-01-15 12:00:00"),
        )

        builder = sql_builder.select("id", "name", "status", "created_at").from_("users")
        warm_base_stmt = builder.to_statement(driver.statement_config)
        base_builder_sql = builder.build().sql
        base_stmt_expr = warm_base_stmt._get_shared_expression()
        assert base_stmt_expr is not None
        base_stmt_expr_sql = base_stmt_expr.sql()

        expected_stmt = warm_base_stmt
        for filter_obj in filters:
            expected_stmt = apply_filter(expected_stmt, filter_obj)
        expected_compiled = expected_stmt.compile()

        original_copy = exp.Expression.copy
        copy_calls = 0

        def counting_copy(self: "exp.Expression") -> "exp.Expression":
            nonlocal copy_calls
            copy_calls += 1
            return original_copy(self)

        with patch.object(exp.Expression, "copy", counting_copy):
            builder_filtered = builder.apply_filters(*filters, config=driver.statement_config)
        assert copy_calls <= 1
        assert builder_filtered.compile() == expected_compiled
        assert builder.build().sql == base_builder_sql
        assert base_stmt_expr.sql() == base_stmt_expr_sql

        copy_calls = 0
        with patch.object(exp.Expression, "copy", counting_copy):
            driver_builder_filtered = driver.prepare_statement(builder, tuple(filters))
        assert copy_calls <= 1
        assert driver_builder_filtered.compile() == expected_compiled
        assert builder.build().sql == base_builder_sql
        assert base_stmt_expr.sql() == base_stmt_expr_sql

        base_sql_text = "SELECT id, name, status, created_at FROM users"
        expected_text_stmt = SQL(base_sql_text, statement_config=driver.statement_config)
        for filter_obj in filters:
            expected_text_stmt = apply_filter(expected_text_stmt, filter_obj)
        expected_text_compiled = expected_text_stmt.compile()

        copy_calls = 0
        with patch.object(exp.Expression, "copy", counting_copy):
            driver_sql_filtered = driver.prepare_statement(base_sql_text, tuple(filters))
        assert copy_calls <= 1
        assert driver_sql_filtered.compile() == expected_text_compiled

        rows = driver.select(builder, *filters)
        assert len(rows) == 1
        assert rows[0]["id"] == 1
        assert rows[0]["name"] == "alice smith"
        assert builder.build().sql == base_builder_sql
    finally:
        connection.close()


def test_empty_set_search_filter_does_not_misalign_warm_cached_filters() -> None:
    """Empty-set SearchFilter returns no parameter so later SearchFilter binds its own value."""
    config = StatementConfig(dialect="sqlite")
    base = SQL("SELECT id FROM users", statement_config=config)
    filters: list[StatementFilter] = [SearchFilter(set(), "abc"), SearchFilter({"name"}, "foo")]

    cold = base._apply_filters(filters)
    warm = base._apply_filters(filters)

    cold_sql, cold_params = cold.compile()
    warm_sql, warm_params = warm.compile()
    assert cold_sql == warm_sql
    assert cold_params == ("%foo%",)
    assert warm_params == ("%foo%",)


def _make_filter_contract_config(backend: str) -> Any:
    if backend == "sqlite":
        from sqlspec.adapters.sqlite import SqliteConfig

        return SqliteConfig(connection_config={"database": ":memory:"})
    pytest.importorskip("duckdb")
    from sqlspec.adapters.duckdb import DuckDBConfig

    return DuckDBConfig(connection_config={"database": ":memory:"})


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("limit_first", [False, True], ids=["where-then-limit", "limit-then-where"])
def test_union_limit_offset_and_where_filter_ordering_live(backend: str, limit_first: bool) -> None:
    """LimitOffsetFilter and WHERE filters apply in logical WHERE-before-LIMIT order on UNION queries."""
    config = _make_filter_contract_config(backend)
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE u_left (id INTEGER, grp TEXT, name TEXT)")
            session.execute("CREATE TABLE u_right (id INTEGER, grp TEXT, name TEXT)")
            session.execute_many(
                "INSERT INTO u_left VALUES (?, ?, ?)", [(1, "keep", "a"), (2, "drop", "b"), (3, "keep", "c")]
            )
            session.execute_many(
                "INSERT INTO u_right VALUES (?, ?, ?)", [(4, "keep", "d"), (5, "drop", "e"), (6, "keep", "f")]
            )
            union_sql = "SELECT id, grp, name FROM u_left UNION ALL SELECT id, grp, name FROM u_right"
            where_filter = InCollectionFilter("grp", ["keep"])
            order_filter = OrderByFilter("id", "asc")
            page_filter = LimitOffsetFilter(2, 1)
            filters: tuple[StatementFilter, ...] = (
                (page_filter, order_filter, where_filter) if limit_first else (where_filter, order_filter, page_filter)
            )
            rows = session.select(union_sql, *filters)
            assert rows == [{"id": 3, "grp": "keep", "name": "c"}, {"id": 4, "grp": "keep", "name": "d"}]
    finally:
        config.close_pool()


@pytest.mark.parametrize(
    ("backend", "sql", "expected_total", "expected_page_len"),
    [
        pytest.param(
            "sqlite",
            "SELECT id, grp FROM tot_items WHERE grp = 'a' UNION ALL SELECT id, grp FROM tot_items WHERE grp = 'b' ORDER BY id",
            4,
            2,
            id="sqlite-union",
        ),
        pytest.param("sqlite", "SELECT DISTINCT grp FROM tot_items ORDER BY grp", 3, 2, id="sqlite-distinct"),
        pytest.param(
            "duckdb",
            "SELECT id, grp FROM tot_items WHERE grp = 'a' UNION ALL SELECT id, grp FROM tot_items WHERE grp = 'b' ORDER BY id",
            4,
            2,
            id="duckdb-union",
        ),
        pytest.param("duckdb", "SELECT DISTINCT grp FROM tot_items ORDER BY grp", 3, 2, id="duckdb-distinct"),
        pytest.param(
            "duckdb",
            "SELECT id, grp FROM tot_items QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) = 1 ORDER BY id",
            3,
            2,
            id="duckdb-qualify",
        ),
    ],
)
def test_select_with_total_window_count_live(
    backend: str, sql: str, expected_total: int, expected_page_len: int
) -> None:
    """select_with_total(count_with_window=True) returns exact totals across UNION, DISTINCT, and QUALIFY."""
    config = _make_filter_contract_config(backend)
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE tot_items (id INTEGER, grp TEXT)")
            session.execute_many(
                "INSERT INTO tot_items VALUES (?, ?)", [(1, "a"), (2, "a"), (3, "b"), (4, "b"), (5, "c")]
            )
            rows, total = session.select_with_total(sql, LimitOffsetFilter(2, 0), count_with_window=True)
            assert total == expected_total
            assert len(rows) == expected_page_len
    finally:
        config.close_pool()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_cursor_filter_over_window_query_live(backend: str) -> None:
    """CursorFilter paginates window-function queries deterministically without losing rows."""
    config = _make_filter_contract_config(backend)
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE win_items (id INTEGER PRIMARY KEY, grp TEXT, score INTEGER)")
            session.execute_many(
                "INSERT INTO win_items VALUES (?, ?, ?)",
                [(1, "a", 10), (2, "a", 20), (3, "b", 15), (4, "b", 25), (5, "b", 30)],
            )
            window_sql = (
                "SELECT id, grp, score, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC) AS rn FROM win_items"
            )
            first_filter = CursorFilter(keys=[("id", "asc")], limit=2)
            first_rows = session.select(window_sql, first_filter)
            page_1 = first_filter.build_page(first_rows)
            assert [row["id"] for row in page_1.items] == [1, 2]
            assert page_1.has_next is True
            assert page_1.next_cursor is not None

            second_filter = CursorFilter(keys=[("id", "asc")], limit=2, cursor=page_1.next_cursor)
            second_rows = session.select(window_sql, second_filter)
            page_2 = second_filter.build_page(second_rows)
            assert [row["id"] for row in page_2.items] == [3, 4]
            assert page_2.has_next is True
            assert page_2.next_cursor is not None

            third_filter = CursorFilter(keys=[("id", "asc")], limit=2, cursor=page_2.next_cursor)
            third_rows = session.select(window_sql, third_filter)
            page_3 = third_filter.build_page(third_rows)
            assert [row["id"] for row in page_3.items] == [5]
            assert page_3.has_next is False
    finally:
        config.close_pool()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("param_mode", ["kwargs", "dict"])
def test_query_builder_bound_values_with_extra_named_params_live(backend: str, param_mode: str) -> None:
    """QueryBuilder preserves its bound values when combined with extra kwargs or dict parameters."""
    config = _make_filter_contract_config(backend)
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE qb_items (id INTEGER PRIMARY KEY, cat TEXT, active INTEGER)")
            session.execute_many(
                "INSERT INTO qb_items VALUES (?, ?, ?)",
                [(1, "alpha", 1), (2, "alpha", 0), (3, "beta", 1), (4, "beta", 1)],
            )
            builder = (
                sql_builder
                .select("id", "cat")
                .from_("qb_items")
                .where_eq("active", 1)
                .where("cat = :cat")
                .order_by("id")
            )
            if param_mode == "kwargs":
                rows_a = session.select(builder, cat="alpha")
                rows_b = session.select(builder, cat="beta")
            else:
                rows_a = session.select(builder, {"cat": "alpha"})
                rows_b = session.select(builder, {"cat": "beta"})
            assert rows_a == [{"id": 1, "cat": "alpha"}]
            assert rows_b == [{"id": 3, "cat": "beta"}, {"id": 4, "cat": "beta"}]
    finally:
        config.close_pool()
