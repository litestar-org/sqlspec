# pyright: reportPrivateImportUsage = false, reportPrivateUsage = false
"""Tests for sqlspec.utils.statement_hashing module.

Tests for SQL statement and expression hashing utilities used for cache key generation.
Covers all hashing functions with edge cases, performance considerations, and circular reference handling.
"""

import hashlib
import math
import threading
from typing import Any
from unittest.mock import Mock

import pytest
from sqlglot import exp, parse_one

import sqlspec.core.hashing as hashing_module
from sqlspec.core import (
    SQL,
    ParameterStyle,
    ParameterStyleConfig,
    StatementConfig,
    StatementFilter,
    TypedParameter,
    hash_expression,
    hash_expression_node,
    hash_filters,
    hash_optimized_expression,
    hash_parameters,
    hash_sql_statement,
)
from sqlspec.core._ordering import ordered
from sqlspec.core.hashing import (
    _build_fingerprint_bytes_writer,
    _build_fingerprint_chunks,
    _expression_cache_fingerprint,
    _hash_value,
)
from tests.conftest import requires_interpreted_sqlglot, requires_patchable_internals


def test_hash_expression_none() -> None:
    """Test hash_expression handles None input."""
    result = hash_expression(None)
    assert result == hash(None)


def test_hash_expression_basic() -> None:
    """Test hash_expression with basic SQL expression."""
    expr = parse_one("SELECT 1")
    result = hash_expression(expr)
    assert isinstance(result, int)

    expr2 = parse_one("SELECT 1")
    result2 = hash_expression(expr2)
    assert result == result2


def test_hash_expression_different_expressions() -> None:
    """Test hash_expression produces different hashes for different expressions."""
    expr1 = parse_one("SELECT 1")
    expr2 = parse_one("SELECT 2")

    hash1 = hash_expression(expr1)
    hash2 = hash_expression(expr2)

    assert hash1 != hash2


def test_hash_expression_complex_sql() -> None:
    """Test hash_expression with complex SQL statements."""
    expr = parse_one("SELECT u.id, u.name FROM users u WHERE u.age > 18 AND u.status = 'active' ORDER BY u.name")
    result = hash_expression(expr)
    assert isinstance(result, int)

    expr2 = parse_one("SELECT u.id, u.name FROM users u WHERE u.age > 18 AND u.status = 'active' ORDER BY u.name")
    result2 = hash_expression(expr2)
    assert result == result2


def test_hash_expression_circular_reference() -> None:
    """Test hash_expression handles circular references correctly."""

    expr = Mock(spec=exp.Expression)
    expr.args = {"child": expr}
    type(expr).__name__ = "MockExpression"

    result = hash_expression(expr)
    assert isinstance(result, int)


def test_hash_expression_nested_structure() -> None:
    """Test hash_expression with deeply nested expressions."""
    expr = parse_one("SELECT (SELECT COUNT(*) FROM orders WHERE user_id = users.id) FROM users")
    result = hash_expression(expr)
    assert isinstance(result, int)


def test_hash_value_expression() -> None:
    """Test _hash_value with Expression objects."""
    expr = parse_one("SELECT 1")
    seen: set[int] = set()
    result = _hash_value(expr, seen)
    assert isinstance(result, int)


def test_hash_value_list() -> None:
    """Test _hash_value with list values."""
    test_list = [1, "test", True]
    seen: set[int] = set()
    result = _hash_value(test_list, seen)
    assert isinstance(result, int)

    result2 = _hash_value(test_list, seen)
    assert result == result2


def test_hash_value_dict() -> None:
    """Test _hash_value with dictionary values."""
    test_dict = {"key1": "value1", "key2": 42}
    seen: set[int] = set()
    result = _hash_value(test_dict, seen)
    assert isinstance(result, int)


def test_hash_value_tuple() -> None:
    """Test _hash_value with tuple values."""
    test_tuple = (1, "test", True)
    seen: set[int] = set()
    result = _hash_value(test_tuple, seen)
    assert isinstance(result, int)


def test_hash_value_primitives() -> None:
    """Test _hash_value with primitive values."""
    seen: set[int] = set()

    assert isinstance(_hash_value("string", seen), int)
    assert isinstance(_hash_value(42, seen), int)
    assert isinstance(_hash_value(True, seen), int)
    assert isinstance(_hash_value(None, seen), int)
    assert isinstance(_hash_value(math.pi, seen), int)


def test_hash_value_nested_structures() -> None:
    """Test _hash_value with nested data structures."""
    nested = {"list": [1, 2, {"inner": "value"}], "tuple": (1, 2, 3)}
    seen: set[int] = set()
    result = _hash_value(nested, seen)
    assert isinstance(result, int)


def test_hash_parameters_no_parameters() -> None:
    """Test hash_parameters with no parameters."""
    result = hash_parameters()
    assert result == 0


def test_hash_parameters_positional_only() -> None:
    """Test hash_parameters with only positional parameters."""
    params = ["value1", 42, True]
    result = hash_parameters(positional_parameters=params)
    assert isinstance(result, int)


def test_hash_parameters_named_only() -> None:
    """Test hash_parameters with only named parameters."""
    params = {"key1": "value1", "key2": 42}
    result = hash_parameters(named_parameters=params)
    assert isinstance(result, int)


def test_hash_parameters_named_unhashable_values_do_not_raise() -> None:
    """Named parameters with unhashable values (set/bytearray) must hash to a stable key, not raise TypeError."""
    result = hash_parameters(named_parameters={"a": {1, 2, 3}, "b": bytearray(b"xyz")})
    assert isinstance(result, int)
    assert result == hash_parameters(named_parameters={"a": {1, 2, 3}, "b": bytearray(b"xyz")})


def test_hash_parameters_mixed() -> None:
    """Test hash_parameters with both positional and named parameters."""
    pos_params = ["value1", 42]
    named_params = {"key1": "value1", "key2": 42}

    result = hash_parameters(positional_parameters=pos_params, named_parameters=named_params)
    assert isinstance(result, int)


def test_hash_parameters_with_typed_parameters() -> None:
    """Test hash_parameters with TypedParameter objects."""

    typed_param = TypedParameter("test_value", str, "test_semantic")
    params = [typed_param, "regular_param"]

    result = hash_parameters(positional_parameters=params)
    assert isinstance(result, int)


def test_hash_parameters_named_typed_parameters_use_direct_isinstance() -> None:
    """Named TypedParameter hashing should avoid the generic type guard helper."""
    typed_param = TypedParameter([1, 2, 3], list, "items")

    assert hash_parameters(named_parameters={"items": typed_param}) == hash_parameters(
        named_parameters={"items": typed_param}
    )


def test_hash_parameters_unhashable_types() -> None:
    """Test hash_parameters handles unhashable types correctly."""
    params = [{"unhashable": "dict"}, ["unhashable", "list"]]
    result = hash_parameters(positional_parameters=params)
    assert isinstance(result, int)


def test_hash_parameters_with_original_parameters() -> None:
    """Test hash_parameters with original parameters for execute_many."""
    original_params = [("value1", 1), ("value2", 2)]
    result = hash_parameters(original_parameters=original_params)
    assert isinstance(result, int)


def test_hash_parameters_large_parameter_sets() -> None:
    """Test hash_parameters handles large parameter sets efficiently."""
    large_original = [(f"value{i}", i) for i in range(1000)]
    result = hash_parameters(original_parameters=large_original)
    assert isinstance(result, int)


def test_hash_filters_no_filters() -> None:
    """Test hash_filters with no filters."""
    result = hash_filters()
    assert result == 0

    result = hash_filters([])
    assert result == 0


def test_hash_filters_with_filters() -> None:
    """Test hash_filters with test filter objects."""

    class StubFilter1(StatementFilter):
        def __init__(self) -> None:
            self.attr1 = "value1"
            self.attr2 = 42

        def apply(self, query: str) -> str:
            return query

        def append_to_statement(self, statement: "SQL") -> "SQL":
            return statement

        def get_cache_key(self) -> tuple[Any, ...]:
            return ("test_filter1",)

    class StubFilter2(StatementFilter):
        def __init__(self) -> None:
            self.attr3 = "value3"

        def apply(self, query: str) -> str:
            return query

        def append_to_statement(self, statement: "SQL") -> "SQL":
            return statement

        def get_cache_key(self) -> tuple[Any, ...]:
            return ("test_filter2",)

    filters = [StubFilter1(), StubFilter2()]
    result = hash_filters(filters)
    assert isinstance(result, int)


def test_hash_filters_no_dict_attribute() -> None:
    """Test hash_filters with filters that don't have __dict__."""

    class SimpleFilter(StatementFilter):
        __slots__ = ()

        def apply(self, query: str) -> str:
            return query

        def append_to_statement(self, statement: "SQL") -> "SQL":
            return statement

        def get_cache_key(self) -> tuple[Any, ...]:
            return ("simple_filter",)

    filters = [SimpleFilter()]
    result = hash_filters(filters)
    assert isinstance(result, int)


def test_hash_filters_unhashable_attributes() -> None:
    """Test hash_filters with filters having unhashable attributes."""

    class FilterWithUnhashable(StatementFilter):
        def __init__(self) -> None:
            self.list_attr = [1, 2, 3]
            self.dict_attr = {"key": "value"}

        def apply(self, query: str) -> str:
            return query

        def append_to_statement(self, statement: "SQL") -> "SQL":
            return statement

        def get_cache_key(self) -> tuple[Any, ...]:
            return ("filter_unhashable",)

    filters = [FilterWithUnhashable()]
    result = hash_filters(filters)  # type: ignore[arg-type]
    assert isinstance(result, int)


def test_hash_sql_statement_basic() -> None:
    """Test hash_sql_statement with basic SQL statement."""

    statement = SQL("SELECT 1")

    result = hash_sql_statement(statement)
    assert isinstance(result, str)
    assert result.startswith("sql:")


def test_hash_sql_statement_with_parameters() -> None:
    """Test hash_sql_statement with parameters."""
    statement = SQL("SELECT * FROM users WHERE id = ?", 123)

    result = hash_sql_statement(statement)
    assert isinstance(result, str)
    assert result.startswith("sql:")


def test_hash_sql_statement_raw_sql_fallback() -> None:
    """Test hash_sql_statement falls back to raw SQL when expression not available."""
    statement = SQL("SELECT 1")

    with pytest.MonkeyPatch().context() as m:
        m.setattr("sqlspec.utils.type_guards.is_expression", lambda x: False)
        result = hash_sql_statement(statement)
        assert isinstance(result, str)
        assert result.startswith("sql:")


def test_hash_expression_node_with_children() -> None:
    """Test hash_expression_node including children."""
    node = parse_one("SELECT id FROM users WHERE active = true")
    result = hash_expression_node(node, include_children=True)
    assert isinstance(result, str)
    assert result.startswith("expr:")


def test_hash_expression_node_shallow() -> None:
    """Test hash_expression_node with shallow hashing."""
    node = parse_one("SELECT id FROM users WHERE active = true")
    result = hash_expression_node(node, include_children=False)
    assert isinstance(result, str)
    assert result.startswith("expr:")


def test_hash_expression_node_with_dialect() -> None:
    """Test hash_expression_node with dialect specification."""
    node = parse_one("SELECT id FROM users")
    result = hash_expression_node(node, dialect="postgres")
    assert isinstance(result, str)
    assert ":postgres:" in result


def test_hash_expression_node_different_modes() -> None:
    """Test hash_expression_node produces different hashes for different modes."""
    node = parse_one("SELECT id FROM users WHERE active = true")

    hash_with_children = hash_expression_node(node, include_children=True)
    hash_shallow = hash_expression_node(node, include_children=False)

    assert hash_with_children != hash_shallow


def test_hash_optimized_expression_basic() -> None:
    """Test hash_optimized_expression with basic parameters."""
    expr = parse_one("SELECT * FROM users")
    result = hash_optimized_expression(expr, "postgres")
    assert isinstance(result, str)
    assert result.startswith("opt:")


def test_hash_optimized_expression_with_schema() -> None:
    """Test hash_optimized_expression with schema information."""
    expr = parse_one("SELECT * FROM users")
    schema = {"users": {"id": "int", "name": "string", "email": "string"}}

    result = hash_optimized_expression(expr, "postgres", schema=schema)
    assert isinstance(result, str)
    assert result.startswith("opt:")


def test_hash_optimized_expression_distinguishes_same_sized_schema_columns() -> None:
    """Optimizer identity includes column names and types, not only counts."""
    expr = parse_one("SELECT value FROM items")
    integer_schema = {"items": {"value": "INT", "label": "TEXT"}}
    text_schema = {"items": {"value": "TEXT", "description": "TEXT"}}

    assert hash_optimized_expression(expr, "postgres", schema=integer_schema) != hash_optimized_expression(
        expr, "postgres", schema=text_schema
    )


def test_hash_optimized_expression_with_optimizer_settings() -> None:
    """Test hash_optimized_expression with optimizer settings."""
    expr = parse_one("SELECT * FROM users")
    optimizer_settings = {"eliminate_subqueries": True, "pushdown_predicates": True}

    result = hash_optimized_expression(expr, "postgres", optimizer_settings=optimizer_settings)
    assert isinstance(result, str)
    assert result.startswith("opt:")


def test_hash_optimized_expression_complete() -> None:
    """Test hash_optimized_expression with all parameters."""
    expr = parse_one("SELECT u.* FROM users u JOIN orders o ON u.id = o.user_id")
    schema = {"users": {"id": "int", "name": "string"}, "orders": {"id": "int", "user_id": "int", "total": "decimal"}}
    optimizer_settings = {"eliminate_joins": False, "pushdown_predicates": True}

    result = hash_optimized_expression(expr, "postgres", schema=schema, optimizer_settings=optimizer_settings)
    assert isinstance(result, str)
    assert result.startswith("opt:")


def test_hash_optimized_expression_consistency() -> None:
    """Test hash_optimized_expression produces consistent results."""
    expr = parse_one("SELECT * FROM users")
    dialect = "postgres"
    schema = {"users": {"id": "int"}}
    settings = {"optimize": True}

    hash1 = hash_optimized_expression(expr, dialect, schema, settings)
    hash2 = hash_optimized_expression(expr, dialect, schema, settings)
    assert hash1 == hash2


def test_hash_optimized_expression_matches_equal_trees_built_separately() -> None:
    """Two separately parsed copies of one statement share a key."""
    first = parse_one("SELECT id, name FROM users WHERE active = TRUE ORDER BY id")
    second = parse_one("SELECT id, name FROM users WHERE active = TRUE ORDER BY id")

    assert hash_optimized_expression(first, None) == hash_optimized_expression(second, None)


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("SELECT id FROM users", "SELECT id FROM accounts"),
        ("SELECT id FROM users WHERE a = 1", "SELECT id FROM users WHERE a = '1'"),
        ("SELECT id FROM users /* primary */", "SELECT id FROM users /* replica */"),
        ("SELECT id FROM job FOR UPDATE NOWAIT", "SELECT id FROM job FOR UPDATE SKIP LOCKED"),
        ("SELECT id FROM job FOR UPDATE", "SELECT id FROM job FOR SHARE"),
        ('SELECT "Id" FROM users', "SELECT Id FROM users"),
        ("SELECT a FROM t WHERE x = 1 AND y = 2", "SELECT a FROM t WHERE (x = 1 AND y = 2)"),
        (
            "SELECT x FROM (SELECT x + 1 AS x FROM (SELECT 1 AS x)) WHERE x = 1",
            "SELECT x FROM (SELECT x + 1 AS x FROM (SELECT 1 AS x) WHERE x = 1)",
        ),
    ],
    ids=["table", "literal-type", "comment", "lock-wait", "lock-mode", "quoting", "parentheses", "subquery-scope"],
)
def test_hash_optimized_expression_separates_statements_that_render_differently(left: str, right: str) -> None:
    """Statements that differ in any rendered detail get different optimizer cache keys."""
    assert hash_optimized_expression(parse_one(left), None) != hash_optimized_expression(parse_one(right), None)


def test_hash_optimized_expression_handles_nesting_beyond_the_recursion_limit() -> None:
    """Key generation walks the tree iteratively, so nesting depth does not raise ``RecursionError``."""
    condition: exp.Expr = exp.column("c0").eq(0)
    for index in range(1, 3000):
        condition = exp.And(this=exp.Paren(this=condition), expression=exp.column(f"c{index}").eq(index))
    deep = exp.select("*").from_("t").where(condition, copy=False)
    deeper = (
        exp
        .select("*")
        .from_("t")
        .where(exp.And(this=exp.Paren(this=condition), expression=exp.column("extra").eq(1)), copy=False)
    )

    assert hash_optimized_expression(deep, None) != hash_optimized_expression(deeper, None)


def test_hash_optimized_expression_different_contexts() -> None:
    """Test hash_optimized_expression produces different hashes for different contexts."""
    expr = parse_one("SELECT * FROM users")

    hash1 = hash_optimized_expression(expr, "postgres")
    hash2 = hash_optimized_expression(expr, "mysql")
    hash3 = hash_optimized_expression(expr, "postgres", schema={"users": {}})

    assert hash1 != hash2
    assert hash1 != hash3
    assert hash2 != hash3


def test_hash_optimized_expression_empty_schema() -> None:
    """Test hash_optimized_expression handles empty schema correctly."""
    expr = parse_one("SELECT 1")
    result = hash_optimized_expression(expr, "postgres", schema={})
    assert isinstance(result, str)
    assert result.startswith("opt:")


def test_hash_optimized_expression_invalid_schema_values() -> None:
    """Test hash_optimized_expression handles invalid schema values."""
    expr = parse_one("SELECT * FROM users")
    schema = {"users": "invalid_schema_value", "orders": None}

    result = hash_optimized_expression(expr, "postgres", schema=schema)
    assert isinstance(result, str)
    assert result.startswith("opt:")


def test_hash_consistency_across_calls() -> None:
    """Test that hash functions produce consistent results across multiple calls."""
    expr = parse_one("SELECT u.id, u.name FROM users u WHERE u.active = true")
    params = ["param1", 42, True]

    hash1 = hash_expression(expr)
    hash2 = hash_expression(expr)
    assert hash1 == hash2

    param_hash1 = hash_parameters(positional_parameters=params)
    param_hash2 = hash_parameters(positional_parameters=params)
    assert param_hash1 == param_hash2


def test_hash_functions_performance() -> None:
    """Test that hash functions handle reasonably complex inputs efficiently."""

    complex_sql = """
    SELECT
        u.id,
        u.name,
        COUNT(o.id) as order_count,
        SUM(o.total) as total_spent,
        AVG(o.total) as avg_order
    FROM users u
    LEFT JOIN orders o ON u.id = o.user_id
    WHERE u.active = true
      AND u.created_at > '2023-01-01'
      AND (o.status = 'completed' OR o.status = 'shipped')
    GROUP BY u.id, u.name
    HAVING COUNT(o.id) > 5
    ORDER BY total_spent DESC
    LIMIT 100
    """

    expr = parse_one(complex_sql)
    complex_params = [f"param_{i}" for i in range(100)]

    expr_hash = hash_expression(expr)
    param_hash = hash_parameters(positional_parameters=complex_params)

    assert isinstance(expr_hash, int)
    assert isinstance(param_hash, int)


def test_hash_with_special_sql_constructs() -> None:
    """Test hashing with various SQL constructs."""

    constructs = [
        "INSERT INTO users (name, email) VALUES ('John', 'john@example.com')",
        "UPDATE users SET active = false WHERE last_login < '2023-01-01'",
        "DELETE FROM users WHERE active = false",
        "CREATE TABLE temp_users AS SELECT * FROM users WHERE active = true",
        "WITH active_users AS (SELECT * FROM users WHERE active = true) SELECT * FROM active_users",
    ]

    hashes = []
    for sql in constructs:
        expr = parse_one(sql)
        hash_val = hash_expression(expr)
        hashes.append(hash_val)
        assert isinstance(hash_val, int)

    assert len(set(hashes)) == len(hashes)


def test_error_handling() -> None:
    """Test error handling in hash functions."""
    with pytest.raises((AttributeError, TypeError)):
        hash_sql_statement(object())  # type: ignore[arg-type]


def test_memory_efficiency() -> None:
    """Test that hash functions are memory efficient with large data sets."""

    large_params = [(f"name_{i}", f"email_{i}@example.com", i) for i in range(10000)]

    result = hash_parameters(original_parameters=large_params)
    assert isinstance(result, int)


@pytest.mark.parametrize("dialect", ["postgres", "mysql", "sqlite", "oracle", "bigquery"])
def test_hash_expression_node_dialects(dialect: str) -> None:
    """Test hash_expression_node with different SQL dialects."""
    node = parse_one("SELECT id FROM users WHERE active = 1")
    result = hash_expression_node(node, dialect=dialect)
    assert isinstance(result, str)
    assert f":{dialect}:" in result


def test_hash_parameters_edge_cases() -> None:
    """Test hash_parameters with various edge cases."""

    typed_param_with_list = TypedParameter([1, 2, 3], list, "list_param")
    typed_param_with_dict = TypedParameter({"key": "value"}, dict, "dict_param")

    result = hash_parameters(positional_parameters=[typed_param_with_list, typed_param_with_dict])
    assert isinstance(result, int)

    named_with_typed = {"complex": typed_param_with_dict}
    result = hash_parameters(named_parameters=named_with_typed)
    assert isinstance(result, int)


def test_hash_parameters_distinguishes_differences_after_third_element() -> None:
    batch1 = [(1, "a"), (2, "b"), (3, "c"), (4, "d")]
    batch2 = [(1, "a"), (2, "b"), (3, "c"), (4, "DIFFERENT")]
    assert hash_parameters(original_parameters=batch1) != hash_parameters(original_parameters=batch2)


def test_hash_sql_statement_includes_statement_config() -> None:
    cfg1 = StatementConfig(
        parameter_config=ParameterStyleConfig(default_parameter_style=ParameterStyle.QMARK), enable_parsing=True
    )
    cfg2 = StatementConfig(
        parameter_config=ParameterStyleConfig(default_parameter_style=ParameterStyle.NUMERIC), enable_parsing=False
    )
    stmt1 = SQL("SELECT 1", statement_config=cfg1)
    stmt2 = SQL("SELECT 1", statement_config=cfg2)
    assert hash_sql_statement(stmt1) != hash_sql_statement(stmt2)


def test_hash_expression_is_deterministic_across_shared_child_nodes() -> None:
    """DAGs reusing the same child node object hash identically to non-aliased ASTs."""
    shared_col = exp.column("id")
    dag_expr = exp.select(shared_col).from_("users").where(exp.EQ(this=shared_col, expression=exp.Literal.number(1)))
    fresh_expr = (
        exp
        .select(exp.column("id"))
        .from_("users")
        .where(exp.EQ(this=exp.column("id"), expression=exp.Literal.number(1)))
    )

    assert hash_expression(dag_expr) == hash_expression(fresh_expr)


def test_expression_fingerprint_is_128_bit() -> None:
    """Optimized-expression keys are 128-bit digests."""
    key = hash_optimized_expression(exp.select("a").from_("t"), dialect="postgres")

    assert len(key.removeprefix("opt:")) == 32


@requires_patchable_internals
def test_expression_fingerprint_depends_on_sql_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """Statements with a colliding structural hash still receive different cache keys."""
    monkeypatch.setattr("sqlspec.core.hashing.hash_expression", lambda *_args, **_kwargs: "constant")

    first = hash_optimized_expression(parse_one("SELECT 1"), dialect="postgres")
    second = hash_optimized_expression(parse_one("SELECT 2"), dialect="postgres")

    assert first != second


class _CustomNonExpressionExpr(exp.Expr):
    def __init__(self, rendered: str) -> None:
        self._rendered = rendered

    def sql(self, *_args: Any, **_kwargs: Any) -> str:
        return self._rendered


def _build_parity_case(case: str) -> tuple[exp.Expr, tuple[str, ...], Any, Any, Any]:
    if case == "simple":
        return parse_one("SELECT 1"), (), None, None, None
    if case == "complex_ordered_comments":
        expr = parse_one(
            "SELECT /* hint */ u.id, u.name FROM users u WHERE u.active = TRUE "
            "ORDER BY u.a ASC NULLS FIRST, u.b DESC NULLS LAST"
        )
        return (
            expr,
            ("tenant_id", "user_id"),
            "postgres",
            {"users": {"id": "INT", "tags": ["a", "b"], "flags": {"read", "write"}}},
            {"enable_optimization": True, "max_depth": 4, "hints": (("USE_INDEX", "t"),)},
        )
    if case == "primitives_and_containers":
        expr = parse_one("SELECT a FROM t")
        expr.args["bool_true"] = True
        expr.args["bool_false"] = False
        expr.args["int_pos"] = 42
        expr.args["int_zero"] = 0
        expr.args["int_neg"] = -7
        expr.args["float_val"] = 3.5
        expr.args["long_str"] = "x" * 200
        expr.args["meta_dict"] = {"b": 2, "a": 1}
        expr.args["many_items"] = tuple(range(70))
        return expr, tuple(f"p{i}" for i in range(35)), "sqlite", {"t": {"a": "INT"}}, {"flag": True}
    if case == "cyclic_ast":
        expr = parse_one("SELECT 1")
        expr.args["self_ref"] = expr
        return expr, ("id",), "duckdb", None, {"opt": False}
    if case == "custom_non_expression_expr":
        custom = _CustomNonExpressionExpr("RAW_EXPR_1")
        expr = parse_one("SELECT 1")
        expr.args["first"] = custom
        expr.args["second"] = custom
        return expr, (), "mysql", None, None
    msg = f"Unknown parity case: {case}"
    raise ValueError(msg)


@pytest.mark.parametrize(
    "case",
    [
        "simple",
        "complex_ordered_comments",
        "primitives_and_containers",
        "cyclic_ast",
        pytest.param("custom_non_expression_expr", marks=requires_interpreted_sqlglot),
    ],
)
def test_expression_cache_fingerprint_bytes_writer_matches_chunks(case: str) -> None:
    """Single-pass BytesWriter and pure-Python list[bytes] paths emit identical payloads and digests."""
    expr, param_sig, dialect, schema, settings = _build_parity_case(case)

    chunks_payload = _build_fingerprint_chunks(expr, param_sig, dialect, schema, settings)
    expected = hashlib.blake2b(chunks_payload, digest_size=16).hexdigest()

    if hashing_module._HAS_LIBRT_STRINGS:
        bw_payload = _build_fingerprint_bytes_writer(expr, param_sig, dialect, schema, settings)
        assert bw_payload == chunks_payload

    digest = _expression_cache_fingerprint(
        expr, parameter_signature=param_sig, dialect=dialect, schema=schema, settings=settings
    )
    assert digest == expected
    assert len(digest) == 32


@requires_patchable_internals
def test_expression_cache_fingerprint_fallback_flag_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Disabling librt falls back to list[bytes] and produces the exact same fingerprint."""
    expr, param_sig, dialect, schema, settings = _build_parity_case("complex_ordered_comments")
    default_digest = _expression_cache_fingerprint(
        expr, parameter_signature=param_sig, dialect=dialect, schema=schema, settings=settings
    )

    monkeypatch.setattr(hashing_module, "_HAS_LIBRT_STRINGS", False)
    fallback_digest = _expression_cache_fingerprint(
        expr, parameter_signature=param_sig, dialect=dialect, schema=schema, settings=settings
    )

    assert fallback_digest == default_digest


@requires_patchable_internals
def test_expression_cache_fingerprint_runs_single_blake2b_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """_expression_cache_fingerprint performs a single blake2b digest over streamed AST and metadata bytes."""
    real_blake2b = hashlib.blake2b
    calls = 0

    def counting_blake2b(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return real_blake2b(*args, **kwargs)

    monkeypatch.setattr(hashing_module.hashlib, "blake2b", counting_blake2b)
    expr = parse_one("SELECT id FROM users WHERE active = TRUE ORDER BY id DESC")

    digest = _expression_cache_fingerprint(
        expr,
        parameter_signature=("id",),
        dialect="postgres",
        schema={"users": {"id": "INT"}},
        settings={"enable_optimization": True},
    )

    assert len(digest) == 32
    assert calls == 1


@pytest.mark.parametrize(
    ("bool_val", "int_val", "bool_token", "int_token"),
    [(True, 1, b"BT", b"I1;"), (False, 0, b"BF", b"I0;")],
    ids=["true-vs-one", "false-vs-zero"],
)
def test_expression_cache_fingerprint_distinguishes_bool_and_int(
    bool_val: bool, int_val: int, bool_token: bytes, int_token: bytes
) -> None:
    """Exact bool and exact int values encode directly with distinct markers without repr()."""
    expr_bool = parse_one("SELECT 1")
    expr_bool.args["flag"] = bool_val
    expr_int = parse_one("SELECT 1")
    expr_int.args["flag"] = int_val

    chunks_bool = _build_fingerprint_chunks(expr_bool, (), None, None, None)
    chunks_int = _build_fingerprint_chunks(expr_int, (), None, None, None)

    assert bool_token in chunks_bool
    assert int_token in chunks_int
    assert chunks_bool != chunks_int
    assert _expression_cache_fingerprint(expr_bool) != _expression_cache_fingerprint(expr_int)

    if hashing_module._HAS_LIBRT_STRINGS:
        assert _build_fingerprint_bytes_writer(expr_bool, (), None, None, None) == chunks_bool
        assert _build_fingerprint_bytes_writer(expr_int, (), None, None, None) == chunks_int


def test_expression_cache_fingerprint_handles_cyclic_ast_graphs() -> None:
    """Cyclic AST graphs terminate via ordinal back-references without RecursionError."""
    self_loop_one = parse_one("SELECT 1")
    self_loop_one.args["cycle"] = self_loop_one

    self_loop_two = parse_one("SELECT 2")
    self_loop_two.args["cycle"] = self_loop_two

    node_a = parse_one("SELECT 1")
    node_b = parse_one("SELECT 2")
    node_a.args["next"] = node_b
    node_b.args["prev"] = node_a

    payload_one = _build_fingerprint_chunks(self_loop_one, (), None, None, None)
    assert b"R0;" in payload_one

    fp_one = _expression_cache_fingerprint(self_loop_one)
    fp_two = _expression_cache_fingerprint(self_loop_two)
    fp_mutual = _expression_cache_fingerprint(node_a)

    assert len(fp_one) == 32
    assert len(fp_two) == 32
    assert len(fp_mutual) == 32
    assert len({fp_one, fp_two, fp_mutual}) == 3


@pytest.mark.parametrize(
    ("overrides"),
    [
        {"parameter_signature": ()},
        {"parameter_signature": ("id", "name")},
        {"parameter_signature": ("idname",)},
        {"dialect": None},
        {"dialect": "mysql"},
        {"schema": None},
        {"schema": {}},
        {"schema": {"users": {"id": "TEXT"}}},
        {"settings": None},
        {"settings": {"enable_optimization": False}},
        {"settings": {"enable_optimization": 1}},
    ],
    ids=[
        "empty-params",
        "two-params",
        "concat-param",
        "default-dialect",
        "mysql-dialect",
        "none-schema",
        "empty-schema",
        "different-schema-type",
        "none-settings",
        "false-setting",
        "int-setting",
    ],
)
def test_expression_cache_fingerprint_varies_with_metadata(overrides: dict[str, Any]) -> None:
    """Changing parameter_signature, dialect, schema, or settings alters the fingerprint."""
    expr = parse_one("SELECT id FROM users WHERE id = :id")
    baseline_kwargs: dict[str, Any] = {
        "parameter_signature": ("id",),
        "dialect": "postgres",
        "schema": {"users": {"id": "INT"}},
        "settings": {"enable_optimization": True},
    }
    variant_kwargs = {**baseline_kwargs, **overrides}

    baseline = _expression_cache_fingerprint(expr, **baseline_kwargs)
    variant = _expression_cache_fingerprint(expr, **variant_kwargs)

    assert variant != baseline
    if hashing_module._HAS_LIBRT_STRINGS:
        assert _build_fingerprint_bytes_writer(
            expr,
            variant_kwargs["parameter_signature"],
            variant_kwargs["dialect"],
            variant_kwargs["schema"],
            variant_kwargs["settings"],
        ) == _build_fingerprint_chunks(
            expr,
            variant_kwargs["parameter_signature"],
            variant_kwargs["dialect"],
            variant_kwargs["schema"],
            variant_kwargs["settings"],
        )


@requires_interpreted_sqlglot
def test_expression_cache_fingerprint_separates_custom_non_expression_exprs() -> None:
    """Non-Expression exp.Expr subclasses are digested via sql() and back-referenced when repeated."""
    left = _CustomNonExpressionExpr("CUSTOM_A")
    right = _CustomNonExpressionExpr("CUSTOM_B")

    assert _expression_cache_fingerprint(left) != _expression_cache_fingerprint(right)
    if hashing_module._HAS_LIBRT_STRINGS:
        assert _build_fingerprint_bytes_writer(left, (), None, None, None) == _build_fingerprint_chunks(
            left, (), None, None, None
        )


def test_expression_cache_fingerprint_preserves_ordered_null_markers() -> None:
    """exp.Ordered default_nulls and explicit_nulls markers produce distinct keys and identical payloads."""
    default_order = exp.select("a").from_("t").order_by(ordered(exp.column("a"), desc=False))
    explicit_order = exp.select("a").from_("t").order_by(ordered(exp.column("a"), desc=False, nulls="first"))
    plain_order = exp.select("a").from_("t").order_by(exp.Ordered(this=exp.column("a"), desc=False, nulls_first=True))

    fp_default = _expression_cache_fingerprint(default_order)
    fp_explicit = _expression_cache_fingerprint(explicit_order)
    fp_plain = _expression_cache_fingerprint(plain_order)

    assert len({fp_default, fp_explicit, fp_plain}) == 3
    if hashing_module._HAS_LIBRT_STRINGS:
        for expr in (default_order, explicit_order, plain_order):
            assert _build_fingerprint_bytes_writer(expr, (), None, None, None) == _build_fingerprint_chunks(
                expr, (), None, None, None
            )


def test_expression_cache_fingerprint_golden_byte_identical_digests() -> None:
    """Deduplicated AST walker produces byte-identical digests across complex ASTs, dicts, and ints."""
    complex_expr = parse_one(
        "SELECT /* hint */ u.id, u.name FROM users u "
        "WHERE u.active = TRUE AND u.age > 18 "
        "ORDER BY u.a ASC NULLS FIRST, u.b DESC NULLS LAST LIMIT 100 OFFSET 0"
    )
    mixed_expr = parse_one("SELECT a FROM t")
    mixed_expr.args["bool_t"] = True
    mixed_expr.args["bool_f"] = False
    mixed_expr.args["i_neg_big"] = -1000
    mixed_expr.args["i_neg_sm"] = -7
    mixed_expr.args["i_zero"] = 0
    mixed_expr.args["i_one"] = 1
    mixed_expr.args["i_42"] = 42
    mixed_expr.args["i_256"] = 256
    mixed_expr.args["i_big"] = 999999
    mixed_expr.args["d"] = {"z": 1, "a": 2, 10: "ten", "m": {"nested": [1, 2, 3]}}
    mixed_expr.args["d1"] = {"only": 99}
    mixed_expr.args["d0"] = {}

    default_order = exp.select("a").from_("t").order_by(ordered(exp.column("a"), desc=False))
    explicit_order = exp.select("a").from_("t").order_by(ordered(exp.column("a"), desc=False, nulls="first"))

    golden_cases: list[tuple[exp.Expr, tuple[str, ...], Any, Any, Any, str, int]] = [
        (parse_one("SELECT 1"), (), None, None, None, "f8ab16ab1c42a3a0d30f704c32a1610b", 84),
        (
            complex_expr,
            ("tenant_id", "user_id"),
            "postgres",
            {"users": {"id": "INT", "tags": ["a", "b"]}},
            {"enable_optimization": True, "max_depth": 4},
            "2bb939428a4b4f4e6562a6fd49275a74",
            1317,
        ),
        (mixed_expr, ("p1",), "sqlite", None, None, "f25ad0f68ead2634151d5f09d1c24aa2", 377),
        (default_order, (), None, None, None, "5cc8ccac6d72c5bfabc6bdc7c50fef72", 301),
        (explicit_order, (), None, None, None, "91f3b5efc63c2074fe43290be0aba4b2", 301),
    ]

    for expr, param_sig, dialect, schema, settings, expected_digest, expected_len in golden_cases:
        chunks_payload = _build_fingerprint_chunks(expr, param_sig, dialect, schema, settings)
        assert len(chunks_payload) == expected_len
        if hashing_module._HAS_LIBRT_STRINGS:
            assert _build_fingerprint_bytes_writer(expr, param_sig, dialect, schema, settings) == chunks_payload
        assert (
            _expression_cache_fingerprint(
                expr, parameter_signature=param_sig, dialect=dialect, schema=schema, settings=settings
            )
            == expected_digest
        )


def test_push_dict_items_calls_repr_once_per_key() -> None:
    """_push_dict_items computes repr(key) exactly once per key during dict serialization."""

    class CountingKey:
        def __init__(self, label: str) -> None:
            self.label = label
            self.repr_calls = 0

        def __repr__(self) -> str:
            self.repr_calls += 1
            return f"Key({self.label!r})"

    single_key = CountingKey("only")
    multi_keys = [CountingKey("c"), CountingKey("a"), CountingKey("b")]
    expr = parse_one("SELECT 1")
    expr.args["single_dict"] = {single_key: 1}
    expr.args["multi_dict"] = {multi_keys[0]: 3, multi_keys[1]: 1, multi_keys[2]: 2}

    payload = _build_fingerprint_chunks(expr, (), None, None, None)
    assert single_key.repr_calls == 1
    assert [key.repr_calls for key in multi_keys] == [1, 1, 1]
    assert b"KKey('a');I1;KKey('b');I2;KKey('c');I3;" in payload


def test_expression_cache_fingerprint_small_int_boundaries() -> None:
    """Precomputed small-int tokens match fallback formatting across boundary and huge ints."""
    boundary_values = (-(10**30), -17, -16, -15, -1, 0, 1, 42, 255, 256, 257, 10**30)
    for value in boundary_values:
        expr = parse_one("SELECT 1")
        expr.args["num"] = value
        chunks = _build_fingerprint_chunks(expr, (), None, None, None)
        assert (b"I%d;" % value) in chunks
        if hashing_module._HAS_LIBRT_STRINGS:
            assert _build_fingerprint_bytes_writer(expr, (), None, None, None) == chunks


@requires_patchable_internals
def test_hashing_header_caches_copy_on_write_and_thread_safe() -> None:
    """Module header caches use copy-on-write locking so snapshots are never mutated in place."""
    orig_arg_keys = hashing_module._ARG_KEY_CACHE
    orig_expr_headers = hashing_module._EXPR_TYPE_HEADERS
    orig_value_headers = hashing_module._VALUE_TYPE_HEADERS

    class DummyValue:
        pass

    class DummyExpr:
        pass

    try:
        arg_snapshot = hashing_module._ARG_KEY_CACHE
        unique_arg = "__cow_test_unique_arg_key__"
        resolved_arg = hashing_module._get_arg_key(unique_arg)
        assert unique_arg not in arg_snapshot
        assert hashing_module._ARG_KEY_CACHE is not arg_snapshot
        assert hashing_module._ARG_KEY_CACHE[unique_arg] is resolved_arg

        expr_snapshot = hashing_module._EXPR_TYPE_HEADERS
        resolved_expr_header = hashing_module._get_expr_type_header(DummyExpr)
        assert DummyExpr not in expr_snapshot
        assert hashing_module._EXPR_TYPE_HEADERS is not expr_snapshot
        assert hashing_module._EXPR_TYPE_HEADERS[DummyExpr] == resolved_expr_header

        value_snapshot = hashing_module._VALUE_TYPE_HEADERS
        resolved_value_header = hashing_module._get_value_type_header(DummyValue)
        assert DummyValue not in value_snapshot
        assert hashing_module._VALUE_TYPE_HEADERS is not value_snapshot
        assert hashing_module._VALUE_TYPE_HEADERS[DummyValue] == resolved_value_header

        expected_expr = parse_one("SELECT u.id, u.name FROM users u WHERE u.age > 21 ORDER BY u.id DESC")
        expected_fp = _expression_cache_fingerprint(expected_expr, parameter_signature=("age",), dialect="postgres")
        errors: list[BaseException] = []
        barrier = threading.Barrier(8)

        def worker(worker_id: int) -> None:
            try:
                barrier.wait()
                for step in range(40):
                    hashing_module._get_arg_key(f"__cow_worker_{worker_id}_{step}__")
                    fp = _expression_cache_fingerprint(expected_expr, parameter_signature=("age",), dialect="postgres")
                    if fp != expected_fp:
                        msg = f"Digest mismatch: {fp!r} != {expected_fp!r}"
                        raise AssertionError(msg)
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert errors == []
        assert len(hashing_module._ARG_KEY_CACHE) <= hashing_module._DIGEST_HEADER_CACHE_LIMIT
        assert len(hashing_module._EXPR_TYPE_HEADERS) <= hashing_module._DIGEST_HEADER_CACHE_LIMIT
        assert len(hashing_module._VALUE_TYPE_HEADERS) <= hashing_module._DIGEST_HEADER_CACHE_LIMIT
    finally:
        with hashing_module._HEADER_CACHE_LOCK:
            hashing_module._ARG_KEY_CACHE = orig_arg_keys
            hashing_module._EXPR_TYPE_HEADERS = orig_expr_headers
            hashing_module._VALUE_TYPE_HEADERS = orig_value_headers


def test_hashing_multithreaded_fingerprint_determinism() -> None:
    """Concurrent AST fingerprinting across threads is deterministic and race-free."""
    expr = parse_one(
        "SELECT u.id, COUNT(o.id) FROM users u LEFT JOIN orders o ON u.id = o.user_id "
        "WHERE u.age > 21 AND u.status = 'active' GROUP BY u.id ORDER BY u.id DESC LIMIT 25"
    )
    expected = _expression_cache_fingerprint(
        expr,
        parameter_signature=("status", "age"),
        dialect="postgres",
        schema={"users": {"id": "INT"}},
        settings={"optimize": True},
    )
    errors: list[BaseException] = []
    barrier = threading.Barrier(8)

    def worker() -> None:
        try:
            barrier.wait()
            for _ in range(50):
                digest = _expression_cache_fingerprint(
                    expr,
                    parameter_signature=("status", "age"),
                    dialect="postgres",
                    schema={"users": {"id": "INT"}},
                    settings={"optimize": True},
                )
                if digest != expected:
                    msg = f"Concurrent digest mismatch: {digest!r} != {expected!r}"
                    raise AssertionError(msg)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
