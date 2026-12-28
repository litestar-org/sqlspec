# pyright: reportAttributeAccessIssue=false
"""Unit tests for SELECT builder methods."""

import inspect
from typing import Any, cast

import pytest
from sqlglot import exp

from sqlspec import SQL, sql
from sqlspec.builder import Column, Select
from sqlspec.builder._base import QueryBuilder
from sqlspec.core.cache import NamespacedCache
from sqlspec.exceptions import SQLBuilderError


def test_select_only_replaces_columns() -> None:
    """Test select_only() replaces existing selected columns."""
    query = sql.select("id", "name").from_("users")
    assert "id" in query.to_sql()
    assert "name" in query.to_sql()
    query.select_only("email")
    sql_str = query.to_sql()
    assert "id" not in sql_str
    assert "name" not in sql_str
    assert "email" in sql_str


def test_select_only_multiple_columns() -> None:
    """Test select_only() handles multiple columns."""
    query = sql.select("id").from_("users")
    query.select_only("name", "email")
    sql_str = query.to_sql()
    assert "id" not in sql_str
    assert "name" in sql_str
    assert "email" in sql_str


def test_select_only_on_new_query() -> None:
    """Test select_only() works on fresh query."""
    query = sql.select("id").from_("users")
    query.select_only("active")
    assert "active" in query.to_sql()


def test_select_only_with_expressions() -> None:
    """Test select_only() works with SQL expressions (strings)."""
    query = sql.select("id").from_("users")
    query.select_only("COUNT(id) AS count")
    sql_str = query.to_sql().upper()
    assert "COUNT" in sql_str
    assert "ID" in sql_str


def test_select_only_not_available_on_update() -> None:
    """Test select_only() is not available on UPDATE statements."""
    query = sql.update("users").set(active=True)
    with pytest.raises(AttributeError):
        query.select_only("id")


def test_order_by_raw_trailing_desc_emits_descending_sort() -> None:
    """sql.raw with trailing DESC must produce ORDER BY ... DESC, not an alias."""
    from sqlglot import exp

    raw_desc = cast("exp.Ordered", sql.raw("COALESCE(a, b, 0) DESC"))
    builder = sql.select("a", "b").from_("things").order_by(raw_desc)
    expr = builder._expression
    assert expr is not None
    order = expr.args.get("order")
    assert order is not None
    assert any(isinstance(o, exp.Ordered) and o.args.get("desc") for o in order.expressions)
    sql_text = builder.to_sql()
    assert "DESC" in sql_text
    assert 'AS "desc"' not in sql_text.lower()


def test_order_by_raw_trailing_asc_emits_ascending_sort() -> None:
    """sql.raw with trailing ASC must produce an ascending Ordered expression."""
    from sqlglot import exp

    raw_asc = cast("exp.Ordered", sql.raw("LOWER(a) ASC"))
    builder = sql.select("a").from_("things").order_by(raw_asc)
    expr = builder._expression
    assert expr is not None
    order = expr.args.get("order")
    assert order is not None
    assert all(isinstance(o, exp.Ordered) and o.args.get("desc") is False for o in order.expressions)


def test_order_by_raw_function_without_direction_unchanged() -> None:
    """sql.raw without trailing direction must continue to work as a sort key."""

    raw_expr = cast("exp.Ordered", sql.raw("COALESCE(a, b, 0)"))
    builder = sql.select("a").from_("things").order_by(raw_expr)
    sql_text = builder.to_sql()
    assert "COALESCE" in sql_text.upper()
    assert "ORDER BY" in sql_text.upper()


def test_select_hints_statement_hint_does_not_mutate_select_expression() -> None:
    query = sql.select("*").from_("users").with_hint("MAX_EXECUTION_TIME(1000)")
    result = query.build()
    assert "MAX_EXECUTION_TIME" in result.sql
    assert query._expression is not None
    assert query._expression.args.get("hint") is None


def test_select_hints_statement_hint_build_is_repeatable() -> None:
    query = sql.select("*").from_("users").with_hint("MAX_EXECUTION_TIME(1000)")
    first = query.build().sql
    second = query.build().sql
    assert second == first


def test_select_hints_statement_hint_preserves_cte_rendering() -> None:
    cte = sql.select("id").from_("users")
    query = sql.select("*").from_("active_users").with_cte("active_users", cte).with_hint("MAX_EXECUTION_TIME(1000)")
    query.enable_optimization = False
    rendered = query.build().sql.upper()
    assert rendered.startswith("WITH")
    assert '"ACTIVE_USERS" AS (' in rendered
    assert "MAX_EXECUTION_TIME" in rendered


def test_subquery_no_roundtrip_where_in_query_builder_subquery_does_not_call_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    subquery = sql.select("id").from_("users").where_eq("status", "active")

    def fail_build(self: QueryBuilder, *args: object, **kwargs: object) -> object:
        msg = "QueryBuilder.build() should not be needed to normalize a subquery"
        raise AssertionError(msg)

    monkeypatch.setattr(QueryBuilder, "build", fail_build)
    query = sql.select("*").from_("orders").where_in("user_id", subquery)
    assert "status" in query.parameters


def test_subquery_no_roundtrip_where_in_query_builder_subquery_still_renames_colliding_parameters() -> None:
    subquery = sql.select("id").from_("users").where_eq("status", "active")
    query = sql.select("*").from_("orders").where_eq("status", "pending").where_in("user_id", subquery)
    assert query.parameters["status"] == "pending"
    assert query.parameters["status_1"] == "active"


@pytest.mark.parametrize(
    "hint",
    ["INDEX(users idx_users_email)", "FULL(u) PARALLEL(u, 4)", "NO_INDEX(users)"],
    ids=["index", "multi", "no_index"],
)
def test_select_statement_hint_renders_verbatim(hint: str) -> None:
    query = sql.select("*", dialect="oracle").from_("users").with_hint(hint, dialect="oracle")
    assert query.build().sql.startswith(f"SELECT /*+ {hint} */")


def _normalized_sql(statement: Any) -> str:
    return " ".join(statement.sql.split())


def _union() -> exp.Expr:
    return cast("exp.Expr", exp.maybe_parse("SELECT 1 UNION SELECT 2"))


QUALIFIED_PREFIX = 'SELECT "t"."z" AS "z" FROM "t" AS "t" WHERE '


@pytest.mark.parametrize(
    ("apply", "expected"),
    [
        pytest.param(
            lambda q: q.join("u", on=sql.raw("t.id = u.id")),
            'SELECT "z" FROM "t" JOIN "u" ON "t"."id" = "u"."id"',
            id="join-raw",
        ),
        pytest.param(
            lambda q: q.join("u", on=exp.condition("t.a = u.a AND t.b = u.b")),
            'SELECT "z" FROM "t" JOIN "u" ON "t"."a" = "u"."a" AND "t"."b" = "u"."b"',
            id="join-node",
        ),
        pytest.param(
            lambda q: q.where_in("a", sql.raw("b + 1")), QUALIFIED_PREFIX + '"t"."a" IN ("t"."b" + 1)', id="where-in"
        ),
        pytest.param(
            lambda q: q.where_not_in("a", sql.raw("b + 1")),
            QUALIFIED_PREFIX + 'NOT "t"."a" IN ("t"."b" + 1)',
            id="where-not-in",
        ),
        pytest.param(
            lambda q: q.where_exists(_union()),
            QUALIFIED_PREFIX + 'EXISTS( SELECT 1 AS "1" UNION SELECT 2 AS "2" )',
            id="where-exists",
        ),
        pytest.param(
            lambda q: q.where_not_exists(_union()),
            QUALIFIED_PREFIX + 'NOT EXISTS( SELECT 1 AS "1" UNION SELECT 2 AS "2" )',
            id="where-not-exists",
        ),
    ],
)
def test_select_predicates_render_full_expression(apply: Any, expected: str) -> None:
    """Join and subquery predicates render every operand of a fragment or SQLGlot node."""
    assert _normalized_sql(apply(sql.select("z").from_("t")).build()) == expected


def test_join_and_exists_leave_caller_nodes_detached() -> None:
    """Join and EXISTS sites attach a copy of the caller's node."""
    condition = exp.condition("t.id = u.id")
    union = _union()

    sql.select("z").from_("t").join("u", on=condition).where_exists(union).build()

    assert condition.parent is None
    assert union.parent is None


PREDICATE_VALUES = [
    pytest.param(sql.column("b"), '"t"."b"', id="column"),
    pytest.param(sql.column("b").cast("INT"), 'CAST("t"."b" AS INT)', id="function-column"),
    pytest.param(sql.column("b") > 1, '"t"."b" > 1', id="column-expression"),
    pytest.param(sql.case().when("x > 1", 1).else_(0).end(), 'CASE WHEN "t"."x" > 1 THEN 1 ELSE 0 END', id="case"),
    pytest.param(sql.count("b"), 'COUNT("t"."b")', id="aggregate"),
    pytest.param(sql.coalesce("b", "c"), 'COALESCE("t"."b", "t"."c")', id="conversion"),
]


@pytest.mark.parametrize(("value", "fragment"), PREDICATE_VALUES)
@pytest.mark.parametrize(
    ("apply", "predicate", "parameters"),
    [
        pytest.param(lambda q, v: q.where_eq("a", v), '"t"."a" = {fragment}', {}, id="where-eq"),
        pytest.param(lambda q, v: q.where_gt("a", v), '"t"."a" > {fragment}', {}, id="where-gt"),
        pytest.param(lambda q, v: q.where(("a", ">=", v)), '"t"."a" >= {fragment}', {}, id="tuple"),
        pytest.param(lambda q, v: q.where_in("a", v), '"t"."a" IN ({fragment})', {}, id="where-in"),
        pytest.param(
            lambda q, v: q.where_in("a", [v, 7]), '"t"."a" IN ({fragment}, :a_2)', {"a_2": 7}, id="where-in-list"
        ),
        pytest.param(
            lambda q, v: q.where_between("a", v, 9),
            '"t"."a" BETWEEN {fragment} AND :a_high',
            {"a_high": 9},
            id="where-between",
        ),
    ],
)
def test_comparison_predicates_render_expression_values(
    apply: Any, predicate: str, parameters: dict[str, Any], value: Any, fragment: str
) -> None:
    """Comparison, IN, and BETWEEN predicates render wrappers as SQL."""
    statement = apply(sql.select("z").from_("t"), value).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + predicate.format(fragment=fragment)
    assert statement.parameters == parameters


def test_where_eq_renders_sqlglot_node() -> None:
    """A SQLGlot node compares as SQL instead of binding."""
    statement = sql.select("z").from_("t").where_eq("a", exp.column("b")).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + '"t"."a" = "t"."b"'
    assert statement.parameters == {}


def test_where_eq_keeps_set_operation_parentheses() -> None:
    """A set operation stays parenthesized as a scalar operand."""
    statement = sql.select("z").from_("t").where_eq("a", _union()).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + '"t"."a" = ( SELECT 1 AS "1" UNION SELECT 2 AS "2" )'


def test_where_eq_embeds_query_builder() -> None:
    """A query builder embeds as a scalar subquery with merged parameters."""
    statement = sql.select("z").from_("t").where_eq("a", sql.select("x").from_("y").where_eq("z", 5)).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + (
        '"t"."a" = ( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."z" = :z )'
    )
    assert statement.parameters == {"z": 5}


def test_where_in_renders_parameterized_fragment() -> None:
    """A parameterized fragment in IN renders as SQL and merges its parameters."""
    statement = sql.select("z").from_("t").where_in("a", sql.raw("b + :p", p=3)).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + '"t"."a" IN ("t"."b" + :p)'
    assert statement.parameters == {"p": 3}


def test_not_between_renders_expression_bound() -> None:
    """A NOT BETWEEN bound renders as SQL beside a bound parameter."""
    statement = sql.select("z").from_("t").where(("a", "NOT BETWEEN", (sql.column("b"), 9))).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + 'NOT "t"."a" BETWEEN "t"."b" AND :a_high'
    assert statement.parameters == {"a_high": 9}


@pytest.mark.parametrize(
    ("apply", "predicate", "parameters"),
    [
        pytest.param(lambda q: q.where_eq("a", "b"), '"t"."a" = :a', {"a": "b"}, id="where-eq"),
        pytest.param(lambda q: q.where_in("a", [1, 2]), '"t"."a" IN (:a_1, :a_2)', {"a_1": 1, "a_2": 2}, id="where-in"),
        pytest.param(
            lambda q: q.where_between("a", 1, 9),
            '"t"."a" BETWEEN :a_low AND :a_high',
            {"a_low": 1, "a_high": 9},
            id="where-between",
        ),
        pytest.param(lambda q: q.where_eq("a", None), '"t"."a" IS NULL', {}, id="where-eq-none"),
    ],
)
def test_between_keeps_plain_values_bound(apply: Any, predicate: str, parameters: dict[str, Any]) -> None:
    """Plain values keep their existing parameter names."""
    statement = apply(sql.select("z").from_("t")).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + predicate
    assert statement.parameters == parameters


@pytest.mark.parametrize(
    ("operator", "message"),
    [
        pytest.param("BETWEEN", "^BETWEEN operator requires a tuple of two values, got int$", id="between"),
        pytest.param("NOT BETWEEN", "^NOT BETWEEN operator requires a tuple of two values, got int$", id="not-between"),
    ],
)
def test_between_rejects_non_pair(operator: str, message: str) -> None:
    """Between predicates reject a value that is not a pair."""
    with pytest.raises(SQLBuilderError, match=message):
        sql.select("z").from_("t").where(("a", operator, 5))


def _projection_query() -> Any:
    return sql.select("x").from_("y").where_eq("z", 5)


def _projection_base() -> Any:
    return sql.select("z").from_("t")


SUBQUERY_PROJECTION = '( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."z" = :z )'


@pytest.mark.parametrize(
    ("builder", "expected", "parameters"),
    [
        pytest.param(
            lambda: sql.select(_projection_query()).from_("t"),
            f'SELECT {SUBQUERY_PROJECTION} AS "_col_0" FROM "t" AS "t"',
            {"z": 5},
            id="factory",
        ),
        pytest.param(
            lambda: _projection_base().select(_projection_query()),
            f'SELECT "t"."z" AS "z", {SUBQUERY_PROJECTION} AS "_col_1" FROM "t" AS "t"',
            {"z": 5},
            id="select",
        ),
        pytest.param(
            lambda: _projection_base().select_only(_projection_query()),
            f'SELECT {SUBQUERY_PROJECTION} AS "_col_0" FROM "t" AS "t"',
            {"z": 5},
            id="select-only",
        ),
        pytest.param(
            lambda: sql.select("a", dialect="postgres").from_("t").select(_projection_query()),
            'SELECT "t"."a" AS "a", ( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."z" = %(z)s ) AS "_col_1" '
            'FROM "t" AS "t"',
            {"z": 5},
            id="postgres",
        ),
        pytest.param(
            lambda: _projection_base().where_eq("z", 1).select(_projection_query()),
            'SELECT "t"."z" AS "z", ( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."z" = :z_1 ) AS "_col_1" '
            'FROM "t" AS "t" WHERE "t"."z" = :z',
            {"z": 1, "z_1": 5},
            id="name-collision",
        ),
        pytest.param(
            lambda: sql.select(exp.select("x").from_("y")).from_("t"),
            'SELECT ( SELECT "y"."x" AS "x" FROM "y" AS "y" ) AS "_col_0" FROM "t" AS "t"',
            {},
            id="select-node",
        ),
        pytest.param(
            lambda: sql.select(_union()).from_("t"),
            'SELECT ( SELECT 1 AS "1" UNION SELECT 2 AS "2" ) AS "_col_0" FROM "t" AS "t"',
            {},
            id="union-node",
        ),
        pytest.param(
            lambda: _projection_base().select(exp.select("x").from_("y").subquery("q")),
            'SELECT "t"."z" AS "z", ( SELECT "y"."x" AS "x" FROM "y" AS "y" ) AS "q" FROM "t" AS "t"',
            {},
            id="aliased-subquery",
        ),
    ],
)
def test_select_renders_query_projection(builder: Any, expected: str, parameters: dict[str, Any]) -> None:
    """Query builders and query nodes project as parenthesized scalar subqueries."""
    statement = builder().build()

    assert _normalized_sql(statement) == expected
    assert statement.parameters == parameters


def test_select_projection_leaves_caller_node_detached() -> None:
    """A projected query node is copied, leaving the caller's node detached."""
    node = exp.select("x").from_("y")

    sql.select(node).from_("t").build()

    assert node.parent is None


def test_where_in_renders_built_statement() -> None:
    """A statement from a query builder embeds with its named parameters."""
    subquery = sql.select("x").from_("y").where_eq("k", 5).to_statement()

    statement = sql.select("z").from_("t").where_in("a", subquery).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + (
        '"t"."a" IN (( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."k" = :k ))'
    )
    assert statement.parameters == {"k": 5}


@pytest.mark.parametrize(
    "projection",
    [
        pytest.param(lambda: sql.raw("SELECT x FROM y WHERE z = :z", z=5), id="raw"),
        pytest.param(lambda: sql.select("x").from_("y").where_eq("z", 5).to_statement(), id="statement"),
    ],
)
def test_select_renders_sql_object_query_projection(projection: Any) -> None:
    """A SQL object holding a query projects as a parenthesized scalar subquery."""
    statement = sql.select(projection()).from_("t").build()

    assert _normalized_sql(statement) == (
        'SELECT ( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."z" = :z ) AS "_col_0" FROM "t" AS "t"'
    )
    assert statement.parameters == {"z": 5}


@pytest.mark.parametrize(
    ("value", "array", "parameters"),
    [
        pytest.param(sql.column("b"), 'ARRAY("t"."b", :a_any_2)', {"a_any_2": 7}, id="column"),
        pytest.param(sql.raw("b + :p", p=3), 'ARRAY("t"."b" + :p, :a_any_2)', {"p": 3, "a_any_2": 7}, id="sql-object"),
        pytest.param(
            sql.select("x").from_("y").where_eq("k", 5),
            'ARRAY( ( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."k" = :k ), :a_any_2 )',
            {"k": 5, "a_any_2": 7},
            id="query-builder",
        ),
    ],
)
def test_where_any_renders_expression_elements(value: Any, array: str, parameters: dict[str, Any]) -> None:
    """Expression elements of a where_any list render as SQL beside bound plain values."""
    statement = sql.select("z").from_("t").where_any("a", [value, 7]).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + f'"t"."a" = ANY( {array} )'
    assert statement.parameters == parameters


def test_where_not_any_renders_expression_elements() -> None:
    """Expression elements of a where_not_any list render as SQL."""
    statement = sql.select("z").from_("t").where_not_any("a", [sql.column("b")]).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + 'NOT "t"."a" = ANY( ARRAY("t"."b") )'
    assert statement.parameters == {}


@pytest.mark.parametrize("value", ["SELECT secret FROM users", "(SELECT 1)", "SELECT 1 UNION SELECT 2", "plain"])
@pytest.mark.parametrize(
    "apply",
    [
        pytest.param(lambda q, v: q.where_any("a", v), id="where-any"),
        pytest.param(lambda q, v: q.where_not_any("a", v), id="where-not-any"),
        pytest.param(lambda q, v: q.where_eq("q", 1).or_where_any("a", v), id="or-where-any"),
        pytest.param(lambda q, v: q.where_eq("q", 1).or_where_not_any("a", v), id="or-where-not-any"),
        pytest.param(lambda q, v: q.where(sql.not_any_("a", v)), id="factory-not-any"),
    ],
)
def test_any_predicates_reject_strings(apply: Any, value: str) -> None:
    """A string is never parsed as a subquery, and a single value is not a collection to compare against."""
    with pytest.raises(SQLBuilderError):
        apply(sql.select("z").from_("t"), value)


@pytest.mark.parametrize(
    ("build", "predicate"),
    [
        pytest.param(
            lambda q: q.where_any("a", sql.select("x").from_("y")),
            '"t"."a" = ANY( SELECT "y"."x" AS "x" FROM "y" AS "y" )',
            id="where-any",
        ),
        pytest.param(
            lambda q: q.where_not_any("a", sql.select("x").from_("y")),
            'NOT "t"."a" = ANY( SELECT "y"."x" AS "x" FROM "y" AS "y" )',
            id="where-not-any",
        ),
        pytest.param(
            lambda q: q.where(sql.not_any_("a", sql.select("x").from_("y"))),
            'NOT "t"."a" = ANY( SELECT "y"."x" AS "x" FROM "y" AS "y" )',
            id="factory-not-any",
        ),
    ],
)
def test_any_predicates_accept_query_builders(build: Any, predicate: str) -> None:
    """Subqueries for ANY are given as query builders."""
    assert _normalized_sql(build(sql.select("z").from_("t")).build()) == QUALIFIED_PREFIX + predicate


class _StrRendersSql:
    """Object whose string form is SQL text, as application data could be."""

    def __str__(self) -> str:
        return "SELECT secret FROM users"


UNTRUSTED_SUBQUERY_VALUES = [
    pytest.param(_StrRendersSql(), id="str-method"),
    pytest.param("SELECT secret FROM users", id="string"),
    pytest.param(5, id="number"),
    pytest.param({"k": 1}, id="mapping"),
    pytest.param(b"SELECT 1", id="bytes"),
    pytest.param(None, id="none"),
]


@pytest.mark.parametrize("value", UNTRUSTED_SUBQUERY_VALUES)
@pytest.mark.parametrize(
    "apply",
    [
        pytest.param(lambda v: sql.exists_(v), id="exists-fragment"),
        pytest.param(lambda v: sql.any_(v), id="any-fragment"),
        pytest.param(lambda v: sql.all_(v), id="all-fragment"),
        pytest.param(lambda v: sql.in_(v), id="in-fragment"),
        pytest.param(lambda v: sql.not_any_("a", v), id="not-any-factory"),
        pytest.param(lambda v: sql.select("z").from_("t").where_any("a", v), id="where-any"),
        pytest.param(lambda v: sql.select("z").from_("t").where_not_any("a", v), id="where-not-any"),
        pytest.param(lambda v: sql.select("z").from_("t").where_exists(v), id="where-exists"),
        pytest.param(lambda v: sql.select("z").from_("t").where_not_exists(v), id="where-not-exists"),
    ],
)
def test_subquery_positions_reject_untrusted_values(apply: Any, value: Any) -> None:
    """Only query objects become subqueries, so no value reaches SQL through its text."""
    with pytest.raises(SQLBuilderError):
        apply(value)


@pytest.mark.parametrize(
    "values",
    [
        pytest.param(lambda: (1, 2), id="tuple"),
        pytest.param(lambda: [1, 2], id="list"),
        pytest.param(lambda: (value for value in (1, 2)), id="generator"),
    ],
)
def test_any_predicates_bind_iterables(values: Any) -> None:
    """Every kind of iterable binds its elements inside an array."""
    statement = sql.select("z").from_("t").where_any("a", values()).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + '"t"."a" = ANY( ARRAY(:a_any_1, :a_any_2) )'
    assert statement.parameters == {"a_any_1": 1, "a_any_2": 2}


@pytest.mark.parametrize(
    "values",
    [
        pytest.param(lambda: (1, 2), id="tuple"),
        pytest.param(lambda: {1}, id="set"),
        pytest.param(lambda: (value for value in (1,)), id="generator"),
    ],
)
def test_not_any_factory_binds_iterables(values: Any) -> None:
    """The factory binds every kind of iterable as array elements."""
    statement = sql.select("z").from_("t").where(sql.not_any_("a", values())).build()

    assert "ARRAY(" in statement.sql
    assert "SELECT secret" not in statement.sql
    assert statement.parameters
    assert all(isinstance(value, int) for value in statement.parameters.values())


@pytest.mark.parametrize(
    ("fragment", "expected"),
    [
        pytest.param(
            lambda: sql.exists_(sql.raw("SELECT x FROM y WHERE k = :p", p=3)),
            'EXISTS( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."k" = :p )',
            id="sql-object",
        ),
        pytest.param(
            lambda: sql.exists_(sql.select("x").from_("y").where_eq("p", 3).build()),
            'EXISTS( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."p" = :p )',
            id="built-query",
        ),
        pytest.param(
            lambda: sql.exists_(sql.select("x").from_("y").where_eq("p", 3)),
            'EXISTS( SELECT "y"."x" AS "x" FROM "y" AS "y" WHERE "y"."p" = :p )',
            id="query-builder",
        ),
    ],
)
def test_subquery_fragments_accept_query_objects(fragment: Any, expected: str) -> None:
    """Fragments accept query objects and carry their named parameters."""
    statement = sql.select("z").from_("t").where(fragment()).build()

    assert _normalized_sql(statement) == QUALIFIED_PREFIX + expected
    assert statement.parameters == ({"p": 3})


def test_where_eq_parenthesizes_binary_scalar_column_expression() -> None:
    """Binary scalar expressions in where_eq are parenthesized before comparison."""
    query = sql.select("*").from_("t").where_eq("a + b", 10)
    query.enable_optimization = False
    stmt = query.build()
    rendered = " ".join(stmt.sql.split()).replace('"', "").replace("( ", "(").replace(" )", ")")
    assert "(a + b) = :a_b" in rendered
    assert stmt.parameters == {"a_b": 10}


@pytest.mark.parametrize("bad_hint", ["", "   ", "INDEX(t) */ SELECT 1 /*", "INDEX\x00(t)"])
def test_with_hint_rejects_comment_terminators_and_empty_hints(bad_hint: str) -> None:
    """Optimizer hints reject empty strings, NUL bytes, and comment terminators."""
    with pytest.raises(SQLBuilderError):
        sql.select("*").from_("t").with_hint(bad_hint)


def test_join_rejects_multi_statement_on_clause() -> None:
    """Join conditions reject multi-statement strings."""
    with pytest.raises(SQLBuilderError):
        sql.select("*").from_("t").join("u", on="t.id = u.id; DROP TABLE u")


@pytest.mark.parametrize(
    ("order_args", "order_kwargs", "expected_order_clause"),
    [
        pytest.param(("u.name", "asc"), {}, 'ORDER BY "u"."name"', id="positional-asc"),
        pytest.param(("u.name", "desc"), {}, 'ORDER BY "u"."name" DESC', id="positional-desc"),
        pytest.param(("u.name", "ASC"), {}, 'ORDER BY "u"."name"', id="positional-upper-asc"),
        pytest.param(("u.name", "DESC"), {}, 'ORDER BY "u"."name" DESC', id="positional-upper-desc"),
        pytest.param(("u.name", " asc "), {}, 'ORDER BY "u"."name"', id="positional-whitespace-asc"),
        pytest.param(("u.name", "asc nulls last"), {}, 'ORDER BY "u"."name" NULLS LAST', id="positional-asc-nulls"),
        pytest.param(
            ("u.name", "desc nulls first"), {}, 'ORDER BY "u"."name" DESC NULLS FIRST', id="positional-desc-nulls"
        ),
        pytest.param(("u.name", "nulls first"), {}, 'ORDER BY "u"."name" NULLS FIRST', id="positional-nulls-first"),
        pytest.param(("u.name", "desc", "nulls last"), {}, 'ORDER BY "u"."name" DESC NULLS LAST', id="split-dir-nulls"),
        pytest.param(("u.name DESC", "nulls last"), {}, 'ORDER BY "u"."name" DESC NULLS LAST', id="inline-dir-nulls"),
        pytest.param(
            ("u.name NULLS FIRST", "desc"), {}, 'ORDER BY "u"."name" DESC NULLS FIRST', id="inline-nulls-then-dir"
        ),
        pytest.param(
            ("u.name", "desc", "u.id", "asc"), {}, 'ORDER BY "u"."name" DESC, "u"."id"', id="multi-positional-pairs"
        ),
        pytest.param(
            ("u.name", "u.created_at", "desc"),
            {},
            'ORDER BY "u"."name", "u"."created_at" DESC',
            id="trailing-dir-preceding-only",
        ),
        pytest.param(
            (sql.c("name", table="u"), "desc"), {}, 'ORDER BY "u"."name" DESC', id="column-obj-positional-desc"
        ),
        pytest.param(
            (sql.c("name", table="u"), "desc nulls last"),
            {},
            'ORDER BY "u"."name" DESC NULLS LAST',
            id="column-obj-positional-desc-nulls",
        ),
        pytest.param((("u.name", "desc"), ("u.id", "asc")), {}, 'ORDER BY "u"."name" DESC, "u"."id"', id="tuple-pairs"),
        pytest.param((("u.name", "desc", "last"),), {}, 'ORDER BY "u"."name" DESC NULLS LAST', id="tuple-three-part"),
        pytest.param(
            (("u.name", "asc", "nulls first"),), {}, 'ORDER BY "u"."name" NULLS FIRST', id="tuple-three-part-nulls"
        ),
        pytest.param((("u.name", None, "last"),), {}, 'ORDER BY "u"."name" NULLS LAST', id="tuple-nulls-only"),
        pytest.param(
            ("u.name",), {"desc": True, "nulls": "last"}, 'ORDER BY "u"."name" DESC NULLS LAST', id="kwarg-desc-nulls"
        ),
        pytest.param(("u.name",), {"nulls": "first"}, 'ORDER BY "u"."name" NULLS FIRST', id="kwarg-nulls-only"),
        pytest.param(
            ("u.name", "asc", "u.id"),
            {"desc": True, "nulls": "last"},
            'ORDER BY "u"."name" NULLS LAST, "u"."id" DESC NULLS LAST',
            id="mixed-explicit-and-kwarg-defaults",
        ),
        pytest.param(('"asc"',), {}, 'ORDER BY "u"."asc"', id="quoted-asc-column"),
        pytest.param(('"asc"', "desc"), {}, 'ORDER BY "u"."asc" DESC', id="quoted-asc-column-desc"),
        pytest.param(("u.asc", "desc"), {}, 'ORDER BY "u"."asc" DESC', id="qualified-asc-column-desc"),
        pytest.param((sql.c("asc"), "desc"), {}, 'ORDER BY "u"."asc" DESC', id="column-expr-asc-desc"),
        pytest.param(("first", "last"), {}, 'ORDER BY "u"."first", "u"."last"', id="columns-named-first-last"),
    ],
)
def test_select_order_by_supports_dx_ordering_forms(
    order_args: tuple[Any, ...], order_kwargs: dict[str, Any], expected_order_clause: str
) -> None:
    """Select.order_by accepts inline, positional, tuple, keyword, and quoted ordering forms."""
    built = sql.select("u.id").from_("users u").order_by(*order_args, **order_kwargs).build(dialect="postgres")
    assert _normalized_sql(built).endswith(expected_order_clause)


def test_select_order_by_positional_asc_sets_explicit_ascending_without_optimization() -> None:
    """Positional 'asc' sets desc=False on the Ordered AST node and emits ASC when unoptimized."""
    query = sql.select("u.id").from_("users u").order_by("u.name", "asc")
    query.enable_optimization = False
    built = query.build(dialect="postgres")
    assert _normalized_sql(built).endswith('ORDER BY "u"."name" ASC')


@pytest.mark.parametrize(
    ("dialect", "quoted_col", "expected_suffix"),
    [
        pytest.param("mysql", "`asc`", "ORDER BY `t`.`asc` DESC", id="mysql-backtick"),
        pytest.param("tsql", "[desc]", "ORDER BY [t].[desc] DESC", id="tsql-bracket"),
    ],
)
def test_select_order_by_respects_builder_dialect_for_quoted_direction_names(
    dialect: str, quoted_col: str, expected_suffix: str
) -> None:
    """Builder dialect flows into order parsing so dialect-quoted asc/desc columns stay valid."""
    built = sql.select("id", dialect=dialect).from_("t").order_by(quoted_col, "desc").build()
    assert _normalized_sql(built).endswith(expected_suffix)


@pytest.mark.parametrize(
    ("bad_args", "bad_kwargs"),
    [
        pytest.param(("asc",), {}, id="leading-asc"),
        pytest.param(("desc",), {}, id="leading-desc"),
        pytest.param(("nulls first",), {}, id="leading-nulls-first"),
        pytest.param(("desc nulls last",), {}, id="leading-desc-nulls-last"),
        pytest.param(("u.name", "desc", "asc"), {}, id="conflicting-positional-dir"),
        pytest.param(("u.name DESC", "asc"), {}, id="conflicting-inline-and-positional-dir"),
        pytest.param(("u.name NULLS FIRST", "nulls last"), {}, id="conflicting-nulls"),
        pytest.param((("u.name", "bogus"),), {}, id="invalid-tuple-direction"),
        pytest.param((("u.name",),), {}, id="single-element-tuple"),
        pytest.param((("u.name", "desc nulls first", "last"),), {}, id="conflicting-tuple-nulls"),
        pytest.param(("u.name",), {"nulls": "middle"}, id="invalid-nulls-kwarg"),
        pytest.param(("u.name",), {"nulls": 5}, id="non-string-nulls-kwarg"),
        pytest.param((("u.name", 5),), {}, id="non-string-tuple-direction"),
        pytest.param((["u.name", "desc"],), {}, id="list-item"),
        pytest.param((("u.name", "desc"), ["u.id"]), {}, id="list-item-after-tuple"),
    ],
)
def test_select_order_by_rejects_invalid_modifiers_without_mutating_builder(
    bad_args: tuple[Any, ...], bad_kwargs: dict[str, Any]
) -> None:
    """Invalid order_by arguments raise SQLBuilderError and leave the builder unmutated."""
    query = sql.select("u.id").from_("users u")
    with pytest.raises(SQLBuilderError):
        query.order_by(*bad_args, **bad_kwargs)
    expr = query.get_expression()
    assert expr is not None
    assert expr.args.get("order") is None


def test_select_order_by_does_not_mutate_caller_ordered_expression() -> None:
    """Applying trailing or keyword NULLS placement leaves caller-owned Ordered nodes unchanged."""
    name_desc = sql.c("name", table="u").desc()
    with_nulls = sql.select("u.id").from_("users u").order_by(name_desc, "nulls last").build(dialect="postgres")
    without_nulls = sql.select("u.id").from_("users u").order_by(name_desc).build(dialect="postgres")
    assert _normalized_sql(with_nulls).endswith('ORDER BY "u"."name" DESC NULLS LAST')
    assert _normalized_sql(without_nulls).endswith('ORDER BY "u"."name" DESC')


@pytest.mark.parametrize(
    ("window_expr", "expected_sql"),
    [
        pytest.param(
            sql.row_number_.partition_by("dept").order_by("salary", "desc").as_("rn"),
            "ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn",
            id="window-builder-positional-desc",
        ),
        pytest.param(
            sql.row_number_.partition_by("dept").order_by("salary", "desc nulls last").as_("rn"),
            "ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC NULLS LAST) AS rn",
            id="window-builder-positional-desc-nulls",
        ),
        pytest.param(
            sql.row_number_.partition_by("dept").order_by(("salary", "desc"), ("id", "asc")).as_("rn"),
            "ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC, id ASC) AS rn",
            id="window-builder-tuples",
        ),
        pytest.param(
            sql.row_number(partition_by="dept", order_by=("salary", "desc")).as_("rn"),
            "ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC) AS rn",
            id="factory-tuple-order",
        ),
        pytest.param(
            sql.sum_over("amount", partition_by="dept", order_by=["created_at", "desc", "id", "asc"]).as_("running"),
            "SUM(amount) OVER (PARTITION BY dept ORDER BY created_at DESC, id ASC) AS running",
            id="factory-list-positional-pairs",
        ),
        pytest.param(
            sql.row_number(partition_by="dept", order_by="salary").as_("rn"),
            "ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary) AS rn",
            id="factory-bare-column",
        ),
        pytest.param(
            sql.row_number(order_by="LOWER(name) DESC").as_("rn"),
            "ROW_NUMBER() OVER (ORDER BY LOWER(name) DESC) AS rn",
            id="factory-expression-string",
        ),
    ],
)
def test_window_order_by_supports_dx_ordering_forms(window_expr: Any, expected_sql: str) -> None:
    """Window builder and factory order_by accept trailing modifiers, inline strings, tuples, and expressions."""
    assert window_expr.sql(dialect="postgres") == expected_sql


@pytest.mark.parametrize(
    ("order_by", "expected_order"),
    [
        pytest.param(sql.c("a-b"), 'ORDER BY "t"."a-b"', id="column-object"),
        pytest.param('"a-b" desc', 'ORDER BY "t"."a-b" DESC', id="quoted-identifier-string"),
        pytest.param("a-b", 'ORDER BY "t"."a" - "t"."b"', id="unquoted-string-is-an-expression"),
    ],
)
def test_window_order_by_strings_are_expressions_and_column_objects_are_identifiers(
    order_by: Any, expected_order: str
) -> None:
    """Window order_by strings parse as SQL expressions; sql.c() and quoted names stay single identifiers."""
    built = sql.select(sql.row_number(order_by=order_by).as_("rn")).from_("t").build()
    assert _normalized_sql(built) == f'SELECT ROW_NUMBER() OVER ({expected_order}) AS "rn" FROM "t" AS "t"'


@pytest.mark.parametrize(
    "bad_call",
    [
        pytest.param(lambda: sql.row_number_.order_by("desc"), id="window-builder-leading-desc"),
        pytest.param(lambda: sql.row_number(order_by="asc"), id="factory-leading-asc"),
        pytest.param(lambda: sql.sum_over("amount", order_by=["salary", "desc", "asc"]), id="factory-conflicting-dir"),
        pytest.param(lambda: sql.row_number(order_by="(SELECT 1)"), id="factory-subquery"),
        pytest.param(lambda: sql.row_number(order_by="id; DROP TABLE t"), id="factory-statement-separator"),
        pytest.param(lambda: sql.row_number(order_by=[["salary", "desc"]]), id="factory-nested-list"),
    ],
)
def test_window_order_by_rejects_invalid_modifiers(bad_call: Any) -> None:
    """Window ordering surfaces reject standalone and conflicting direction modifiers."""
    with pytest.raises(SQLBuilderError):
        bad_call()


@pytest.mark.parametrize(
    "boolean_column", ["u.login_count > 0 AS has_logged_in", "(u.is_active AND u.is_verified) AS can_sign_in"]
)
def test_select_boolean_projection_error_guides_to_raw_or_case(boolean_column: str) -> None:
    """select() explains why boolean projection strings fail and names sql.raw and CASE WHEN."""
    with pytest.raises(SQLBuilderError) as exc_info:
        sql.select("u.id", boolean_column).from_("users u")
    message = str(exc_info.value)
    assert "top-level comparison or AND/OR expression" in message
    assert f"sql.raw({boolean_column!r})" in message
    assert "CASE WHEN" in message


@pytest.mark.parametrize(
    ("projection", "expected_fragment"),
    [
        pytest.param(
            sql.raw("u.login_count > 0 AS has_logged_in"),
            '"u"."login_count" > 0 AS "has_logged_in"',
            id="raw-comparison",
        ),
        pytest.param(
            sql.raw("(u.is_active AND u.is_verified) AS can_sign_in"),
            '( "u"."is_active" AND "u"."is_verified" ) AS "can_sign_in"',
            id="raw-connector",
        ),
        pytest.param(
            "CASE WHEN u.login_count > 0 THEN TRUE ELSE FALSE END AS has_logged_in",
            'CASE WHEN "u"."login_count" > 0 THEN TRUE ELSE FALSE END AS "has_logged_in"',
            id="case-when",
        ),
    ],
)
def test_select_supported_boolean_projections_build(projection: Any, expected_fragment: str) -> None:
    """Documented boolean projection forms build cleanly on PostgreSQL."""
    built = sql.select("u.id", projection).from_("users u").build(dialect="postgres")
    assert expected_fragment in _normalized_sql(built)


def test_select_init_accepts_explicit_query_builder_options_without_var_kwargs() -> None:
    """Select.__init__ exposes explicit QueryBuilder options without **kwargs."""
    signature = inspect.signature(Select.__init__)
    assert all(param.kind is not inspect.Parameter.VAR_KEYWORD for param in signature.parameters.values())
    schema = {"users": {"id": "INT", "name": "TEXT"}}
    query = Select(
        "id",
        "name",
        dialect="postgres",
        schema=schema,
        enable_optimization=False,
        optimize_joins=False,
        optimize_predicates=False,
        simplify_expressions=True,
    ).from_("users")
    assert query.dialect == "postgres"
    assert query.schema == schema
    assert query.enable_optimization is False
    assert query.optimize_joins is False
    assert query.optimize_predicates is False
    assert query.simplify_expressions is True
    assert query._extra_cache_key_state() is None
    query.with_hint("INDEX(users idx_users_name)", dialect="postgres")
    assert query._extra_cache_key_state() == (("INDEX(users idx_users_name)", "statement", None, "postgres", None),)
    built = query.build()
    assert '"id"' in built.sql
    assert '"name"' in built.sql


@pytest.mark.parametrize(
    ("apply_predicate", "expected_where", "expected_params"),
    [
        pytest.param(
            lambda q: q.where_eq("status", "active"), '"t"."status" = %(status)s', {"status": "active"}, id="eq"
        ),
        pytest.param(lambda q: q.where_eq("status", None), '"t"."status" IS NULL', {}, id="eq-none"),
        pytest.param(
            lambda q: q.where_neq("status", "deleted"), '"t"."status" <> %(status)s', {"status": "deleted"}, id="neq"
        ),
        pytest.param(lambda q: q.where_neq("status", None), 'NOT "t"."status" IS NULL', {}, id="neq-none"),
        pytest.param(lambda q: q.where_lt("age", 30), '"t"."age" < %(age)s', {"age": 30}, id="lt"),
        pytest.param(lambda q: q.where_lte("age", 30), '"t"."age" <= %(age)s', {"age": 30}, id="lte"),
        pytest.param(lambda q: q.where_gt("age", 18), '"t"."age" > %(age)s', {"age": 18}, id="gt"),
        pytest.param(lambda q: q.where_gte("age", 18), '"t"."age" >= %(age)s', {"age": 18}, id="gte"),
        pytest.param(
            lambda q: q.where_between("age", 18, 65),
            '"t"."age" BETWEEN %(age_low)s AND %(age_high)s',
            {"age_low": 18, "age_high": 65},
            id="between",
        ),
        pytest.param(lambda q: q.where_like("name", "a%"), '"t"."name" LIKE %(name)s', {"name": "a%"}, id="like"),
        pytest.param(
            lambda q: q.where_like("name", "100!%", escape="!"),
            '"t"."name" LIKE %(name)s ESCAPE \'!\'',
            {"name": "100!%"},
            id="like-escape",
        ),
        pytest.param(
            lambda q: q.where_not_like("name", "%bot%"),
            'NOT "t"."name" LIKE %(name)s',
            {"name": "%bot%"},
            id="not-like",
        ),
        pytest.param(
            lambda q: q.where_ilike("name", "%ada%"), '"t"."name" ILIKE %(name)s', {"name": "%ada%"}, id="ilike"
        ),
        pytest.param(lambda q: q.where_is_null("deleted_at"), '"t"."deleted_at" IS NULL', {}, id="is-null"),
        pytest.param(lambda q: q.where_is_not_null("deleted_at"), 'NOT "t"."deleted_at" IS NULL', {}, id="is-not-null"),
        pytest.param(
            lambda q: q.where_in("id", [1, 2]), '"t"."id" IN (%(id_1)s, %(id_2)s)', {"id_1": 1, "id_2": 2}, id="in"
        ),
        pytest.param(
            lambda q: q.where_not_in("id", [1, 2]),
            'NOT "t"."id" IN (%(id_1)s, %(id_2)s)',
            {"id_1": 1, "id_2": 2},
            id="not-in",
        ),
        pytest.param(
            lambda q: q.where_any("role", ["admin", "owner"]),
            '"t"."role" = ANY( ARRAY[%(role_any_1)s, %(role_any_2)s] )',
            {"role_any_1": "admin", "role_any_2": "owner"},
            id="any",
        ),
        pytest.param(
            lambda q: q.where_not_any("role", ["guest"]),
            'NOT "t"."role" = ANY( ARRAY[%(role)s] )',
            {"role": "guest"},
            id="not-any",
        ),
        pytest.param(
            lambda q: q.where_exists(sql.select("1").from_("u").where_eq("u.id", 7)),
            'EXISTS( ( SELECT 1 AS "1" FROM "u" AS "u" WHERE "u"."id" = %(id)s ) )',
            {"id": 7},
            id="exists",
        ),
        pytest.param(
            lambda q: q.where_not_exists(sql.select("1").from_("u").where_eq("u.id", 7)),
            'NOT EXISTS( ( SELECT 1 AS "1" FROM "u" AS "u" WHERE "u"."id" = %(id)s ) )',
            {"id": 7},
            id="not-exists",
        ),
        pytest.param(
            lambda q: q.where_like_any("name", ["a%", "b%"]),
            '"t"."name" LIKE %(name)s OR "t"."name" LIKE %(name_1)s',
            {"name": "a%", "name_1": "b%"},
            id="like-any",
        ),
    ],
)
def test_where_helpers_attach_predicates_and_bind_parameters(
    apply_predicate: Any, expected_where: str, expected_params: dict[str, Any]
) -> None:
    """Builder-constructed where_* helpers attach expected SQL predicates and parameter bindings."""
    built = apply_predicate(sql.select("t.id").from_("t")).build(dialect="postgres")
    assert _normalized_sql(built) == f'SELECT "t"."id" AS "id" FROM "t" AS "t" WHERE {expected_where}'
    assert built.parameters == expected_params


@pytest.mark.parametrize(
    "bad_condition",
    [
        pytest.param("id = 1; DROP TABLE t", id="raw-string-multi-statement"),
        pytest.param("DROP TABLE t", id="raw-string-ddl"),
        pytest.param(exp.Drop(this=exp.to_table("t"), kind="TABLE"), id="exp-drop"),
        pytest.param(exp.Command(this="DROP", expression="TABLE t"), id="exp-command"),
        pytest.param(exp.Insert(this=exp.to_table("t")), id="exp-dml"),
        pytest.param(SQL("DROP TABLE t"), id="sql-ddl"),
    ],
)
def test_where_rejects_forbidden_statement_nodes(bad_condition: Any) -> None:
    """where() rejects forbidden DDL, DML, and Command nodes across string, SQL, and AST inputs."""
    with pytest.raises(SQLBuilderError):
        sql.select("id").from_("t").where(bad_condition)


@pytest.mark.parametrize(
    ("condition", "expected_fragment", "expected_params"),
    [
        pytest.param("id = 1", '"t"."id" = 1', {}, id="raw-string"),
        pytest.param(("id", 5), '"t"."id" = %(id)s', {"id": 5}, id="tuple-pair"),
        pytest.param(("id", ">=", 5), '"t"."id" >= %(id)s', {"id": 5}, id="tuple-triple"),
        pytest.param(Column("id") == 9, '"t"."id" = %(where_param_1)s', {"where_param_1": 9}, id="column-expression"),
        pytest.param(SQL("id = :uid", {"uid": 11}), '"t"."id" = %(uid)s', {"uid": 11}, id="sql-object"),
        pytest.param(
            exp.alias_(exp.EQ(this=exp.column("id"), expression=exp.Literal.number(3)), "flag"),
            '"t"."id" = 3',
            {},
            id="aliased-expr-unwrapped",
        ),
    ],
)
def test_where_accepts_supported_input_forms_and_unwraps_alias(
    condition: Any, expected_fragment: str, expected_params: dict[str, Any]
) -> None:
    """where() handles raw strings, tuples, ColumnExpression, SQL, and unwrapped exp.Alias nodes."""
    built = sql.select("id").from_("t").where(condition).build(dialect="postgres")
    assert _normalized_sql(built) == f'SELECT "t"."id" AS "id" FROM "t" AS "t" WHERE {expected_fragment}'
    assert built.parameters == expected_params


@pytest.mark.parametrize(
    ("column", "expected_param_name"),
    [
        pytest.param("name", "name", id="bare-column"),
        pytest.param("t.name", "name", id="qualified-column"),
        pytest.param(exp.column("name", table="t"), "name", id="exp-column"),
        pytest.param("LOWER(name)", "lower_name", id="function-column"),
    ],
)
def test_where_eq_and_where_like_derive_parameter_name_from_single_column_parse(
    column: Any, expected_param_name: str
) -> None:
    """Single-pass column parsing derives identical parameter names for eq and like predicates."""
    eq_built = sql.select("id").from_("t").where_eq(column, "alice").build(dialect="postgres")
    like_built = sql.select("id").from_("t").where_like(column, "a%").build(dialect="postgres")
    assert eq_built.parameters == {expected_param_name: "alice"}
    assert like_built.parameters == {expected_param_name: "a%"}


@pytest.mark.parametrize("method", ["build", "to_statement"], ids=["build", "to-statement"])
def test_select_lazy_shape_warm_cache_hit_avoids_ast_allocation(monkeypatch: pytest.MonkeyPatch, method: str) -> None:
    """Warm 6-clause Select chains hit the builder cache without materializing an AST."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    def make_query(status: str, min_age: int) -> Select:
        return (
            sql
            .select("id", "name")
            .from_("users")
            .where_eq("status", status)
            .where_gt("age", min_age)
            .order_by("created_at", desc=True)
            .limit(10)
            .offset(5)
        )

    assert Select._SUPPORTS_LAZY_SHAPE is True
    assert "_SUPPORTS_LAZY_SHAPE" in Select.__dict__
    assert "_initialize_expression" in Select.__dict__
    assert "_materialize_expression" in Select.__dict__

    cold_builder = make_query("active", 18)
    assert cold_builder._raw_expr is None
    assert cold_builder._shape_valid is True

    cold_result = cold_builder.build() if method == "build" else cold_builder.to_statement()
    assert cold_builder._raw_expr is None
    assert cold_builder._shape_valid is True

    warm_builder = make_query("pending", 30)
    assert warm_builder._raw_expr is None

    def fail_materialize(self: Select) -> exp.Select:
        msg = "Warm cache hit must not materialize SQLGlot AST"
        raise AssertionError(msg)

    monkeypatch.setattr(Select, "_materialize_expression", fail_materialize)
    warm_result = warm_builder.build() if method == "build" else warm_builder.to_statement()

    assert warm_builder._raw_expr is None
    assert warm_builder._shape_valid is True
    assert warm_result.sql == cold_result.sql
    if isinstance(warm_result, SQL):
        assert warm_result.named_parameters == {"status": "pending", "age": 30}
    else:
        assert warm_result.parameters == {"status": "pending", "age": 30}
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)


@pytest.mark.parametrize("method", ["build", "to_statement"], ids=["build", "to-statement"])
def test_select_chaining_after_cold_build_preserves_lazy_shape_and_emits_updated_sql(
    monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    """Chaining fluent clauses after a cold build updates _shape_ops and emits the expanded query."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    builder = sql.select("id", "name").from_("users").where_eq("status", "active")
    first = builder.build() if method == "build" else builder.to_statement()
    assert builder._raw_expr is None
    assert builder._shape_valid is True

    builder.where_eq("role", "admin").order_by("id").limit(5)
    assert builder._raw_expr is None
    assert builder._shape_valid is True

    second = builder.build() if method == "build" else builder.to_statement()
    assert second.sql != first.sql
    assert "role" in second.sql
    assert "LIMIT 5" in second.sql
    assert builder.parameters == {"status": "active", "role": "admin"}


def test_select_get_expression_materializes_and_invalidates_lazy_shape_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Accessing get_expression() materializes _raw_expr, clears _shape_ops, and reflects AST mutations."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    builder = sql.select("id").from_("users").where_eq("status", "active")
    initial_sql = builder.build().sql
    assert builder._raw_expr is None
    assert builder._shape_valid is True

    expr = builder.get_expression()
    assert isinstance(expr, exp.Select)
    assert builder._raw_expr is expr
    assert builder._shape_valid is False
    assert builder._shape_ops is None

    expr.where(exp.EQ(this=exp.column("tenant_id"), expression=exp.Literal.number(7)), copy=False)
    mutated_sql = builder.build().sql
    assert mutated_sql != initial_sql
    assert "tenant_id" in mutated_sql


@pytest.mark.parametrize(
    ("table", "alias"),
    [
        pytest.param("users; DROP TABLE x", None, id="semicolon-injection"),
        pytest.param("invalid table!", None, id="invalid-table-chars"),
        pytest.param("users", "as", id="reserved-alias-keyword"),
        pytest.param("users", "u; DROP TABLE x", id="invalid-alias-injection"),
    ],
)
def test_select_from_rejects_invalid_table_or_alias_eagerly(table: str, alias: str | None) -> None:
    """Invalid table or alias strings raise SQLBuilderError immediately at from_()."""
    with pytest.raises(SQLBuilderError):
        sql.select("id").from_(table, alias=alias)


def test_where_and_or_where_parse_with_builder_dialect_and_pyformat_params() -> None:
    """where() and or_where() parse %s and dialect operators using the builder dialect."""
    query = (
        sql
        .select("id", dialect="postgres")
        .from_("items")
        .where("tags @> %s", ["a"])
        .or_where("meta @> %s", {"k": "v"})
    )
    built = query.build()
    assert "@>" in built.sql
    assert list(built.parameters.values()) == [["a"], {"k": "v"}]

    mysql_query = sql.select("id", dialect="mysql").from_("items").where("`rank` = %s", 3)
    mysql_built = mysql_query.build()
    assert "`rank`" in mysql_built.sql
    assert list(mysql_built.parameters.values()) == [3]


def test_at_parameter_renaming_avoids_collisions_with_where_and_cte() -> None:
    """@name placeholders rename cleanly when colliding with existing parameters or CTEs."""
    cte = sql.select("id", dialect="tsql").from_("roots").where("root_id = @id", id=9)
    query = (
        sql.select("id", dialect="tsql").with_cte("r", cte).from_("t").where_eq("id", 1).where("parent_id = @id", id=2)
    )
    built = query.build()
    assert built.parameters == {"r_id": 9, "id": 1, "id_1": 2}
    assert "@r_id" in built.sql
    assert "@id_1" in built.sql


def test_pivot_and_unpivot_attach_to_from_clause() -> None:
    """pivot() and unpivot() attach Pivot nodes to the Select from_ clause."""
    pivoted = sql.select("*", dialect="oracle").from_("sales").pivot("sum", "amount", "quarter", ["Q1", "Q2"]).build()
    assert "PIVOT" in pivoted.sql.upper()
    assert "Q1" in pivoted.sql

    unpivoted = sql.select("*", dialect="oracle").from_("sales").unpivot("val", "col", ["q1", "q2"]).build()
    assert "UNPIVOT" in unpivoted.sql.upper()


def test_table_hint_does_not_corrupt_quoted_identifiers() -> None:
    """Table hints attach in FROM/JOIN clauses without embedding comments inside quoted identifiers."""
    built = (
        sql
        .select("id", dialect="postgres")
        .from_("users")
        .with_hint("SeqScan(users)", location="table", table="users")
        .build()
    )
    assert '"/*+' not in built.sql
    assert 'FROM /*+ SeqScan(users) */ "users"' in built.sql


def test_having_and_case_when_accept_column_expression_and_sql() -> None:
    """having() and Case.when() accept ColumnExpression and SQL objects with parameter propagation."""
    case_expr = sql.case().when(SQL("a > :n", {"n": 1}), "high").when(sql.c.a < 0, "low").else_("mid")
    query = (
        sql
        .select("dept", case_expr.as_("bucket"), dialect="postgres")
        .from_("t")
        .group_by("dept")
        .having(sql.c.id.count() > 2)
        .having(SQL("SUM(a) > :total", {"total": 10}))
    )
    built = query.build()
    assert "COUNT" in built.sql
    assert "SUM" in built.sql
    assert built.parameters == {"n": 1, "total": 10}


def test_where_like_resolves_expression_values_like_ilike_and_not_like() -> None:
    """where_like() and or_where_like() resolve expression operands instead of binding them as parameters."""
    query = (
        sql
        .select("id", dialect="postgres")
        .from_("users")
        .where_like("name", sql.func("concat", "%", "a"))
        .or_where_like("email", sql.c.pattern)
    )
    built = query.build()
    assert "LIKE '%' || 'a'" in built.sql
    assert 'LIKE "users"."pattern"' in built.sql
    assert built.parameters == {}


@pytest.mark.parametrize("op", ["union", "intersect", "except_"])
def test_set_operations_preserve_ctes_recursive_and_hints(op: str) -> None:
    """union(), intersect(), and except_() preserve operand CTEs, RECURSIVE, and hints."""
    left = (
        sql
        .select("id", dialect="postgres")
        .from_("c")
        .with_cte("c", "SELECT 1 AS id", recursive=True)
        .with_hint("SeqScan(c)", location="table", table="c")
    )
    right = (
        sql
        .select("id", dialect="postgres")
        .from_("d")
        .with_cte("d", "SELECT 2 AS id")
        .with_hint("SeqScan(d)", location="table", table="d")
    )
    combined = getattr(left, op)(right)
    assert set(combined.with_ctes) == {"c", "d"}
    built = combined.build()
    assert "WITH RECURSIVE" in built.sql
    assert "/*+ SeqScan(c) */" in built.sql
    assert "/*+ SeqScan(d) */" in built.sql
