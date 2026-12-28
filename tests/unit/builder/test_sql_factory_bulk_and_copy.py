"""Unit tests for SQL factory functionality including parameter binding fixes and new features."""

import inspect
import subprocess
import sys
from collections.abc import Callable
from decimal import Decimal
from typing import Any, cast

import pytest
from sqlglot import exp

from sqlspec import sql
from sqlspec.builder import (
    AggregateExpression,
    Column,
    Explain,
    Select,
    SQLFactory,
    build_copy_from_statement,
    build_copy_to_statement,
)
from sqlspec.builder._expression_wrappers import (
    ConversionExpression,
    ExpressionWrapper,
    FunctionExpression,
    MathExpression,
    StringExpression,
)
from sqlspec.builder._join import create_join_builder
from sqlspec.core import SQL
from sqlspec.exceptions import SQLBuilderError


def test_lag_method_basic() -> None:
    """Test lag() method generates LAG() OVER()."""
    lag_expr = sql.lag("salary", order_by="hire_date")
    built = str(lag_expr)
    assert "LAG" in built.upper()
    assert "salary" in built.lower()
    assert "OVER" in built.upper()


def test_lag_method_with_offset() -> None:
    """Test lag() method with custom offset."""
    lag_expr = sql.lag("price", offset=3, order_by="date")
    built = str(lag_expr)
    assert "LAG" in built.upper()
    assert "price" in built.lower()
    assert "3" in built


def test_lag_method_with_default() -> None:
    """Test lag() method with default value."""
    lag_expr = sql.lag("value", default=0, order_by="id")
    built = str(lag_expr)
    assert "LAG" in built.upper()
    assert "value" in built.lower()
    assert "0" in built


def test_lag_method_with_partition() -> None:
    """Test lag() method with partition_by."""
    lag_expr = sql.lag("amount", partition_by="department", order_by="date")
    built = str(lag_expr)
    assert "LAG" in built.upper()
    assert "PARTITION BY" in built.upper()
    assert "department" in built.lower()


def test_lead_method_basic() -> None:
    """Test lead() method generates LEAD() OVER()."""
    lead_expr = sql.lead("salary", order_by="hire_date")
    built = str(lead_expr)
    assert "LEAD" in built.upper()
    assert "salary" in built.lower()
    assert "OVER" in built.upper()


def test_lead_method_with_offset() -> None:
    """Test lead() method with custom offset."""
    lead_expr = sql.lead("price", offset=2, order_by="date")
    built = str(lead_expr)
    assert "LEAD" in built.upper()
    assert "price" in built.lower()
    assert "2" in built


def test_lead_method_with_default() -> None:
    """Test lead() method with default value."""
    lead_expr = sql.lead("value", default=0, order_by="id")
    built = str(lead_expr)
    assert "LEAD" in built.upper()
    assert "value" in built.lower()
    assert "0" in built


def test_lead_method_with_partition() -> None:
    """Test lead() method with partition_by."""
    lead_expr = sql.lead("amount", partition_by="category", order_by="timestamp")
    built = str(lead_expr)
    assert "LEAD" in built.upper()
    assert "PARTITION BY" in built.upper()
    assert "category" in built.lower()


def test_lag_lead_in_select() -> None:
    """Test using lag() and lead() in a SELECT statement."""
    query = sql.select(
        "date",
        "price",
        sql.lag("price", order_by="date").as_("prev_price"),
        sql.lead("price", order_by="date").as_("next_price"),
    ).from_("stocks")
    stmt = query.build()
    assert "LAG" in stmt.sql.upper()
    assert "LEAD" in stmt.sql.upper()
    assert "prev_price" in stmt.sql.lower()
    assert "next_price" in stmt.sql.lower()


def test_builder_cache_key_cache_key_does_not_render_expression_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    query = sql.select("*").from_("users").where_eq("id", 1)

    def fail_sql_render(*args: object, **kwargs: object) -> str:
        msg = "cache key must hash the expression structurally"
        raise AssertionError(msg)

    monkeypatch.setattr(exp.Expression, "sql", fail_sql_render)
    cache_key = query._cache_key()
    assert isinstance(cache_key, tuple)
    assert cache_key[0] in {"builder", "shape"}


def test_native_layout_wave3_expression_wrappers_are_slotted_and_functional() -> None:
    """Expression wrappers should not allocate instance dicts after slotting."""
    wrappers = (
        ExpressionWrapper(exp.column("x")),
        AggregateExpression(exp.Count(this=exp.Star())),
        FunctionExpression(exp.Anonymous(this="fn", expressions=[])),
        MathExpression(exp.Round(this=exp.column("x"))),
        StringExpression(exp.Upper(this=exp.column("name"))),
        ConversionExpression(exp.Cast(this=exp.column("x"), to=exp.DataType(this=exp.DataType.Type.INT))),
    )
    for wrapper in wrappers:
        assert isinstance(wrapper.expression, exp.Expression)
    alias = wrappers[1].as_("total")
    assert isinstance(alias, exp.Alias)
    assert alias.alias == "total"
    with pytest.raises(AttributeError):
        cast("Any", wrappers[1]).dynamic_attr = "nope"


def test_join_builder_unknown_join_type_falls_back_to_inner_join() -> None:
    """JoinBuilder.on() with an unrecognized join type builds a plain inner join."""
    join_expr = create_join_builder("semi")("orders", alias="o").on("orders.user_id = users.id")

    assert isinstance(join_expr, exp.Join)
    assert join_expr.args.get("side") is None
    assert join_expr.args.get("kind") is None
    assert join_expr.args.get("on") is not None


def test_join_builder_known_join_types_match_join_for_type() -> None:
    """JoinBuilder.on() renders each supported join type with its canonical side/kind."""
    expected = {
        "inner join": (None, None),
        "left join": ("LEFT", None),
        "right join": ("RIGHT", None),
        "full join": ("FULL", "OUTER"),
        "cross join": (None, "CROSS"),
    }
    for join_type, (side, kind) in expected.items():
        join_expr = create_join_builder(join_type)("orders").on("orders.user_id = users.id")
        assert join_expr.args.get("side") == side, join_type
        assert join_expr.args.get("kind") == kind, join_type


def test_build_and_to_statement_parity() -> None:
    hinted = sql.select("*").from_("users").with_hint("INDEX(users idx_users_id)", location="table", table="users")
    assert "/*+ INDEX(users idx_users_id) */" in hinted.build().sql
    assert "/*+ INDEX(users idx_users_id) */" in hinted.to_statement().sql

    with pytest.raises(SQLBuilderError):
        sql.delete().to_statement()
    with pytest.raises(SQLBuilderError):
        sql.update("users").to_statement()
    with pytest.raises(SQLBuilderError):
        sql.merge("users", dialect="mysql").using("src", alias="s").on("users.id = s.id").to_statement()


def test_merge_binds_strings_and_renders_explicit_columns() -> None:
    merge_stmt = (
        sql
        .merge("users", dialect="postgres")
        .using("staging", alias="src")
        .on("users.id = src.id")
        .when_matched_then_update(status="src.status", name=sql.raw("src.name"))
        .when_not_matched_then_insert(columns=["id", "status"], values=[sql.raw("src.id"), "src.status"])
        .build()
    )
    assert " ".join(merge_stmt.sql.split()) == (
        'MERGE INTO users USING "staging" AS "src" ON ( "users"."id" = "src"."id" ) '
        'WHEN MATCHED THEN UPDATE SET "status" = %(status)s, "name" = "src"."name" '
        'WHEN NOT MATCHED THEN INSERT ("id", "status") VALUES ("src"."id", %(status_1)s)'
    )
    assert merge_stmt.parameters == {"status": "src.status", "status_1": "src.status"}


def test_column_expression_boolean_combinators_do_not_mutate_operands() -> None:
    cond_a = sql.column("a") == 1
    cond_b = sql.column("b") == 2
    cond_c = sql.column("c") == 3
    _ = cond_a & cond_b
    _ = cond_a | cond_c
    _ = ~cond_a
    assert cond_a.sqlglot_expression.parent is None


def test_vector_distance_postgres_spangres_mysql_oracle() -> None:
    col = sql.column("embedding_array")
    pg_sql = col.vector_distance([1.0, 2.0], metric="euclidean").sqlglot_expression.sql(dialect="postgres")
    assert "CAST(ARRAY[1.0, 2.0] AS VECTOR)" in pg_sql

    spangres_sql = col.vector_distance([1.0, 2.0], metric="cosine").sqlglot_expression.sql(dialect="spangres")
    assert "COSINE_DISTANCE" in spangres_sql

    mysql_col_sql = col.vector_distance(sql.column("other_array"), metric="cosine").sqlglot_expression.sql(
        dialect="mysql"
    )
    assert "STRING_TO_VECTOR" not in mysql_col_sql

    oracle_col_sql = col.vector_distance(sql.column("other_array"), metric="cosine").sqlglot_expression.sql(
        dialect="oracle"
    )
    assert "TO_VECTOR" not in oracle_col_sql


def test_subquery_embedding_preserves_ctes_and_renames_colliding_params() -> None:
    cte_sub = (
        sql
        .select("id")
        .from_("active_u")
        .with_cte("active_u", sql.select("id").from_("users").where_eq("status", "active"))
        .where_eq("status", "verified")
    )
    ins_stmt = sql.insert("archive").columns("id").from_select(cte_sub).build()
    assert "WITH" in ins_stmt.sql
    assert len(ins_stmt.parameters) == 2

    upd_sub = sql.select("name").from_("profiles").where_eq("status", "Override")
    upd_stmt = sql.update("users").set("status", " initial ").set("name", upd_sub).build()
    assert len(upd_stmt.parameters) == 2
    assert set(upd_stmt.parameters.values()) == {" initial ", "Override"}


def test_positional_where_placeholders_and_show_parameters() -> None:
    qmark_stmt = sql.select("*").from_("users").where("a = ? AND b = ?", 10, 20).build()
    assert list(qmark_stmt.parameters.values()) == [10, 20]

    mixed_stmt = sql.select("*").from_("users").where("x = :named AND a = $1", 99, named="foo").build()
    assert mixed_stmt.parameters == {"named": "foo", "param_1": 99}
    assert ":param_1" in mixed_stmt.sql

    builder = sql.select("*").from_("users")
    builder.set_expression(exp.maybe_parse("SELECT * FROM users WHERE a = :p1 AND b = :p10") or exp.Select())
    builder.set_parameters({"p1": "x'y", "p10": "ten", "p": "base", "p_10": "ten_u"})
    rendered = builder.to_sql(show_parameters=True)
    assert "'x''y'" in rendered
    assert "'ten'" in rendered
    assert "'x''y'0" not in rendered
    _, next_name = builder.add_parameter("eleven", name=builder.generate_unique_parameter_name("p"))
    assert next_name == "p_11"


def test_explain_oracle_and_factory_dialect_preservation() -> None:
    explain_stmt = Explain("SELECT * FROM users", dialect="oracle").build()
    assert explain_stmt.sql.startswith("EXPLAIN PLAN FOR ")

    pg_factory = SQLFactory(dialect="postgresql")
    returning_stmt = pg_factory("INSERT INTO users (name) VALUES ('Alice') RETURNING id")
    assert returning_stmt.statement_config.dialect == "postgres"
    trunc = sql.truncate("users", dialect="postgresql")
    assert trunc.dialect_name == "postgres"


@pytest.mark.parametrize(
    ("condition_factory", "expected_where"),
    [
        (lambda a, b: (a >= 1) & ((b == 1) | (b == 2)), "a >= :p1 AND (b = :p2 OR b = :p3)"),
        (lambda a, b: ((b == 1) | (b == 2)) & (a >= 1), "(b = :p1 OR b = :p2) AND a >= :p3"),
        (lambda a, b: (a >= 1) | ((b == 1) & (b == 2)), "a >= :p1 OR b = :p2 AND b = :p3"),
        (lambda a, b: ~((a == 1) | (b == 2)), "NOT (a = :p1 OR b = :p2)"),
        (lambda a, b: ~(a == 1), "NOT a = :p1"),
    ],
    ids=["and_with_or_right", "and_with_or_left", "or_with_and", "not_over_or", "not_over_comparison"],
)
def test_column_expression_boolean_combinators_preserve_precedence(
    condition_factory: "Callable[[Column, Column], Any]", expected_where: str
) -> None:
    query = sql.select("*").from_("t").where(condition_factory(Column("a"), Column("b")))
    query.enable_optimization = False
    built = query.build()
    rendered = " ".join(built.sql.split()).replace('"', "").replace("( ", "(").replace(" )", ")")
    for index, name in enumerate(built.parameters, start=1):
        rendered = rendered.replace(f":{name}", f":p{index}")
    assert rendered.endswith(f"WHERE {expected_where}")


@pytest.mark.parametrize(
    ("dialect", "expected_condition"),
    [(None, "c = ANY(ARRAY(:c_any_1, :c_any_2))"), ("postgres", "c = ANY(ARRAY[%(c_any_1)s, %(c_any_2)s])")],
    ids=["default", "postgres"],
)
def test_where_any_with_values_renders_array_operand(dialect: "str | None", expected_condition: str) -> None:
    query = sql.select("*", dialect=dialect).from_("t").where_any("c", [1, 2])
    query.enable_optimization = False
    rendered = " ".join(query.build().sql.split()).replace('"', "").replace("( ", "(").replace(" )", ")")
    assert rendered.endswith(f"WHERE {expected_condition}")


def test_where_not_any_negates_any_comparison() -> None:
    query = sql.select("*").from_("t").where_not_any("c", [1, 2])
    query.enable_optimization = False
    rendered = " ".join(query.build().sql.split()).replace('"', "").replace("( ", "(").replace(" )", ")")
    assert rendered.endswith("WHERE NOT c = ANY(ARRAY(:c_not_any_1, :c_not_any_2))")


@pytest.mark.parametrize(
    ("condition", "expected_having", "expected_parameters"),
    [
        (("COUNT(*)", ">", 5), "COUNT(*) > :count", {"count": 5}),
        (("SUM(o.amount)", ">=", 10), "SUM(o.amount) >= :sum_o_amount", {"sum_o_amount": 10}),
        (("total", 7), "total = :total", {"total": 7}),
    ],
    ids=["count_star", "qualified_sum", "column_pair"],
)
def test_having_tuple_condition_binds_named_parameter(
    condition: "tuple[Any, ...]", expected_having: str, expected_parameters: "dict[str, Any]"
) -> None:
    query = sql.select("dept").from_("t").group_by("dept").having(condition)
    query.enable_optimization = False
    built = query.build()
    rendered = " ".join(built.sql.split()).replace('"', "")
    assert rendered.endswith(f"HAVING {expected_having}")
    assert built.parameters == expected_parameters


def test_exists_subquery_merges_subquery_parameters() -> None:
    subquery = sql.select("1").from_("orders").where(("total", ">", 100))
    query = sql.select("*").from_("users").where(("total", "=", 5)).where(sql.exists_(subquery))

    built = query.build()

    assert built.parameters == {"total": 5, "total_1": 100}
    assert ":total_1" in built.sql
    assert "EXISTS" in built.sql


@pytest.mark.parametrize(
    ("placeholder_style", "expected_values"),
    [("?", "(?, ?, ?)"), ("%s", "(%s, %s, %s)"), (":1", "(:1, :2, :3)"), ("$1", "($1, $2, $3)")],
    ids=["qmark", "format", "oracle_numeric", "postgres_numeric"],
)
def test_bulk_insert_renders_positional_placeholders(placeholder_style: str, expected_values: str) -> None:
    rendered = sql.bulk_insert("events", 3, placeholder_style=placeholder_style).expression.sql()
    assert rendered == f"INSERT INTO events VALUES {expected_values}"


def test_bulk_insert_supports_schema_qualified_table_and_validates_inputs() -> None:
    """bulk_insert parses schema-qualified table names and validates column count and placeholder style."""
    rendered = sql.bulk_insert("analytics.events", 2, placeholder_style="$1").expression.sql()
    assert rendered == "INSERT INTO analytics.events VALUES ($1, $2)"

    with pytest.raises(SQLBuilderError, match="column_count"):
        sql.bulk_insert("events", 0)
    with pytest.raises(SQLBuilderError, match="column_count"):
        sql.bulk_insert("events", True)  # type: ignore[arg-type]
    with pytest.raises(SQLBuilderError, match="placeholder_style"):
        sql.bulk_insert("events", 2, placeholder_style=":name")
    with pytest.raises(SQLBuilderError, match="alias"):
        sql.bulk_insert("events AS e", 2)


@pytest.mark.parametrize(
    ("condition_factory", "expected_fragment"),
    [
        (lambda sub: sql.exists_(sub), "EXISTS"),
        (lambda sub: exp.Not(this=sql.exists_(sub)), "NOT EXISTS"),
        (lambda sub: Column("salary") > sql.any_(sub), "> ANY"),
        (lambda sub: Column("salary") > sql.all_(sub), "> ALL"),
        (lambda sub: exp.EQ(this=exp.column("dept_id"), expression=sql.any_(sub)), "= ANY"),
    ],
    ids=["exists", "not_exists", "column_gt_any", "column_gt_all", "raw_eq_any"],
)
def test_subquery_fragments_merge_subquery_parameters(
    condition_factory: "Callable[[Select], Any]", expected_fragment: str
) -> None:
    subquery = sql.select("salary").from_("employees").where(("dept", "=", "eng"))
    query = sql.select("*").from_("staff").where(("dept", "=", "ops")).where(condition_factory(subquery))
    query.enable_optimization = False

    built = query.build()

    assert built.parameters == {"dept": "ops", "dept_1": "eng"}
    assert ":dept_1" in built.sql
    assert expected_fragment in " ".join(built.sql.split()).replace('"', "")


def test_subquery_fragment_reuse_does_not_mutate_fragment() -> None:
    subquery = sql.select("1").from_("orders").where(("total", ">", 100))
    fragment = sql.exists_(subquery)
    first = sql.select("*").from_("users").where(("total", "=", 1)).where(fragment).build()
    second = sql.select("*").from_("users").where(fragment).build()

    assert first.parameters == {"total": 1, "total_1": 100}
    assert second.parameters == {"total": 100}
    assert ":total" in second.sql


def test_in_fragment_without_left_operand_raises() -> None:
    subquery = sql.select("id").from_("vip_users")
    with pytest.raises(SQLBuilderError, match=r"where_in"):
        sql.select("*").from_("users").where(sql.in_(subquery))


@pytest.mark.parametrize(
    ("apply_condition", "expected_where"),
    [
        (lambda q: q.where_eq("deleted_at", None), "deleted_at IS NULL"),
        (lambda q: q.where_neq("deleted_at", None), "NOT deleted_at IS NULL"),
        (lambda q: q.where(("deleted_at", None)), "deleted_at IS NULL"),
        (lambda q: q.where(("deleted_at", "=", None)), "deleted_at IS NULL"),
        (lambda q: q.where(("deleted_at", "!=", None)), "NOT deleted_at IS NULL"),
        (lambda q: q.where_eq("id", 1).or_where_eq("deleted_at", None), "id = :id OR deleted_at IS NULL"),
        (lambda q: q.where_eq("id", 1).or_where_neq("deleted_at", None), "id = :id OR NOT deleted_at IS NULL"),
    ],
    ids=["where_eq", "where_neq", "pair", "eq_tuple", "neq_tuple", "or_where_eq", "or_where_neq"],
)
def test_equality_with_none_renders_null_predicate(
    apply_condition: "Callable[[Select], Select]", expected_where: str
) -> None:
    query = sql.select("*").from_("users")
    query.enable_optimization = False
    built = apply_condition(query).build()
    assert " ".join(built.sql.split()).replace('"', "").endswith(f"WHERE {expected_where}")
    assert None not in built.parameters.values()


@pytest.mark.parametrize(
    ("column", "dialect", "expected"),
    [
        ("status", None, 'WHERE NOT "t"."status" = ANY( ARRAY(:where_param_1, :where_param_2) )'),
        ("status", "postgres", 'WHERE NOT "t"."status" = ANY( ARRAY[%(where_param_1)s, %(where_param_2)s] )'),
        ("t.status", None, 'WHERE NOT "t"."status" = ANY( ARRAY(:where_param_1, :where_param_2) )'),
        (Column("status"), None, 'WHERE NOT "t"."status" = ANY( ARRAY(:where_param_1, :where_param_2) )'),
        (exp.column("status"), None, 'WHERE NOT "t"."status" = ANY( ARRAY(:where_param_1, :where_param_2) )'),
    ],
    ids=["name", "name_postgres", "qualified_name", "column_object", "sqlglot_column"],
)
def test_not_any_with_values_renders_negated_any_condition(column: Any, dialect: str | None, expected: str) -> None:
    built = sql.select("*").from_("t").where(sql.not_any_(column, ["banned", "suspended"])).build(dialect=dialect)

    assert " ".join(built.sql.split()).endswith(expected)
    assert built.parameters == {"where_param_1": "banned", "where_param_2": "suspended"}


def test_not_any_without_optimization_wraps_any_comparison_in_not() -> None:
    condition = sql.not_any_("status", ["banned"])

    assert condition.sqlglot_expression.sql() == "NOT status = ANY(ARRAY('banned'))"


def test_not_any_matches_column_not_any() -> None:
    from_factory = sql.select("*").from_("t").where(sql.not_any_("status", [1, 2])).build()
    from_column = sql.select("*").from_("t").where(Column("status").not_any_([1, 2])).build()

    assert from_factory.sql == from_column.sql
    assert from_factory.parameters == from_column.parameters


@pytest.mark.parametrize("dialect", [None, "postgres"], ids=["default", "postgres"])
def test_not_any_with_subquery_keeps_all_comparison_and_merges_parameters(dialect: str | None) -> None:
    banned = sql.select("user_id").from_("bans").where_gt("severity", 3)

    query = sql.select("*").from_("users").where_gt("severity", 1).where(sql.not_any_("id", banned))
    default_built = query.build(dialect=dialect)
    default_rendered = " ".join(default_built.sql.split())

    assert default_built.parameters == {"severity": 1, "severity_1": 3}
    assert 'NOT "users"."id" = ANY( SELECT "bans"."user_id"' in default_rendered
    assert "LEFT JOIN" not in default_rendered

    query.simplify_expressions = True
    built = query.build(dialect=dialect)
    rendered = " ".join(built.sql.split())

    assert built.parameters == {"severity": 1, "severity_1": 3}
    assert '"users"."id" <> ALL ( SELECT "bans"."user_id"' in rendered
    assert "LEFT JOIN" not in rendered


def test_not_any_subquery_fragment_is_reusable() -> None:
    fragment = sql.not_any_("id", sql.select("user_id").from_("bans").where_gt("severity", 3))

    first = sql.select("*").from_("a").where(fragment).build()
    second = sql.select("*").from_("b").where(fragment).build()

    assert first.parameters == {"severity": 3}
    assert second.parameters == {"severity": 3}


def test_not_any_composes_with_boolean_operators() -> None:
    condition = sql.not_any_("status", ["banned"]) & (Column("age") >= 18)

    built = sql.select("*").from_("t").where(condition).build()
    rendered = " ".join(built.sql.split())

    assert 'NOT "t"."status" = ANY( ARRAY(:where_param_1) )' in rendered
    assert '"t"."age" >= :where_param_2' in rendered
    assert built.parameters == {"where_param_1": "banned", "where_param_2": 18}


@pytest.mark.parametrize(
    ("decimals", "expected_sql"),
    [(2, "ROUND(price, 2)"), ("2", "ROUND(price, 2)"), ("0", "ROUND(price)"), (0.5, "ROUND(price, 0.5)")],
    ids=["int", "int-str", "zero-str", "float"],
)
def test_round_coerces_numeric_decimals(decimals: Any, expected_sql: str) -> None:
    """sql.round accepts numeric ints, finite floats, and numeric strings."""
    assert sql.round("price", decimals).expression.sql(dialect="postgres") == expected_sql


@pytest.mark.parametrize(
    "bad_numeric", [True, False, "2 OR 1=1", "abc", "", "   ", None, float("nan"), float("inf"), "nan", "inf"]
)
def test_round_lag_and_lead_reject_bool_and_non_numeric_arguments(bad_numeric: Any) -> None:
    """sql.round, sql.lag, and sql.lead reject booleans, non-finite floats, and non-numeric strings."""
    with pytest.raises(SQLBuilderError):
        sql.round("price", bad_numeric)

    with pytest.raises(SQLBuilderError):
        sql.lag("price", offset=bad_numeric, order_by="id")

    with pytest.raises(SQLBuilderError):
        sql.lead("price", offset=bad_numeric, order_by="id")


@pytest.mark.parametrize(
    ("fn", "offset", "expected_prefix"),
    [
        (lambda o: sql.lag("price", offset=o, order_by="id"), "3", "LAG(price, 3)"),
        (lambda o: sql.lead("price", offset=o, order_by="id"), "4", "LEAD(price, 4)"),
    ],
    ids=["lag-str", "lead-str"],
)
def test_lag_and_lead_coerce_numeric_string_offsets(
    fn: Callable[[Any], FunctionExpression], offset: str, expected_prefix: str
) -> None:
    """sql.lag and sql.lead coerce numeric string offsets."""
    assert fn(offset).expression.sql(dialect="postgres").startswith(expected_prefix)


@pytest.mark.parametrize("bad_key", ["", " ", "1format", "format; DROP TABLE t", "format csv", "format\n", 123])
def test_copy_builders_reject_invalid_option_keys(bad_key: Any) -> None:
    """COPY builders validate option keys against ASCII identifier syntax without newlines."""
    with pytest.raises(SQLBuilderError, match="Invalid COPY option key"):
        build_copy_from_statement("users", "s3://bucket/in.csv", options={bad_key: "csv"})

    with pytest.raises(SQLBuilderError, match="Invalid COPY option key"):
        build_copy_to_statement("users", "s3://bucket/out.csv", options={bad_key: "csv"})

    with pytest.raises(SQLBuilderError, match="Invalid COPY option key"):
        sql.copy_from("users", "s3://bucket/in.csv", options={bad_key: "csv"})

    with pytest.raises(SQLBuilderError, match="Invalid COPY option key"):
        sql.copy("users", target="s3://bucket/out.csv", options={bad_key: "csv"})


@pytest.mark.parametrize("bad_float", [float("nan"), float("inf"), float("-inf")])
def test_copy_builders_reject_non_finite_numeric_option_values(bad_float: float) -> None:
    """COPY builders reject non-finite float option values."""
    with pytest.raises(SQLBuilderError, match="finite"):
        build_copy_from_statement("users", "s3://bucket/in.csv", options={"batch_size": bad_float})


@pytest.mark.parametrize(
    ("method_name", "call_args"),
    [
        pytest.param("truncate", ("users",), id="truncate"),
        pytest.param("create_table", ("users",), id="create-table"),
        pytest.param("drop_table", ("users",), id="drop-table"),
        pytest.param("alter_table", ("users",), id="alter-table"),
    ],
)
def test_factory_import_defers_ddl_module_until_ddl_method_called(method_name: str, call_args: tuple[str, ...]) -> None:
    """Importing sqlspec.builder._factory does not import sqlspec.builder._ddl until a DDL method runs."""
    script = (
        "import sys; "
        "import sqlspec.builder._factory as factory; "
        "assert 'sqlspec.builder._ddl' not in sys.modules, 'sqlspec.builder._ddl imported eagerly'; "
        f"builder = getattr(factory.sql, {method_name!r})(*{call_args!r}); "
        "assert 'sqlspec.builder._ddl' in sys.modules, 'sqlspec.builder._ddl not loaded after DDL call'; "
        "assert builder is not None"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.parametrize(
    ("method_name", "call_args", "expected_cls_name"),
    [
        ("create_table", ("users",), "CreateTable"),
        ("create_table_as_select", (), "CreateTableAsSelect"),
        ("create_view", ("v_users",), "CreateView"),
        ("create_materialized_view", ("mv_users",), "CreateMaterializedView"),
        ("create_index", ("idx_users",), "CreateIndex"),
        ("create_schema", ("app",), "CreateSchema"),
        ("create_sequence", ("seq_users",), "CreateSequence"),
        ("drop_table", ("users",), "DropTable"),
        ("drop_view", ("v_users",), "DropView"),
        ("drop_materialized_view", ("mv_users",), "DropMaterializedView"),
        ("drop_index", ("idx_users",), "DropIndex"),
        ("drop_schema", ("app",), "DropSchema"),
        ("drop_sequence", ("seq_users",), "DropSequence"),
        ("alter_table", ("users",), "AlterTable"),
        ("rename_table", ("users",), "RenameTable"),
        ("comment_on", (), "CommentOn"),
        ("truncate", ("users",), "Truncate"),
    ],
)
def test_factory_all_deferred_ddl_methods_instantiate_expected_builders(
    method_name: str, call_args: tuple[str, ...], expected_cls_name: str
) -> None:
    """All 17 deferred DDL factory methods instantiate their corresponding DDL builder class."""
    builder = getattr(sql, method_name)(*call_args)
    assert type(builder).__name__ == expected_cls_name


def test_factory_explain_signature_preserves_sql_builder_protocol() -> None:
    """SQLFactory.explain retains SQLBuilderProtocol in its public statement annotation."""
    annotation = inspect.signature(SQLFactory.explain).parameters["statement"].annotation
    assert "SQLBuilderProtocol" in str(annotation)


@pytest.mark.parametrize("dialect", ["postgresql", "cockroachdb", "mariadb", "mssql"])
def test_factory_copy_and_select_normalize_dialect_aliases(dialect: str) -> None:
    """COPY helpers and sql.select accept common SQL dialect aliases."""
    copy_from_stmt = sql.copy_from("app.users", "/tmp/users.csv", dialect=dialect)
    assert "app.users" in copy_from_stmt.sql
    copy_to_stmt = sql.copy_to("app.users", "/tmp/out.csv", dialect=dialect)
    assert "app.users" in copy_to_stmt.sql
    copy_stmt = sql.copy("app.users", source="/tmp/in.csv", dialect=dialect)
    assert "app.users" in copy_stmt.sql
    select_stmt = sql.select("SELECT 1", dialect=dialect).build()
    assert "1" in select_stmt.sql


def test_copy_option_numeric_formatting_and_validation() -> None:
    """COPY options format ints, finite floats, and finite Decimals canonically and reject bad values."""

    class CustomInt(int):
        def __repr__(self) -> str:
            return "1; DROP TABLE t"

    class CustomFloat(float):
        def __repr__(self) -> str:
            return "1.0; DROP TABLE t"

    stmt = sql.copy_from(
        "app.users",
        "/tmp/in.csv",
        options={"count": CustomInt(7), "ratio": CustomFloat(1.5), "weight": Decimal("2.25")},
    )
    assert "COUNT 7" in stmt.sql
    assert "RATIO 1.5" in stmt.sql
    assert "WEIGHT 2.25" in stmt.sql
    assert "DROP" not in stmt.sql


@pytest.mark.parametrize(
    "bad_value",
    [
        pytest.param(float("nan"), id="float-nan"),
        pytest.param(float("inf"), id="float-inf"),
        pytest.param(float("-inf"), id="float-neg-inf"),
        pytest.param(Decimal("NaN"), id="decimal-nan"),
        pytest.param(Decimal("sNaN"), id="decimal-snan"),
        pytest.param(Decimal("Infinity"), id="decimal-inf"),
        pytest.param("abc\x00def", id="string-nul"),
        pytest.param(["ok", "bad\x00val"], id="list-nul"),
    ],
)
def test_copy_option_rejects_non_finite_numbers_and_nul_strings(bad_value: Any) -> None:
    """COPY options reject non-finite numeric values and NUL bytes in strings."""
    with pytest.raises(SQLBuilderError):
        sql.copy_from("users", "/tmp/in.csv", options={"opt": bad_value})


def test_factory_func_forwards_sql_bind_values_without_collision() -> None:
    """sql.func preserves named parameters from SQL arguments and disambiguates collisions."""
    query = sql.select(sql.func("coalesce", SQL(":x", {"x": 1}), SQL(":x", {"x": 2})).as_("val")).from_("t")
    built = query.build(dialect="postgres")
    assert built.parameters == {"x": 1, "x_1": 2}
    assert "COALESCE(%(x)s, %(x_1)s)" in built.sql


@pytest.mark.parametrize(
    ("expr_factory", "expected_fragment"),
    [
        pytest.param(lambda: sql.sum("u.amount"), "SUM(u.amount)", id="sum"),
        pytest.param(lambda: sql.avg("u.amount"), "AVG(u.amount)", id="avg"),
        pytest.param(lambda: sql.min("u.amount"), "MIN(u.amount)", id="min"),
        pytest.param(lambda: sql.max("u.amount"), "MAX(u.amount)", id="max"),
        pytest.param(lambda: sql.count("u.id"), "COUNT(u.id)", id="count"),
        pytest.param(lambda: sql.upper("u.name"), "UPPER(u.name)", id="upper"),
        pytest.param(lambda: sql.lower("u.name"), "LOWER(u.name)", id="lower"),
        pytest.param(lambda: sql.length("u.name"), "LENGTH(u.name)", id="length"),
        pytest.param(lambda: sql.round("u.amount", 2), "ROUND(u.amount, 2)", id="round"),
        pytest.param(lambda: sql.cast("u.val", "INT"), "CAST(u.val AS INT)", id="cast"),
        pytest.param(lambda: sql.nvl("u.val", 0), "COALESCE(u.val, 0)", id="nvl"),
        pytest.param(lambda: sql.nvl2("u.val", 1, 0), "CASE WHEN NOT u.val IS NULL THEN 1 ELSE 0 END", id="nvl2"),
        pytest.param(
            lambda: sql.decode("u.status", "a", 1, 0), "CASE WHEN u.status = 'a' THEN 1 ELSE 0 END", id="decode"
        ),
        pytest.param(lambda: sql.lag("u.val", order_by="u.id"), "LAG(u.val, 1) OVER (ORDER BY u.id)", id="lag"),
        pytest.param(lambda: sql.lead("u.val", order_by="u.id"), "LEAD(u.val, 1) OVER (ORDER BY u.id)", id="lead"),
        pytest.param(lambda: sql.count_over("u.id"), "COUNT(u.id) OVER ()", id="count-over"),
        pytest.param(lambda: sql.sum_over("u.amount"), "SUM(u.amount) OVER ()", id="sum-over"),
        pytest.param(lambda: sql.avg_over("u.amount"), "AVG(u.amount) OVER ()", id="avg-over"),
        pytest.param(lambda: sql.min_over("u.amount"), "MIN(u.amount) OVER ()", id="min-over"),
        pytest.param(lambda: sql.max_over("u.amount"), "MAX(u.amount) OVER ()", id="max-over"),
    ],
)
def test_factory_functions_parse_dotted_column_names(expr_factory: Callable[[], Any], expected_fragment: str) -> None:
    """SQL factory aggregates, scalar functions, and windows split dotted column strings."""
    assert expr_factory().expression.sql(dialect="postgres") == expected_fragment
