# pyright: reportPrivateUsage = false
"""Regression tests for structural query-builder cache identity."""

from typing import Any

import pytest
from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import Dialect

from sqlspec import sql
from sqlspec.builder import ExpressionBuilder, QueryBuilder, Select, _base
from sqlspec.core import CacheConfig, LimitOffsetFilter, NamespacedCache, StatementConfig
from sqlspec.core.parameters import TypedParameter
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.exceptions import SQLBuilderError, SQLSpecError


def test_builder_cache_key_includes_complete_cte_body() -> None:
    first = sql.select("*").from_("recent").with_cte("recent", "SELECT 1 AS value")
    second = sql.select("*").from_("recent").with_cte("recent", "SELECT 2 AS value")

    assert first._cache_key() != second._cache_key()


def test_builder_cache_key_preserves_placeholder_name_case() -> None:
    first = Select("*").from_("users")
    first.set_expression(parse_one("SELECT * FROM users WHERE id = :UserID"))
    first.load_parameters({"UserID": 1})
    second = Select("*").from_("users")
    second.set_expression(parse_one("SELECT * FROM users WHERE id = :userid"))
    second.load_parameters({"userid": 1})

    assert first._cache_key() != second._cache_key()


def test_builder_cache_key_initializes_lazy_ddl_expression() -> None:
    builder = sql.create_table("items").column("id", "INTEGER")

    statement = builder.to_statement()

    assert statement.sql == 'CREATE TABLE "items" ("id" INT)'


def test_insert_values_mutation_invalidates_sqlglot_structural_hash() -> None:
    builder = sql.insert("items").columns("value").values(1)
    expression = builder.get_expression()
    assert expression is not None
    initial_hash = hash(expression)

    builder.values(2)

    assert hash(expression) != initial_hash


def test_optimized_expression_cache_returns_owned_copies(monkeypatch: pytest.MonkeyPatch) -> None:
    cache = _ExpressionCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)
    monkeypatch.setattr("sqlglot.optimizer.optimize", _copy_expression)
    builder = Select("*").from_("users")
    expression = builder.get_expression()
    assert expression is not None

    first = builder._optimize_expression(expression)
    second = builder._optimize_expression(expression)

    assert first is not second
    first.set("limit", exp.Limit(expression=exp.Literal.number(1)))
    assert second.args.get("limit") is None


@pytest.mark.parametrize("dialect", [None, "oracle", "postgres"], ids=["generic", "oracle", "postgres"])
def test_optimizer_cache_key_renders_with_a_sqlglot_dialect(monkeypatch: pytest.MonkeyPatch, dialect: Any) -> None:
    """The optimizer cache key renders SQL with a dialect sqlglot accepts, never a placeholder name."""
    _install_builder_cache(monkeypatch)
    seen: list[Any] = []
    real_hash = _base.hash_optimized_expression

    def recording_hash(expr: exp.Expr, dialect: Any, **kwargs: Any) -> str:
        seen.append(dialect)
        return real_hash(expr, dialect, **kwargs)

    monkeypatch.setattr(_base, "hash_optimized_expression", recording_hash)

    sql.select("*", dialect=dialect).from_("users").where_eq("id", 1).build()

    assert seen
    for used in seen:
        if used is not None:
            Dialect.get_or_raise(used)


@pytest.mark.parametrize("builder_kind", ["select", "insert", "update", "delete", "merge"])
def test_same_shape_builder_values_rebind_into_distinct_statements(
    monkeypatch: pytest.MonkeyPatch, builder_kind: str
) -> None:
    cache = _install_builder_cache(monkeypatch)

    first = _builder_for_kind(builder_kind, "first").to_statement()
    second = _builder_for_kind(builder_kind, "second").to_statement()

    assert first is not second
    assert first.raw_expression is not second.raw_expression
    assert "first" in first.named_parameters.values()
    assert "second" in second.named_parameters.values()
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)
    assert len(cache._caches["builder"]._cache) == 1


def test_same_shape_cte_values_rebind_on_builder_cache_hit(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    first_cte = sql.select("id").from_("events").where_eq("kind", "first")
    second_cte = sql.select("id").from_("events").where_eq("kind", "second")

    first = sql.select("*").from_("recent").with_cte("recent", first_cte).to_statement()
    second = sql.select("*").from_("recent").with_cte("recent", second_cte).to_statement()

    assert first is not second
    assert "first" in first.named_parameters.values()
    assert "second" in second.named_parameters.values()


def test_builder_cache_hit_uses_exact_current_statement_config(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    first_config = StatementConfig(output_transformer=_append_first_marker)
    second_config = StatementConfig(output_transformer=_append_second_marker)

    first = _builder_for_kind("select", "value").to_statement(first_config)
    second = _builder_for_kind("select", "other").to_statement(second_config)

    assert first is not second
    assert first.statement_config is first_config
    assert second.statement_config is second_config
    assert first.compile()[0].endswith("/* first */")
    assert second.compile()[0].endswith("/* second */")


def test_builder_cache_hit_preserves_current_typed_parameter(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    first_value = TypedParameter(1, int, "identifier")
    second_value = TypedParameter("2", str, "identifier")

    first = sql.select("*").from_("items").where_eq("id", first_value).to_statement()
    second = sql.select("*").from_("items").where_eq("id", second_value).to_statement()

    assert next(iter(first.named_parameters.values())) is first_value
    assert next(iter(second.named_parameters.values())) is second_value


def test_builder_cache_bypasses_per_statement_disabled_config(monkeypatch: pytest.MonkeyPatch) -> None:
    cache = _install_builder_cache(monkeypatch)
    config = StatementConfig(enable_caching=False)

    first = _builder_for_kind("select", "first").to_statement(config)
    second = _builder_for_kind("select", "second").to_statement(config)

    assert first is not second
    assert first.statement_config is config
    assert second.statement_config is config
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (0, 0)


def test_builder_cache_bypasses_global_disabled_config(monkeypatch: pytest.MonkeyPatch) -> None:
    cache = _install_builder_cache(monkeypatch)
    monkeypatch.setattr("sqlspec.builder._base.get_cache_config", lambda: CacheConfig(compiled_cache_enabled=False))

    first = _builder_for_kind("select", "first").to_statement()
    second = _builder_for_kind("select", "second").to_statement()

    assert first is not second
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (0, 0)


def test_builder_cache_lru_evicts_distinct_shapes(monkeypatch: pytest.MonkeyPatch) -> None:
    cache = _install_builder_cache(monkeypatch, max_size=1)

    sql.select("id").from_("items").to_statement()
    sql.select("name").from_("items").to_statement()
    sql.select("id").from_("items").to_statement()

    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits, stats.evictions) == (3, 0, 2)
    assert len(cache._caches["builder"]._cache) == 1


def test_builder_mutation_after_cache_hit_uses_new_template(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    builder = sql.select("*").from_("items").where_eq("id", 1)
    first = builder.to_statement()
    builder.where_eq("active", True)

    second = builder.to_statement()

    assert first is not second
    assert first.raw_expression != second.raw_expression
    assert "active" not in first.sql
    assert "active" in second.sql


def test_builder_cache_hit_keeps_filters_isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    builder = sql.select("*").from_("items")

    first = builder.apply_filters(LimitOffsetFilter(limit=1, offset=0))
    second = builder.apply_filters(LimitOffsetFilter(limit=2, offset=1))

    assert first is not second
    assert first.raw_expression is not second.raw_expression
    assert first.named_parameters != second.named_parameters


def test_dynamic_sqlcommenter_context_is_late_bound_after_builder_hit(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_enable_context=True)

    with SQLCommenterContext.scope({"route": "/first"}):
        first_sql, _ = _builder_for_kind("select", "value").to_statement(config).compile()
    with SQLCommenterContext.scope({"route": "/second"}):
        second_sql, _ = _builder_for_kind("select", "other").to_statement(config).compile()

    assert "route='%2Ffirst'" in first_sql
    assert "route='%2Fsecond'" in second_sql
    assert "route='%2Ffirst'" not in second_sql


def test_static_script_embedding_uses_current_builder_value(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)

    first_sql, first_parameters = _builder_for_kind("select", "first").to_statement().as_script().compile()
    second_sql, second_parameters = _builder_for_kind("select", "second").to_statement().as_script().compile()

    assert first_sql != second_sql
    assert "first" in first_sql
    assert "second" in second_sql
    assert first_parameters is None
    assert second_parameters is None


class _ExpressionCache:
    def __init__(self) -> None:
        self.values: dict[str, exp.Expr] = {}

    def get_optimized(self, key: str) -> exp.Expr | None:
        return self.values.get(key)

    def put_optimized(self, key: str, value: exp.Expr) -> None:
        self.values[key] = value


def _copy_expression(expression: exp.Expr, **_: Any) -> exp.Expr:
    return expression.copy()


def _install_builder_cache(monkeypatch: pytest.MonkeyPatch, max_size: int = 32) -> NamespacedCache:
    cache = NamespacedCache(CacheConfig(sql_cache_size=max_size), ttl_seconds=None)
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)
    return cache


def _builder_for_kind(builder_kind: str, value: Any) -> QueryBuilder:
    if builder_kind == "select":
        return sql.select("*").from_("items").where_eq("value", value)
    if builder_kind == "insert":
        return sql.insert("items").columns("value").values(value)
    if builder_kind == "update":
        return sql.update("items").set(value=value).where_eq("id", 1)
    if builder_kind == "delete":
        return sql.delete("items").where_eq("value", value)
    return (
        sql
        .merge("items")
        .using("incoming", alias="source")
        .on("items.id = source.id")
        .when_matched_then_update(value=value)
    )


def _append_first_marker(sql_text: str, parameters: Any) -> tuple[str, Any]:
    return f"{sql_text} /* first */", parameters


def _append_second_marker(sql_text: str, parameters: Any) -> tuple[str, Any]:
    return f"{sql_text} /* second */", parameters


def test_builder_cache_distinguishes_statements_differing_in_a_literal() -> None:
    first = sql.select("id").from_("t").where("x = 1")
    second = sql.select("id").from_("t").where("x = 2")

    assert first._cache_key() != second._cache_key()
    assert first.build().sql != second.build().sql


class _LazySelectBuilder(QueryBuilder):
    __slots__ = ("materialize_calls",)

    _SUPPORTS_LAZY_SHAPE = True

    def __init__(self, table: str, column: str = "id", **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.materialize_calls = 0
        self._shape_ops = [("select", column), ("from", table)]
        self._shape_valid = True

    def _create_base_expression(self) -> exp.Select:
        return exp.Select()

    def _materialize_expression(self) -> exp.Expr:
        self.materialize_calls += 1
        expr = exp.Select()
        for op in self._shape_ops or ():
            if op[0] == "select":
                expr = expr.select(exp.column(op[1]), copy=False)
            elif op[0] == "from":
                expr = expr.from_(exp.to_table(op[1]), copy=False)
        return expr


@pytest.mark.parametrize("builder_kind", ["select", "insert", "update", "delete", "merge"])
def test_repeated_build_hits_builder_cache_with_independent_parameters(
    monkeypatch: pytest.MonkeyPatch, builder_kind: str
) -> None:
    cache = _install_builder_cache(monkeypatch)

    first = _builder_for_kind(builder_kind, "first").build()
    second = _builder_for_kind(builder_kind, "second").build()

    assert first.sql == second.sql
    assert first.dialect == second.dialect
    assert first.parameters is not second.parameters
    assert "first" in first.parameters.values()
    assert "second" in second.parameters.values()
    first.parameters["mutated"] = True
    assert "mutated" not in second.parameters
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)


@pytest.mark.parametrize("builder_kind", ["select", "insert", "update", "delete", "merge"])
def test_build_then_to_statement_keeps_rendered_sql_none_for_normal_builders(
    monkeypatch: pytest.MonkeyPatch, builder_kind: str
) -> None:
    cache = _install_builder_cache(monkeypatch)

    built = _builder_for_kind(builder_kind, "seed").build()
    first = _builder_for_kind(builder_kind, "first").to_statement()
    second = _builder_for_kind(builder_kind, "second").to_statement()

    assert built.sql
    assert first is not second
    assert first.raw_expression is not second.raw_expression
    assert "first" in first.named_parameters.values()
    assert "second" in second.named_parameters.values()
    entries = list(cache._caches["builder"]._cache.values())
    assert len(entries) == 1
    entry = entries[0][0]
    assert entry.built_sql == built.sql
    assert entry.rendered_sql is None
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 2)


@pytest.mark.parametrize(
    ("order", "use_hints"),
    [
        pytest.param("statement_then_build", False, id="normal-stmt-first"),
        pytest.param("build_then_statement", False, id="normal-build-first"),
        pytest.param("statement_then_build", True, id="hints-stmt-first"),
        pytest.param("build_then_statement", True, id="hints-build-first"),
    ],
)
def test_to_statement_and_build_share_single_cache_entry(
    monkeypatch: pytest.MonkeyPatch, order: str, use_hints: bool
) -> None:
    cache = _install_builder_cache(monkeypatch)

    def make_builder(val: str) -> Select:
        builder = sql.select("id", dialect="mysql").from_("items").where_eq("name", val)
        if use_hints:
            builder = builder.with_hint("USE INDEX (idx_name)", location="table", table="items", dialect="mysql")
        return builder

    if order == "statement_then_build":
        stmt = make_builder("a").to_statement()
        built = make_builder("b").build()
    else:
        built = make_builder("b").build()
        stmt = make_builder("a").to_statement()

    entries = list(cache._caches["builder"]._cache.values())
    assert len(entries) == 1
    entry = entries[0][0]
    assert entry.built_sql == built.sql
    if use_hints:
        assert entry.rendered_sql == built.sql
        assert "USE INDEX (idx_name)" in built.sql
        assert "USE INDEX (idx_name)" in stmt.sql
    else:
        assert entry.rendered_sql is None
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)


@pytest.mark.parametrize(
    "cache_cfg",
    [
        pytest.param(CacheConfig(compiled_cache_enabled=False), id="compiled-disabled"),
        pytest.param(CacheConfig(sql_cache_enabled=False), id="sql-disabled"),
    ],
)
def test_build_bypasses_cache_when_global_cache_disabled(
    monkeypatch: pytest.MonkeyPatch, cache_cfg: CacheConfig
) -> None:
    cache = _install_builder_cache(monkeypatch)
    monkeypatch.setattr("sqlspec.builder._base.get_cache_config", lambda: cache_cfg)

    first = _builder_for_kind("select", "first").build()
    second = _builder_for_kind("select", "second").build()

    assert first.sql == second.sql
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (0, 0)


def test_lazy_shape_cold_fill_and_warm_hit_avoid_premature_materialization(monkeypatch: pytest.MonkeyPatch) -> None:
    cache = _install_builder_cache(monkeypatch)

    first_builder = _LazySelectBuilder("users", "id")
    assert first_builder.has_expression() is True
    assert first_builder._raw_expr is None
    assert first_builder._shape_valid is True

    key = first_builder._cache_key()
    assert isinstance(key, tuple)
    assert key[0] == "shape"
    assert first_builder.materialize_calls == 0
    assert first_builder._raw_expr is None
    assert first_builder._shape_valid is True

    first_built = first_builder.build()
    assert first_builder.materialize_calls == 1
    assert first_builder._raw_expr is None
    assert first_builder._shape_valid is True

    second_builder = _LazySelectBuilder("users", "id")
    second_built = second_builder.build()
    assert second_builder.materialize_calls == 0
    assert second_built.sql == first_built.sql
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)


@pytest.mark.parametrize("accessor", ["get_expression", "_expression"])
def test_exposing_expression_immediately_invalidates_lazy_shape_and_in_place_mutation(
    monkeypatch: pytest.MonkeyPatch, accessor: str
) -> None:
    _install_builder_cache(monkeypatch)
    builder = _LazySelectBuilder("users", "id")
    initial_key = builder._cache_key()
    initial_sql = builder.build().sql
    assert builder._shape_valid is True
    assert builder._shape_ops is not None

    exposed = builder.get_expression() if accessor == "get_expression" else builder._expression
    assert exposed is not None
    assert builder._shape_valid is False
    assert builder._shape_ops is None

    exposed.set("limit", exp.Limit(expression=exp.Literal.number(5)))
    mutated_key = builder._cache_key()
    mutated_sql = builder.build().sql

    assert mutated_key != initial_key
    assert isinstance(mutated_key, tuple)
    assert mutated_key[0] == "builder"
    assert "LIMIT 5" not in initial_sql
    assert "LIMIT 5" in mutated_sql


def test_extra_cache_key_state_separates_merge_target_quoting_and_select_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)

    unquoted_merge = (
        sql.merge("items").using("incoming", alias="src").on("items.id = src.id").when_matched_then_update(value="a")
    )
    quoted_merge = (
        sql.merge('"items"').using("incoming", alias="src").on("items.id = src.id").when_matched_then_update(value="a")
    )
    assert unquoted_merge._cache_key() != quoted_merge._cache_key()
    unquoted_sql = unquoted_merge.build().sql
    quoted_sql = quoted_merge.build().sql
    assert unquoted_sql.startswith("MERGE INTO items")
    assert quoted_sql.startswith('MERGE INTO "items"')

    hint_a = (
        sql
        .select("id", dialect="mysql")
        .from_("items")
        .with_hint("USE INDEX (idx_a)", location="table", table="items", dialect="mysql")
    )
    hint_b = (
        sql
        .select("id", dialect="mysql")
        .from_("items")
        .with_hint("USE INDEX (idx_b)", location="table", table="items", dialect="mysql")
    )
    assert hint_a._cache_key() != hint_b._cache_key()
    assert "idx_a" in hint_a.build().sql
    assert "idx_b" in hint_b.build().sql


def test_schema_cache_key_handles_nested_schema_dict_in_structural_key(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    first = _LazySelectBuilder("users", "id", schema={"users": {"id": "INT"}})
    second = _LazySelectBuilder("users", "id", schema={"users": {"id": "INT"}})
    different = _LazySelectBuilder("users", "id", schema={"users": {"id": "TEXT"}})

    first_key = first._cache_key()
    second_key = second._cache_key()
    different_key = different._cache_key()

    assert hash(first_key) == hash(second_key)
    assert first_key == second_key
    assert first_key != different_key
    assert first.build().sql == second.build().sql


@pytest.mark.parametrize("stage", ["optimize", "render"])
def test_build_wraps_recursion_error_into_sql_builder_error(monkeypatch: pytest.MonkeyPatch, stage: str) -> None:
    _install_builder_cache(monkeypatch)
    builder = sql.select("id").from_("users").where_eq("id", 1)

    def raise_recursion(*_args: Any, **_kwargs: Any) -> Any:
        msg = "synthetic recursion limit"
        raise RecursionError(msg)

    if stage == "optimize":
        monkeypatch.setattr(_base, "hash_optimized_expression", raise_recursion)
    else:
        monkeypatch.setattr(Select, "_postprocess_built_sql", raise_recursion)

    with pytest.raises(SQLBuilderError, match="Error generating SQL from expression") as exc_info:
        builder.build()
    assert isinstance(exc_info.value.__cause__, RecursionError)


def test_build_validates_placeholder_names_on_cold_fill_and_uncached(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_builder_cache(monkeypatch)
    builder = Select("*").from_("users")
    builder.set_expression(
        exp.select("*").from_("users").where(exp.EQ(this=exp.column("id"), expression=exp.Placeholder(this="bad-name")))
    )

    with pytest.raises(SQLSpecError):
        builder.build()

    monkeypatch.setattr("sqlspec.builder._base.get_cache_config", lambda: CacheConfig(compiled_cache_enabled=False))
    with pytest.raises(SQLSpecError):
        builder.build()


@pytest.mark.parametrize(
    ("base_names", "expected_names"),
    [
        pytest.param(["id", "id", "id"], ["id", "id_1", "id_2"], id="repeated-base"),
        pytest.param(["first-name", "first-name"], ["first_name", "first_name_1"], id="sanitized-base"),
        pytest.param(["123col", "123col"], ["p_123col", "p_123col_1"], id="digit-leading"),
    ],
)
def test_bind_unique_parameter_increments_and_avoids_add_parameter_collisions(
    base_names: list[str], expected_names: list[str]
) -> None:
    builder = sql.select("*").from_("users")
    bound_names = [builder._bind_unique_parameter(idx, name) for idx, name in enumerate(base_names)]

    assert bound_names == expected_names
    for idx, name in enumerate(expected_names):
        assert builder.parameters[name] == idx

    builder.add_parameter("explicit", name="extra")
    assert builder._bind_unique_parameter("second_extra", "extra") == "extra_1"
    _, generated = builder.add_parameter("anon")
    assert generated == "param_1"
    assert builder._bind_unique_parameter("collision", "param") == "param"
    assert builder._bind_unique_parameter("collision_two", "param") == "param_2"


def test_expression_builder_initializes_raw_expr_with_invalidated_shape() -> None:
    expr = parse_one("SELECT id FROM users")
    builder = ExpressionBuilder(expr)

    assert builder._raw_expr is expr
    assert builder._shape_ops is None
    assert builder._shape_valid is False
    assert builder.has_expression() is True
    assert builder.build().sql == 'SELECT\n  "users"."id" AS "id"\nFROM "users" AS "users"'
