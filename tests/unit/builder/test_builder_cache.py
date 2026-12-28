# pyright: reportPrivateUsage = false
"""Regression tests for structural query-builder cache identity."""

import cProfile
import pstats
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import Dialect

from sqlspec import sql
from sqlspec.adapters.bigquery.driver import BigQueryDriver
from sqlspec.adapters.oracledb.core import default_statement_config as oracle_default_statement_config
from sqlspec.adapters.oracledb.driver import _managed_explain_options, _managed_explain_statement
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.builder import ExpressionBuilder, QueryBuilder, Select, _base
from sqlspec.core import SQL, CacheConfig, LimitOffsetFilter, NamespacedCache, StatementConfig
from sqlspec.core.cache import get_cache_config, get_cache_instances, set_cache_instances
from sqlspec.core.parameters import TypedParameter
from sqlspec.core.sqlcommenter import SQLCommenterContext
from sqlspec.driver._sql_helpers import convert_to_dialect
from sqlspec.exceptions import SQLBuilderError, SQLSpecError
from tests.conftest import requires_patchable_internals


@pytest.fixture(autouse=True)
def cache(request: pytest.FixtureRequest) -> Iterator[NamespacedCache]:
    """Install an isolated cache for native and interpreted builder calls."""
    previous = get_cache_instances()
    instance = NamespacedCache(CacheConfig(sql_cache_size=getattr(request, "param", 32)), ttl_seconds=None)
    set_cache_instances(previous[0], instance)
    try:
        yield instance
    finally:
        set_cache_instances(*previous)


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


def test_optimized_expression_cache_returns_owned_copies(cache: NamespacedCache) -> None:
    builder = Select("*").from_("users")
    expression = builder.get_expression()
    assert expression is not None

    first = builder._optimize_expression(expression)
    second = builder._optimize_expression(expression)

    stats = cache._caches["optimized"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)
    assert first is not second
    first.set("limit", exp.Limit(expression=exp.Literal.number(1)))
    assert second.args.get("limit") is None


@requires_patchable_internals
@pytest.mark.parametrize("dialect", [None, "oracle", "postgres"], ids=["generic", "oracle", "postgres"])
def test_optimizer_cache_key_renders_with_a_sqlglot_dialect(monkeypatch: pytest.MonkeyPatch, dialect: Any) -> None:
    """The optimizer cache key renders SQL with a dialect sqlglot accepts, never a placeholder name."""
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
def test_same_shape_builder_values_rebind_into_distinct_statements(cache: NamespacedCache, builder_kind: str) -> None:

    first = _builder_for_kind(builder_kind, "first").to_statement()
    second = _builder_for_kind(builder_kind, "second").to_statement()

    assert first is not second
    assert first.raw_expression is not second.raw_expression
    assert "first" in first.named_parameters.values()
    assert "second" in second.named_parameters.values()
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)
    assert len(cache._caches["builder"]._cache) == 1


def test_same_shape_cte_values_rebind_on_builder_cache_hit() -> None:
    first_cte = sql.select("id").from_("events").where_eq("kind", "first")
    second_cte = sql.select("id").from_("events").where_eq("kind", "second")

    first = sql.select("*").from_("recent").with_cte("recent", first_cte).to_statement()
    second = sql.select("*").from_("recent").with_cte("recent", second_cte).to_statement()

    assert first is not second
    assert "first" in first.named_parameters.values()
    assert "second" in second.named_parameters.values()


def test_builder_cache_hit_uses_exact_current_statement_config() -> None:
    first_config = StatementConfig(output_transformer=_append_first_marker)
    second_config = StatementConfig(output_transformer=_append_second_marker)

    first = _builder_for_kind("select", "value").to_statement(first_config)
    second = _builder_for_kind("select", "other").to_statement(second_config)

    assert first is not second
    assert first.statement_config is first_config
    assert second.statement_config is second_config
    assert first.compile()[0].endswith("/* first */")
    assert second.compile()[0].endswith("/* second */")


def test_builder_cache_hit_preserves_current_typed_parameter() -> None:
    first_value = TypedParameter(1, int, "identifier")
    second_value = TypedParameter("2", str, "identifier")

    first = sql.select("*").from_("items").where_eq("id", first_value).to_statement()
    second = sql.select("*").from_("items").where_eq("id", second_value).to_statement()

    assert next(iter(first.named_parameters.values())) is first_value
    assert next(iter(second.named_parameters.values())) is second_value


def test_builder_cache_bypasses_per_statement_disabled_config(cache: NamespacedCache) -> None:
    config = StatementConfig(enable_caching=False)

    first = _builder_for_kind("select", "first").to_statement(config)
    second = _builder_for_kind("select", "second").to_statement(config)

    assert first is not second
    assert first.statement_config is config
    assert second.statement_config is config
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (0, 0)


def test_builder_cache_bypasses_global_disabled_config(cache: NamespacedCache, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(get_cache_config(), "compiled_cache_enabled", False)

    first = _builder_for_kind("select", "first").to_statement()
    second = _builder_for_kind("select", "second").to_statement()

    assert first is not second
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (0, 0)


@pytest.mark.parametrize("cache", [1], indirect=True)
def test_builder_cache_lru_evicts_distinct_shapes(cache: NamespacedCache) -> None:

    sql.select("id").from_("items").to_statement()
    sql.select("name").from_("items").to_statement()
    sql.select("id").from_("items").to_statement()

    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits, stats.evictions) == (3, 0, 2)
    assert len(cache._caches["builder"]._cache) == 1


def test_builder_mutation_after_cache_hit_uses_new_template() -> None:
    builder = sql.select("*").from_("items").where_eq("id", 1)
    first = builder.to_statement()
    builder.where_eq("active", True)

    second = builder.to_statement()

    assert first is not second
    assert first.raw_expression != second.raw_expression
    assert "active" not in first.sql
    assert "active" in second.sql


def test_builder_cache_hit_keeps_filters_isolated() -> None:
    builder = sql.select("*").from_("items")

    first = builder.apply_filters(LimitOffsetFilter(limit=1, offset=0))
    second = builder.apply_filters(LimitOffsetFilter(limit=2, offset=1))

    assert first is not second
    assert first.raw_expression is not second.raw_expression
    assert first.named_parameters != second.named_parameters


def test_dynamic_sqlcommenter_context_is_late_bound_after_builder_hit() -> None:
    config = StatementConfig(enable_sqlcommenter=True, sqlcommenter_enable_context=True)

    with SQLCommenterContext.scope({"route": "/first"}):
        first_sql, _ = _builder_for_kind("select", "value").to_statement(config).compile()
    with SQLCommenterContext.scope({"route": "/second"}):
        second_sql, _ = _builder_for_kind("select", "other").to_statement(config).compile()

    assert "route='%2Ffirst'" in first_sql
    assert "route='%2Fsecond'" in second_sql
    assert "route='%2Ffirst'" not in second_sql


def test_static_script_embedding_uses_current_builder_value() -> None:

    first_sql, first_parameters = _builder_for_kind("select", "first").to_statement().as_script().compile()
    second_sql, second_parameters = _builder_for_kind("select", "second").to_statement().as_script().compile()

    assert first_sql != second_sql
    assert "first" in first_sql
    assert "second" in second_sql
    assert first_parameters is None
    assert second_parameters is None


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
    cache: NamespacedCache, builder_kind: str
) -> None:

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
def test_build_then_to_statement_lazily_populates_rendered_sql_with_shared_expression(
    cache: NamespacedCache, builder_kind: str
) -> None:
    built = _builder_for_kind(builder_kind, "seed").build()
    entries = list(cache._caches["builder"]._cache.values())
    assert len(entries) == 1
    entry = entries[0][0]
    assert entry.built_sql == built.sql
    assert entry.rendered_sql is None

    first = _builder_for_kind(builder_kind, "first").to_statement()
    assert entry.rendered_sql == first.sql
    assert first._raw_sql == entry.rendered_sql
    assert first._raw_expression is entry.expression
    assert first._raw_expression_is_shared is True

    second = _builder_for_kind(builder_kind, "second").to_statement()
    assert first is not second
    assert second._raw_sql == entry.rendered_sql
    assert second._raw_expression is entry.expression
    assert second._raw_expression_is_shared is True

    first_expr = first.raw_expression
    second_expr = second.raw_expression
    assert first_expr is not None
    assert second_expr is not None
    assert first_expr is not second_expr
    assert first_expr is not entry.expression
    assert second_expr is not entry.expression
    assert "first" in first.named_parameters.values()
    assert "second" in second.named_parameters.values()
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
def test_to_statement_and_build_share_single_cache_entry(cache: NamespacedCache, order: str, use_hints: bool) -> None:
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
        assert entry.has_postprocessing is True
        assert entry.rendered_sql == built.sql
        assert stmt._raw_expression is None
        assert "USE INDEX (idx_name)" in built.sql
        assert "USE INDEX (idx_name)" in stmt.sql
    else:
        assert entry.has_postprocessing is False
        assert entry.rendered_sql == stmt.sql
        assert stmt._raw_sql == entry.rendered_sql
        assert stmt._raw_expression is entry.expression
        assert stmt._raw_expression_is_shared is True
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)


@pytest.mark.parametrize("cache_flag", ["compiled_cache_enabled", "sql_cache_enabled"])
def test_build_bypasses_cache_when_global_cache_disabled(
    cache: NamespacedCache, monkeypatch: pytest.MonkeyPatch, cache_flag: str
) -> None:
    monkeypatch.setattr(get_cache_config(), cache_flag, False)

    first = _builder_for_kind("select", "first").build()
    second = _builder_for_kind("select", "second").build()

    assert first.sql == second.sql
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (0, 0)


def test_lazy_shape_cold_fill_and_warm_hit_avoid_premature_materialization(cache: NamespacedCache) -> None:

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
def test_exposing_expression_immediately_invalidates_lazy_shape_and_in_place_mutation(accessor: str) -> None:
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


def test_extra_cache_key_state_separates_merge_target_quoting_and_select_hints() -> None:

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

    for quoted, expected in [(False, unquoted_sql), (True, quoted_sql)]:
        target = exp.Table(this=exp.to_identifier("items", quoted=quoted))
        assert quoted_merge.into(target).build().sql == expected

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


def test_schema_cache_key_handles_nested_schema_dict_in_structural_key() -> None:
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


@requires_patchable_internals
@pytest.mark.parametrize("stage", ["optimize", "render"])
def test_build_wraps_recursion_error_into_sql_builder_error(monkeypatch: pytest.MonkeyPatch, stage: str) -> None:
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
    builder = Select("*").from_("users")
    builder.set_expression(
        exp.select("*").from_("users").where(exp.EQ(this=exp.column("id"), expression=exp.Placeholder(this="bad-name")))
    )

    with pytest.raises(SQLSpecError):
        builder.build()

    monkeypatch.setattr(get_cache_config(), "compiled_cache_enabled", False)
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


def test_warm_builder_select_one_performs_zero_ast_copies_and_preserves_isolation(cache: NamespacedCache) -> None:
    """Warm QueryBuilder execution performs zero AST copy/sql calls while keeping raw_expression isolated."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            session.execute("INSERT INTO users (id, name) VALUES (1, :name)", {"name": "Alice"})

            for _ in range(3):
                row = session.select_one(sql.select("id", "name").from_("users").where_eq("id", 1))
                assert row == {"id": 1, "name": "Alice"}

            profiler = cProfile.Profile()
            profiler.enable()
            for _ in range(25):
                row = session.select_one(sql.select("id", "name").from_("users").where_eq("id", 1))
                assert row == {"id": 1, "name": "Alice"}
            profiler.disable()

            stats = pstats.Stats(profiler)
            ast_calls = [
                func
                for func in cast("Any", stats).stats
                if "Expression" in str(func) or "deepcopy" in str(func) or "Generator" in str(func)
            ]
            assert ast_calls == []

            entries = list(cache._caches["builder"]._cache.values())
            assert len(entries) == 1
            entry = entries[0][0]

            first = sql.select("id", "name").from_("users").where_eq("id", 1).to_statement(session.statement_config)
            assert first._raw_expression is entry.expression
            assert first._raw_expression_is_shared is True

            mutated = first.raw_expression
            assert mutated is not None
            assert mutated is not entry.expression
            mutated.set("limit", exp.Limit(expression=exp.Literal.number(1)))

            assert entry.expression is not None
            assert entry.expression.args.get("limit") is None
            second = sql.select("id", "name").from_("users").where_eq("id", 1).to_statement(session.statement_config)
            assert second.raw_expression is not None
            assert second.raw_expression.args.get("limit") is None
    finally:
        config.close_pool()


def test_tsql_limit_to_statement_preserves_cached_expression_for_subsequent_build(cache: NamespacedCache) -> None:
    """Lazy rendered_sql generation does not let T-SQL LIMIT-to-TOP rewrites mutate cached ASTs."""
    stmt = sql.select("id", dialect="tsql").from_("users").limit(10).to_statement()
    built = sql.select("id", dialect="tsql").from_("users").limit(10).build()

    assert "TOP 10" in stmt.sql
    assert "TOP 10" in built.sql
    assert stmt.raw_expression is not None
    assert stmt.raw_expression.args.get("limit") is not None


def test_read_only_shared_expression_checks_skip_ast_copy_in_helpers_oracle_and_bigquery() -> None:
    """Read-only checks in sql_helpers, oracledb, and bigquery inspect shared ASTs without copying."""
    builder_stmt = sql.select("id", dialect="postgres").from_("users").where_eq("id", 1).to_statement()
    shared_node = builder_stmt._raw_expression
    assert shared_node is not None
    assert builder_stmt._raw_expression_is_shared is True

    converted = convert_to_dialect(builder_stmt, "postgres", "sqlite", pretty=False)
    assert '"users"."id"' in converted
    assert builder_stmt._raw_expression is shared_node
    assert builder_stmt._raw_expression_is_shared is True

    assert _managed_explain_statement(builder_stmt, builder_stmt.sql) is None
    assert _managed_explain_options(builder_stmt) == (False, "TYPICAL")
    assert builder_stmt._raw_expression is shared_node
    assert builder_stmt._raw_expression_is_shared is True

    bq_driver = BigQueryDriver(
        connection=cast("Any", SimpleNamespace(project="test-project", query_and_wait=lambda *_args, **_kwargs: None))
    )
    bq_select = sql.select("id", dialect="bigquery").from_("users").where_eq("id", 1).to_statement()
    bq_shared = bq_select._raw_expression
    assert bq_select._raw_expression_is_shared is True
    assert bq_driver._can_use_query_and_wait(bq_select, bq_select.sql) is True
    assert bq_select._raw_expression is bq_shared
    assert bq_select._raw_expression_is_shared is True

    export_expr = parse_one(
        "EXPORT DATA OPTIONS(uri='gs://b/*.parquet', format='PARQUET') AS SELECT 1", dialect="bigquery"
    )
    bq_export = SQL(export_expr, statement_config=bq_driver.statement_config)
    bq_export._raw_expression_is_shared = True
    assert bq_driver._can_use_query_and_wait(bq_export, "SELECT 1") is False
    assert bq_export._raw_expression is export_expr
    assert bq_export._raw_expression_is_shared is True

    for cfg in (
        oracle_default_statement_config,
        oracle_default_statement_config.replace(enable_parsing=False),
        oracle_default_statement_config.replace(enable_sqlcommenter=True, sqlcommenter_attributes={"app": "sqlspec"}),
    ):
        explain_stmt = (
            sql
            .select("1", dialect="oracle")
            .from_("dual")
            .explain()
            .display_cursor()
            .xplan_format("ALLSTATS LAST")
            .build()
            .copy(statement_config=cfg)
        )
        explain_shared = explain_stmt._raw_expression
        explain_stmt._raw_expression_is_shared = True
        compiled_sql, _ = explain_stmt.compile()
        assert _managed_explain_statement(explain_stmt, compiled_sql) is not None
        assert _managed_explain_options(explain_stmt) == (True, "ALLSTATS LAST")
        assert explain_stmt._raw_expression is explain_shared
        assert explain_stmt._raw_expression_is_shared is True


def test_cte_cache_key_skips_ast_deep_copy(monkeypatch: pytest.MonkeyPatch) -> None:
    """QueryBuilder._cache_key hashes attached CTEs structurally without copying AST trees."""
    cte = sql.select("id").from_("events").where_eq("status", "open")
    query = sql.select("id").from_("recent").with_cte("recent", cte)
    assert query._expression is not None

    def fail_copy(*args: object, **kwargs: object) -> exp.Expr:
        msg = "cache key must not deep-copy base or CTE AST trees"
        raise AssertionError(msg)

    monkeypatch.setattr(exp.Expression, "copy", fail_copy)
    cache_key = query._cache_key()
    assert isinstance(cache_key, tuple)
    assert cache_key[0] == "builder"
