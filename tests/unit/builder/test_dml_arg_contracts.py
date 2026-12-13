"""Render regressions for DML builders that silently dropped clauses.

UPDATE ... FROM lost its FROM clause while keeping the correlated WHERE,
UPDATE ... JOIN lost the join and its condition, DELETE with a CTE lost the
DELETE statement entirely, and every builder CTE rendered with the alias and
query swapped. Each came from passing arguments sqlglot's generator ignores
or from calling ``with_`` with reversed arguments.
"""

import re
from typing import Any, cast

import pytest
from sqlglot import exp

from sqlspec import sql
from sqlspec.builder import Column, Delete, Update
from sqlspec.core.cache import NamespacedCache
from sqlspec.exceptions import SQLBuilderError


def test_update_from_renders_from_clause() -> None:
    stmt = sql.update("t").set("a", 1).from_("other").where("t.id = other.id").build(dialect="postgres")
    assert "FROM" in stmt.sql
    assert "other" in stmt.sql


def test_update_from_multiple_tables_renders_all() -> None:
    stmt = sql.update("t").set("a", 1).from_("x").from_("y").where("t.id = x.id").build(dialect="postgres")
    assert "FROM" in stmt.sql
    assert "x" in stmt.sql
    assert "y" in stmt.sql


def test_update_join_renders_join_and_condition() -> None:
    stmt = sql.update("t").join("j", on="t.id = j.id").set("a", 1).build(dialect="mysql")
    assert "JOIN" in stmt.sql
    assert "j" in stmt.sql.split("JOIN")[-1]


def test_delete_with_cte_renders_delete_statement() -> None:
    cte = sql.select("id").from_("src")
    stmt = sql.delete().from_("t").where_in("id", cte).with_cte("x", cte).build()
    assert "WITH" in stmt.sql
    assert "DELETE FROM" in stmt.sql


def test_cte_renders_alias_before_query() -> None:
    cte = sql.select("id").from_("users")
    builder = sql.select("*").from_("active").with_cte("active", cte)
    builder.enable_optimization = False
    stmt = builder.build()
    assert re.search(r'WITH\s+"?active"?\s+AS\s+\(', stmt.sql), stmt.sql


def test_update_with_cte_renders_alias_before_query() -> None:
    cte = sql.select("id").from_("users")
    builder = sql.update("t").set("a", 1).with_cte("u", cte).where("t.id = 1")
    builder.enable_optimization = False
    stmt = builder.build(dialect="postgres")
    assert re.search(r'WITH\s+"?u"?\s+AS\s+\(', stmt.sql), stmt.sql


@pytest.mark.parametrize(
    ("columns", "expected"),
    [
        pytest.param(("*",), "*", id="star"),
        pytest.param(("a AS x",), '"a" AS "x"', id="alias"),
        pytest.param(("t.a",), '"t"."a"', id="qualified"),
        pytest.param(("a + 1 AS x",), '"a" + 1 AS "x"', id="arithmetic"),
        pytest.param(("a b",), '"a" AS "b"', id="implicit-alias"),
        pytest.param(('"a b"',), '"a b"', id="quoted"),
        pytest.param(("first-name",), '"first" - "name"', id="hyphen-is-subtraction"),
        pytest.param(('"first-name"',), '"first-name"', id="quoted-hyphen"),
        pytest.param((exp.column("first-name"),), '"first-name"', id="explicit-hyphen-column"),
        pytest.param((exp.column("a b"),), '"a b"', id="explicit-space-column"),
        pytest.param(("user", "default", "order"), '"user", "default", "order"', id="keywords"),
        pytest.param(("2fa",), '"2fa"', id="word-starting-with-digit"),
        pytest.param(("t.2fa",), '"t"."2fa"', id="qualified-word-starting-with-digit"),
        pytest.param(("1e5",), '"1e5"', id="exponent-spelling-is-a-word"),
        pytest.param(("0x1F",), '"0x1F"', id="hex-spelling-is-a-word"),
        pytest.param(("1",), "1", id="integer-literal"),
        pytest.param(("1.5",), "1.5", id="decimal-literal"),
        pytest.param((" a ",), '"a"', id="whitespace"),
        pytest.param(("(SELECT 1) AS m",), '(\n  SELECT\n    1 AS "1"\n) AS "m"', id="subquery"),
        pytest.param((Column("a"),), '"a"', id="column-object"),
        pytest.param((Column("a").upper(),), 'UPPER("a")', id="function-column"),
        pytest.param((sql.count(),), "COUNT(*)", id="aggregate-wrapper"),
        pytest.param((exp.Star(),), "*", id="star-node"),
        pytest.param((exp.column("a"),), '"a"', id="column-node"),
    ],
)
def test_returning_string_projections(columns: "tuple[Any, ...]", expected: str) -> None:
    built = sql.update("t").set(a=1).returning(*columns).build(dialect="postgres")
    assert built.sql == f'UPDATE "t" SET "a" = %(a)s\nRETURNING {expected}'


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        pytest.param("sqlite", 'UPDATE "t" SET "a" = :a\nRETURNING "a" + 1 AS "x", "t"."a"', id="sqlite"),
        pytest.param("duckdb", 'UPDATE "t" SET "a" = $a\nRETURNING "a" + 1 AS "x", "t"."a"', id="duckdb"),
        pytest.param("mariadb", "UPDATE `t` SET `a` = :a\nRETURNING `a` + 1 AS `x`, `t`.`a`", id="mariadb"),
        pytest.param("oracle", "UPDATE t SET a = :a\nRETURNING a + 1 AS x, t.a", id="oracle"),
    ],
)
def test_returning_strings_render_per_dialect(dialect: str, expected: str) -> None:
    assert sql.update("t").set(a=1).returning("a + 1 AS x", "t.a").build(dialect=dialect).sql == expected


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        pytest.param("oracle", 'UPDATE t SET a = :a\nRETURNING "2fa"', id="oracle"),
        pytest.param("tsql", "UPDATE [t] SET [a] = :a\nOUTPUT [INSERTED].[2fa]", id="tsql"),
    ],
)
def test_returning_word_starting_with_digit_stays_quoted_column(dialect: str, expected: str) -> None:
    assert sql.update("t").set(a=1).returning("2fa").build(dialect=dialect).sql == expected


def test_returning_parses_with_builder_dialect() -> None:
    built = sql.update("t", dialect="mssql").set(a=1).returning("[a b] AS c").build(dialect="postgres")
    assert built.sql == 'UPDATE "t" SET "a" = %(a)s\nRETURNING "a b" AS "c"'


@pytest.mark.parametrize(
    "column",
    [
        "'abc",
        '"a',
        "a /* x",
        "",
        " ",
        "a, b",
        "a; DROP TABLE t",
        "DROP TABLE t",
        "a FROM x",
        "DISTINCT a",
        "a +",
        "SELECT 1",
        "[a b] AS c",
    ],
)
def test_returning_rejects_invalid_strings(column: str) -> None:
    with pytest.raises(SQLBuilderError, match="Invalid RETURNING expression"):
        sql.update("t").set(a=1).returning(column)


def test_returning_requires_a_column() -> None:
    with pytest.raises(SQLBuilderError, match="at least one"):
        sql.update("t").set(a=1).returning()


class _SqlCarrierLookalike:
    """Application object whose field names match the attributes of a SQL carrier."""

    def __init__(self) -> None:
        self.expression = exp.column("secret")
        self.sqlglot_expression = exp.column("secret")
        self.sql = "secret"
        self.parameters: dict[str, Any] = {}


@pytest.mark.parametrize("value", [_SqlCarrierLookalike(), {"a": 1}, 1, None], ids=["lookalike", "dict", "int", "none"])
def test_returning_rejects_values_that_are_not_sql_carriers(value: Any) -> None:
    with pytest.raises(SQLBuilderError, match="Unsupported RETURNING value"):
        sql.update("t").set(a=1).returning(value)


def test_returning_merges_subquery_builder_parameters() -> None:
    subquery: Any = sql.select("b").from_("s").where_eq("id", 7)
    built = sql.update("t").set(a=1).returning(subquery).build(dialect="postgres")
    assert built.sql == (
        'UPDATE "t" SET "a" = %(a)s\nRETURNING (\n  SELECT\n    "s"."b" AS "b"\n  FROM "s" AS "s"\n'
        '  WHERE\n    "s"."id" = %(id)s\n)'
    )
    assert built.parameters == {"a": 1, "id": 7}


@pytest.mark.parametrize(
    ("dialect", "update", "delete", "insert"),
    [
        pytest.param(
            "postgres",
            'UPDATE "t" AS "u" SET "a" = %(a)s',
            'DELETE FROM "t" AS "u"',
            'INSERT INTO "t" AS "u" (\n  "a"\n)\nVALUES\n  (%(a)s)',
            id="postgres",
        ),
        pytest.param(
            "sqlite",
            'UPDATE "t" AS "u" SET "a" = :a',
            'DELETE FROM "t" AS "u"',
            'INSERT INTO "t" AS "u" (\n  "a"\n)\nVALUES\n  (:a)',
            id="sqlite",
        ),
        pytest.param(
            "duckdb",
            'UPDATE "t" AS "u" SET "a" = $a',
            'DELETE FROM "t" AS "u"',
            'INSERT INTO "t" AS "u" (\n  "a"\n)\nVALUES\n  ($a)',
            id="duckdb",
        ),
        pytest.param(
            "mysql",
            "UPDATE `t` AS `u` SET `a` = :a",
            "DELETE FROM `t` AS `u`",
            "INSERT INTO `t` AS `u` (\n  `a`\n)\nVALUES\n  (:a)",
            id="mysql",
        ),
        pytest.param(
            "bigquery",
            "UPDATE `t` AS `u` SET `a` = @a",
            "DELETE FROM `t` AS `u`",
            "INSERT INTO `t` AS `u` (\n  `a`\n)\nVALUES\n  (@a)",
            id="bigquery",
        ),
        pytest.param(
            "oracle",
            "UPDATE t u SET a = :a",
            "DELETE FROM t u",
            "INSERT INTO t u (\n  a\n)\nVALUES\n  (:a)",
            id="oracle",
        ),
        pytest.param(
            "sybase",
            "UPDATE [t] AS [u] SET [a] = :a",
            "DELETE FROM [t] AS [u]",
            "INSERT INTO [t] AS [u] (\n  [a]\n)\nVALUES\n  (:a)",
            id="sybase",
        ),
    ],
)
@pytest.mark.parametrize("target", ["t AS u", "t as u", "t u", " t  AS  u "])
def test_dml_table_string_keeps_alias(target: str, dialect: str, update: str, delete: str, insert: str) -> None:
    assert sql.update(target).set(a=1).build(dialect=dialect).sql == update
    assert sql.delete(target).build(dialect=dialect).sql == delete
    assert sql.insert(target).columns("a").values(1).build(dialect=dialect).sql == insert


@pytest.mark.parametrize(
    ("factory", "expected"),
    [
        pytest.param(
            lambda: sql.update().table("t AS u").set(a=1), 'UPDATE "t" AS "u" SET "a" = %(a)s', id="update-table"
        ),
        pytest.param(lambda: sql.delete().from_("t AS u"), 'DELETE FROM "t" AS "u"', id="delete-from"),
        pytest.param(
            lambda: sql.insert().into("t AS u").columns("a").values(1),
            'INSERT INTO "t" AS "u" (\n  "a"\n)\nVALUES\n  (%(a)s)',
            id="insert-into",
        ),
        pytest.param(
            lambda: sql.update("dbo.t AS u").set(a=1), 'UPDATE "dbo"."t" AS "u" SET "a" = %(a)s', id="schema-target"
        ),
        pytest.param(
            lambda: sql.update('"my t" AS u').set(a=1), 'UPDATE "my t" AS "u" SET "a" = %(a)s', id="quoted-target"
        ),
        pytest.param(
            lambda: sql.update("update_log AS u").set(a=1),
            'UPDATE "update_log" AS "u" SET "a" = %(a)s',
            id="name-starts-with-sql-keyword",
        ),
        pytest.param(
            lambda: sql.update("t AS u").set(a=1).where_eq("u.id", 2).returning("u.a"),
            'UPDATE "t" AS "u" SET "a" = %(a)s\nWHERE\n  "u"."id" = %(id)s\nRETURNING "u"."a"',
            id="alias-references",
        ),
        pytest.param(
            lambda: sql.update("t").set(a=1).from_("s AS x").where("t.id = x.id"),
            'UPDATE "t" SET "a" = %(a)s\nFROM "s" AS "x"\nWHERE\n  "t"."id" = "x"."id"',
            id="update-from-as",
        ),
        pytest.param(
            lambda: sql.update("t").set(a=1).from_("s x").where("t.id = x.id"),
            'UPDATE "t" SET "a" = %(a)s\nFROM "s" AS "x"\nWHERE\n  "t"."id" = "x"."id"',
            id="update-from-implicit",
        ),
        pytest.param(
            lambda: sql.update("t").set(a=1).from_("dbo.s AS x").where("t.id = x.id"),
            'UPDATE "t" SET "a" = %(a)s\nFROM "dbo"."s" AS "x"\nWHERE\n  "t"."id" = "x"."id"',
            id="update-from-schema",
        ),
        pytest.param(
            lambda: sql.update("t").set(a=1).from_("x").from_("y AS z"),
            'UPDATE "t" SET "a" = %(a)s\nFROM "x", "y" AS "z"',
            id="update-from-second-source",
        ),
        pytest.param(
            lambda: sql.merge("t AS u").using("s", alias="s").on("u.id = s.id").when_matched_then_delete(),
            'MERGE INTO t AS "u"\nUSING "s" AS "s"\nON (\n  "u"."id" = "s"."id"\n)\nWHEN MATCHED THEN DELETE',
            id="merge-target",
        ),
    ],
)
def test_dml_table_string_alias_entry_points(factory: Any, expected: str) -> None:
    assert factory().build(dialect="postgres").sql == expected


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        pytest.param("my-table", 'UPDATE "my-table" SET "a" = %(a)s', id="hyphenated-name"),
        pytest.param('"a b"', 'UPDATE "a b" SET "a" = %(a)s', id="quoted-name-with-space"),
    ],
)
def test_dml_table_string_without_a_plain_alias_stays_one_identifier(target: str, expected: str) -> None:
    assert sql.update(target).set(a=1).build(dialect="postgres").sql == expected


@pytest.mark.parametrize(
    "target",
    [
        pytest.param("t, s", id="not-one-table"),
        pytest.param("t; DROP TABLE x", id="trailing-statement"),
        pytest.param("t AS u(a, b)", id="alias-columns"),
        pytest.param("t JOIN s ON 1 = 1", id="join"),
        pytest.param("f(1).t x", id="function"),
        pytest.param("f((SELECT 1)).t x", id="function-with-subquery"),
        pytest.param("f(1).s.t x", id="function-as-catalog"),
    ],
)
def test_dml_table_string_rejects_non_table_references(target: str) -> None:
    with pytest.raises(SQLBuilderError, match="Invalid table reference"):
        sql.update(target).set(a=1)
    with pytest.raises(SQLBuilderError, match="Invalid table reference"):
        sql.delete(target)
    with pytest.raises(SQLBuilderError, match="Invalid table reference"):
        sql.update("z").set(a=1).from_(target)


def test_dml_table_string_alias_parses_with_builder_dialect() -> None:
    built = sql.update("[my t] AS u", dialect="tsql").set(a=1).build(dialect="postgres")
    assert built.sql == 'UPDATE "my t" AS "u" SET "a" = %(a)s'


@pytest.mark.parametrize(
    ("factory", "expected"),
    [
        pytest.param(
            lambda: sql.update("t AS u").set(a=1).where_eq("u.id", 2),
            "UPDATE [u] SET [a] = :a\nFROM [t] AS [u]\nWHERE\n  [u].[id] = :id",
            id="update",
        ),
        pytest.param(
            lambda: sql.update().table("t", alias="u").set(a=1),
            "UPDATE [u] SET [a] = :a\nFROM [t] AS [u]",
            id="update-explicit-alias",
        ),
        pytest.param(
            lambda: sql.update("dbo.t AS u").set(a=1),
            "UPDATE [u] SET [a] = :a\nFROM [dbo].[t] AS [u]",
            id="update-schema",
        ),
        pytest.param(
            lambda: sql.update("t AS u").set(a=1).where_eq("u.id", 2).returning("a", "u.b", "DELETED.c AS old"),
            "UPDATE [u] SET [a] = :a\nOUTPUT [INSERTED].[a], [INSERTED].[b], [deleted].[c] AS [old]\n"
            "FROM [t] AS [u]\nWHERE\n  [u].[id] = :id",
            id="update-output",
        ),
        pytest.param(
            lambda: sql.update("t AS u").set(a=1).from_("s", alias="s").where("u.id = s.id"),
            "UPDATE [u] SET [a] = :a\nFROM [t] AS [u], [s] AS [s]\nWHERE\n  [u].[id] = [s].[id]",
            id="update-existing-from",
        ),
        pytest.param(
            lambda: sql.update("t AS u").set(a=1).from_("s AS x").where("u.id = x.id"),
            "UPDATE [u] SET [a] = :a\nFROM [t] AS [u], [s] AS [x]\nWHERE\n  [u].[id] = [x].[id]",
            id="update-from-string-alias",
        ),
        pytest.param(
            lambda: sql.update("t AS u").set(a=1).join("s", on="u.id = s.id"),
            "UPDATE [u] SET [a] = :a\nFROM [t] AS [u]\n  JOIN [s]\n    ON [u].[id] = [s].[id]",
            id="update-join",
        ),
        pytest.param(
            lambda: sql.delete("t AS u").where_eq("u.id", 2),
            "DELETE   [u] FROM [t] AS [u]\nWHERE\n  [u].[id] = :id",
            id="delete",
        ),
        pytest.param(
            lambda: sql.delete("t AS u").where_eq("u.id", 2).returning("a", "u.b"),
            "DELETE   [u]\nOUTPUT [DELETED].[a], [DELETED].[b] FROM [t] AS [u]\nWHERE\n  [u].[id] = :id",
            id="delete-output",
        ),
        pytest.param(
            lambda: sql.merge("t AS u").using("s", alias="s").on("u.id = s.id").when_matched_then_delete(),
            "MERGE INTO [t] AS [u]\nUSING [s] AS [s]\nON (\n  [u].[id] = [s].[id]\n)\nWHEN MATCHED THEN DELETE",
            id="merge",
        ),
    ],
)
def test_tsql_aliased_dml_target_renders_valid_shape(factory: Any, expected: str) -> None:
    assert factory().build(dialect="tsql").sql == expected


def test_tsql_rejects_aliased_insert_target() -> None:
    with pytest.raises(SQLBuilderError, match="INSERT targets do not support aliases"):
        sql.insert("t AS u").columns("a").values(1).build(dialect="tsql")


@pytest.mark.parametrize(
    "apply_where",
    [
        pytest.param(lambda d: d.where("id = 1"), id="where"),
        pytest.param(lambda d: d.where_eq("id", 1), id="where-eq"),
        pytest.param(lambda d: d.where_neq("id", None), id="where-neq-none"),
        pytest.param(lambda d: d.where_like("name", "a%"), id="where-like"),
        pytest.param(lambda d: d.where_like("name", "a!%", escape="!"), id="where-like-escape"),
        pytest.param(lambda d: d.where_in("id", [1, 2]), id="where-in"),
        pytest.param(lambda d: d.where_between("age", 1, 10), id="where-between"),
        pytest.param(lambda d: d.where_exists(sql.select("1").from_("other")), id="where-exists"),
        pytest.param(lambda d: d.where_is_null("deleted_at"), id="where-is-null"),
        pytest.param(lambda d: d.where_like_any("name", ["a%", "b%"]), id="where-like-any"),
    ],
)
def test_delete_where_before_from_raises_builder_error(apply_where: Any) -> None:
    """Calling where() or any where_* helper on Delete() before from_() raises SQLBuilderError."""
    with pytest.raises(SQLBuilderError, match="WHERE clause requires a table to be set"):
        apply_where(sql.delete())


def test_insert_from_select_accepts_protocol_builder_and_merges_parameters() -> None:
    """Insert.from_select accepts a SQLBuilderProtocol-compatible builder and merges parameters."""

    class _ProtocolSelect:
        parameters: dict[str, Any]

        def __init__(self) -> None:
            self.parameters = {"status": "active"}

        def get_expression(self) -> exp.Expr:
            return (
                exp
                .select(exp.column("id"))
                .from_("source")
                .where(exp.EQ(this=exp.column("status"), expression=exp.Placeholder(this="status")))
            )

    built = sql.insert("archive").columns("id").from_select(cast("Any", _ProtocolSelect())).build(dialect="postgres")
    normalized = " ".join(built.sql.split())
    assert 'INSERT INTO "archive" ( "id" )' in normalized
    assert 'SELECT "source"."id" AS "id" FROM "source" AS "source"' in normalized
    assert built.parameters == {"status": "active"}


@pytest.mark.parametrize("method", ["build", "to_statement"], ids=["build", "to-statement"])
@pytest.mark.parametrize("builder_kind", ["update", "delete"], ids=["update", "delete"])
def test_dml_lazy_shape_warm_cache_hit_avoids_ast_allocation(
    monkeypatch: pytest.MonkeyPatch, method: str, builder_kind: str
) -> None:
    """Warm Update and Delete fluent chains hit the builder cache with _raw_expr remaining None."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    builder_cls: type[Update | Delete] = Update if builder_kind == "update" else Delete
    assert builder_cls._SUPPORTS_LAZY_SHAPE is True
    assert "_SUPPORTS_LAZY_SHAPE" in builder_cls.__dict__
    assert "_initialize_expression" in builder_cls.__dict__
    assert "_materialize_expression" in builder_cls.__dict__

    def make_builder(marker: str, row_id: int) -> Update | Delete:
        if builder_kind == "update":
            return sql.update("users").set(status=marker).where_eq("id", row_id)
        return sql.delete("users").where_eq("status", marker).where_eq("id", row_id)

    cold = make_builder("active", 1)
    assert cold._raw_expr is None
    assert cold._shape_valid is True

    warm = make_builder("archived", 2)
    expected_params = {"status": "archived", "id": 2}

    def fail_materialize(self: Any) -> Any:
        msg = "Warm cache hit must not materialize SQLGlot AST"
        raise AssertionError(msg)

    if method == "build":
        cold_built = cold.build()
        assert cold._raw_expr is None
        assert cold._shape_valid is True
        monkeypatch.setattr(builder_cls, "_materialize_expression", fail_materialize)
        warm_built = warm.build()
        assert warm_built.sql == cold_built.sql
        assert warm_built.parameters == expected_params
    else:
        cold_stmt = cold.to_statement()
        assert cold._raw_expr is None
        assert cold._shape_valid is True
        monkeypatch.setattr(builder_cls, "_materialize_expression", fail_materialize)
        warm_stmt = warm.to_statement()
        assert warm_stmt.sql == cold_stmt.sql
        assert warm_stmt.named_parameters == expected_params

    assert warm._raw_expr is None
    assert warm._shape_valid is True
    stats = cache._caches["builder"].get_stats()
    assert (stats.misses, stats.hits) == (1, 1)


@pytest.mark.parametrize("builder_kind", ["update", "delete"], ids=["update", "delete"])
def test_dml_chaining_after_cold_build_keeps_lazy_shape_and_updates_sql(
    monkeypatch: pytest.MonkeyPatch, builder_kind: str
) -> None:
    """Cold Update/Delete builds use _materialize_for_build() so subsequent chaining stays accurate."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    builder: Update | Delete = (
        sql.update("users").set(status="active").where_eq("id", 1)
        if builder_kind == "update"
        else sql.delete("users").where_eq("id", 1)
    )
    first = builder.build()
    assert builder._raw_expr is None
    assert builder._shape_valid is True

    builder.where_eq("tenant_id", 9)
    assert builder._raw_expr is None
    assert builder._shape_valid is True

    second = builder.build()
    assert second.sql != first.sql
    assert "tenant_id" in second.sql
    assert second.parameters["tenant_id"] == 9


@pytest.mark.parametrize(
    ("trigger", "expected_fragment"),
    [
        pytest.param(lambda b: b.returning("id"), "RETURNING", id="returning"),
        pytest.param(lambda b: b.join("profiles", on="users.id = profiles.user_id"), "JOIN", id="update-join"),
        pytest.param(
            lambda b: b.get_expression().where(
                exp.EQ(this=exp.column("flag"), expression=exp.Literal.number(1)), copy=False
            ),
            "flag",
            id="get-expression-mutate",
        ),
    ],
)
def test_update_materialization_triggers_invalidate_lazy_shape_immediately(
    monkeypatch: pytest.MonkeyPatch, trigger: Any, expected_fragment: str
) -> None:
    """returning(), Update.join(), and get_expression() materialize _raw_expr and clear lazy shape state."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    builder = sql.update("users").set(status="active").where_eq("id", 1)
    initial_sql = builder.build(dialect="postgres").sql
    assert builder._raw_expr is None
    assert builder._shape_valid is True

    trigger(builder)
    assert isinstance(builder._raw_expr, exp.Update)
    assert builder._shape_valid is False
    assert builder._shape_ops is None

    updated_sql = builder.build(dialect="postgres").sql
    assert updated_sql != initial_sql
    assert expected_fragment in updated_sql


def test_delete_returning_invalidates_lazy_shape_immediately(monkeypatch: pytest.MonkeyPatch) -> None:
    """Delete.returning() materializes _raw_expr, clears _shape_ops, and produces RETURNING SQL."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    builder = sql.delete("users").where_eq("id", 1)
    initial_sql = builder.build(dialect="postgres").sql
    assert builder._raw_expr is None
    assert builder._shape_valid is True

    builder.returning("id")
    assert isinstance(builder._raw_expr, exp.Delete)
    assert builder._shape_valid is False
    assert builder._shape_ops is None

    updated_sql = builder.build(dialect="postgres").sql
    assert updated_sql != initial_sql
    assert "RETURNING" in updated_sql


@pytest.mark.parametrize("dialect", [None, "postgres", "tsql"], ids=["generic", "postgres", "tsql"])
def test_update_table_alias_preserved_across_lazy_and_materialized_paths(dialect: str | None) -> None:
    """Update.table(name, alias=...) preserves the alias identically on lazy and materialized paths."""
    lazy_builder = Update().table("users", alias="u").set(status="active").where_eq("u.id", 1)
    assert lazy_builder._raw_expr is None
    assert lazy_builder._shape_valid is True
    lazy_built = lazy_builder.build(dialect=dialect)

    eager_builder = Update().table("users", alias="u").set(status="active").where_eq("u.id", 1)
    assert isinstance(eager_builder.get_expression(), exp.Update)
    assert eager_builder._shape_valid is False
    eager_built = eager_builder.build(dialect=dialect)

    assert lazy_built.sql == eager_built.sql
    assert lazy_built.parameters == {"status": "active", "id": 1}
    assert "u" in lazy_built.sql
    if dialect == "tsql":
        assert lazy_built.sql.startswith("UPDATE [u] SET")
        assert "FROM [users] AS [u]" in lazy_built.sql


@pytest.mark.parametrize(
    "invalid_call",
    [
        pytest.param(lambda: Update().table("invalid table!"), id="update-invalid-table"),
        pytest.param(lambda: Update().table("users; DROP TABLE x"), id="update-semicolon-table"),
        pytest.param(lambda: Update().table("users", alias="as"), id="update-reserved-alias"),
        pytest.param(lambda: Delete().from_("users; DROP TABLE x"), id="delete-semicolon-table"),
        pytest.param(lambda: Delete().from_("invalid table!"), id="delete-invalid-table"),
    ],
)
def test_dml_table_reference_validation_raises_eagerly(invalid_call: Any) -> None:
    """Invalid UPDATE/DELETE table names and aliases raise SQLBuilderError at the fluent call site."""
    with pytest.raises(SQLBuilderError):
        invalid_call()


@pytest.mark.parametrize(
    ("factory", "expected_message"),
    [
        pytest.param(lambda: Update(), "No table specified for UPDATE statement.", id="update-no-table"),
        pytest.param(
            lambda: Update("users"),
            "At least one SET clause must be specified for UPDATE statement.",
            id="update-no-set",
        ),
        pytest.param(
            lambda: Delete(),
            "DELETE requires a table to be specified. Use from\\(\\) to set the table.",
            id="delete-no-table",
        ),
    ],
)
def test_incomplete_dml_builders_still_raise_expected_build_errors(
    monkeypatch: pytest.MonkeyPatch, factory: Any, expected_message: str
) -> None:
    """Lazy Update and Delete builders preserve exact _prepare_expression_for_build validation errors."""
    cache = NamespacedCache()
    monkeypatch.setattr("sqlspec.builder._base.get_cache", lambda: cache)

    for _ in range(2):
        builder = factory()
        with pytest.raises(SQLBuilderError, match=expected_message):
            builder.build()
