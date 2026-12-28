"""Regression tests for DDL builder identifier and statement generation."""

from typing import Any, cast

import pytest
from sqlglot import exp, parse_one

from sqlspec import sql
from sqlspec.builder._ddl import (
    _BARE_IDENTIFIER_RE,
    CONSTRAINT_TYPE_CHECK,
    CONSTRAINT_TYPE_FOREIGN_KEY,
    VALID_FOREIGN_KEY_ACTIONS,
    AlterTable,
    ColumnDefinition,
    ConstraintDefinition,
    CreateIndex,
    CreateSequence,
    CreateTable,
    build_column_expression,
    build_constraint_expression,
)
from sqlspec.core import StatementConfig
from sqlspec.exceptions import SQLBuilderError


def test_auto_increment_column_renders_auto_increment() -> None:
    expr = build_column_expression(ColumnDefinition("id", "INT", auto_increment=True))
    assert "AUTO_INCREMENT" in expr.sql()


def test_create_index_using_renders_using_clause() -> None:
    result = CreateIndex("idx").on_table("t").columns("a").using("BTREE").build()
    assert "USING" in result.sql
    assert "BTREE" in result.sql


def test_create_index_using_without_columns_renders_using_clause() -> None:
    result = CreateIndex("idx").on_table("t").using("HASH").build()
    assert "USING" in result.sql
    assert "HASH" in result.sql


def test_foreign_key_deferrable_initially_deferred_renders_clause() -> None:
    result = (
        CreateTable("t")
        .column("user_id", "INT")
        .foreign_key_constraint("user_id", "users", "id", deferrable=True, initially_deferred=True)
        .build()
    )
    assert "DEFERRABLE" in result.sql
    assert "INITIALLY DEFERRED" in result.sql


def test_foreign_key_deferrable_initially_immediate_renders_clause() -> None:
    constraint = ConstraintDefinition(
        constraint_type=CONSTRAINT_TYPE_FOREIGN_KEY,
        columns=["user_id"],
        references_table="users",
        references_columns=["id"],
        deferrable=True,
        initially_deferred=False,
    )
    expr = build_constraint_expression(constraint)
    assert expr is not None
    sql = expr.sql()
    assert "DEFERRABLE" in sql
    assert "INITIALLY IMMEDIATE" in sql


def test_valid_foreign_key_actions_excludes_none() -> None:
    assert None not in VALID_FOREIGN_KEY_ACTIONS


def test_foreign_key_action_none_still_short_circuits_validation() -> None:
    table = CreateTable("orders")
    table.foreign_key_constraint("user_id", "users", "id", on_delete=None, on_update=None)


def test_foreign_key_action_invalid_value_still_raises() -> None:
    with pytest.raises(SQLBuilderError):
        CreateTable("orders").foreign_key_constraint("user_id", "users", "id", on_delete="EXPLODE")


def test_ddl_check_constraint_check_constraint_column_expression_stores_condition_expr() -> None:
    condition = sql.column("age") > 0
    table = CreateTable("users").column("age", "INT").check_constraint(condition)
    constraint = table._constraints[-1]
    assert constraint.condition is None
    assert constraint.condition_expr is condition.sqlglot_expression


def test_ddl_check_constraint_build_constraint_expression_uses_condition_expr_without_reparse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    condition = sql.column("age") > 0
    constraint = ConstraintDefinition(
        constraint_type=CONSTRAINT_TYPE_CHECK, name="ck_age", condition_expr=condition.sqlglot_expression
    )

    def fail_maybe_parse(*args: object, **kwargs: object) -> object:
        msg = "condition_expr should bypass exp.maybe_parse"
        raise AssertionError(msg)

    monkeypatch.setattr("sqlspec.builder._ddl.exp.maybe_parse", fail_maybe_parse)
    expr = build_constraint_expression(constraint)
    assert expr is not None
    assert "CK_AGE" in expr.sql().upper()


@pytest.mark.parametrize("dialect", ["postgres", "sqlite", "mysql", "oracle", "tsql"])
def test_create_index_where_renders_predicate_per_dialect(dialect: str) -> None:
    result = CreateIndex("ix_t_k").unique().on_table("t").columns("k").where("k IS NOT NULL").build(dialect=dialect)
    assert "WHERE" in result.sql.upper()
    assert "NULL" in result.sql.upper()


def test_create_index_where_with_tsql_if_not_exists_guard() -> None:
    result = (
        CreateIndex("ix_queue_tasks_task_key")
        .if_not_exists()
        .unique()
        .on_table("queue_tasks")
        .columns("task_key")
        .where("task_key IS NOT NULL")
        .build(dialect="tsql")
    )
    exec_payload = result.sql.split("EXEC")[-1]
    assert "WHERE" in exec_payload.upper()
    assert "NULL" in exec_payload.upper()


def test_create_index_where_accepts_expression() -> None:
    result = (
        CreateIndex("ix_t_k")
        .unique()
        .on_table("t")
        .columns("k")
        .where(exp.condition("k IS NOT NULL"))
        .build(dialect="postgres")
    )
    assert "WHERE" in result.sql.upper()
    assert "NULL" in result.sql.upper()


def test_create_table_parses_types_with_target_dialect() -> None:
    """Target dialect should allow dialect-specific column types to parse."""
    result = sql.create_table("t").column("a", "DATETIME2(6)").build(dialect="tsql")
    assert "DATETIME2(6)" in result.sql


def test_unparsable_type_raises_builder_error() -> None:
    """Unparsable column types raise SQLBuilderError naming the column."""
    with pytest.raises(SQLBuilderError) as exc_info:
        sql.create_table("t").column("a", "DATETIME2(6)").build()
    assert "'a'" in str(exc_info.value)


def test_rebuild_for_other_dialect() -> None:
    """Switching dialect on the same builder re-parses and raises if unparsable."""
    builder = sql.create_table("t").column("a", "TIMESTAMPTZ")
    pg_result = builder.build(dialect="postgres")
    assert "TIMESTAMPTZ" in pg_result.sql.upper() or "TIMESTAMP" in pg_result.sql.upper()

    tsql_result = builder.build(dialect="tsql")
    assert "DATETIMEOFFSET" in tsql_result.sql.upper() or "TIMESTAMP" in tsql_result.sql.upper()

    raising_builder = sql.create_table("t").column("a", "DATETIME2(6)")
    assert "DATETIME2(6)" in raising_builder.build(dialect="tsql").sql
    with pytest.raises(SQLBuilderError) as exc_info:
        raising_builder.build()
    assert "'a'" in str(exc_info.value)


def test_alter_table_add_column_with_target_dialect() -> None:
    """AlterTable add_column parses column types with target dialect."""
    result = sql.alter_table("t").add_column("b", "NVARCHAR(MAX)").build(dialect="tsql")
    assert "NVARCHAR(MAX)" in result.sql

    dt2_result = sql.alter_table("t").add_column("b", "DATETIME2(6)").build(dialect="tsql")
    assert "DATETIME2(6)" in dt2_result.sql


@pytest.mark.parametrize("enable_caching", [True, False])
@pytest.mark.parametrize("operation", ["create", "add", "alter"])
def test_ddl_to_statement_uses_configured_dialect(operation: str, enable_caching: bool) -> None:
    if operation == "create":
        builder: CreateTable | AlterTable = sql.create_table("t").column("a", "DATETIME2(6)")
    elif operation == "add":
        builder = sql.alter_table("t").add_column("a", "DATETIME2(6)")
    else:
        builder = sql.alter_table("t").alter_column_type("a", "DATETIME2(6)")

    result = builder.to_statement(StatementConfig(dialect="tsql", enable_caching=enable_caching))
    assert "DATETIME2(6)" in result.sql
    with pytest.raises(SQLBuilderError, match="Column 'a'"):
        builder.to_statement(StatementConfig(enable_caching=enable_caching))
    assert "DATETIME2(6)" in builder.build(dialect="tsql").sql


def test_alter_column_type_uses_target_dialect() -> None:
    builder = sql.alter_table("t").alter_column_type("a", "DATETIME2(6)")
    assert "DATETIME2(6)" in builder.build(dialect="tsql").sql
    with pytest.raises(SQLBuilderError, match="Column 'a'"):
        builder.build()


@pytest.mark.parametrize(("dialect", "dtype"), [("mssql", "DATETIME2(6)"), ("mariadb", "INT"), ("cockroachdb", "INT8")])
def test_ddl_accepts_public_dialect_aliases(dialect: str, dtype: str) -> None:
    builder = sql.create_table("t", dialect=dialect).column("a", dtype)
    assert "CREATE TABLE" in builder.build().sql
    assert "CREATE TABLE" in builder.to_statement().sql
    builder = sql.create_table("t").column("a", dtype)
    assert "CREATE TABLE" in builder.build(dialect=dialect).sql
    assert "CREATE TABLE" in builder.to_statement(StatementConfig(dialect=dialect)).sql


def test_create_table_timestamp_on_tsql_renders_datetime2() -> None:
    """Standard TIMESTAMP logical column type renders as DATETIME2 on T-SQL instead of ROWVERSION."""
    builder = sql.create_table("t").column("applied_at", "TIMESTAMP", default="CURRENT_TIMESTAMP")
    sql_text = builder.build(dialect="tsql").sql
    assert "DATETIME2" in sql_text
    assert "ROWVERSION" not in sql_text


def test_ddl_builders_preserve_quoted_and_schema_qualified_identifiers() -> None:
    """CreateTable, DropTable, and AlterTable preserve identifier quoting without double-wrapping."""
    pg_config = StatementConfig(dialect="postgres")

    create_from_qualified = sql.create_table('"App"."Tracker"').column("id", "INT").to_statement(pg_config)
    create_from_in_schema = sql.create_table('"Tracker"').in_schema('"App"').column("id", "INT").to_statement(pg_config)
    drop_stmt = sql.drop_table('"App"."Tracker"').to_statement(pg_config)
    alter_from_qualified = sql.alter_table('"App"."Tracker"').add_column("replaces", "TEXT").to_statement(pg_config)
    alter_from_in_schema = (
        sql.alter_table('"Tracker"').in_schema('"App"').add_column("replaces", "TEXT").to_statement(pg_config)
    )

    assert create_from_qualified.sql.startswith('CREATE TABLE "App"."Tracker"')
    assert create_from_in_schema.sql.startswith('CREATE TABLE "App"."Tracker"')
    assert drop_stmt.sql == 'DROP TABLE "App"."Tracker"'
    assert alter_from_qualified.sql.startswith('ALTER TABLE "App"."Tracker" ADD COLUMN')
    assert alter_from_in_schema.sql.startswith('ALTER TABLE "App"."Tracker" ADD COLUMN')
    for stmt in (create_from_qualified, create_from_in_schema, drop_stmt, alter_from_qualified, alter_from_in_schema):
        assert '""' not in stmt.sql


def test_ddl_identifiers_with_spaces_and_escaped_quotes() -> None:
    config = StatementConfig(dialect="postgres")
    schema = '"App Schema"'
    table = '"Migration ""Tracker"""'
    qualified = f"{schema}.{table}"

    create = sql.create_table(table).in_schema(schema).column("id", "INT").to_statement(config)
    alter = sql.alter_table(qualified).add_column("name", "TEXT").to_statement(config)
    drop = sql.drop_table(qualified).to_statement(config)

    assert create.sql.startswith(f"CREATE TABLE {qualified} (")
    assert alter.sql.startswith(f"ALTER TABLE {qualified} ADD COLUMN")
    assert drop.sql == f"DROP TABLE {qualified}"


@pytest.mark.parametrize("dialect", ["oracle", "db2", "snowflake"])
@pytest.mark.parametrize("table", ['"History"."Migration Tracker"', "history.tracker"])
def test_ddl_quoting_survives_dialect_rendering(dialect: str, table: str) -> None:
    expected = '"history"."tracker"' if dialect == "snowflake" and table == "history.tracker" else table
    config = StatementConfig(dialect=dialect)
    builders = (
        (sql.create_table(table).column("id", "INT"), "CREATE TABLE"),
        (sql.alter_table(table).add_column("name", "TEXT"), "ALTER TABLE"),
        (sql.drop_table(table), "DROP TABLE"),
    )
    for builder, command in builders:
        assert builder.build(dialect=dialect).sql.startswith(f"{command} {expected}")
        assert builder.to_statement(config).sql.startswith(f"{command} {expected}")


@pytest.mark.parametrize("dialect", ["oracle", "db2"])
@pytest.mark.parametrize("quoted", [True, False])
def test_tracking_table_dml_preserves_table_quotes(dialect: str, quoted: bool) -> None:
    table = '"History"."Migration Tracker"' if quoted else "history.tracker"
    config = StatementConfig(dialect=dialect)
    builders = (
        sql.select("version_num").from_(table),
        sql.insert(table).columns("version_num").values("0001"),
        sql.update(table).set("version_num", "0002"),
        sql.delete().from_(table),
    )
    for builder in builders:
        statement = builder.to_statement(config)
        assert builder.to_statement(config).sql == statement.sql
        parsed = parse_one(statement.sql, read=dialect)
        target = parsed.find(exp.Table)
        assert isinstance(target, exp.Table)
        assert target.name == ("Migration Tracker" if quoted else "tracker")
        assert target.db == ("History" if quoted else "history")
        assert target.this.quoted is quoted
        assert target.args["db"].quoted is quoted


@pytest.mark.parametrize("table", ["tracker$log", "tracker#log"])
def test_oracle_bare_table_special_characters_keep_folding(table: str) -> None:
    statement = sql.select("version_num").from_(table).to_statement(StatementConfig(dialect="oracle"))
    assert f"FROM {table} {table}" in statement.sql


@pytest.mark.parametrize("schema", ["App", "tracker#log"])
def test_oracle_mixed_table_quote_provenance(schema: str) -> None:
    table = f'"{schema}".tracker#log'
    config = StatementConfig(dialect="oracle")
    query = sql.select("version_num").from_(table).to_statement(config)
    ddl = sql.create_table(table).column("id", "INT").to_statement(config)

    assert f"FROM {table} tracker#log" in query.sql
    assert ddl.sql.startswith(f"CREATE TABLE {table} (")


def test_create_table_partition_by_renders_valid_partition_clause() -> None:
    stmt = sql.create_table("events", dialect="postgres").column("id", "INT").partition_by("RANGE (created_at)").build()
    assert 'PARTITION BY RANGE("created_at")' in stmt.sql
    assert "'RANGE (created_at)'" not in stmt.sql


def test_create_table_composite_primary_key_columns_and_named_pk() -> None:
    composite_sql = (
        sql
        .create_table("memberships", dialect="postgres")
        .column("org_id", "INT", primary_key=True)
        .column("user_id", "INT", primary_key=True)
        .build()
        .sql
    )
    assert 'PRIMARY KEY ("org_id", "user_id")' in composite_sql
    assert '"org_id" INT PRIMARY KEY' not in composite_sql

    named_pk_sql = (
        sql
        .create_table("users", dialect="postgres")
        .column("id", "INT", primary_key=True)
        .primary_key_constraint("id", name="pk_users")
        .build()
        .sql
    )
    assert 'CONSTRAINT "pk_users" PRIMARY KEY ("id")' in named_pk_sql
    assert '"id" INT PRIMARY KEY' not in named_pk_sql


def test_alter_table_add_column_position_and_truncate_restrict() -> None:
    after_sql = sql.alter_table("users", dialect="mysql").add_column("email", "VARCHAR(255)", after="name").build().sql
    assert "AFTER `name`" in after_sql

    first_sql = sql.alter_table("users", dialect="mysql").add_column("id", "INT", first=True).build().sql
    assert "FIRST" in first_sql

    restrict_sql = sql.truncate("users", dialect="postgres").restrict().build().sql
    assert "RESTRICT" in restrict_sql


def test_ddl_rebuilds_after_mutation_and_resets_parameters() -> None:
    builder = sql.create_table("users", dialect="postgres").column("id", "INT")
    first_sql = builder.build().sql
    builder.column("name", "TEXT").if_not_exists()
    second_sql = builder.build().sql
    assert '"name"' not in first_sql
    assert '"name"' in second_sql
    assert "IF NOT EXISTS" in second_sql

    union_query = sql.select("id").from_("a").where_eq("x", 1).union(sql.select("id").from_("b").where_eq("y", 2))
    view_builder = sql.create_view("v_ids", dialect="postgres").as_select(union_query)
    first_built = view_builder.build()
    second_built = view_builder.build(dialect="sqlite")
    assert first_built.parameters == second_built.parameters
    assert "UNION" in first_built.sql


@pytest.mark.parametrize("bad_ident", ["", " ", "123abc", "btree; DROP TABLE t", "btree\n", "a-b", "a b", 123])
def test_ddl_clause_identifiers_reject_invalid_values(bad_ident: object) -> None:
    """DDL option keys and raw clause identifiers reject non-identifier tokens including trailing newlines."""
    bad_value = cast("Any", bad_ident)
    with pytest.raises(SQLBuilderError):
        CreateIndex("idx").on_table("t").columns("a").using(bad_value)

    with pytest.raises(SQLBuilderError):
        CreateTable("t").column("id", "INT").engine(bad_value)

    with pytest.raises(SQLBuilderError):
        CreateTable("t").column("id", "INT").tablespace(bad_value)

    with pytest.raises(SQLBuilderError):
        CreateTable("t").column("id", "INT").with_option(bad_value, 1)

    with pytest.raises(SQLBuilderError):
        sql.create_materialized_view("mv").as_select("SELECT 1").storage_parameter(bad_value, 1)

    with pytest.raises(SQLBuilderError):
        sql.create_materialized_view("mv").as_select("SELECT 1").tablespace(bad_value)

    with pytest.raises(SQLBuilderError):
        sql.create_materialized_view("mv").as_select("SELECT 1").using_index(bad_value)


def test_bare_identifier_pattern_rejects_trailing_newline() -> None:
    """Identifier regex uses full-string anchors so trailing newlines never match."""
    assert _BARE_IDENTIFIER_RE.fullmatch("valid_ident_1") is not None
    assert _BARE_IDENTIFIER_RE.fullmatch("valid_ident_1\n") is None


@pytest.mark.parametrize(
    "bad_partition_spec",
    ["", "   ", "RANGE (id); DROP TABLE t", "); DROP TABLE t", "bad\x00spec", "RANGE (", "SELECT 1"],
)
def test_create_table_partition_by_rejects_invalid_or_multi_statement_specs(bad_partition_spec: str) -> None:
    """CreateTable.partition_by rejects unparsable fallback tokens and non-expression statements."""
    with pytest.raises(SQLBuilderError, match="PARTITION BY"):
        CreateTable("events", dialect="postgres").column("id", "INT").partition_by(bad_partition_spec).build()


def test_create_table_ddl_clauses_accept_valid_identifiers() -> None:
    """Valid bare clause identifiers build clean DDL statements."""
    table_stmt = (
        CreateTable("t", dialect="mysql")
        .column("id", "INT")
        .engine("InnoDB")
        .tablespace("ts_main")
        .with_option("row_format", "DYNAMIC")
        .build()
    )
    assert "ENGINE=`InnoDB`" in table_stmt.sql
    assert "TABLESPACE=`ts_main`" in table_stmt.sql
    assert "ROW_FORMAT='DYNAMIC'" in table_stmt.sql

    mv_stmt = (
        sql
        .create_materialized_view("mv", dialect="postgres")
        .as_select("SELECT 1")
        .tablespace("fast_ts")
        .using_index("idx_mv")
        .storage_parameter("fillfactor", 70)
        .build()
    )
    assert 'TABLESPACE="fast_ts"' in mv_stmt.sql or "tablespace" in mv_stmt.sql.lower()
    assert "fillfactor='70'" in mv_stmt.sql


@pytest.mark.parametrize("bad_int", [True, False, "1; DROP TABLE t", "abc", "", 1.5, None])
def test_create_sequence_rejects_bool_and_non_integer_bounds(bad_int: object) -> None:
    """Sequence numeric options reject booleans and non-integer inputs."""
    bad_value = cast("Any", bad_int)
    if bad_int is not None:
        with pytest.raises(SQLBuilderError):
            CreateSequence("seq", start_with=bad_value)

    with pytest.raises(SQLBuilderError):
        CreateSequence("seq").start_with(bad_value)

    with pytest.raises(SQLBuilderError):
        CreateSequence("seq").increment_by(bad_value)

    with pytest.raises(SQLBuilderError):
        CreateSequence("seq").min_value(bad_value)

    with pytest.raises(SQLBuilderError):
        CreateSequence("seq").max_value(bad_value)

    with pytest.raises(SQLBuilderError):
        CreateSequence("seq").cache(bad_value)


def test_create_sequence_coerces_integer_strings() -> None:
    """Sequence integer options accept integer strings alongside integers."""
    stmt = (
        CreateSequence("seq", dialect="postgres")
        .start_with(cast("Any", "10"))
        .increment_by(cast("Any", "2"))
        .cache(cast("Any", "5"))
        .build()
    )
    assert "START WITH 10" in stmt.sql
    assert "INCREMENT BY 2" in stmt.sql
    assert "CACHE 5" in stmt.sql


def test_alter_table_drop_column_and_constraint_omit_forced_if_exists() -> None:
    """AlterTable.drop_column and drop_constraint do not emit forced IF EXISTS clauses."""
    col_sql = AlterTable("users", dialect="postgres").drop_column("email").build().sql
    assert " ".join(col_sql.split()) == 'ALTER TABLE "users" DROP COLUMN "email"'
    assert "IF EXISTS" not in col_sql

    constraint_sql = AlterTable("users", dialect="postgres").drop_constraint("fk_users").build().sql
    assert " ".join(constraint_sql.split()) == 'ALTER TABLE "users" DROP CONSTRAINT "fk_users"'
    assert "IF EXISTS" not in constraint_sql


def test_create_schema_authorization_and_tablespace_emit_outside_with() -> None:
    """AUTHORIZATION and TABLESPACE clauses render outside WITH (...) on PostgreSQL."""
    schema_sql = sql.create_schema("analytics", dialect="postgres").authorization("alice").build().sql
    assert schema_sql == 'CREATE SCHEMA "analytics" AUTHORIZATION "alice"'
    assert "WITH (" not in schema_sql

    table_sql = CreateTable("events", dialect="postgres").column("id", "INT").tablespace("fast_ts").build().sql
    assert 'TABLESPACE "fast_ts"' in table_sql
    assert "WITH (" not in table_sql

    mv_sql = (
        sql
        .create_materialized_view("mv_events", dialect="postgres")
        .as_select("SELECT 1")
        .tablespace("fast_ts")
        .storage_parameter("fillfactor", 70)
        .build()
        .sql
    )
    assert "CREATE MATERIALIZED VIEW" in mv_sql
    assert 'TABLESPACE "fast_ts"' in mv_sql
    assert "fillfactor='70'" in mv_sql
    assert 'TABLESPACE="fast_ts"' not in mv_sql


@pytest.mark.parametrize(
    ("builder_factory", "expected"),
    [
        pytest.param(lambda: sql.drop_table("t", dialect="postgres").restrict(), 'DROP TABLE "t" RESTRICT', id="table"),
        pytest.param(lambda: sql.drop_view("v", dialect="postgres").restrict(), 'DROP VIEW "v" RESTRICT', id="view"),
        pytest.param(
            lambda: sql.drop_schema("s", dialect="postgres").restrict(), 'DROP SCHEMA "s" RESTRICT', id="schema"
        ),
    ],
)
def test_drop_builders_honor_restrict(builder_factory: Any, expected: str) -> None:
    """Single-object DROP builders emit RESTRICT when restrict() is called."""
    assert builder_factory().build().sql == expected


def test_create_sequence_spangres_emits_spanner_options_and_rejects_unsupported() -> None:
    """CreateSequence on spangres emits OPTIONS syntax and rejects unsupported sequence options."""
    seq_sql = CreateSequence("seq_items", dialect="spangres").start_with(7).build().sql
    assert (
        seq_sql
        == "CREATE SEQUENCE \"seq_items\" OPTIONS (sequence_kind = 'bit_reversed_positive', start_with_counter = 7)"
    )

    with pytest.raises(SQLBuilderError, match="INCREMENT BY"):
        CreateSequence("seq_items", dialect="spangres").increment_by(2).build()
