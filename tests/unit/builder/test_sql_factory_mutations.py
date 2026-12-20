"""Unit tests for SQL factory functionality including parameter binding fixes and new features."""

import pytest
from sqlglot import parse_one

from sqlspec import sql
from sqlspec.builder import (
    Delete,
    Insert,
    Select,
    Update,
    WindowFunctionBuilder,
    build_copy_from_statement,
    build_copy_to_statement,
)
from sqlspec.core import SQL
from sqlspec.exceptions import SQLBuilderError


def test_on_conflict_with_multiple_rows() -> None:
    """Test ON CONFLICT with multiple value rows."""
    query = sql.insert("users").columns("id", "name").values(1, "John").values(2, "Jane").on_conflict("id").do_nothing()
    stmt = query.build()
    assert "INSERT INTO" in stmt.sql
    assert "ON CONFLICT" in stmt.sql
    assert "DO NOTHING" in stmt.sql
    assert "id" in stmt.parameters
    assert "name" in stmt.parameters
    assert "id_1" in stmt.parameters
    assert "name_1" in stmt.parameters


def test_on_conflict_chaining_with_returning() -> None:
    """Test ON CONFLICT chaining with RETURNING clause."""
    query = (
        sql
        .insert("users")
        .columns("id", "name")
        .values(1, "John")
        .on_conflict("id")
        .do_update(name="Updated John")
        .returning("id", "name", "updated_at")
    )
    stmt = query.build()
    assert "INSERT INTO" in stmt.sql
    assert "ON CONFLICT" in stmt.sql
    assert "DO UPDATE" in stmt.sql
    assert "RETURNING" in stmt.sql
    assert "id" in stmt.sql and "name" in stmt.sql and ("updated_at" in stmt.sql)


def test_on_conflict_empty_do_update() -> None:
    """Test ON CONFLICT DO UPDATE with no arguments (should work but do nothing)."""
    query = sql.insert("users").columns("id", "name").values(1, "John").on_conflict("id").do_update()
    stmt = query.build()
    assert "INSERT INTO" in stmt.sql
    assert "ON CONFLICT" in stmt.sql
    assert "DO UPDATE" in stmt.sql


def test_on_conflict_sql_generation_postgres_style() -> None:
    """Test that ON CONFLICT generates PostgreSQL-style syntax that SQLGlot can transpile."""
    query = sql.insert("users").columns("id", "name").values(1, "John").on_conflict("id").do_update(name="Updated")
    stmt = query.build()
    assert "ON CONFLICT(" in stmt.sql or "ON CONFLICT (" in stmt.sql
    assert "DO UPDATE SET" in stmt.sql
    assert '"id"' in stmt.sql or "id" in stmt.sql


def test_on_conflict_type_safety() -> None:
    """Test that ON CONFLICT methods return proper types for method chaining."""
    query_builder = sql.insert("users").columns("id", "name").values(1, "John")
    conflict_builder = query_builder.on_conflict("id")
    assert hasattr(conflict_builder, "do_nothing")
    assert hasattr(conflict_builder, "do_update")
    final_builder = conflict_builder.do_nothing()
    assert hasattr(final_builder, "returning")
    assert hasattr(final_builder, "build")
    final_query = final_builder.returning("id")
    stmt = final_query.build()
    assert "RETURNING" in stmt.sql


def test_merge_when_matched_then_update_with_kwargs() -> None:
    """Test MERGE when_matched_then_update with kwargs support."""
    query = (
        sql
        .merge("users")
        .using("new_users")
        .on("users.id = new_users.id")
        .when_matched_then_update(name="Updated John", email="updated@test.com")
    )
    stmt = query.build()
    assert "MERGE INTO" in stmt.sql
    assert "WHEN MATCHED THEN UPDATE" in stmt.sql
    assert "name" in stmt.parameters
    assert "email" in stmt.parameters
    assert stmt.parameters["name"] == "Updated John"
    assert stmt.parameters["email"] == "updated@test.com"


def test_merge_when_matched_then_update_mixed_dict_kwargs() -> None:
    """Test MERGE when_matched_then_update with mixed dict and kwargs."""
    query = (
        sql
        .merge("users")
        .using("new_users")
        .on("users.id = new_users.id")
        .when_matched_then_update({"name": "Dict Name"}, email="Kwargs Email", status="active")
    )
    stmt = query.build()
    assert "MERGE INTO" in stmt.sql
    assert "WHEN MATCHED THEN UPDATE" in stmt.sql
    assert "name" in stmt.parameters
    assert "email" in stmt.parameters
    assert "status" in stmt.parameters
    assert stmt.parameters["name"] == "Dict Name"
    assert stmt.parameters["email"] == "Kwargs Email"
    assert stmt.parameters["status"] == "active"


def test_merge_when_matched_then_update_with_sql_raw() -> None:
    """Test MERGE when_matched_then_update with sql.raw expressions."""
    query = (
        sql
        .merge("users")
        .using("new_users")
        .on("users.id = new_users.id")
        .when_matched_then_update(
            name="Updated John",
            updated_at=sql.raw("NOW()"),
            status=sql.raw("COALESCE(:new_status, 'active')", new_status="verified"),
        )
    )
    stmt = query.build()
    assert "MERGE INTO" in stmt.sql
    assert "WHEN MATCHED THEN UPDATE" in stmt.sql
    assert "NOW()" in stmt.sql
    assert "COALESCE" in stmt.sql
    assert "name" in stmt.parameters
    assert "new_status" in stmt.parameters
    assert stmt.parameters["name"] == "Updated John"
    assert stmt.parameters["new_status"] == "verified"


def test_merge_when_not_matched_by_source_then_update_with_kwargs() -> None:
    """Test MERGE when_not_matched_by_source_then_update with kwargs support."""
    query = (
        sql
        .merge("users")
        .using("new_users")
        .on("users.id = new_users.id")
        .when_not_matched_by_source_then_update(status="inactive", last_seen=sql.raw("NOW()"))
    )
    stmt = query.build()
    assert "MERGE INTO" in stmt.sql
    assert "WHEN NOT MATCHED BY SOURCE THEN UPDATE" in stmt.sql
    assert "NOW()" in stmt.sql
    assert "status" in stmt.parameters
    assert stmt.parameters["status"] == "inactive"


def test_merge_when_not_matched_by_source_then_update_mixed() -> None:
    """Test MERGE when_not_matched_by_source_then_update with mixed dict and kwargs."""
    query = (
        sql
        .merge("users")
        .using("new_users")
        .on("users.id = new_users.id")
        .when_not_matched_by_source_then_update(
            {"status": "Dict Status"}, last_seen=sql.raw("NOW()"), notes="Kwargs Notes"
        )
    )
    stmt = query.build()
    assert "MERGE INTO" in stmt.sql
    assert "WHEN NOT MATCHED BY SOURCE THEN UPDATE" in stmt.sql
    assert "NOW()" in stmt.sql
    assert "status" in stmt.parameters
    assert "notes" in stmt.parameters
    assert stmt.parameters["status"] == "Dict Status"
    assert stmt.parameters["notes"] == "Kwargs Notes"


def test_merge_empty_update_values_error() -> None:
    """Test that MERGE update methods raise error when no values provided."""
    merge_builder = sql.merge("users").using("new_users").on("users.id = new_users.id")
    with pytest.raises(SQLBuilderError, match="No update values provided"):
        merge_builder.when_matched_then_update()
    with pytest.raises(SQLBuilderError, match="No update values provided"):
        merge_builder.when_not_matched_by_source_then_update()


def test_merge_backward_compatibility() -> None:
    """Test that MERGE methods maintain backward compatibility with dict-only usage."""
    query = (
        sql
        .merge("users")
        .using("new_users")
        .on("users.id = new_users.id")
        .when_matched_then_update({"name": "Updated", "email": "updated@test.com"})
        .when_not_matched_by_source_then_update({"status": "inactive"})
    )
    stmt = query.build()
    assert "MERGE INTO" in stmt.sql
    assert "WHEN MATCHED THEN UPDATE" in stmt.sql
    assert "WHEN NOT MATCHED BY SOURCE THEN UPDATE" in stmt.sql
    assert "name" in stmt.parameters
    assert "email" in stmt.parameters
    assert "status" in stmt.parameters


def test_merge_complete_example() -> None:
    """Test MERGE example with all features."""
    query = (
        sql
        .merge("users")
        .using("new_users")
        .on("users.id = new_users.id")
        .when_matched_then_update(
            name=sql.raw("new_users.name"), email=sql.raw("new_users.email"), updated_at=sql.raw("NOW()")
        )
        .when_not_matched_then_insert(
            ["id", "name", "email", "created_at"],
            [sql.raw("new_users.id"), sql.raw("new_users.name"), sql.raw("new_users.email"), sql.raw("NOW()")],
        )
        .when_not_matched_by_source_then_update(status="archived", archived_at=sql.raw("NOW()"))
    )
    stmt = query.build()
    assert "MERGE INTO" in stmt.sql
    assert "WHEN MATCHED THEN UPDATE" in stmt.sql
    assert "WHEN NOT MATCHED THEN INSERT" in stmt.sql
    assert "WHEN NOT MATCHED BY SOURCE THEN UPDATE" in stmt.sql
    assert "NOW()" in stmt.sql
    assert "status" in stmt.parameters
    assert stmt.parameters["status"] == "archived"
    assert len(stmt.parameters) == 1


def test_querybuilder_parameter_style_handling_regression() -> None:
    """Regression test for QueryBuilder parameter style handling fix."""
    query = sql.select("id", "name", "price").from_("products").where("category = $1", "Electronics")
    stmt = query.build()
    assert "WHERE" in stmt.sql
    assert "category" in stmt.sql
    assert len(stmt.parameters) == 1
    assert "Electronics" in stmt.parameters.values()


def test_querybuilder_handles_all_parameter_styles() -> None:
    """Test that QueryBuilder handles all parameter styles correctly."""
    query1 = sql.select("*").from_("test_table").where("category = $1", "Electronics")
    stmt1 = query1.build()
    assert "WHERE" in stmt1.sql
    assert len(stmt1.parameters) == 1
    assert "Electronics" in stmt1.parameters.values()
    query2 = sql.select("*").from_("test_table").where("status = :status", status="active")
    stmt2 = query2.build()
    assert "WHERE" in stmt2.sql
    assert len(stmt2.parameters) == 1
    assert "active" in stmt2.parameters.values()
    query3 = sql.select("*").from_("test_table").where("name = ?", "John")
    stmt3 = query3.build()
    assert "WHERE" in stmt3.sql
    assert len(stmt3.parameters) == 1
    assert "John" in stmt3.parameters.values()


def test_querybuilder_parameter_conversion_preserves_functionality() -> None:
    """Test that parameter conversion in QueryBuilder preserves all functionality."""
    query = sql.select("*").from_("orders").where("total > $1 AND status = $2", 100.0, "pending")
    stmt = query.build()
    assert "WHERE" in stmt.sql
    assert len(stmt.parameters) == 2
    assert 100.0 in stmt.parameters.values()
    assert "pending" in stmt.parameters.values()
    complex_query = sql.select("*").from_("events").where("created_at > $1 AND type = $2", "2023-01-01", "click")
    complex_stmt = complex_query.build()
    assert "WHERE" in complex_stmt.sql
    assert len(complex_stmt.parameters) == 2
    assert "2023-01-01" in complex_stmt.parameters.values()
    assert "click" in complex_stmt.parameters.values()


def test_sql_call_with_update_returning() -> None:
    """Test that sql() accepts UPDATE statements with RETURNING clause."""
    update_sql = "UPDATE books SET title = :title, pages = :pages WHERE id = :id RETURNING *"
    query = sql(update_sql)
    assert isinstance(query, SQL)
    assert query.returns_rows()
    assert "UPDATE" in query.raw_sql.upper()
    assert "RETURNING" in query.raw_sql.upper()


def test_sql_call_with_insert_returning() -> None:
    """Test that sql() accepts INSERT statements with RETURNING clause."""
    insert_sql = "INSERT INTO books (title, pages) VALUES (:title, :pages) RETURNING id, title"
    query = sql(insert_sql)
    assert isinstance(query, SQL)
    assert query.returns_rows()
    assert "INSERT" in query.raw_sql.upper()
    assert "RETURNING" in query.raw_sql.upper()


def test_sql_call_with_delete_returning() -> None:
    """Test that sql() accepts DELETE statements with RETURNING clause."""
    delete_sql = "DELETE FROM books WHERE id = :id RETURNING id, title"
    query = sql(delete_sql)
    assert isinstance(query, SQL)
    assert query.returns_rows()
    assert "DELETE" in query.raw_sql.upper()
    assert "RETURNING" in query.raw_sql.upper()


def test_sql_call_rejects_update_without_returning() -> None:
    """Test that sql() rejects UPDATE statements without RETURNING clause."""
    update_sql = "UPDATE books SET title = :title WHERE id = :id"
    with pytest.raises(SQLBuilderError) as exc_info:
        sql(update_sql)
    assert "only supports SELECT statements or DML statements with RETURNING clause" in str(exc_info.value)
    assert "UPDATE" in str(exc_info.value)


def test_sql_call_rejects_insert_without_returning() -> None:
    """Test that sql() rejects INSERT statements without RETURNING clause."""
    insert_sql = "INSERT INTO books (title, pages) VALUES (:title, :pages)"
    with pytest.raises(SQLBuilderError) as exc_info:
        sql(insert_sql)
    assert "only supports SELECT statements or DML statements with RETURNING clause" in str(exc_info.value)
    assert "INSERT" in str(exc_info.value)


def test_sql_call_rejects_delete_without_returning() -> None:
    """Test that sql() rejects DELETE statements without RETURNING clause."""
    delete_sql = "DELETE FROM books WHERE id = :id"
    with pytest.raises(SQLBuilderError) as exc_info:
        sql(delete_sql)
    assert "only supports SELECT statements or DML statements with RETURNING clause" in str(exc_info.value)
    assert "DELETE" in str(exc_info.value)


def test_sql_update_method_with_returning() -> None:
    """Test that sql.update() returns Update builder for statements with RETURNING (use sql() for SQL object)."""
    update_sql = "UPDATE books SET title = :title WHERE id = :id RETURNING *"
    query = sql.update(update_sql)
    assert isinstance(query, Update)
    sql_query = sql(update_sql)
    assert isinstance(sql_query, SQL)
    assert sql_query.returns_rows()


def test_sql_insert_method_with_returning() -> None:
    """Test that sql.insert() returns Insert builder for statements with RETURNING (use sql() for SQL object)."""
    insert_sql = "INSERT INTO books (title) VALUES (:title) RETURNING id, title"
    query = sql.insert(insert_sql)
    assert isinstance(query, Insert)
    sql_query = sql(insert_sql)
    assert isinstance(sql_query, SQL)
    assert sql_query.returns_rows()


def test_sql_delete_method_with_returning() -> None:
    """Test that sql.delete() returns Delete builder for statements with RETURNING (use sql() for SQL object)."""
    delete_sql = "DELETE FROM books WHERE id = :id RETURNING *"
    query = sql.delete(delete_sql)
    assert isinstance(query, Delete)
    sql_query = sql(delete_sql)
    assert isinstance(sql_query, SQL)
    assert sql_query.returns_rows()


def test_sql_update_method_without_returning_returns_builder() -> None:
    """Test that sql.update() returns Update builder for statements without RETURNING."""
    update_sql = "UPDATE books SET title = :title WHERE id = :id"
    query = sql.update(update_sql)
    assert isinstance(query, Update)
    assert not isinstance(query, SQL)


def test_sql_insert_method_without_returning_returns_builder() -> None:
    """Test that sql.insert() returns Insert builder for statements without RETURNING."""
    insert_sql = "INSERT INTO books (title) VALUES (:title)"
    query = sql.insert(insert_sql)
    assert isinstance(query, Insert)
    assert not isinstance(query, SQL)


def test_sql_delete_method_without_returning_returns_builder() -> None:
    """Test that sql.delete() returns Delete builder for statements without RETURNING."""
    delete_sql = "DELETE FROM books WHERE id = :id"
    query = sql.delete(delete_sql)
    assert isinstance(query, Delete)
    assert not isinstance(query, SQL)


def test_select_statements_still_work_with_sql_call() -> None:
    """Test that SELECT statements continue to work with sql()."""
    select_sql = "SELECT * FROM books WHERE id = :id"
    query = sql(select_sql)
    assert isinstance(query, Select)
    assert not isinstance(query, SQL)


def test_with_statements_still_work_with_sql_call() -> None:
    """Test that WITH statements continue to work with sql()."""
    with_sql = "WITH ranked AS (SELECT *, ROW_NUMBER() OVER (ORDER BY id) as rn FROM books) SELECT * FROM ranked"
    query = sql(with_sql)
    assert isinstance(query, Select)
    assert not isinstance(query, SQL)


def test_for_update_with_sql_factory() -> None:
    """Test sql.select().for_update() combinations."""
    query = sql.select("id", "status", dialect="postgres").from_("job").for_update()
    stmt = query.build()
    assert "FOR UPDATE" in stmt.sql
    assert "SELECT" in stmt.sql
    assert "job" in stmt.sql


def test_for_update_chaining_with_where() -> None:
    """Test for_update chaining with other operations."""
    query = (
        sql
        .select("id", "status", dialect="postgres")
        .from_("job")
        .where_eq("user_id", 123)
        .for_update(skip_locked=True)
    )
    stmt = query.build()
    assert "FOR UPDATE SKIP LOCKED" in stmt.sql
    assert "%(user_id)s" in stmt.sql or ":user_id" in stmt.sql
    assert stmt.parameters["user_id"] == 123


def test_for_share_with_sql_factory() -> None:
    """Test sql.select().for_share() functionality."""
    query = sql.select("*", dialect="postgres").from_("job").for_share(nowait=True)
    stmt = query.build()
    assert "FOR SHARE NOWAIT" in stmt.sql


def test_for_update_of_with_parameters() -> None:
    """Test FOR UPDATE OF with parameter binding."""
    query = (
        sql
        .select("j.id", "u.name", dialect="postgres")
        .from_("job j")
        .join("users u", "j.user_id = u.id")
        .where_eq("j.status", "pending")
        .for_update(of=["j"])
    )
    stmt = query.build()
    assert 'FOR UPDATE OF "j"' in stmt.sql
    assert "%(status)s" in stmt.sql or ":status" in stmt.sql
    assert stmt.parameters["status"] == "pending"


def test_build_copy_from_statement_generates_expected_sql() -> None:
    statement = build_copy_from_statement(
        "public.users", "s3://bucket/data.parquet", columns=("id", "name"), options={"format": "parquet"}
    )
    assert isinstance(statement, SQL)
    rendered = statement.raw_sql
    assert rendered == "COPY \"public.users\" (id, name) FROM 's3://bucket/data.parquet' WITH (FORMAT 'parquet')"
    expression = parse_one(rendered, read="postgres")
    assert expression.args["kind"] is True


def test_build_copy_to_statement_generates_expected_sql() -> None:
    statement = build_copy_to_statement(
        "public.users", "s3://bucket/output.parquet", options={"format": "parquet", "compression": "gzip"}
    )
    assert isinstance(statement, SQL)
    rendered = statement.raw_sql
    assert (
        rendered == "COPY \"public.users\" TO 's3://bucket/output.parquet' WITH (FORMAT 'parquet', COMPRESSION 'gzip')"
    )
    expression = parse_one(rendered, read="postgres")
    assert expression.args["kind"] is False


def test_sql_factory_copy_helpers() -> None:
    statement = sql.copy_from("users", "s3://bucket/in.csv", columns=("id", "name"), options={"format": "csv"})
    assert isinstance(statement, SQL)
    assert statement.raw_sql.startswith("COPY users")
    to_statement = sql.copy("users", target="s3://bucket/out.csv", options={"format": "csv", "header": True})
    assert isinstance(to_statement, SQL)
    parsed = parse_one(to_statement.raw_sql, read="postgres")
    assert parsed.args["kind"] is False


@pytest.mark.parametrize(
    ("method_name", "function_name"), [("row_number", "ROW_NUMBER"), ("rank", "RANK"), ("dense_rank", "DENSE_RANK")]
)
def test_ranking_method_partition_order_and_composition(method_name: str, function_name: str) -> None:
    """Test ranking method forms render OVER clauses, compose in SELECT, and match the property forms."""
    expression = getattr(sql, method_name)(partition_by="department", order_by="salary")
    assert str(expression) == f"{function_name}() OVER (PARTITION BY department ORDER BY salary)"
    query = sql.select(expression.as_("position")).from_("employees")
    property_form = getattr(sql, f"{method_name}_")
    property_expression = property_form.partition_by("department").order_by("salary").as_("position")
    assert query.to_sql() == sql.select(property_expression).from_("employees").to_sql()
    assert " ".join(query.to_sql().split()) == (
        f'SELECT {function_name}() OVER (PARTITION BY "employees"."department" ORDER BY "employees"."salary") '
        'AS "position" FROM "employees" AS "employees"'
    )


def test_count_over_method_basic() -> None:
    """Test count_over() method generates COUNT(*) OVER()."""
    count_expr = sql.count_over()
    built = str(count_expr)
    assert "COUNT(*)" in built.upper()
    assert "OVER" in built.upper()


def test_count_over_method_with_partition() -> None:
    """Test count_over() with partition_by parameter."""
    count_expr = sql.count_over(partition_by="department")
    built = str(count_expr)
    assert "COUNT(*)" in built.upper()
    assert "PARTITION BY" in built.upper()
    assert "department" in built.lower()


def test_count_over_method_with_multiple_partition_columns() -> None:
    """Test count_over() with multiple partition columns."""
    count_expr = sql.count_over(partition_by=["department", "status"])
    built = str(count_expr)
    assert "COUNT(*)" in built.upper()
    assert "PARTITION BY" in built.upper()
    assert "department" in built.lower()
    assert "status" in built.lower()


def test_count_over_method_with_ordering() -> None:
    """Test count_over() accepts the same ordering inputs as other window functions."""
    count_expr = sql.count_over(partition_by="department", order_by=["created_at", "id"])
    built = str(count_expr)
    assert "PARTITION BY department" in built
    assert "ORDER BY created_at, id" in built


def test_count_over_property_basic() -> None:
    """Test count_over_ property returns WindowFunctionBuilder."""
    builder = sql.count_over_
    assert isinstance(builder, WindowFunctionBuilder)


def test_count_over_property_fluent_api() -> None:
    """Test count_over_ property supports fluent chaining."""
    alias_expr = sql.count_over_.as_("total")
    built = str(alias_expr)
    assert "COUNT(*)" in built.upper()
    assert "OVER" in built.upper()
    assert "total" in built.lower()


def test_count_over_property_with_partition() -> None:
    """Test count_over_ property with partition_by()."""
    alias_expr = sql.count_over_.partition_by("department").as_("dept_count")
    built = str(alias_expr)
    assert "COUNT(*)" in built.upper()
    assert "PARTITION BY" in built.upper()
    assert "department" in built.lower()
    assert "dept_count" in built.lower()


def test_count_over_in_select() -> None:
    """Test using count_over() in a SELECT statement."""
    query = sql.select("id", "name", sql.count_over().as_("total")).from_("users")
    stmt = query.build()
    assert "COUNT(*)" in stmt.sql.upper()
    assert "OVER" in stmt.sql.upper()
    assert "total" in stmt.sql.lower()


def test_sum_over_method() -> None:
    """Test sum_over() method generates SUM() OVER()."""
    sum_expr = sql.sum_over("amount", partition_by="department")
    built = str(sum_expr)
    assert "SUM" in built.upper()
    assert "amount" in built.lower()
    assert "PARTITION BY" in built.upper()


def test_avg_over_method() -> None:
    """Test avg_over() method generates AVG() OVER()."""
    avg_expr = sql.avg_over("salary", partition_by="department")
    built = str(avg_expr)
    assert "AVG" in built.upper()
    assert "salary" in built.lower()
    assert "PARTITION BY" in built.upper()


def test_max_over_method() -> None:
    """Test max_over() method generates MAX() OVER()."""
    max_expr = sql.max_over("price", partition_by="category")
    built = str(max_expr)
    assert "MAX" in built.upper()
    assert "price" in built.lower()
    assert "PARTITION BY" in built.upper()


def test_min_over_method() -> None:
    """Test min_over() method generates MIN() OVER()."""
    min_expr = sql.min_over("score", partition_by="team")
    built = str(min_expr)
    assert "MIN" in built.upper()
    assert "score" in built.lower()
    assert "PARTITION BY" in built.upper()


def test_aggregate_over_properties() -> None:
    """Test that all aggregate _over properties exist and return WindowFunctionBuilder."""
    assert isinstance(sql.count_over_, WindowFunctionBuilder)
    assert isinstance(sql.sum_over_, WindowFunctionBuilder)
    assert isinstance(sql.avg_over_, WindowFunctionBuilder)
    assert isinstance(sql.max_over_, WindowFunctionBuilder)
    assert isinstance(sql.min_over_, WindowFunctionBuilder)
