"""Unit tests for vector distance functions in SQL builder.

Tests VectorDistance expression creation, dialect-specific SQL generation,
and Column.vector_distance()/Column.cosine_similarity() methods.
"""

import operator
import subprocess
import sys
from collections.abc import Callable
from typing import Any

import pytest
from sqlglot import exp

from sqlspec import sql
from sqlspec.builder import (
    Column,
    VectorDistance,
    build_oracle_hnsw_subquery,
    build_oracle_hybrid_rrf_query,
    build_oracle_hybrid_rrf_sql,
)
from sqlspec.builder._vector_distance import is_vector_distance_expression, vector_distance_metric
from sqlspec.exceptions import SQLBuilderError


def test_vector_distance_expression_creation() -> None:
    """Test VectorDistance expression can be created directly."""
    col_expr = exp.Column(this=exp.Identifier(this="embedding"))
    vec_expr = exp.Array(expressions=[exp.Literal.number(0.1), exp.Literal.number(0.2)])
    metric_expr = exp.Literal.string("euclidean")

    distance_expr = VectorDistance(this=col_expr, expression=vec_expr, metric=metric_expr)

    assert distance_expr.this == col_expr
    assert distance_expr.expression == vec_expr
    assert vector_distance_metric(distance_expr) == "euclidean"


@pytest.mark.parametrize("metric", ["euclidean", "cosine", "inner_product", "euclidean_squared"])
def test_vector_distance_metric_extraction(metric: str) -> None:
    """Test metric property extracts metric from Literal expression."""
    col_expr = exp.Column(this=exp.Identifier(this="embedding"))
    vec_expr = exp.Array(expressions=[exp.Literal.number(0.5)])

    distance_expr = VectorDistance(this=col_expr, expression=vec_expr, metric=exp.Literal.string(metric))
    assert vector_distance_metric(distance_expr) == metric


@pytest.mark.parametrize(
    "vector",
    [
        pytest.param([0.1, 0.2, 0.3], id="list"),
        pytest.param(Column("embedding2"), id="column"),
        pytest.param(exp.Array(expressions=[exp.Literal.number(0.5)]), id="expression"),
    ],
)
def test_column_vector_distance_input_types(vector: Any) -> None:
    """Test Column.vector_distance() accepts lists, Columns, and SQLGlot expressions."""
    distance = Column("embedding").vector_distance(vector)

    assert is_vector_distance_expression(distance._expression)  # pyright: ignore[reportPrivateUsage]
    assert vector_distance_metric(distance._expression) == "euclidean"  # pyright: ignore[reportPrivateUsage]


def test_column_vector_distance_invalid_metric() -> None:
    """Test Column.vector_distance() raises ValueError for invalid metric."""
    col = Column("embedding")

    with pytest.raises(ValueError, match="Invalid metric"):
        col.vector_distance([0.1, 0.2], metric="invalid_metric")


def test_column_vector_distance_invalid_vector_type() -> None:
    """Test Column.vector_distance() raises TypeError for invalid vector type."""
    col = Column("embedding")

    with pytest.raises(TypeError, match="Unsupported vector type"):
        col.vector_distance("not_a_vector")  # type: ignore[arg-type]


@pytest.mark.parametrize("metric", ["euclidean", "cosine", "inner_product", "euclidean_squared"])
def test_column_vector_distance_all_metrics(metric: str) -> None:
    """Test all supported distance metrics."""
    distance = Column("embedding").vector_distance([0.1, 0.2], metric=metric)
    assert is_vector_distance_expression(distance._expression)  # pyright: ignore[reportPrivateUsage]
    assert vector_distance_metric(distance._expression) == metric  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    "vector", [pytest.param([0.1, 0.2, 0.3], id="list"), pytest.param(Column("embedding2"), id="column")]
)
def test_cosine_similarity_expression(vector: Any) -> None:
    """Test Column.cosine_similarity() builds ``1 - (cosine_distance)`` expression."""
    similarity = Column("embedding").cosine_similarity(vector)

    assert isinstance(similarity._expression, exp.Sub)  # pyright: ignore[reportPrivateUsage]

    left_operand = similarity._expression.this  # pyright: ignore[reportPrivateUsage]
    assert isinstance(left_operand, exp.Literal)
    assert str(left_operand.this) == "1"

    right_operand = similarity._expression.expression  # pyright: ignore[reportPrivateUsage]
    assert isinstance(right_operand, exp.Paren)
    assert is_vector_distance_expression(right_operand.this)
    assert vector_distance_metric(right_operand.this) == "cosine"


@pytest.mark.parametrize(
    ("dialect", "metric", "expected_any", "expected_all"),
    [
        pytest.param("postgres", "euclidean", ("<->",), ("embedding", "ARRAY["), id="postgres-euclidean"),
        pytest.param("postgres", "cosine", ("<->", "<=>", "<#>"), ("embedding",), id="postgres-cosine"),
        pytest.param("postgres", "inner_product", ("<->", "<=>", "<#>"), ("embedding",), id="postgres-inner-product"),
        pytest.param(
            "postgres", "euclidean_squared", ("<->", "VECTOR_DISTANCE"), ("embedding",), id="postgres-euclidean-squared"
        ),
        pytest.param("mysql", "euclidean", ("DISTANCE(",), ("embedding", "STRING_TO_VECTOR"), id="mysql-euclidean"),
        pytest.param("mysql", "cosine", ("DISTANCE(",), ("embedding",), id="mysql-cosine"),
        pytest.param("mysql", "inner_product", ("DISTANCE(",), ("embedding",), id="mysql-inner-product"),
        pytest.param("oracle", "euclidean", ("VECTOR_DISTANCE(",), ("embedding", "TO_VECTOR"), id="oracle-euclidean"),
        pytest.param("oracle", "cosine", ("VECTOR_DISTANCE(",), ("embedding",), id="oracle-cosine"),
        pytest.param("oracle", "inner_product", ("VECTOR_DISTANCE(",), ("embedding",), id="oracle-inner-product"),
        pytest.param(
            "oracle", "euclidean_squared", ("VECTOR_DISTANCE(",), ("embedding",), id="oracle-euclidean-squared"
        ),
        pytest.param("bigquery", "euclidean", ("EUCLIDEAN_DISTANCE(",), ("embedding",), id="bigquery-euclidean"),
        pytest.param(
            "bigquery", "cosine", ("EUCLIDEAN_DISTANCE(", "COSINE_DISTANCE("), ("embedding",), id="bigquery-cosine"
        ),
        pytest.param(
            "bigquery",
            "inner_product",
            ("EUCLIDEAN_DISTANCE(", "DOT_PRODUCT("),
            ("embedding",),
            id="bigquery-inner-product",
        ),
        pytest.param(
            "bigquery",
            "euclidean_squared",
            ("EUCLIDEAN_DISTANCE(", "VECTOR_DISTANCE"),
            ("embedding",),
            id="bigquery-euclidean-squared",
        ),
        pytest.param("duckdb", "euclidean", ("array_distance",), ("embedding",), id="duckdb-euclidean"),
        pytest.param("duckdb", "cosine", ("array_cosine_distance",), ("embedding",), id="duckdb-cosine"),
        pytest.param(
            "duckdb", "inner_product", ("array_negative_inner_product",), ("embedding",), id="duckdb-inner-product"
        ),
        pytest.param(
            "duckdb",
            "euclidean_squared",
            ("VECTOR_DISTANCE",),
            ("embedding", "EUCLIDEAN_SQUARED"),
            id="duckdb-euclidean-squared",
        ),
        pytest.param(None, "euclidean", ("VECTOR_DISTANCE(",), ("EUCLIDEAN",), id="generic-euclidean"),
    ],
)
def test_vector_distance_dialect_sql(
    dialect: str | None, metric: str, expected_any: tuple[str, ...], expected_all: tuple[str, ...]
) -> None:
    """Verify vector distance renders dialect-specific operators, functions, and literal wrappers."""
    query = sql.select("*").from_("docs").where(Column("embedding").vector_distance([0.1, 0.2], metric=metric) < 0.5)
    stmt = query.build() if dialect is None else query.build(dialect=dialect)

    assert any(token in stmt.sql for token in expected_any)
    for token in expected_all:
        assert token in stmt.sql


def test_distance_in_select_clause() -> None:
    """Test vector distance in SELECT clause with alias."""
    query = (
        sql
        .select("id", Column("embedding").vector_distance([0.1, 0.2]).alias("distance"))
        .from_("docs")
        .order_by("distance")
    )

    stmt = query.build(dialect="postgres")

    assert "<->" in stmt.sql
    assert "distance" in stmt.sql
    assert "ORDER BY" in stmt.sql


def test_distance_in_order_by() -> None:
    """Test vector distance in ORDER BY clause."""
    distance_col = Column("embedding").vector_distance([0.1, 0.2])
    query = sql.select("*", distance_col.alias("dist")).from_("docs").order_by("dist")

    stmt = query.build(dialect="postgres")

    assert "ORDER BY" in stmt.sql
    assert "<->" in stmt.sql


def test_cosine_similarity_in_select() -> None:
    """Test cosine similarity in SELECT clause."""
    query = (
        sql
        .select("id", Column("embedding").cosine_similarity([0.1, 0.2]).alias("score"))
        .from_("docs")
        .order_by("score")
    )

    stmt = query.build(dialect="postgres")

    assert "<=>" in stmt.sql
    assert "score" in stmt.sql


def test_multiple_metrics_in_same_query() -> None:
    """Test multiple distance metrics in same query."""
    query = (
        sql
        .select(
            "id",
            Column("embedding").vector_distance([0.1, 0.2], metric="euclidean").alias("euclidean_dist"),
            Column("embedding").vector_distance([0.1, 0.2], metric="cosine").alias("cosine_dist"),
        )
        .from_("docs")
        .where(Column("embedding").vector_distance([0.1, 0.2]) < 0.5)
    )

    stmt = query.build(dialect="postgres")

    assert "<->" in stmt.sql
    assert "<=>" in stmt.sql
    assert "euclidean_dist" in stmt.sql
    assert "cosine_dist" in stmt.sql


def test_column_to_column_distance() -> None:
    """Test distance between two vector columns."""
    query = sql.select("*").from_("pairs").where(Column("vec1").vector_distance(Column("vec2"), metric="cosine") < 0.3)

    stmt = query.build(dialect="postgres")

    assert "<->" in stmt.sql or "<=>" in stmt.sql or "<#>" in stmt.sql
    assert "vec1" in stmt.sql
    assert "vec2" in stmt.sql


@pytest.mark.parametrize(
    ("op", "expected_operators"),
    [
        pytest.param(operator.lt, ("<", ">"), id="lt"),
        pytest.param(operator.le, ("<=", ">="), id="le"),
        pytest.param(operator.gt, (">", "<"), id="gt"),
        pytest.param(operator.ge, (">=", "<="), id="ge"),
        pytest.param(operator.eq, ("=",), id="eq"),
        pytest.param(operator.ne, ("<>", "!="), id="ne"),
    ],
)
def test_comparison_operators_on_distance(op: Callable[[Any, float], Any], expected_operators: tuple[str, ...]) -> None:
    """Test comparison operators work on distance FunctionColumn."""
    expression = op(Column("embedding").vector_distance([0.1, 0.2]), 0.5)
    stmt = sql.select("*").from_("docs").where(expression).build(dialect="postgres")
    assert any(token in stmt.sql for token in expected_operators)


def test_nested_expression_support() -> None:
    """Test VectorDistance works in nested expressions."""
    query = (
        sql
        .select(Column("embedding").vector_distance([0.1, 0.2]).alias("dist"))
        .from_("docs")
        .where((Column("embedding").vector_distance([0.1, 0.2]) < 0.5) & (Column("status") == "active"))
    )

    stmt = query.build(dialect="postgres")

    assert "<->" in stmt.sql
    assert "embedding" in stmt.sql
    assert "status" in stmt.sql


def test_empty_list_validation() -> None:
    """Test empty vector list raises ValueError."""
    col = Column("embedding")

    with pytest.raises(ValueError, match="Vector cannot be empty"):
        col.vector_distance([])


def test_multiple_dialects_from_same_query() -> None:
    """Test same query can generate SQL for multiple dialects."""
    query = sql.select("*").from_("docs").where(Column("embedding").vector_distance([0.1, 0.2]) < 0.5)

    pg_stmt = query.build(dialect="postgres")
    mysql_stmt = query.build(dialect="mysql")
    oracle_stmt = query.build(dialect="oracle")

    assert "<->" in pg_stmt.sql
    assert "DISTANCE(" in mysql_stmt.sql
    assert "VECTOR_DISTANCE(" in oracle_stmt.sql


def test_distance_with_table_qualified_column() -> None:
    """Test vector distance with table-qualified column."""
    col = Column("embedding", table="docs")
    query = sql.select("*").from_("docs").where(col.vector_distance([0.1, 0.2]) < 0.5)

    stmt = query.build(dialect="postgres")

    assert "<->" in stmt.sql
    assert "docs" in stmt.sql
    assert "embedding" in stmt.sql


def test_cosine_similarity_ordering() -> None:
    """Test cosine similarity works correctly in ORDER BY."""
    query = (
        sql
        .select("id", Column("embedding").cosine_similarity([0.1, 0.2]).alias("score"))
        .from_("docs")
        .order_by(Column("score").desc())
        .limit(10)
    )

    stmt = query.build(dialect="postgres")

    assert "<=>" in stmt.sql
    assert "score" in stmt.sql
    assert "ORDER BY" in stmt.sql
    assert "LIMIT" in stmt.sql


def test_distance_with_null_handling() -> None:
    """Test vector distance with NULL check."""
    query = (
        sql
        .select("*")
        .from_("docs")
        .where((Column("embedding").is_not_null()) & (Column("embedding").vector_distance([0.1, 0.2]) < 0.5))
    )

    stmt = query.build(dialect="postgres")

    assert "IS NULL" in stmt.sql
    assert "<->" in stmt.sql


def test_oracle_select_approx_limit_and_hybrid_rrf_builders() -> None:
    """Verify Oracle approximate FETCH FIRST and hybrid RRF SQL builders."""
    dist_col = Column("embedding").vector_distance([0.1, 0.2], metric="cosine")
    query = (
        sql
        .select("id", "content_text", dist_col.alias("dist"))
        .from_("docs")
        .order_by("dist")
        .approx_limit(10, target_accuracy=95)
    )
    stmt = query.build(dialect="oracle")
    assert "FETCH APPROX FIRST 10 ROWS ONLY WITH TARGET ACCURACY 95" in stmt.sql

    hnsw_sql = build_oracle_hnsw_subquery(
        "docs",
        vector_column="embedding",
        query_vector_bind="query_vec",
        metric="COSINE",
        top_k_bind="vec_top_k",
        where_clause="app_name = :app_name",
        target_accuracy=90,
    )
    assert "VECTOR_DISTANCE(embedding, :query_vec, COSINE)" in hnsw_sql
    assert "FETCH APPROX FIRST :vec_top_k ROWS ONLY WITH TARGET ACCURACY 90" in hnsw_sql

    rrf_sql = build_oracle_hybrid_rrf_sql(
        "docs",
        id_column="id",
        text_column="content_text",
        vector_column="embedding",
        select_columns=("id", "content_text"),
        where_clause="app_name = :app_name",
    )
    assert "CONTAINS(content_text, :fts_query, 1) > 0" in rrf_sql
    assert "FULL OUTER JOIN fts_candidates" in rrf_sql
    assert "ORDER BY rrf.rrf_score DESC" in rrf_sql

    rrf_stmt = build_oracle_hybrid_rrf_query("docs", vector_column="embedding", text_column="content_text")
    assert "rrf_score" in rrf_stmt


def test_build_oracle_hnsw_subquery_and_hybrid_rrf_exact_fallback() -> None:
    """approximate=False should emit exact FETCH FIRST without APPROX or WITH TARGET ACCURACY."""
    exact_vec_sql = build_oracle_hnsw_subquery(
        "docs",
        vector_column="embedding",
        query_vector_bind="query_vec",
        top_k_bind="top_k",
        target_accuracy=95,
        approximate=False,
    )
    assert "FETCH FIRST :top_k ROWS ONLY" in exact_vec_sql
    assert "FETCH APPROX" not in exact_vec_sql
    assert "WITH TARGET ACCURACY" not in exact_vec_sql
    assert "ROWNUM AS vector_rank" in exact_vec_sql

    with pytest.raises(ValueError, match="target_accuracy"):
        build_oracle_hnsw_subquery("docs", target_accuracy=101, approximate=False)

    exact_rrf_sql = build_oracle_hybrid_rrf_sql(
        "docs",
        id_column="id",
        text_column="content_text",
        vector_column="embedding",
        top_k_param="top_k",
        target_accuracy=90,
        approximate=False,
    )
    assert "FETCH APPROX" not in exact_rrf_sql
    assert "WITH TARGET ACCURACY" not in exact_rrf_sql
    assert exact_rrf_sql.count("FETCH FIRST :top_k ROWS ONLY") == 3

    exact_rrf_query = build_oracle_hybrid_rrf_query(
        "docs",
        vector_column="embedding",
        text_column="content_text",
        top_k_param="top_k",
        target_accuracy=90,
        approximate=False,
    )
    assert exact_rrf_query == exact_rrf_sql

    approx_rrf_query = build_oracle_hybrid_rrf_query(
        "docs",
        vector_column="embedding",
        text_column="content_text",
        top_k_param="top_k",
        target_accuracy=85,
        approximate=True,
    )
    assert "FETCH APPROX FIRST :top_k ROWS ONLY WITH TARGET ACCURACY 85" in approx_rrf_query


def test_vector_distance_tsql_raises_instead_of_emitting_invalid_sql() -> None:
    """T-SQL has no vector-distance mapping, so building raises instead of emitting OPERATOR(...)."""
    query = sql.select(Column("embedding").vector_distance([0.1, 0.2], metric="cosine")).from_("docs")
    with pytest.raises(SQLBuilderError, match="not supported for dialect 'tsql'"):
        query.build(dialect="tsql")


def test_vector_distance_renders_for_dialects_imported_before_registration() -> None:
    """Dialect generators created before the first VectorDistance call still render VECTOR_DISTANCE."""
    code = (
        "import sqlglot.dialects.sqlite\n"
        "from sqlspec import sql\n"
        "from sqlspec.builder import Column\n"
        "query = sql.select(Column('e').vector_distance([0.1, 0.2], metric='cosine')).from_('docs')\n"
        "print(query.build(dialect='sqlite').sql)\n"
    )
    result = subprocess.run([sys.executable, "-c", code], check=False, capture_output=True, text=True)

    assert result.returncode == 0, result.stderr
    assert "VECTOR_DISTANCE(" in result.stdout
    assert "OPERATOR(" not in result.stdout


@pytest.mark.parametrize(
    ("vector", "expected_error"),
    [
        pytest.param([True, 1.0], TypeError, id="bool"),
        pytest.param(["0.1", 0.2], TypeError, id="string"),
        pytest.param([float("nan"), 1.0], ValueError, id="nan"),
        pytest.param([float("inf"), 1.0], ValueError, id="inf"),
        pytest.param([float("-inf"), 1.0], ValueError, id="neg-inf"),
    ],
)
def test_vector_distance_rejects_non_finite_or_non_numeric_elements(
    vector: list[object], expected_error: type[Exception]
) -> None:
    """Vector literals require finite int or float elements."""
    col = Column("embedding")
    with pytest.raises(expected_error):
        col.vector_distance(vector)  # type: ignore[arg-type]


def test_vector_distance_renders_negative_elements_across_dialects() -> None:
    """Negative vector elements render across PostgreSQL, MySQL, and Oracle dialects."""
    query = sql.select("*").from_("docs").where(Column("embedding").vector_distance([-0.5, 1.25]) < 0.5)
    assert "-0.5" in query.build(dialect="postgres").sql
    assert "[-0.5, 1.25]" in query.build(dialect="mysql").sql
    assert "[-0.5, 1.25]" in query.build(dialect="oracle").sql


def test_direct_vector_distance_rejects_invalid_metric() -> None:
    """Direct VectorDistance construction validates metric names."""
    col_expr = exp.Column(this=exp.Identifier(this="embedding"))
    vec_expr = exp.Array(expressions=[exp.Literal.number(0.1), exp.Literal.number(0.2)])
    with pytest.raises(ValueError, match="Invalid metric"):
        VectorDistance(this=col_expr, expression=vec_expr, metric=exp.Literal.string("invalid_metric"))


@pytest.mark.parametrize(
    ("kwargs", "expected_error"),
    [
        pytest.param({"table": "docs; DROP TABLE x"}, ValueError, id="invalid-table"),
        pytest.param({"vector_column": "emb; --"}, ValueError, id="invalid-vector-column"),
        pytest.param({"query_vector_bind": "123"}, ValueError, id="unprefixed-numeric-bind"),
        pytest.param({"query_vector_bind": "vec()"}, ValueError, id="function-bind"),
        pytest.param({"metric": "CHEBYSHEV"}, ValueError, id="unsupported-metric"),
        pytest.param({"where_clause": "a = 1; DROP TABLE docs"}, ValueError, id="multi-statement-where"),
        pytest.param({"where_clause": "a = 1 -- comment"}, ValueError, id="comment-where"),
    ],
)
def test_build_oracle_hnsw_subquery_validates_identifiers_binds_and_where(
    kwargs: dict[str, object], expected_error: type[Exception]
) -> None:
    """Oracle HNSW builder validates identifiers, bind parameters, metrics, and WHERE clauses."""
    params: dict[str, object] = {"table": "docs"}
    params.update(kwargs)
    table = str(params.pop("table"))
    with pytest.raises(expected_error):
        build_oracle_hnsw_subquery(table, **params)  # type: ignore[arg-type]


@pytest.mark.parametrize("rrf_k", [0, -1, True, float("nan"), float("inf")])
def test_build_oracle_hybrid_rrf_sql_validates_rrf_k(rrf_k: object) -> None:
    """Oracle hybrid RRF builder requires a positive finite numeric rrf_k."""
    with pytest.raises((TypeError, ValueError)):
        build_oracle_hybrid_rrf_sql(
            "docs",
            id_column="id",
            text_column="body",
            vector_column="embedding",
            rrf_k=rrf_k,  # type: ignore[arg-type]
        )
