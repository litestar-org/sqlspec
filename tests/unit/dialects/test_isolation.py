"""Regression test verifying that Spanner dialects do not mutate base dialect behavior."""

import subprocess
import sys

import pytest
from sqlglot import Dialect, exp, parse_one
from sqlglot.generators.bigquery import BigQueryGenerator
from sqlglot.generators.postgres import PostgresGenerator

import sqlspec.dialects.spanner
from sqlspec.builder._vector_distance import VectorDistance
from sqlspec.dialects.spanner import _parsers

_ = sqlspec.dialects.spanner


def test_bigquery_generation_isolated() -> None:
    """Verify that BigQuery generation is isolated from Spanner transforms."""
    sql = "SELECT CAST(x AS FLOAT64) FROM t"
    rendered = parse_one(sql, dialect="bigquery").sql(dialect="bigquery")
    assert rendered == "SELECT CAST(x AS FLOAT64) FROM t"


def test_bigquery_search_with_kwargs_isolated() -> None:
    """Verify that BigQuery SEARCH with named arguments is not truncated by Spanner Search."""
    sql = "SELECT SEARCH(t, 'foo', json_scope => '$.a') FROM t"
    rendered = parse_one(sql, dialect="bigquery").sql(dialect="bigquery")
    assert rendered == "SELECT SEARCH(t, 'foo', json_scope => '$.a') FROM t"


def test_bigquery_and_postgres_vector_functions_isolated() -> None:
    """Verify that BigQuery and Postgres vector function calls are not forced into Spanner AST nodes."""
    bq_sql = "SELECT COSINE_DISTANCE(v1, v2, options => '{\"use_brute_force\": true}') FROM t"
    bq_parsed = parse_one(bq_sql, dialect="bigquery")
    assert isinstance(bq_parsed.find(exp.Anonymous), exp.Anonymous)
    assert bq_parsed.sql(dialect="bigquery") == bq_sql

    pg_sql = "SELECT EUCLIDEAN_DISTANCE(v1, v2, 1), DOT_PRODUCT(v1, v2, 1) FROM t"
    pg_parsed = parse_one(pg_sql, dialect="postgres")
    assert len(list(pg_parsed.find_all(exp.Anonymous))) == 2
    assert pg_parsed.sql(dialect="postgres") == pg_sql


def test_userdefined_datatype_without_tokenlist_kind_isolated() -> None:
    """Verify that non-TOKENLIST USERDEFINED data types are not rendered as TOKENLIST in Spanner."""
    custom_udt = exp.DataType(this=exp.DataType.Type.USERDEFINED, kind="CUSTOM_TYPE")
    assert custom_udt.sql(dialect="spanner") == "CUSTOM_TYPE"

    bare_udt = exp.DataType(this=exp.DataType.Type.USERDEFINED)
    assert bare_udt.sql(dialect="spanner") != "TOKENLIST"


def test_postgres_generation_isolated() -> None:
    """Verify that Postgres generation is isolated from Spangres transforms."""
    sql = "SELECT 1"
    rendered = parse_one(sql, dialect="postgres").sql(dialect="postgres")
    assert rendered == "SELECT 1"


def test_spanner_parsers_contain_spanner_property_parsers() -> None:
    """Verify that SpannerParser and SpangresParser contain Spanner property handlers."""
    assert "INTERLEAVE" in _parsers.SpannerParser.PROPERTY_PARSERS
    assert "PRIMARY KEY" in _parsers.SpannerParser.PROPERTY_PARSERS
    assert "ROW" in _parsers.SpannerParser.PROPERTY_PARSERS
    assert "TTL" in _parsers.SpannerParser.PROPERTY_PARSERS
    assert "INTERLEAVE" in _parsers.SpangresParser.PROPERTY_PARSERS
    assert "PRIMARY KEY" in _parsers.SpangresParser.PROPERTY_PARSERS
    assert "ROW" in _parsers.SpangresParser.PROPERTY_PARSERS
    assert "TTL" in _parsers.SpangresParser.PROPERTY_PARSERS


def test_bigquery_ast_nodes_preserved_for_search_and_cosine_distance() -> None:
    """Verify BigQuery SEARCH and COSINE_DISTANCE parse to native exp.Search and exp.CosineDistance."""
    parsed = parse_one("SELECT SEARCH(t, 'q'), COSINE_DISTANCE(a, b) FROM tbl", read="bigquery")
    assert parsed.find(exp.Search) is not None
    assert parsed.find(exp.CosineDistance) is not None


def test_spangres_vector_distance_renders_functions_not_pgvector_operators() -> None:
    """Verify VectorDistance expressions render as Spanner distance functions in Spangres."""
    cosine_node = VectorDistance(this=exp.column("a"), expression=exp.column("b"), metric="cosine")
    l2_node = VectorDistance(this=exp.column("a"), expression=exp.column("b"), metric="euclidean")
    ip_node = VectorDistance(this=exp.column("a"), expression=exp.column("b"), metric="inner_product")
    assert cosine_node.sql(dialect="spangres") == "COSINE_DISTANCE(a, b)"
    assert l2_node.sql(dialect="spangres") == "EUCLIDEAN_DISTANCE(a, b)"
    assert ip_node.sql(dialect="spangres") == "DOT_PRODUCT(a, b)"


def test_postgres_generators_and_operators_reload_idempotent() -> None:
    """Verify importlib.reload on postgres._generators and postgres._operators is idempotent."""
    script = (
        "import importlib; "
        "from sqlglot import parse_one; "
        "import sqlspec.dialects.postgres._generators as pg_gen; "
        "import sqlspec.dialects.postgres._operators as pg_ops; "
        "importlib.reload(pg_ops); "
        "importlib.reload(pg_gen); "
        "assert parse_one('SELECT a <=> b FROM t', dialect='pgvector').sql(dialect='pgvector') == 'SELECT a <=> b FROM t'; "
        "assert parse_one('SELECT 1', dialect='postgres').sql(dialect='postgres') == 'SELECT 1'"
    )
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


@pytest.mark.parametrize(
    ("base_generator_cls", "base_dialect", "overlay_dialect"),
    [(BigQueryGenerator, "bigquery", "spanner"), (PostgresGenerator, "postgres", "spangres")],
)
def test_spanner_does_not_mutate_base_generator_transforms(
    base_generator_cls: type[BigQueryGenerator] | type[PostgresGenerator], base_dialect: str, overlay_dialect: str
) -> None:
    """Verify importing spanner dialects leaves BigQuery/Postgres TRANSFORMS untouched and isolated."""
    assert not hasattr(base_generator_cls, "_sqlspec_spanner_generator_transforms")
    for transform in base_generator_cls.TRANSFORMS.values():
        assert not getattr(transform, "__module__", "").startswith("sqlspec.dialects.spanner")

    base_dispatch = getattr(Dialect.get_or_raise(base_dialect).generator(), "_dispatch")
    overlay_dispatch = getattr(Dialect.get_or_raise(overlay_dialect).generator(), "_dispatch")
    assert overlay_dispatch is not base_dispatch
    assert (
        parse_one("SELECT COSINE_DISTANCE(a, b) FROM t", dialect=overlay_dialect).sql(dialect=overlay_dialect)
        == "SELECT COSINE_DISTANCE(a, b) FROM t"
    )


def test_spanner_fresh_import_and_reload_preserve_base_transform_identities() -> None:
    """Verify fresh import and reload of sqlspec.dialects.spanner add zero entries to base TRANSFORMS."""
    script = """
import importlib
from sqlglot import parse_one
from sqlglot.dialects.bigquery import BigQuery
from sqlglot.dialects.postgres import Postgres
from sqlglot.generators.bigquery import BigQueryGenerator
from sqlglot.generators.postgres import PostgresGenerator

_ = (BigQuery, Postgres)
bq_before = list(BigQueryGenerator.TRANSFORMS.items())
pg_before = list(PostgresGenerator.TRANSFORMS.items())

import sqlspec.dialects.spanner
import sqlspec.dialects.spanner._generators as spanner_gen

for cls, before in ((BigQueryGenerator, bq_before), (PostgresGenerator, pg_before)):
    after = list(cls.TRANSFORMS.items())
    assert len(before) == len(after)
    for (k1, v1), (k2, v2) in zip(before, after, strict=True):
        assert k1 is k2 and v1 is v2

importlib.reload(spanner_gen)

for cls, before in ((BigQueryGenerator, bq_before), (PostgresGenerator, pg_before)):
    after = list(cls.TRANSFORMS.items())
    assert len(before) == len(after)
    for (k1, v1), (k2, v2) in zip(before, after, strict=True):
        assert k1 is k2 and v1 is v2

assert parse_one("SELECT COSINE_DISTANCE(a, b) FROM t", dialect="spanner").sql(dialect="spanner") == "SELECT COSINE_DISTANCE(a, b) FROM t"
assert parse_one("SELECT COSINE_DISTANCE(a, b) FROM t", dialect="spangres").sql(dialect="spangres") == "SELECT COSINE_DISTANCE(a, b) FROM t"
"""
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


@pytest.mark.parametrize(
    ("dialect_name", "sql", "expected_operator"),
    [
        ("pgvector", "SELECT embedding <=> '[1,2,3]' FROM items", "<=>"),
        ("paradedb", "SELECT * FROM items WHERE body @@@ 'shoes'", "@@@"),
        ("pg_textsearch", "SELECT content <@> 'search query' FROM docs", "<@>"),
    ],
)
def test_postgres_extension_dialects_do_not_mutate_base_generator_transforms(
    dialect_name: str, sql: str, expected_operator: str
) -> None:
    """Verify Postgres extension dialects use per-instance dispatch overlays without mutating PostgresGenerator."""
    import sqlspec.dialects.postgres  # noqa: F401

    assert not hasattr(PostgresGenerator, "_sqlspec_postgres_generator_transforms")
    assert not getattr(PostgresGenerator.TRANSFORMS[exp.Operator], "__module__", "").startswith(
        "sqlspec.dialects.postgres"
    )

    base_dispatch = getattr(Dialect.get_or_raise("postgres").generator(), "_dispatch")
    overlay_dispatch = getattr(Dialect.get_or_raise(dialect_name).generator(), "_dispatch")
    assert overlay_dispatch is not base_dispatch
    rendered = parse_one(sql, dialect=dialect_name).sql(dialect=dialect_name)
    assert expected_operator in rendered
