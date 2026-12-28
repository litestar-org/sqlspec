"""Dialect unit tests for the custom Spanner (GoogleSQL) dialect.

DDL fixtures follow the official GoogleSQL grammar: table-level PRIMARY KEY
after the closing paren, comma-separated INTERLEAVE and ROW DELETION POLICY
clauses, and DAY-based row deletion intervals.
"""

import pytest
from sqlglot import Dialect, exp, parse_one

from sqlspec.dialects.spanner import (
    ApproxCosineDistance,
    GetNextSequenceValue,
    Score,
    SpannerGraphTable,
    _generators,
    _parsers,
    approx_cosine_distance,
    graph_table,
    score_ngrams,
    snippet,
)
from sqlspec.dialects.spanner._generators import (
    SPANGRES_TRANSFORMS,
    SPANNER_TRANSFORMS,
    _is_post_schema_spanner_property,
    spangres_dispatch,
    spanner_dispatch,
)

OFFICIAL_INTERLEAVE_DDL = """
CREATE TABLE Albums (
  SingerId     INT64 NOT NULL,
  AlbumId      INT64 NOT NULL,
  AlbumTitle   STRING(MAX),
) PRIMARY KEY (SingerId, AlbumId),
  INTERLEAVE IN PARENT Singers ON DELETE CASCADE
"""

OFFICIAL_INTERLEAVE_IN_DDL = """
CREATE TABLE Resources (
  ProjectId    INT64 NOT NULL,
  ResourceId   INT64 NOT NULL,
  ResourceName STRING(1024),
) PRIMARY KEY (ProjectId, ResourceId),
  INTERLEAVE IN Projects
"""

OFFICIAL_ROW_DELETION_DDL = """
CREATE TABLE MyTable (
  Key INT64,
  CreatedAt TIMESTAMP,
) PRIMARY KEY (Key),
  ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL 30 DAY))
"""

COMBINED_DDL = """
CREATE TABLE child (
  parent_id STRING(36),
  child_id INT64,
  expires_at TIMESTAMP,
) PRIMARY KEY (parent_id, child_id),
  INTERLEAVE IN PARENT parent_table ON DELETE NO ACTION,
  ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 7 DAY))
"""

REVERSE_COMBINED_DDL = """
CREATE TABLE child (
  parent_id STRING(36),
  child_id INT64,
  expires_at TIMESTAMP,
) PRIMARY KEY (parent_id, child_id),
  ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 7 DAY)),
  INTERLEAVE IN PARENT parent_table ON DELETE NO ACTION
"""

INLINE_PK_INTERLEAVE_DDL = """
CREATE TABLE child (
    parent_id STRING(36),
    child_id INT64,
    PRIMARY KEY (parent_id, child_id)
) INTERLEAVE IN PARENT parent_table ON DELETE CASCADE
"""

INTERLEAVE_NO_ON_DELETE_DDL = """
CREATE TABLE child (
    parent_id STRING(36),
    child_id INT64,
) PRIMARY KEY (parent_id, child_id),
  INTERLEAVE IN PARENT parent_table
"""

STRING_INTERVAL_TTL_DDL = """
CREATE TABLE logs (
    id STRING(36),
    created_at TIMESTAMP,
) PRIMARY KEY (id),
  ROW DELETION POLICY (OLDER_THAN(created_at, INTERVAL '90 days'))
"""

PG_TTL_DDL = """
CREATE TABLE ttl_table (
    id INT64,
    expires_at TIMESTAMP,
    PRIMARY KEY (id)
) TTL INTERVAL '5 days' ON expires_at
"""


@pytest.mark.parametrize(
    ("sql", "expected_substrings", "forbidden_substrings", "check_roundtrip"),
    [
        (
            OFFICIAL_INTERLEAVE_DDL,
            ("PRIMARY KEY (SingerId, AlbumId), INTERLEAVE IN PARENT Singers ON DELETE CASCADE",),
            (),
            False,
        ),
        (OFFICIAL_INTERLEAVE_IN_DDL, (", INTERLEAVE IN Projects",), ("PARENT",), False),
        (OFFICIAL_ROW_DELETION_DDL, (", ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL 30 DAY))",), (), False),
        (INLINE_PK_INTERLEAVE_DDL, ("INTERLEAVE IN PARENT parent_table ON DELETE CASCADE",), (), True),
        (INTERLEAVE_NO_ON_DELETE_DDL, ("INTERLEAVE IN PARENT parent_table",), ("ON DELETE",), False),
        (STRING_INTERVAL_TTL_DDL, ("ROW DELETION POLICY (OLDER_THAN(created_at, INTERVAL 90 DAY))",), (), False),
        (PG_TTL_DDL, ("ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 5 DAY))",), ("TTL INTERVAL",), False),
    ],
    ids=[
        "official-interleave",
        "interleave-without-parent",
        "official-row-deletion-policy",
        "inline-primary-key",
        "interleave-without-on-delete",
        "string-interval-normalized-to-day",
        "pg-ttl-normalized-to-row-deletion-policy",
    ],
)
def test_ddl_clauses_parse_and_render(
    sql: str, expected_substrings: tuple[str, ...], forbidden_substrings: tuple[str, ...], check_roundtrip: bool
) -> None:
    """Verify GoogleSQL INTERLEAVE and ROW DELETION POLICY DDL clauses parse and render properly."""
    rendered = parse_one(sql, dialect="spanner").sql(dialect="spanner")
    for expected in expected_substrings:
        assert expected in rendered
    for forbidden in forbidden_substrings:
        assert forbidden not in rendered
    if check_roundtrip:
        assert parse_one(rendered, dialect="spanner").sql(dialect="spanner") == rendered


@pytest.mark.parametrize(
    ("sql", "expected_substrings", "first_clause", "second_clause"),
    [
        (
            COMBINED_DDL,
            (
                ", INTERLEAVE IN PARENT parent_table ON DELETE NO ACTION",
                ", ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 7 DAY))",
            ),
            "INTERLEAVE IN PARENT",
            "ROW DELETION POLICY",
        ),
        (REVERSE_COMBINED_DDL, (), "ROW DELETION POLICY", "INTERLEAVE IN PARENT"),
    ],
    ids=["forward-order", "reverse-order"],
)
def test_combined_clauses_are_comma_separated_and_order_preserved(
    sql: str, expected_substrings: tuple[str, ...], first_clause: str, second_clause: str
) -> None:
    """Verify combined INTERLEAVE and ROW DELETION POLICY clauses keep comma separation and input order."""
    rendered = _render(sql)
    for expected in expected_substrings:
        assert expected in rendered
    assert rendered.find(first_clause) < rendered.find(second_clause)


@pytest.mark.parametrize(
    "sql",
    [OFFICIAL_INTERLEAVE_DDL, OFFICIAL_INTERLEAVE_IN_DDL, OFFICIAL_ROW_DELETION_DDL, COMBINED_DDL],
    ids=["official-interleave", "interleave-in", "row-deletion", "combined"],
)
def test_roundtrip_is_stable(sql: str) -> None:
    """Verify rendering a parsed GoogleSQL DDL statement twice produces identical SQL."""
    first = _render(sql)
    assert _render(first) == first


@pytest.mark.parametrize(
    ("sql", "expected_substring"),
    [
        (OFFICIAL_INTERLEAVE_DDL, "INTERLEAVE IN PARENT Singers ON DELETE CASCADE"),
        (
            (
                "CREATE TABLE Albums (SingerId INT64 NOT NULL, AlbumId INT64 NOT NULL) "
                "PRIMARY KEY (SingerId, AlbumId DESC), INTERLEAVE IN PARENT Singers ON DELETE CASCADE"
            ),
            "PRIMARY KEY (SingerId, AlbumId DESC), INTERLEAVE IN PARENT Singers ON DELETE CASCADE",
        ),
    ],
    ids=["standard-primary-key", "ordered-primary-key-desc"],
)
def test_interleave_create_repairs_command_fallback(sql: str, expected_substring: str) -> None:
    """Verify INTERLEAVE CREATE TABLE statements parse into exp.Create rather than falling back to Command."""
    expression = parse_one(sql, dialect="spanner")
    assert isinstance(expression, exp.Create)
    assert expected_substring in expression.sql(dialect="spanner")


def test_transpile_googlesql_policies_to_spangres() -> None:
    """Verify GoogleSQL row deletion policy transpiles to Spangres TTL syntax."""
    rendered = parse_one(COMBINED_DDL, dialect="spanner").sql(dialect="spangres")
    assert "INTERLEAVE IN PARENT parent_table ON DELETE NO ACTION" in rendered
    assert "TTL INTERVAL '7 days' ON expires_at" in rendered
    assert "ROW DELETION POLICY" not in rendered


def test_spanner_property_moves_after_non_spanner_property() -> None:
    """Verify post-schema Spanner properties render after non-Spanner properties without mutating the AST."""
    parsed = parse_one(OFFICIAL_INTERLEAVE_DDL, dialect="spanner")
    assert isinstance(parsed, exp.Create)
    properties = parsed.args["properties"]
    spanner_property = next(p for p in properties.expressions if _is_post_schema_spanner_property(p))
    non_spanner_property = exp.Property(
        this=exp.Literal.string("enable_change_stream_capture"), value=exp.Boolean(this=True)
    )
    assert not _is_post_schema_spanner_property(non_spanner_property)
    properties.set("expressions", [spanner_property, non_spanner_property])
    generator = Dialect.get_or_raise("spanner").generator()
    rendered = generator.sql(parsed)
    assert properties.expressions == [spanner_property, non_spanner_property]
    assert rendered.index("enable_change_stream_capture") < rendered.index("INTERLEAVE IN PARENT")


@pytest.mark.parametrize(
    ("dialect_name", "dispatch_fn", "transforms", "expected_count"),
    [("spanner", spanner_dispatch, SPANNER_TRANSFORMS, 19), ("spangres", spangres_dispatch, SPANGRES_TRANSFORMS, 15)],
)
def test_spanner_and_spangres_dispatch_overlays_cached(
    dialect_name: str, dispatch_fn: object, transforms: dict[object, object], expected_count: int
) -> None:
    """Verify Spanner and Spangres overlays expose expected sizes and cache per base dispatch identity."""
    assert len(transforms) == expected_count
    dialect = Dialect.get_or_raise(dialect_name)
    first_gen = dialect.generator()
    second_gen = dialect.generator()
    first_dispatch = getattr(first_gen, "_dispatch")
    second_dispatch = getattr(second_gen, "_dispatch")
    assert first_dispatch is second_dispatch

    base_a: dict[object, object] = {}
    base_b: dict[object, object] = {}
    assert callable(dispatch_fn)
    overlay_a = dispatch_fn(base_a)
    assert dispatch_fn(base_a) is overlay_a
    overlay_b = dispatch_fn(base_b)
    assert overlay_b is not overlay_a
    assert dispatch_fn(base_b) is overlay_b


def test_dedup_parsers_import_canonical_helpers() -> None:
    """Verify parser module reuses canonical helper functions and constants from generators."""
    assert _parsers._normalize_interval_expression is _generators._normalize_interval_expression
    assert _parsers._ROW_DELETION_NAME is _generators._ROW_DELETION_NAME
    assert _parsers._INTERLEAVE_NAME is _generators._INTERLEAVE_NAME
    assert _parsers._INTERLEAVE_IN_NAME is _generators._INTERLEAVE_IN_NAME


def test_brace_hint_inside_string_literal_preserved() -> None:
    """Verify brace hint syntax inside a string literal is not rewritten as a query hint."""
    sql = "SELECT '@{FORCE_INDEX=Idx}' AS literal"
    parsed = parse_one(sql, dialect="spanner")
    assert parsed.args.get("hint") is None
    rendered = parsed.sql(dialect="spanner")
    assert rendered == "SELECT '@{FORCE_INDEX=Idx}' AS literal"
    assert "/*@" not in rendered


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t (id, name) VALUES (1, 'a') THEN RETURN id, name",
        "UPDATE t SET a = 1 WHERE id = 1 THEN RETURN WITH ACTION *",
        "UPDATE t SET a = 1 WHERE id = 1 THEN RETURN WITH ACTION AS act a, id",
        "DELETE FROM t WHERE TRUE THEN RETURN *",
        "INSERT INTO t (id) SELECT CASE WHEN x THEN y END FROM s THEN RETURN id",
    ],
)
def test_then_return_round_trips_as_returning(sql: str) -> None:
    """Verify DML ``THEN RETURN`` parses into a Returning clause and renders back unchanged."""
    parsed = parse_one(sql, read="spanner")

    assert isinstance(parsed.args.get("returning"), exp.Returning)
    assert parsed.sql(dialect="spanner") == sql


@pytest.mark.parametrize(
    "sql",
    ["SELECT CASE WHEN a THEN b END FROM t", "UPDATE t SET a = (SELECT CASE WHEN x THEN 1 END FROM s) WHERE TRUE"],
)
def test_then_outside_top_level_dml_is_unchanged(sql: str) -> None:
    """Verify ``THEN`` in CASE expressions is never read as ``THEN RETURN``."""
    parsed = parse_one(sql, read="spanner")

    assert parsed.find(exp.Returning) is None
    assert parsed.sql(dialect="spanner") == sql


@pytest.mark.parametrize(
    "sql",
    [
        (
            "CREATE PROPERTY GRAPH IF NOT EXISTS fin_graph "
            "NODE TABLES ("
            "Account KEY (id) LABEL Account PROPERTIES (id, name), "
            "Person AS p KEY (person_id) DEFAULT LABEL PROPERTIES ARE ALL COLUMNS EXCEPT (secret) "
            "DYNAMIC LABEL (dyn_label) DYNAMIC PROPERTIES (dyn_props)"
            ") "
            "EDGE TABLES ("
            "Transfers SOURCE KEY (from_id) REFERENCES Account (id) DESTINATION KEY (to_id) REFERENCES Account (id) "
            "LABEL TRANSFERS PROPERTIES (amount), "
            "Knows KEY (src_id, dst_id) SOURCE KEY (src_id) REFERENCES p DESTINATION KEY (dst_id) REFERENCES p "
            "NO PROPERTIES"
            ")"
        ),
        (
            "CREATE OR REPLACE PROPERTY GRAPH adk_memory_graph "
            "NODE TABLES ("
            "adk_memory_entries AS MemoryNode KEY (id) LABEL Memory PROPERTIES (id, app_name, user_id, content_text)"
            ")"
        ),
        "DROP PROPERTY GRAPH IF EXISTS fin_graph",
        "DROP PROPERTY GRAPH fin_graph",
    ],
)
def test_property_graph_ddl_round_trip(sql: str) -> None:
    """Verify CREATE/DROP PROPERTY GRAPH parses into structured AST and renders identically."""
    parsed = parse_one(sql, read="spanner")
    assert not isinstance(parsed, exp.Command)
    if isinstance(parsed, exp.Drop):
        assert isinstance(parsed.this, exp.Table)
    assert parsed.sql(dialect="spanner") == sql


def test_graph_table_query_round_trip_and_builder() -> None:
    """Verify GRAPH_TABLE in FROM clause round-trips and builds via graph_table()."""
    sql = (
        "SELECT id, amount FROM GRAPH_TABLE("
        "fin_graph "
        "MATCH (a:Account)-[t:TRANSFERS]->{1, 3}(b:Account) "
        "WHERE a.id = @account_id "
        "COLUMNS (b.id AS id, t.amount AS amount)"
        ")"
    )
    parsed = parse_one(sql, read="spanner")
    assert parsed.find(SpannerGraphTable) is not None
    assert parsed.sql(dialect="spanner") == sql

    built = graph_table(
        "fin_graph",
        "(a:Account)-[t:TRANSFERS]->(b:Account)",
        ["b.id AS id", "t.amount AS amount"],
        where="a.id = @account_id",
    )
    assert built.sql(dialect="spanner") == (
        "GRAPH_TABLE("
        "fin_graph "
        "MATCH (a:Account)-[t:TRANSFERS]->(b:Account) "
        "WHERE a.id = @account_id "
        "COLUMNS (b.id AS id, t.amount AS amount)"
        ")"
    )


@pytest.mark.parametrize(
    "sql",
    [
        (
            "CREATE VECTOR INDEX IF NOT EXISTS idx_emb ON docs (embedding) "
            "STORING (app_name, user_id) "
            "WHERE embedding IS NOT NULL "
            "OPTIONS (distance_type = 'COSINE', tree_depth = 2, num_leaves = 1000)"
        ),
        "DROP VECTOR INDEX IF EXISTS idx_emb",
        "DROP VECTOR INDEX idx_emb",
        "DROP SEARCH INDEX IF EXISTS idx_fts",
        "DROP SEARCH INDEX idx_fts",
    ],
)
def test_vector_and_search_index_ddl_round_trip(sql: str) -> None:
    """Verify CREATE VECTOR INDEX with IF NOT EXISTS/STORING and DROP VECTOR/SEARCH INDEX round-trip."""
    parsed = parse_one(sql, read="spanner")
    assert not isinstance(parsed, exp.Command)
    if isinstance(parsed, exp.Drop):
        assert isinstance(parsed.this, exp.Table)
    assert parsed.sql(dialect="spanner") == sql


def test_vector_and_search_expression_builders_and_hidden_tokenlist() -> None:
    """Verify approx_cosine_distance options kwarg, snippet, score_ngrams, and HIDDEN TOKENLIST column."""
    dist_expr = approx_cosine_distance(
        exp.column("embedding"), exp.Placeholder(this="q"), options=exp.var("JSON '{\"num_leaves_to_search\": 50}'")
    )
    assert dist_expr.sql(dialect="spanner") == (
        "APPROX_COSINE_DISTANCE(embedding, @q, options => JSON '{\"num_leaves_to_search\": 50}')"
    )

    snip_expr = snippet(exp.column("tokens"), exp.Literal.string("term"))
    assert snip_expr.sql(dialect="spanner") == "SNIPPET(tokens, 'term')"

    ngrams_expr = score_ngrams(exp.column("tokens"), exp.Literal.string("term"))
    assert ngrams_expr.sql(dialect="spanner") == "SCORE_NGRAMS(tokens, 'term')"

    ddl = (
        "CREATE TABLE docs ("
        "id STRING(64), "
        "body STRING(MAX), "
        "tokens TOKENLIST AS (TOKENIZE_FULLTEXT(body)) HIDDEN"
        ") PRIMARY KEY (id)"
    )
    assert _render(ddl) == ddl


def test_approx_cosine_distance_and_pascal_case_matchers() -> None:
    """Verify approx_cosine_distance options and PascalCase _SpannerAnonymousNodeMeta matchers."""
    pos_expr = approx_cosine_distance(
        exp.column("embedding"), exp.Placeholder(this="q"), exp.var("JSON '{\"num_leaves_to_search\": 10}'")
    )
    assert isinstance(pos_expr, ApproxCosineDistance)
    assert pos_expr.sql(dialect="spanner") == (
        "APPROX_COSINE_DISTANCE(embedding, @q, options => JSON '{\"num_leaves_to_search\": 10}')"
    )

    parsed_score = parse_one("SELECT SCORE(tokens, 'rock') FROM albums", dialect="spanner")
    score_node = parsed_score.find(Score)
    assert score_node is not None
    assert isinstance(score_node, Score)

    seq_node = GetNextSequenceValue(this="my_seq")
    assert isinstance(seq_node, GetNextSequenceValue)
    assert seq_node.sql(dialect="spanner") == "GET_NEXT_SEQUENCE_VALUE(SEQUENCE my_seq)"


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE SEQUENCE app.user_seq OPTIONS (sequence_kind = 'bit_reversed_positive')",
        "ALTER SEQUENCE app.user_seq SET OPTIONS (skip_range_min = 1, skip_range_max = 100)",
        "CREATE CHANGE STREAM app.cs_users FOR app.users(name, email)",
        "ALTER CHANGE STREAM app.cs_users SET OPTIONS (retention_period = '36h')",
        "CREATE PROPERTY GRAPH app.fin_graph NODE TABLES (app.Account KEY (id))",
        "SELECT id FROM GRAPH_TABLE(app.fin_graph MATCH (a:Account) WHERE a.id = 'two  spaces' COLUMNS (a.id AS id))",
    ],
    ids=[
        "create-sequence",
        "alter-sequence",
        "create-change-stream",
        "alter-change-stream",
        "property-graph",
        "graph-table-query",
    ],
)
def test_schema_qualified_spanner_ddl_and_graph_table(sql: str) -> None:
    """Verify schema-qualified names round-trip in sequences, change streams, property graphs, and GRAPH_TABLE."""
    parsed = parse_one(sql, dialect="spanner")
    assert not isinstance(parsed, exp.Command)
    assert parsed.sql(dialect="spanner") == sql


def _render(sql: str) -> str:
    return parse_one(sql, dialect="spanner").sql(dialect="spanner")
