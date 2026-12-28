"""Unit tests for the custom SAP SQL Anywhere sqlglot dialect."""

import sqlglot
from sqlglot import exp, parse_one, transpile
from sqlglot.dialects.dialect import NormalizationStrategy

from sqlspec.dialects.sybase import SQLAnywhere, SQLAnywhereTokenizer

__all__ = ()


def test_sqlanywhere_dialect_registration() -> None:
    """Verify SQLAnywhere dialect is registered and resolvable by name."""
    dialect = sqlglot.Dialect.get_or_raise("sqlanywhere")
    assert dialect.__class__ is SQLAnywhere
    assert dialect.tokenizer_class is SQLAnywhereTokenizer
    assert dialect.NORMALIZATION_STRATEGY == NormalizationStrategy.CASE_SENSITIVE


def test_sqlanywhere_limit_and_offset_rendering() -> None:
    """Verify SQLAnywhere renders trailing LIMIT n and LIMIT n OFFSET m without TOP or FETCH."""
    limit_only = transpile("SELECT id, name FROM users LIMIT 10", write="sqlanywhere")[0]
    assert limit_only == "SELECT id, name FROM users LIMIT 10"

    limit_offset = transpile("SELECT id, name FROM users ORDER BY id LIMIT 10 OFFSET 20", write="sqlanywhere")[0]
    assert limit_offset == "SELECT id, name FROM users ORDER BY id LIMIT 10 OFFSET 20"

    offset_only = transpile("SELECT id FROM users ORDER BY id OFFSET 5", write="sqlanywhere")[0]
    assert offset_only == "SELECT id FROM users ORDER BY id OFFSET 5"


def test_sqlanywhere_parse_top_start_at() -> None:
    """Verify Watcom-SQL SELECT TOP n START AT m parses into 0-based Limit and Offset."""
    parsed = parse_one("SELECT TOP 10 START AT 21 id, name FROM users ORDER BY id", dialect="sqlanywhere")
    assert isinstance(parsed, exp.Select)
    assert isinstance(parsed.args.get("limit"), exp.Limit)
    assert isinstance(parsed.args.get("offset"), exp.Offset)
    assert parsed.sql(dialect="sqlanywhere") == "SELECT id, name FROM users ORDER BY id LIMIT 10 OFFSET 20"


def test_sqlanywhere_copy_false_preserves_ast_pagination() -> None:
    """Verify expression.sql('sqlanywhere', copy=False) never mutates limit or offset in place."""
    select_expr = parse_one("SELECT id FROM users ORDER BY id LIMIT 10 OFFSET 5")
    first_sql = select_expr.sql(dialect="sqlanywhere", copy=False)
    second_sql = select_expr.sql(dialect="sqlanywhere", copy=False)
    assert first_sql == "SELECT id FROM users ORDER BY id LIMIT 10 OFFSET 5"
    assert second_sql == first_sql
    assert isinstance(select_expr.args.get("limit"), exp.Limit)
    assert isinstance(select_expr.args.get("offset"), exp.Offset)


def test_sqlanywhere_create_and_drop_if_exists() -> None:
    """Verify SQLAnywhere emits native single-statement CREATE TABLE IF NOT EXISTS and DROP TABLE IF EXISTS."""
    create_sql = transpile(
        "CREATE TABLE IF NOT EXISTS sessions (id VARCHAR(64) PRIMARY KEY, data TEXT)",
        read="postgres",
        write="sqlanywhere",
    )[0]
    assert create_sql == "CREATE TABLE IF NOT EXISTS sessions (id VARCHAR(64) PRIMARY KEY, data LONG VARCHAR)"
    assert "OBJECT_ID" not in create_sql

    drop_sql = transpile("DROP TABLE IF EXISTS sessions", read="postgres", write="sqlanywhere")[0]
    assert drop_sql == "DROP TABLE IF EXISTS sessions"


def test_sqlanywhere_type_mappings() -> None:
    """Verify SQLAnywhere type mappings for LONG VARCHAR, LONG BINARY, TIMESTAMP, UNIQUEIDENTIFIER, and BIT."""
    assert parse_one("CAST(x AS TEXT)", read="postgres").sql("sqlanywhere") == "CAST(x AS LONG VARCHAR)"
    assert parse_one("CAST(x AS JSONB)", read="postgres").sql("sqlanywhere") == "CAST(x AS LONG VARCHAR)"
    assert parse_one("CAST(x AS BLOB)", dialect="sqlanywhere").sql("sqlanywhere") == "CAST(x AS LONG BINARY)"
    assert parse_one("CAST(x AS BYTEA)", read="postgres").sql("sqlanywhere") == "CAST(x AS VARBINARY(32767))"
    assert parse_one("CAST(x AS TIMESTAMP)", read="postgres").sql("sqlanywhere") == "CAST(x AS TIMESTAMP)"
    assert parse_one("CAST(x AS TIMESTAMPTZ)", read="postgres").sql("sqlanywhere") == (
        "CAST(x AS TIMESTAMP WITH TIME ZONE)"
    )
    assert parse_one("CAST(x AS UUID)", read="postgres").sql("sqlanywhere") == "CAST(x AS UNIQUEIDENTIFIER)"
    assert parse_one("CAST(x AS BOOLEAN)", read="postgres").sql("sqlanywhere") == "CAST(x AS BIT)"
    assert parse_one("CAST(x AS VARCHAR)", read="postgres").sql("sqlanywhere") == "CAST(x AS VARCHAR(32767))"
    assert parse_one("CAST(x AS NVARCHAR(MAX))", read="tsql").sql("sqlanywhere") == "CAST(x AS LONG NVARCHAR)"


def test_sqlanywhere_long_types_and_utc_timestamp_parsing() -> None:
    """Verify LONG VARCHAR, LONG BINARY, and CURRENT UTC TIMESTAMP parse cleanly in SQLAnywhere."""
    parsed = parse_one(
        "CREATE TABLE IF NOT EXISTS docs (id UNIQUEIDENTIFIER, body LONG VARCHAR, raw_bytes LONG BINARY, created_at TIMESTAMP DEFAULT CURRENT UTC TIMESTAMP)",
        dialect="sqlanywhere",
    )
    rendered = parsed.sql(dialect="sqlanywhere")
    assert "LONG VARCHAR" in rendered
    assert "LONG BINARY" in rendered
    assert "UNIQUEIDENTIFIER" in rendered


def test_sqlanywhere_parse_top_start_at_non_literal() -> None:
    """Verify Watcom-SQL SELECT TOP n START AT ? parses with offset decrement."""
    parsed = parse_one("SELECT TOP 10 START AT ? id, name FROM users ORDER BY id", dialect="sqlanywhere")
    assert parsed.sql(dialect="sqlanywhere") == "SELECT id, name FROM users ORDER BY id LIMIT 10 OFFSET (? - 1)"


def test_sqlanywhere_current_timestamp_local_and_utc() -> None:
    """Verify CURRENT_TIMESTAMP renders local and GETUTCDATE renders UTC."""
    assert transpile("SELECT CURRENT_TIMESTAMP", read="postgres", write="sqlanywhere")[0] == "SELECT CURRENT TIMESTAMP"
    assert transpile("SELECT GETUTCDATE()", read="tsql", write="sqlanywhere")[0] == "SELECT CURRENT UTC TIMESTAMP"


def test_sqlanywhere_identity_column_rendering() -> None:
    """Verify generated identity and autoincrement constraints render DEFAULT AUTOINCREMENT."""
    create_sql = parse_one("CREATE TABLE t (id INT GENERATED ALWAYS AS IDENTITY, name VARCHAR(50))").sql("sqlanywhere")
    assert "DEFAULT AUTOINCREMENT" in create_sql


def test_sqlanywhere_fetch_pagination_preservation() -> None:
    """Verify FETCH FIRST n ROWS ONLY and OFFSET m ROWS FETCH NEXT n are preserved and not dropped."""
    fetch_expr = parse_one("SELECT id FROM users ORDER BY id OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY", read="tsql")
    rendered = fetch_expr.sql("sqlanywhere")
    assert rendered == "SELECT id FROM users ORDER BY id LIMIT 10 OFFSET 5"


def test_sqlanywhere_utc_timestamp_roundtrips_and_transpiles() -> None:
    """Verify UtcTimestamp and CURRENT UTC TIMESTAMP retain UTC semantics."""
    assert exp.UtcTimestamp().sql("sqlanywhere") == "CURRENT UTC TIMESTAMP"
    assert (
        transpile("SELECT CURRENT UTC TIMESTAMP", read="sqlanywhere", write="sqlanywhere")[0]
        == "SELECT CURRENT UTC TIMESTAMP"
    )
    assert transpile("SELECT CURRENT UTC TIMESTAMP", read="sqlanywhere", write="sybase")[0] == "SELECT GETUTCDATE()"


def test_sqlanywhere_top_start_at_preserves_anonymous_qmark_order() -> None:
    """Verify anonymous ? parameter order is preserved when rewriting TOP ... START AT ... with WHERE ?."""
    sql_text = "SELECT TOP ? START AT ? id FROM users WHERE active = ?"
    parsed = parse_one(sql_text, dialect="sqlanywhere")
    assert parsed.sql(dialect="sqlanywhere") == sql_text

    distinct_sql = "SELECT DISTINCT TOP ? START AT 5 id FROM users WHERE active = ?"
    distinct_parsed = parse_one(distinct_sql, dialect="sqlanywhere")
    assert distinct_parsed.sql(dialect="sqlanywhere") == distinct_sql

    cte_base = parse_one("SELECT TOP ? START AT ? id FROM c WHERE id = ?", dialect="sqlanywhere")
    assert isinstance(cte_base, exp.Select)
    cte_parsed = cte_base.with_("c", as_="SELECT 1 AS id")
    assert cte_parsed.sql(dialect="sqlanywhere") == (
        "WITH c AS (SELECT 1 AS id) SELECT TOP ? START AT ? id FROM c WHERE id = ?"
    )

    backslash_parsed = parse_one("SELECT TOP ? START AT ? id FROM users WHERE active = ?", dialect="sqlanywhere")
    backslash_parsed.set("limit", exp.Limit(expression=exp.Literal.string(r"\1")))
    assert backslash_parsed.sql(dialect="sqlanywhere") == (r"SELECT TOP '\1' START AT ? id FROM users WHERE active = ?")
