"""Dialect-aware redaction of double-quoted string literals."""

import time

import pytest

from sqlspec.exceptions import StackExecutionError
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime, RedactionConfig, StatementEvent
from sqlspec.observability._common import redact_sql_literals


@pytest.mark.parametrize(
    "dialect",
    ["mysql", "mariadb", "bigquery", "databricks", "spanner", "asyncmy", "AsyncmyConfig", "SpannerSyncConfig"],
)
def test_mysql_double_quoted_string_masked(dialect: str) -> None:
    redacted = redact_sql_literals('SELECT * FROM t WHERE email = "a@b.c"', dialect=dialect)

    assert "a@b.c" not in redacted
    assert redacted == "SELECT * FROM t WHERE email = '***'"


@pytest.mark.parametrize(
    ("dialect", "sql"),
    [
        ("bigquery", "SELECT '''hello 'secret' world''' FROM t"),
        ("spanner", 'SELECT """hello "secret" world""" FROM t'),
        ("bigquery", "SELECT r'''raw 'secret' value''' FROM t"),
        ("spanner", 'SELECT rb"""bytes "secret" value""" FROM t'),
        ("bigquery", "SELECT b'''bytes 'secret' value''' FROM t"),
    ],
)
def test_googlesql_triple_quoted_strings_masked(dialect: str, sql: str) -> None:
    redacted = redact_sql_literals(sql, dialect=dialect)

    assert "secret" not in redacted
    assert redacted == "SELECT '***' FROM t"


@pytest.mark.parametrize("dialect", ["mysql", "mariadb", "bigquery", "spanner"])
def test_hash_line_comment_apostrophe_does_not_expose_literals(dialect: str) -> None:
    sql = "SELECT 1 # don't log\nWHERE password = 'super-secret'"

    redacted = redact_sql_literals(sql, dialect=dialect)

    assert "super-secret" not in redacted
    assert "# don't log" in redacted
    assert "WHERE password = '***'" in redacted


def test_postgres_four_single_quotes_not_treated_as_triple_quote() -> None:
    redacted = redact_sql_literals("SELECT '''' AS q, 'secret' AS pw", dialect="postgres")

    assert redacted == "SELECT '***' AS q, '***' AS pw"


@pytest.mark.parametrize(
    ("dialect", "payload"),
    [("bigquery", "SELECT '''" + ("''a" * 15_000)), ("spanner", 'SELECT """' + ('""a' * 15_000))],
)
def test_googlesql_triple_quoted_unclosed_linear_time(dialect: str, payload: str) -> None:
    start = time.perf_counter()
    redacted = redact_sql_literals(payload, dialect=dialect)
    elapsed = time.perf_counter() - start

    assert redacted == "SELECT '***'"
    assert elapsed < 2.0


@pytest.mark.parametrize("dialect", ["mysql", "bigquery"])
def test_mysql_backslash_escaped_double_quote_masked(dialect: str) -> None:
    sql = 'SELECT 1 FROM t WHERE note = "say \\"hi\\" now" AND id = 7'

    redacted = redact_sql_literals(sql, dialect=dialect)

    assert "say" not in redacted
    assert "hi" not in redacted
    assert "now" not in redacted
    assert "AND id" in redacted


@pytest.mark.parametrize("dialect", [None, "postgres", "sqlite", "oracle"])
def test_postgres_double_quoted_identifier_kept(dialect: "str | None") -> None:
    redacted = redact_sql_literals('SELECT "users".id FROM "users" WHERE name = \'bob\'', dialect=dialect)

    assert '"users".id FROM "users"' in redacted
    assert "bob" not in redacted


def test_runtime_redaction_uses_driver_dialect() -> None:
    captured: list[StatementEvent] = []
    config = ObservabilityConfig(
        statement_observers=(captured.append,), redaction=RedactionConfig(mask_literals=True, mask_parameters=False)
    )
    runtime = ObservabilityRuntime(config=config, bind_key="aio", config_name="AiosqliteConfig")

    event = runtime.create_statement_event(
        sql='SELECT * FROM t WHERE email = "a@b.c"',
        parameters=(),
        driver="AiosqliteDriver",
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=False,
        rows_affected=0,
        duration_s=0.001,
        storage_backend=None,
        db_system="mysql",
    )

    assert "a@b.c" not in event.sql


def test_stack_error_masks_mysql_strings() -> None:
    error = StackExecutionError(0, 'INSERT INTO t VALUES ("secret-value")', RuntimeError("boom"), adapter="asyncmy")

    assert "secret-value" not in str(error)
