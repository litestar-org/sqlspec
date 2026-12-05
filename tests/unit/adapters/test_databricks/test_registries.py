"""Unit tests for Databricks core staging, parameter converter, and splitter registries."""

import logging

import pytest

from sqlspec.core.parameters import ParameterConverter, ParameterStyle
from sqlspec.core.splitter import (
    DatabricksDialectConfig,
    clear_splitter_caches,
    contains_statement_terminator,
    split_sql_script,
)
from sqlspec.storage._staging_sql import format_storage_identifier, quote_storage_identifier_part


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [("order", "`order`"), ("select", "`select`"), ("my`col", "`my``col`"), ("`already_quoted`", "`already_quoted`")],
)
def test_quote_storage_identifier_part_uses_backticks_for_databricks(identifier: str, expected: str) -> None:
    """Databricks staging SQL identifier quoting uses backtick delimiters."""
    assert quote_storage_identifier_part(identifier, "databricks") == expected


@pytest.mark.parametrize(
    ("identifier", "allow_qualified", "expected"),
    [
        ("cat.order.tbl", True, "cat.`order`.tbl"),
        ("main.default.events", True, "main.default.events"),
        ("cat.`my.schema`.select", True, "cat.`my.schema`.`select`"),
        ("order", False, "`order`"),
    ],
)
def test_format_storage_identifier_quotes_reserved_segments_with_backticks(
    identifier: str, allow_qualified: bool, expected: str
) -> None:
    """Databricks staging SQL identifier formatting preserves bare names and backtick-quotes reserved ones."""
    assert format_storage_identifier(identifier, "databricks", allow_qualified=allow_qualified) == expected


@pytest.mark.parametrize(
    ("payload", "expected_sql"),
    [
        (b"\xde\xad", "SELECT X'dead'"),
        (b"\x00\xff", "SELECT X'00ff'"),
        (bytearray(b"\xca\xfe"), "SELECT X'cafe'"),
        (memoryview(b"\xbe\xef"), "SELECT X'beef'"),
    ],
)
def test_parameter_converter_static_binary_literal_template_for_databricks(
    payload: bytes | bytearray | memoryview, expected_sql: str
) -> None:
    """Static parameter embedding renders Databricks binary literals as X'<hex>'."""
    converter = ParameterConverter()
    rendered, params = converter.convert_placeholder_style(
        "SELECT ?", [payload], ParameterStyle.STATIC, dialect="databricks"
    )
    assert rendered == expected_sql
    assert params is None


def test_databricks_dialect_config_defaults() -> None:
    """DatabricksDialectConfig exposes expected dialect metadata and block keywords."""
    config = DatabricksDialectConfig()
    assert config.name == "databricks"
    assert config.block_starters == {"BEGIN", "CASE"}
    assert config.block_enders == {"END"}
    assert config.statement_terminators == {";"}
    assert config.batch_separators == set()
    assert config.special_terminators == {}


@pytest.mark.parametrize(
    ("script", "expected"),
    [
        (
            "SELECT `a;b`, 'c;d', 'e\\';f' FROM `cat`.`t`; SELECT 2;",
            ["SELECT `a;b`, 'c;d', 'e\\';f' FROM `cat`.`t`", "SELECT 2"],
        ),
        ('SELECT "g;h", "i\\";j", `k``;l` FROM t; SELECT 3;', ['SELECT "g;h", "i\\";j", `k``;l` FROM t', "SELECT 3"]),
        (
            "BEGIN TRANSACTION; INSERT INTO t VALUES (1); COMMIT;",
            ["BEGIN TRANSACTION", "INSERT INTO t VALUES (1)", "COMMIT"],
        ),
        (
            "BEGIN ATOMIC INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); END; SELECT 1;",
            ["BEGIN ATOMIC INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); END;", "SELECT 1"],
        ),
        (
            "SELECT CASE WHEN x = 1 THEN 'a;b' ELSE 'c' END FROM t; SELECT 2;",
            ["SELECT CASE WHEN x = 1 THEN 'a;b' ELSE 'c' END FROM t", "SELECT 2"],
        ),
    ],
)
def test_split_sql_script_databricks_cases(script: str, expected: list[str]) -> None:
    """Databricks script splitting respects backticks, escaped strings, transactions, and blocks."""
    assert split_sql_script(script, dialect="databricks", strip_trailing_terminator=True) == expected


@pytest.mark.parametrize(
    ("fragment", "expected"), [("SELECT `a;b`, 'c\\';d', \"e\\\";f\"", False), ("SELECT 1; SELECT 2", True)]
)
def test_contains_statement_terminator_databricks(fragment: str, expected: bool) -> None:
    """Databricks terminator scanning ignores semicolons inside backticks and escaped quotes."""
    assert contains_statement_terminator(fragment, dialect="databricks") is expected


def test_split_sql_script_databricks_emits_no_unknown_dialect_warning(caplog: pytest.LogCaptureFixture) -> None:
    """Using dialect='databricks' resolves DatabricksDialectConfig without fallback warnings."""
    clear_splitter_caches()
    with caplog.at_level(logging.WARNING, logger="sqlspec.core.splitter"):
        statements = split_sql_script("SELECT 1; SELECT 2;", dialect="databricks", strip_trailing_terminator=True)
    assert statements == ["SELECT 1", "SELECT 2"]
    assert caplog.records == []
