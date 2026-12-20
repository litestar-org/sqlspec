"""Tests for introspection SQL file integrity (GitHub issue #361).

Verifies that all data dictionary SQL files:
- Load without parse errors
- Preserve PostgreSQL ``::type`` casts (not mangled to ``:: type`` or ``: type``)
- Keep ``:param`` bind parameters intact (no ``=: param`` with stray spaces)
- The parameter validator regex correctly distinguishes ``::text`` (cast) from ``:param`` (bind)
"""

import re
from collections import defaultdict
from importlib import resources
from typing import Any

import pytest

from sqlspec.core import SQL
from sqlspec.core.parameters._validator import PARAMETER_REGEX, ParameterValidator
from sqlspec.data_dictionary import DataDictionaryLoader

_SPACE_BEFORE_BIND = re.compile(r"=\s+:(?!:)\w+")
"""Detects ``= :param`` with extra whitespace that should be ``= :param``
(one space is fine, but ``=  :param`` or ``=\n:param`` is suspicious)."""

_MANGLED_CAST = re.compile(r"::\s+\w+")
"""Detects ``:: text`` with a space inside the cast operator."""

_STRAY_SPACE_BIND = re.compile(r"(?<!=):\s+\w+")
"""Detects ``: param`` where a space was inserted after the colon."""


def _get_all_dialect_queries() -> list[tuple[str, str, str | None, str]]:
    """Return exact dialect/domain/mode/query identities for every SQL statement."""
    identities: list[tuple[str, str, str | None, str]] = []
    dialects_root = resources.files("sqlspec.data_dictionary.dialects")
    for dialect_path in dialects_root.iterdir():
        sql_root = dialect_path.joinpath("sql")
        if not sql_root.is_dir():
            continue
        pending: list[tuple[Any, str | None]] = [(sql_root, None)]
        while pending:
            current, mode = pending.pop()
            for child in current.iterdir():
                if child.is_dir():
                    pending.append((child, child.name))
                elif child.name.endswith(".sql"):
                    domain = child.name.removesuffix(".sql")
                    identities.extend(
                        (dialect_path.name, domain, mode, operation)
                        for operation in re.findall(r"^-- name: (\S+)", child.read_text(), re.MULTILINE)
                    )
    return identities


ALL_QUERIES = _get_all_dialect_queries()
QUERIES_BY_DIALECT: dict[str, list[tuple[str, str | None, str]]] = defaultdict(list)
for _dialect, _domain, _mode, _operation in ALL_QUERIES:
    QUERIES_BY_DIALECT[_dialect].append((_domain, _mode, _operation))
ALL_DIALECTS: list[str] = sorted(QUERIES_BY_DIALECT)


@pytest.fixture(scope="module")
def dd_loader() -> DataDictionaryLoader:
    """Share a single DataDictionaryLoader across introspection SQL checks in this module."""
    return DataDictionaryLoader()


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_raw_sql_has_no_mangled_casts(dd_loader: DataDictionaryLoader, dialect: str) -> None:
    """Raw SQL text must not contain ``:: text`` (space inside cast)."""
    queries = QUERIES_BY_DIALECT[dialect]
    assert queries
    for domain, mode, operation in queries:
        raw = dd_loader.get_domain_query_text(dialect, domain, operation, mode=mode)
        assert raw is not None, f"Missing raw SQL for {dialect}/{mode + '/' if mode else ''}{domain}/{operation}"
        matches = _MANGLED_CAST.findall(raw)
        assert not matches, f"Mangled cast(s) in {dialect}/{domain}/{operation}: {matches}"


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_raw_sql_has_no_stray_space_binds(dd_loader: DataDictionaryLoader, dialect: str) -> None:
    """Raw SQL must not have ``: param`` with a space after the colon."""
    queries = QUERIES_BY_DIALECT[dialect]
    assert queries
    for domain, mode, operation in queries:
        raw = dd_loader.get_domain_query_text(dialect, domain, operation, mode=mode)
        assert raw is not None, f"Missing raw SQL for {dialect}/{mode + '/' if mode else ''}{domain}/{operation}"
        matches = _STRAY_SPACE_BIND.findall(raw)
        assert not matches, f"Stray space bind(s) in {dialect}/{domain}/{operation}: {matches}"


@pytest.mark.parametrize("dialect", ALL_DIALECTS)
def test_sql_compiles_without_error(dd_loader: DataDictionaryLoader, dialect: str) -> None:
    """Every introspection query must compile through the SQL pipeline."""
    queries = QUERIES_BY_DIALECT[dialect]
    assert queries
    for domain, mode, operation in queries:
        query = dd_loader.get_domain_query(dialect, domain, operation, mode=mode)
        assert query.sql is not None, (
            f"Missing SQL object for {dialect}/{mode + '/' if mode else ''}{domain}/{operation}"
        )
        sql_obj = query.sql
        assert isinstance(sql_obj, SQL)
        compiled_sql, _params = sql_obj.compile()
        assert isinstance(compiled_sql, str)
        assert len(compiled_sql) > 0


@pytest.mark.parametrize("dialect", ("postgres", "cockroachdb"))
def test_compiled_sql_preserves_pg_casts(dd_loader: DataDictionaryLoader, dialect: str) -> None:
    """Compiled SQL for PG-family dialects must preserve ``::type`` casts."""
    checked_cast_queries = 0
    for domain, mode, operation in QUERIES_BY_DIALECT[dialect]:
        raw = dd_loader.get_domain_query_text(dialect, domain, operation, mode=mode)
        assert raw is not None
        if "::" not in raw:
            continue
        checked_cast_queries += 1
        query = dd_loader.get_domain_query(dialect, domain, operation, mode=mode)
        assert query.sql is not None
        sql_obj = query.sql
        compiled_sql, _ = sql_obj.compile()
        raw_casts = re.findall(r"::\w+", raw)
        compiled_casts = re.findall(r"::\w+", compiled_sql)
        assert len(compiled_casts) >= len(raw_casts), (
            f"Casts lost in {dialect}/{domain}/{operation}: raw={len(raw_casts)}, compiled={len(compiled_casts)}"
        )
    assert checked_cast_queries > 0


def test_parameter_regex_distinguishes_cast_from_bind() -> None:
    """``::text`` must match as ``pg_cast``, ``:param`` as ``named_colon``."""
    sql = "SELECT a.attname::text WHERE c.relname = :table_name AND n.nspname = :schema_name"
    casts: list[str] = []
    binds: list[str] = []
    for m in PARAMETER_REGEX.finditer(sql):
        if m.group("pg_cast"):
            casts.append(m.group("pg_cast"))
        elif m.group("named_colon"):
            binds.append(m.group("named_colon"))
    assert casts == ["::text"], f"Expected ['::text'], got {casts}"
    assert sorted(binds) == [":schema_name", ":table_name"], f"Unexpected binds: {binds}"


def test_parameter_regex_adjacent_bind_and_cast() -> None:
    """``:schema_name::text`` must yield a bind AND a cast, not a single token."""
    sql = "WHERE :schema_name::text IS NULL"
    casts: list[str] = []
    binds: list[str] = []
    for m in PARAMETER_REGEX.finditer(sql):
        if m.group("pg_cast"):
            casts.append(m.group("pg_cast"))
        elif m.group("named_colon"):
            binds.append(m.group("named_colon"))
    assert binds == [":schema_name"], f"Unexpected binds: {binds}"
    assert casts == ["::text"], f"Unexpected casts: {casts}"


def test_parameter_validator_skips_pg_casts() -> None:
    """ParameterValidator must not report ``::text`` as a named parameter."""
    validator = ParameterValidator()
    sql = "SELECT a::text, b::int WHERE x = :foo AND :bar::text IS NULL"
    params = validator.extract_parameters(sql)
    param_names = [p.name for p in params]
    assert "foo" in param_names
    assert "bar" in param_names
    assert "text" not in param_names
    assert "int" not in param_names


def test_parameter_validator_handles_postgres_introspection_sql(dd_loader: DataDictionaryLoader) -> None:
    """Validate the actual postgres columns_by_table query."""
    raw = dd_loader.get_domain_query_text("postgres", "columns", "by_table")
    assert raw is not None
    validator = ParameterValidator()
    params = validator.extract_parameters(raw)
    param_names = [p.name for p in params]
    assert "table_name" in param_names
    assert "schema_name" in param_names
    assert "text" not in param_names


def test_parameter_validator_handles_mixed_cast_bind_pattern(dd_loader: DataDictionaryLoader) -> None:
    """Validate the postgres foreign_keys pattern with ``:param::text``."""
    raw = dd_loader.get_domain_query_text("postgres", "foreign_keys", "by_table")
    assert raw is not None
    validator = ParameterValidator()
    params = validator.extract_parameters(raw)
    param_names = [p.name for p in params]
    assert "schema_name" in param_names
    assert "table_name" in param_names
    assert "text" not in param_names


def test_compiled_sql_no_mangled_casts_or_binds(dd_loader: DataDictionaryLoader) -> None:
    """Compiled SQL for postgres columns_by_table must not mangle casts or binds.

    This is the exact scenario from GitHub issue #361 where ``c.relname = :table_name``
    was allegedly being transformed to ``c.relname =: table_name``.
    """
    query = dd_loader.get_domain_query("postgres", "columns", "by_table")
    assert query.sql is not None
    sql_obj = query.sql
    compiled_sql, _ = sql_obj.compile()
    assert ":: text" not in compiled_sql, f"Mangled cast found in compiled SQL: {compiled_sql}"
    bad = re.findall(r"=:\s+\w+", compiled_sql)
    assert not bad, f"Found '=: param' pattern in compiled SQL: {bad}"


def test_compiled_foreign_keys_preserves_cast_bind_adjacency(dd_loader: DataDictionaryLoader) -> None:
    """``(:schema_name::text IS NULL ...)`` must compile without mangling.

    The ``::text`` cast immediately after ``:schema_name`` is the trickiest pattern.
    """
    query = dd_loader.get_domain_query("postgres", "foreign_keys", "by_table")
    assert query.sql is not None
    sql_obj = query.sql
    compiled_sql, _ = sql_obj.compile()
    assert "::text" in compiled_sql or ":: TEXT" in compiled_sql or "CAST(" in compiled_sql, (
        f"Cast lost in compiled foreign_keys_by_table: {compiled_sql}"
    )
