"""Tests for declared parameter metadata + type registry (Ch1, sqlspec-smgc.1)."""

from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from sqlspec.core.parameters._declared import (
    _TYPE_REGISTRY,
    ParameterDeclaration,
    ParamTypeMatcher,
    matches_param_type,
    register_param_type,
    resolve_param_type,
)


def test_declaration_fields() -> None:
    decl = ParameterDeclaration(name="status_cd", type_str="str")
    assert decl.name == "status_cd"
    assert decl.type_str == "str"
    assert decl.description is None


def test_declaration_with_description() -> None:
    decl = ParameterDeclaration("limit", "int", description="Max rows")
    assert decl.description == "Max rows"


def test_optional_declaration_marks_required_false() -> None:
    decl = ParameterDeclaration("status_cd", "str", required=False)
    assert decl.required is False


def test_declaration_equality_and_hash() -> None:
    a = ParameterDeclaration("a", "int")
    b = ParameterDeclaration("a", "int")
    c = ParameterDeclaration("a", "int", description="differs")
    d = ParameterDeclaration("a", "int", required=False)
    assert a == b
    assert a != c
    assert a != d
    assert a != "not-a-declaration"
    assert hash(a) == hash(b)


@pytest.mark.parametrize(
    ("type_str", "expected"),
    [
        ("str", str),
        ("int", int),
        ("float", float),
        ("bool", bool),
        ("bytes", bytes),
        ("date", date),
        ("datetime", datetime),
        ("Decimal", Decimal),
        ("uuid", UUID),
        ("UUID", UUID),
        ("uuid.UUID", UUID),
        ("dict", dict),
        ("dict[str, Any]", dict),
        ("list[int]", list),
        ("list[str]", list),
        ("list", list),
    ],
)
def test_resolve_known_types(type_str: str, expected: type) -> None:
    assert resolve_param_type(type_str) is expected


def test_resolve_is_case_and_whitespace_insensitive() -> None:
    assert resolve_param_type("  LIST[ INT ]  ") is list
    assert resolve_param_type("INT") is int


def test_json_type_uses_serializer_backed_matcher() -> None:
    assert matches_param_type("json", {"ok": ["nested"]})
    assert matches_param_type("jsonb", ["ok"])
    assert not matches_param_type("json", {"bad": object()})
    assert not matches_param_type("json", object())


def test_resolve_unknown_returns_none() -> None:
    assert resolve_param_type("Money") is None
    assert resolve_param_type("frobnicate") is None


def test_register_param_type_adds_and_resolves() -> None:
    assert resolve_param_type("Money") is None
    register_param_type("Money", Decimal)
    try:
        assert resolve_param_type("Money") is Decimal
        assert resolve_param_type("money") is Decimal  # case-insensitive
    finally:
        # keep global registry clean for other tests
        from sqlspec.core.parameters._declared import _TYPE_REGISTRY

        _TYPE_REGISTRY.pop("money", None)


def test_public_exports() -> None:
    from sqlspec import ParameterDeclaration as TopDecl
    from sqlspec import matches_param_type as top_matches
    from sqlspec import register_param_type as top_register

    assert TopDecl is ParameterDeclaration
    assert top_matches is matches_param_type
    assert top_register is register_param_type


@pytest.mark.parametrize("placeholder", [":id", "?"])
def test_snowflake_loader_declared_parameters_ignore_stage_and_native_variables(
    placeholder: str, tmp_path: "Path"
) -> None:
    from sqlspec.loader import SQLFileLoader

    path = tmp_path / "snowflake.sql"
    path.write_text(
        "-- name: stage_rows\n-- dialect: snowflake\n-- param: id int\n"
        f"SELECT $1, $2 FROM @%sales WHERE dt >= $min_dt AND id = {placeholder};\n"
    )
    loader = SQLFileLoader()
    loader.load_sql(path)
    statement = loader.get_sql("stage_rows")
    sql, _ = statement.compile()
    assert "$1, $2 FROM @%sales" in sql
    assert "$min_dt" in sql
    assert [parameter.name for parameter in statement.declared_parameters] == ["id"]


def test_snowflake_loader_slot_parameter_does_not_collide_with_stage_name() -> None:
    from sqlspec.core import SQL
    from sqlspec.loader import SQLFileLoader

    loader = SQLFileLoader()
    loader.add_named_sql("q", "SELECT $1 FROM @sales /* slot: filter */", dialect="snowflake")
    statement = loader.get_sql("q", filter=SQL("WHERE region = :sales", {"sales": "west"}))
    assert statement.named_parameters == {"sales": "west"}
    assert statement.raw_sql == "SELECT $1 FROM @sales WHERE region = :sales"


@pytest.mark.parametrize(
    ("type_str", "value", "expected"),
    [
        ("str", "test-token-placeholder", True),
        ("str", 42, False),
        ("int", 42, True),
        ("int", "42", False),
        ("float", 3.5, True),
        ("bool", True, True),
        ("bytes", b"raw", True),
        ("date", date(2026, 1, 2), True),
        ("datetime", datetime(2026, 1, 2, 3, 4, 5), True),
        ("time", time(3, 4, 5), True),
        ("decimal", Decimal("12.34"), True),
        ("uuid", UUID("12345678-1234-5678-1234-567812345678"), True),
        ("dict", {"k": "v"}, True),
        ("list", [1, 2], True),
        ("tuple", (1, 2), True),
        ("  INT  ", 7, True),
        ("  INT  ", "7", False),
        ("  LIST[ INT ]  ", [1, 2], True),
        ("  LIST[ INT ]  ", (1, 2), False),
        ("Decimal", Decimal("2.5"), True),
        ("UUID", UUID("12345678-1234-5678-1234-567812345678"), True),
        ("DICT[ STR, ANY ]", {"a": 1}, True),
        ("Money", "anything", True),
        ("CustomDocType", 999, True),
        ("  Unknown_Type  ", object(), True),
    ],
)
def test_matches_param_type_canonical_variant_and_unknown(type_str: str, value: Any, expected: bool) -> None:
    assert matches_param_type(type_str, value) is expected


@pytest.mark.parametrize(
    ("registered_name", "matcher", "lookup_name", "value", "expected"),
    [
        ("Currency", Decimal, "currency", Decimal("10.00"), True),
        ("Currency", Decimal, "  CURRENCY  ", "10.00", False),
        ("NumericPair", (int, float), "numericpair", 3.5, True),
        ("NumericPair", (int, float), "NumericPair", "3.5", False),
        ("NonEmptyToken", lambda v: isinstance(v, str) and bool(v), "nonemptytoken", "test-token-placeholder", True),
        ("NonEmptyToken", lambda v: isinstance(v, str) and bool(v), "  NonEmptyToken  ", "", False),
    ],
)
def test_matches_param_type_custom_registered_matchers(
    registered_name: str, matcher: ParamTypeMatcher, lookup_name: str, value: Any, expected: bool
) -> None:
    normalized = "".join(registered_name.split()).lower()
    register_param_type(registered_name, matcher)
    try:
        assert matches_param_type(lookup_name, value) is expected
    finally:
        _TYPE_REGISTRY.pop(normalized, None)
