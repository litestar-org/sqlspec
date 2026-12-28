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
    is_registered_json_wrapper,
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


@pytest.mark.parametrize(
    ("type_str", "value", "expected"),
    [
        ("json", (), True),
        ("jsonb", (), True),
        ("json", (1, "a", {"nested": (2, 3)}), True),
        ("jsonb", (1, object()), False),
        ("jsonb", (object(),), False),
    ],
)
def test_matches_param_type_json_tuples(type_str: str, value: Any, expected: bool) -> None:
    assert matches_param_type(type_str, value) is expected


def test_matches_param_type_unwraps_typed_parameter() -> None:
    from sqlspec.core.parameters._types import TypedParameter

    assert matches_param_type("jsonb", TypedParameter(None, dict, "jsonb")) is True
    assert matches_param_type("jsonb", TypedParameter([1, 2], list, "jsonb")) is True
    assert matches_param_type("jsonb", TypedParameter((), tuple, "jsonb")) is True
    assert matches_param_type("jsonb", TypedParameter(object(), dict, "jsonb")) is False
    assert matches_param_type("int", TypedParameter(7, int)) is True
    assert matches_param_type("int", TypedParameter("7", int)) is False


def test_matches_param_type_psycopg_json_wrappers() -> None:
    psycopg_json = pytest.importorskip("psycopg.types.json")
    from sqlspec.core.parameters._declared import is_registered_json_wrapper
    from sqlspec.core.parameters._types import TypedParameter

    Json = psycopg_json.Json
    Jsonb = psycopg_json.Jsonb

    assert matches_param_type("jsonb", Jsonb([])) is True
    assert matches_param_type("jsonb", Jsonb(())) is True
    assert matches_param_type("jsonb", Jsonb({"a": 1})) is True
    assert matches_param_type("jsonb", Jsonb(None)) is True
    assert matches_param_type("json", Json([])) is True
    assert matches_param_type("json", Json(None)) is True
    assert matches_param_type("jsonb", Jsonb(object())) is False
    assert matches_param_type("jsonb", TypedParameter(Jsonb([]), list, "jsonb")) is True
    assert is_registered_json_wrapper(Jsonb([])) is True
    assert is_registered_json_wrapper(Json({})) is True
    assert is_registered_json_wrapper({}) is False


def test_register_param_wrapper_opaque_and_unwrapping() -> None:
    import sqlspec.core.parameters._declared as declared_mod
    from sqlspec.core.parameters._declared import is_registered_json_wrapper, register_param_wrapper

    class _OpaqueWrapper:
        pass

    class _BoxWrapper:
        def __init__(self, inner: Any) -> None:
            self.inner = inner

    prev_registry = declared_mod._WRAPPER_REGISTRY
    prev_json_types = declared_mod._JSON_WRAPPER_TYPES
    prev_json_classes = declared_mod._JSON_WRAPPER_CLASSES
    try:
        register_param_wrapper(("json", "jsonb"), _OpaqueWrapper, unwrap=None)
        register_param_wrapper(("str", "jsonb"), _BoxWrapper, unwrap=lambda w: w.inner)

        assert matches_param_type("jsonb", _OpaqueWrapper()) is True
        assert is_registered_json_wrapper(_OpaqueWrapper()) is True
        assert matches_param_type("str", _BoxWrapper("test-token-placeholder")) is True
        assert matches_param_type("str", _BoxWrapper(123)) is False
        assert matches_param_type("str", _BoxWrapper(None)) is True
        assert matches_param_type("jsonb", _BoxWrapper({"ok": True})) is True
        assert matches_param_type("jsonb", _BoxWrapper(object())) is False
        assert is_registered_json_wrapper(_BoxWrapper({})) is True
    finally:
        declared_mod._WRAPPER_REGISTRY = prev_registry
        declared_mod._JSON_WRAPPER_TYPES = prev_json_types
        declared_mod._JSON_WRAPPER_CLASSES = prev_json_classes


def test_matches_param_type_oracle_wrappers() -> None:
    pytest.importorskip("oracledb")
    import sqlspec.adapters.oracledb.core as oracle_core

    OracleBlob = oracle_core.OracleBlob
    OracleClob = oracle_core.OracleClob
    OracleJson = oracle_core.OracleJson

    assert matches_param_type("jsonb", OracleJson([])) is True
    assert matches_param_type("json", OracleJson([1, 2])) is True
    assert matches_param_type("jsonb", OracleJson(None)) is True
    assert matches_param_type("jsonb", OracleJson(object())) is False
    assert matches_param_type("str", OracleClob("hello")) is True
    assert matches_param_type("bytes", OracleClob(b"hello")) is True
    assert matches_param_type("str", OracleClob(b"hello")) is False
    assert matches_param_type("bytes", OracleBlob(b"raw")) is True
    assert matches_param_type("str", OracleBlob("raw")) is True
    assert matches_param_type("bytes", OracleBlob("raw")) is False


def test_matches_param_type_psqlpy_jsonb_wrapper() -> None:
    pytest.importorskip("psqlpy")
    import sqlspec.adapters.psqlpy.core as _psqlpy_core
    from sqlspec.adapters.psqlpy._typing import PSQLPY_JSONB
    from sqlspec.core.parameters._declared import is_registered_json_wrapper

    _ = _psqlpy_core
    if PSQLPY_JSONB is None:
        pytest.skip("psqlpy.JSONB not available")

    wrapped = PSQLPY_JSONB([])
    assert matches_param_type("jsonb", wrapped) is True
    assert matches_param_type("json", wrapped) is True
    assert is_registered_json_wrapper(wrapped) is True


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("proxy_first", [False, True])
async def test_execute_many_validates_and_coerces_declared_json_parameters(is_async: bool, proxy_first: bool) -> None:
    """driver.execute_many forwards declared_parameters and coerces dict and MappingProxyType rows."""
    from types import MappingProxyType

    from sqlspec.adapters.aiosqlite import AiosqliteConfig
    from sqlspec.adapters.sqlite import SqliteConfig
    from sqlspec.core import SQL
    from sqlspec.exceptions import SQLSpecError
    from sqlspec.utils.serializers import to_json

    coerced_calls: list[tuple[Any, str]] = []

    def _coercer(value: Any, type_name: str) -> str:
        coerced_calls.append((value, type_name))
        return to_json(value)

    sql_obj = SQL(
        "INSERT INTO items (payload) VALUES (:arg)", declared_parameters=(ParameterDeclaration("arg", "jsonb"),)
    )
    row_dict: dict[str, Any] = {"arg": [1, 2]}
    row_proxy = MappingProxyType({"arg": {"k": "v"}})
    rows: list[Any] = [row_proxy, row_dict] if proxy_first else [row_dict, row_proxy]
    expected_rows = ['{"k":"v"}', "[1,2]"] if proxy_first else ["[1,2]", '{"k":"v"}']

    if is_async:
        base_config = AiosqliteConfig().statement_config
        statement_config = base_config.replace(
            parameter_config=base_config.parameter_config.replace(declared_json_coercer=_coercer)
        )
        async_config = AiosqliteConfig(connection_config={"database": ":memory:"}, statement_config=statement_config)
        try:
            async with async_config.provide_session() as async_driver:
                await async_driver.execute("CREATE TABLE items (payload TEXT)")
                await async_driver.execute_many(sql_obj, rows)
                stored = await async_driver.select("SELECT payload FROM items ORDER BY rowid")
                assert [row["payload"] for row in stored] == expected_rows
                with pytest.raises(SQLSpecError, match="expected type 'jsonb'"):
                    await async_driver.execute_many(sql_obj, [{"arg": object()}])
                with pytest.raises(SQLSpecError, match="Missing required parameter 'arg'"):
                    await async_driver.execute_many(sql_obj, [{}])
        finally:
            await async_config.close_pool()
    else:
        base_config = SqliteConfig().statement_config
        statement_config = base_config.replace(
            parameter_config=base_config.parameter_config.replace(declared_json_coercer=_coercer)
        )
        sync_config = SqliteConfig(connection_config={"database": ":memory:"}, statement_config=statement_config)
        try:
            with sync_config.provide_session() as sync_driver:
                sync_driver.execute("CREATE TABLE items (payload TEXT)")
                sync_driver.execute_many(sql_obj, rows)
                stored = sync_driver.select("SELECT payload FROM items ORDER BY rowid")
                assert [row["payload"] for row in stored] == expected_rows
                with pytest.raises(SQLSpecError, match="expected type 'jsonb'"):
                    sync_driver.execute_many(sql_obj, [{"arg": object()}])
                with pytest.raises(SQLSpecError, match="Missing required parameter 'arg'"):
                    sync_driver.execute_many(sql_obj, [{}])
        finally:
            sync_config.close_pool()

    assert row_dict["arg"] == [1, 2]
    assert len(coerced_calls) == 2


@pytest.mark.parametrize(
    ("type_str", "expected_norm", "expected_json"),
    [
        ("int", "int", None),
        ("INT", "int", None),
        ("  list[ int ] ", "list[int]", None),
        ("json", "json", "json"),
        ("  JSONB  ", "jsonb", "jsonb"),
    ],
)
def test_declaration_precomputes_normalized_and_json_type(
    type_str: str, expected_norm: str, expected_json: str | None
) -> None:
    decl = ParameterDeclaration("p", type_str)
    assert decl._normalized_type == expected_norm  # pyright: ignore[reportPrivateUsage]
    assert decl._json_type == expected_json  # pyright: ignore[reportPrivateUsage]
    assert decl.type_str == type_str


@pytest.mark.parametrize("value", [{}, [], (), "text", 1, 1.5, True, False])
def test_is_registered_json_wrapper_rejects_plain_builtins(value: object) -> None:
    assert is_registered_json_wrapper(value) is False
