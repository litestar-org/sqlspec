"""Execute-time validation of declared parameters (Ch5, sqlspec-smgc.5).

The single shared hook in ``prepare_statement`` validates declared params on the
original user params before style conversion, for every adapter and every
execution method. Declared => validated (present + typed); undeclared => untouched.
"""

from typing import Any
from uuid import uuid4

import pytest

from sqlspec.core import ParameterDeclaration, StatementConfig
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.core.statement import SQL
from sqlspec.driver import SyncDriverAdapterBase
from sqlspec.driver._common import _check_declared_parameters
from sqlspec.exceptions import SQLSpecError
from tests.conftest import requires_interpreted

# pyright: reportPrivateUsage=false

pytestmark = requires_interpreted


class _MockDriver(SyncDriverAdapterBase):
    def __init__(self) -> None:
        self.statement_config = StatementConfig()

    @property
    def connection(self) -> "Any":
        return None

    @property
    def data_dictionary(self) -> "Any":
        raise NotImplementedError

    def dispatch_execute(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError

    def dispatch_execute_many(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError

    def with_cursor(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError

    def handle_database_exceptions(self, *args: "Any", **kwargs: "Any") -> "Any":
        raise NotImplementedError

    def begin(self) -> None:
        raise NotImplementedError

    def rollback(self) -> None:
        raise NotImplementedError

    def commit(self) -> None:
        raise NotImplementedError


@pytest.fixture
def driver() -> _MockDriver:
    return _MockDriver()


def _declared(*decls: ParameterDeclaration) -> "tuple[ParameterDeclaration, ...]":
    return decls


def test_required_missing_raises(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "int")))
    with pytest.raises(SQLSpecError, match="a"):
        driver.prepare_statement(sql, ())


def test_optional_missing_is_bound_as_none(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "int", required=False)))
    prepared = driver.prepare_statement(sql, ())
    assert prepared.named_parameters == {"a": None}


def test_optional_missing_preserves_supplied_params(driver: _MockDriver) -> None:
    sql = SQL(
        "select :a, :b",
        declared_parameters=_declared(
            ParameterDeclaration("a", "int", required=False), ParameterDeclaration("b", "str")
        ),
    )
    prepared = driver.prepare_statement(sql, ({"b": "kept"},))
    assert prepared.named_parameters == {"b": "kept", "a": None}


def test_execute_many_optional_missing_is_bound_as_none_for_each_row(driver: _MockDriver) -> None:
    sql = SQL(
        "select :a, :b",
        [{"b": "first"}, {"a": 2, "b": "second"}],
        is_many=True,
        declared_parameters=_declared(
            ParameterDeclaration("a", "int", required=False), ParameterDeclaration("b", "str")
        ),
        statement_config=StatementConfig(),
    )
    prepared = driver.prepare_statement(sql, ())
    assert prepared.positional_parameters == [{"b": "first", "a": None}, {"a": 2, "b": "second"}]


def test_required_present_passes(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "int")))
    prepared = driver.prepare_statement(sql, ({"a": 1},))
    assert prepared.named_parameters == {"a": 1}


def test_type_mismatch_raises(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "int")))
    with pytest.raises(SQLSpecError, match="a"):
        driver.prepare_statement(sql, ({"a": "not-an-int"},))


def test_type_match_passes(driver: _MockDriver) -> None:
    sql = SQL(
        "select :a, :b",
        declared_parameters=_declared(ParameterDeclaration("a", "int"), ParameterDeclaration("b", "str")),
    )
    prepared = driver.prepare_statement(sql, ({"a": 1, "b": "x"},))
    assert prepared.named_parameters == {"a": 1, "b": "x"}


def test_uuid_type_match_passes(driver: _MockDriver) -> None:
    value = uuid4()
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "uuid")))
    prepared = driver.prepare_statement(sql, ({"a": value},))
    assert prepared.named_parameters == {"a": value}


def test_uuid_type_mismatch_raises(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "uuid")))
    with pytest.raises(SQLSpecError, match="a"):
        driver.prepare_statement(sql, ({"a": "not-a-uuid"},))


def test_dict_type_match_passes(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "dict")))
    prepared = driver.prepare_statement(sql, ({"a": {"ok": True}},))
    assert prepared.named_parameters == {"a": {"ok": True}}


def test_json_type_accepts_json_container_and_scalar_values(driver: _MockDriver) -> None:
    for value in ({"ok": True}, ["ok"], "ok", 1, 1.5, True):
        sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "json")))
        prepared = driver.prepare_statement(sql, ({"a": value},))
        assert prepared.named_parameters == {"a": value}


def test_json_type_mismatch_raises(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "json")))
    with pytest.raises(SQLSpecError, match="a"):
        driver.prepare_statement(sql, ({"a": object()},))


def test_none_value_allowed_when_present(driver: _MockDriver) -> None:
    """None means SQL NULL; the key is present so the param is supplied; type check skipped."""
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "int")))
    prepared = driver.prepare_statement(sql, ({"a": None},))
    assert prepared.named_parameters == {"a": None}


def test_unresolved_type_is_skipped(driver: _MockDriver) -> None:
    """A type string not in the registry is documentation-only; no isinstance check."""
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "Money")))
    prepared = driver.prepare_statement(sql, ({"a": object()},))
    assert "a" in prepared.named_parameters


def test_extra_params_tolerated(driver: _MockDriver) -> None:
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "int")))
    prepared = driver.prepare_statement(sql, ({"a": 1, "unexpected": 99},))
    assert prepared.named_parameters["a"] == 1


def test_filter_injected_params_do_not_trip_validation(driver: _MockDriver) -> None:
    """LimitOffsetFilter adds limit/offset after validation; they are never declared."""
    sql = SQL("select :a", declared_parameters=_declared(ParameterDeclaration("a", "int")))
    prepared = driver.prepare_statement(sql, ({"a": 1}, LimitOffsetFilter(limit=10, offset=0)))
    assert prepared.named_parameters["a"] == 1


def test_undeclared_query_is_untouched(driver: _MockDriver) -> None:
    """No declarations => no validation, even with empty params."""
    sql = SQL("select :a")
    prepared = driver.prepare_statement(sql, ())
    assert prepared.declared_parameters == ()


def test_positional_binding_skips_name_checks(driver: _MockDriver) -> None:
    """Positional binding can't be name-matched; arity was checked at load (Ch4)."""
    sql = SQL(
        "select ?",
        1,
        declared_parameters=_declared(ParameterDeclaration("a", "int")),
        statement_config=StatementConfig(),
    )
    prepared = driver.prepare_statement(sql, ())
    assert prepared.positional_parameters == [1]


def test_execute_many_validates_first_row(driver: _MockDriver) -> None:
    bad = SQL(
        "select :a",
        [{"b": 2}, {"a": 1}],
        is_many=True,
        declared_parameters=_declared(ParameterDeclaration("a", "int")),
        statement_config=StatementConfig(),
    )
    with pytest.raises(SQLSpecError, match="a"):
        driver.prepare_statement(bad, ())


def test_execute_many_first_row_valid_passes(driver: _MockDriver) -> None:
    good = SQL(
        "select :a",
        [{"a": 1}, {"a": 2}],
        is_many=True,
        declared_parameters=_declared(ParameterDeclaration("a", "int")),
        statement_config=StatementConfig(),
    )
    prepared = driver.prepare_statement(good, ())
    assert prepared.is_many


def test_execute_many_validates_subsequent_rows_and_preserves_caller_dicts(driver: _MockDriver) -> None:
    row_one: dict[str, Any] = {"a": 1}
    row_two: dict[str, Any] = {}
    bad = SQL(
        "select :a",
        [row_one, row_two],
        is_many=True,
        declared_parameters=_declared(ParameterDeclaration("a", "int")),
        statement_config=StatementConfig(),
    )
    with pytest.raises(SQLSpecError, match="a"):
        driver.prepare_statement(bad, ())
    assert row_two == {}


def test_prepare_from_sql_does_not_mutate_caller_statement(driver: _MockDriver) -> None:
    original = SQL("SELECT * FROM users", statement_config=StatementConfig())
    prepared = driver.prepare_statement(original, (LimitOffsetFilter(limit=10, offset=5),))
    assert prepared is not original
    assert "LIMIT" not in original.raw_sql.upper()


@pytest.mark.parametrize(
    ("is_many", "params"),
    [
        (False, {"a": 1, "b": "present"}),
        (False, {"a": None, "b": "present"}),
        (True, [{"a": 1, "b": "first"}, {"a": 2, "b": "second"}]),
        (True, [{"a": None, "b": "first"}, {"a": 3, "b": "second"}]),
    ],
    ids=["single-present", "single-explicit-none", "many-all-present", "many-explicit-none"],
)
def test_declared_validation_preserves_identity_when_optional_present(is_many: bool, params: Any) -> None:
    declarations = _declared(ParameterDeclaration("a", "int", required=False), ParameterDeclaration("b", "str"))
    sql = SQL("select :a, :b", params, is_many=is_many, declared_parameters=declarations)
    if is_many:
        original_rows = sql._positional_parameters
        original_row_refs = list(original_rows)
        _check_declared_parameters(sql)
        assert sql._positional_parameters is original_rows
        for actual, expected in zip(sql._positional_parameters, original_row_refs, strict=True):
            assert actual is expected
    else:
        original_named = sql._named_parameters
        _check_declared_parameters(sql)
        assert sql._named_parameters is original_named


@pytest.mark.parametrize(
    ("rows", "copied_indices"),
    [
        ([{"b": "first"}, {"a": 2, "b": "second"}], {0}),
        ([{"a": 1, "b": "first"}, {"b": "second"}], {1}),
        ([{"a": 1, "b": "first"}, {"b": "second"}, {"a": 3, "b": "third"}], {1}),
        ([{"b": "first"}, {"b": "second"}], {0, 1}),
    ],
    ids=["missing-first", "missing-second", "missing-middle", "missing-all"],
)
def test_declared_validation_copies_only_rows_missing_optional_default(
    driver: _MockDriver, rows: list[dict[str, Any]], copied_indices: set[int]
) -> None:
    declarations = _declared(ParameterDeclaration("a", "int", required=False), ParameterDeclaration("b", "str"))
    snapshots = [dict(row) for row in rows]
    sql = SQL("select :a, :b", rows, is_many=True, declared_parameters=declarations, statement_config=StatementConfig())
    prepared = driver.prepare_statement(sql, ())
    prepared_rows = prepared.positional_parameters
    for idx, (orig, snapshot, out) in enumerate(zip(rows, snapshots, prepared_rows, strict=True)):
        assert orig == snapshot
        if idx in copied_indices:
            assert out is not orig
            assert out == {**snapshot, "a": None}
        else:
            assert out is orig


def test_single_row_missing_optional_copies_without_mutating_caller_dict(driver: _MockDriver) -> None:
    declarations = _declared(ParameterDeclaration("a", "int", required=False), ParameterDeclaration("b", "str"))
    caller_dict = {"b": "kept"}
    sql = SQL("select :a, :b", declared_parameters=declarations)
    prepared = driver.prepare_statement(sql, (caller_dict,))
    assert caller_dict == {"b": "kept"}
    assert prepared.named_parameters == {"b": "kept", "a": None}
    assert prepared.named_parameters is not caller_dict


@pytest.mark.parametrize(
    ("is_many", "params", "expected_match"),
    [
        (False, {}, "Missing required parameter 'b'"),
        (False, {"b": 123}, "Parameter 'b' expected type 'str' but got int"),
        (True, [{"a": 1, "b": "ok"}, {}], "Missing required parameter 'b'"),
        (True, [{"b": "ok"}, {"b": 42}], "Parameter 'b' expected type 'str' but got int"),
    ],
    ids=[
        "single-missing-after-optional",
        "single-type-mismatch-after-optional",
        "many-missing-after-optional",
        "many-type-mismatch-after-optional",
    ],
)
def test_declared_validation_errors_after_optional_default_preserve_caller_dicts(
    driver: _MockDriver, is_many: bool, params: Any, expected_match: str
) -> None:
    declarations = _declared(ParameterDeclaration("a", "int", required=False), ParameterDeclaration("b", "str"))
    if is_many:
        snapshots = [dict(row) for row in params]
        sql = SQL(
            "select :a, :b", params, is_many=True, declared_parameters=declarations, statement_config=StatementConfig()
        )
        with pytest.raises(SQLSpecError, match=expected_match):
            driver.prepare_statement(sql, ())
        for row, snapshot in zip(params, snapshots, strict=True):
            assert row == snapshot
    else:
        snapshot = dict(params)
        sql = SQL("select :a, :b", declared_parameters=declarations)
        with pytest.raises(SQLSpecError, match=expected_match):
            driver.prepare_statement(sql, (params,))
        assert params == snapshot
