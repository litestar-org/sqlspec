"""Tests for sqlspec.utils.type_guards module.

Tests all protocol type guards, validation functions, edge cases, and performance.
Uses function-based pytest approach as per AGENTS.md requirements.
"""

import logging
import subprocess
import sys
import typing
import warnings
from collections import UserDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import SimpleNamespace
from typing import TYPE_CHECKING, Annotated, Any, Generic, TypeVar, Union, cast
from unittest.mock import MagicMock, Mock
from uuid import UUID

import msgspec
import pytest
from sqlglot import exp
from typing_extensions import TypedDict

from sqlspec.core import SQL
from sqlspec.typing import ATTRS_INSTALLED, PYARROW_INSTALLED, PYDANTIC_INSTALLED, SupportedSchemaModel
from sqlspec.utils.config_tools import parse_mysql_dsn
from sqlspec.utils.correlation import CorrelationContext, get_correlation_adapter
from sqlspec.utils.deprecation import deprecated
from sqlspec.utils.schema import _TUPLE_HYDRATE_FALLBACK, to_schema, try_hydrate_tuple_row, try_hydrate_tuple_rows
from sqlspec.utils.serializers import (
    get_collection_serializer,
    get_serializer_metrics,
    reset_serializer_cache,
    schema_dump,
    serialize_collection,
)
from sqlspec.utils.serializers._json import StandardLibSerializer
from sqlspec.utils.text import normalize_identifier
from sqlspec.utils.type_guards import (
    _reset_msgspec_rename_caches,
    dataclass_to_dict,
    get_value_attribute,
    has_expression_and_parameters,
    has_expression_and_sql,
    is_async_readable,
    is_attrs_instance,
    is_attrs_schema,
    is_dataclass,
    is_dataclass_instance,
    is_dict,
    is_dict_row,
    is_expression,
    is_iterable_parameters,
    is_msgspec_struct,
    is_pydantic_model,
    is_readable,
    is_typed_dict,
    resolve_row_format,
)
from sqlspec.utils.uuids import uuid_from_string
from tests.conftest import is_compiled

_UNSET = object()


@pytest.mark.parametrize("default", ["dict", "tuple", "record"])
@pytest.mark.parametrize("rows", [None, [], [(1,)]], ids=["none", "empty", "tuple"])
def test_resolve_row_format_preserves_default(rows: Any, default: Any) -> None:
    assert resolve_row_format(rows, default=default) == default


@pytest.mark.parametrize("default", ["dict", "tuple", "record"])
@pytest.mark.parametrize("row, expected", [({"x": 1}, "dict"), (UserDict({"x": 1}), "record")])
def test_resolve_row_format_detects_mappings(row: Any, expected: str, default: Any) -> None:
    assert resolve_row_format([row], default=default) == expected


def test_resolve_row_format_preserves_tuple_subclass_detection() -> None:
    class TupleRecord(tuple[int, ...]):
        __slots__ = ()

        def keys(self) -> tuple[str, ...]:
            return ("x",)

    assert resolve_row_format([TupleRecord((1,))], default="dict") == "record"


@dataclass
class SampleDataclass:
    """Sample dataclass for testing."""

    name: str
    age: int
    optional_field: "str | None" = None


class SampleTypedDict(TypedDict):
    """Sample TypedDict for testing."""

    name: str
    age: int
    optional_field: "str | None"


@dataclass
class _SerializerRecord:
    identifier: int
    name: str


class MockSQLGlotExpression:
    """Mock SQLGlot expression for testing type guard functions.

    This mock allows us to test cases where attributes don't exist,
    which is needed to test the AttributeError handling in type guards.
    """

    def __init__(
        self, this: Any = _UNSET, expressions: Any = _UNSET, parent: Any = _UNSET, args: "dict[str, Any] | None" = None
    ) -> None:
        if this is not _UNSET:
            self.this = this
        if expressions is not _UNSET:
            self.expressions = expressions
        if parent is not _UNSET:
            self.parent = parent
        self.args = args or {}
        if args:
            for key, value in args.items():
                if key not in {"this", "expressions", "parent"}:
                    setattr(self, key, value)


class MockValueWrapper:
    """Mock wrapper with value attribute."""

    def __init__(self, value: Any) -> None:
        self.value = value


class SyncReadable:
    def read(self) -> str:
        return "sync"


class AsyncReadable:
    async def read(self) -> str:
        return "async"


@pytest.mark.parametrize(
    ("target", "guard", "expected"),
    [
        pytest.param(SyncReadable(), is_readable, True, id="sync_readable_with_is_readable"),
        pytest.param(SyncReadable(), is_async_readable, False, id="sync_readable_with_is_async_readable"),
        pytest.param(AsyncReadable(), is_async_readable, True, id="async_readable_with_is_async_readable"),
    ],
)
def test_readable_guards(target: Any, guard: Any, expected: bool) -> None:
    """Validate readable and async readable protocol guards."""
    assert guard(target) is expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(SampleDataclass(name="test", age=25), True, id="instance"),
        pytest.param(SampleDataclass, False, id="class"),
        pytest.param("not a dataclass", False, id="string"),
        pytest.param(42, False, id="integer"),
        pytest.param({}, False, id="dict"),
    ],
)
def test_is_dataclass_instance(value: Any, expected: bool) -> None:
    """Validate is_dataclass_instance returns True for dataclass instances only."""
    assert is_dataclass_instance(value) is expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(SampleDataclass, True, id="class"),
        pytest.param(SampleDataclass(name="test", age=25), True, id="instance"),
        pytest.param("not a dataclass", False, id="string"),
        pytest.param(42, False, id="integer"),
        pytest.param({}, False, id="dict"),
    ],
)
def test_is_dataclass(value: Any, expected: bool) -> None:
    """Validate is_dataclass returns True for dataclass classes and instances."""
    assert is_dataclass(value) is expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param({}, True, id="empty_dict"),
        pytest.param({"key": "value"}, True, id="populated_dict"),
        pytest.param("not a dict", False, id="string"),
        pytest.param([], False, id="list"),
        pytest.param(42, False, id="integer"),
    ],
)
def test_is_dict(value: Any, expected: bool) -> None:
    """Validate is_dict returns True for dictionaries only."""
    assert is_dict(value) is expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param({}, True, id="empty_dict"),
        pytest.param({"col1": "value1", "col2": "value2"}, True, id="populated_dict"),
        pytest.param("not a dict", False, id="string"),
        pytest.param([], False, id="list"),
        pytest.param(42, False, id="integer"),
    ],
)
def test_is_dict_row(value: Any, expected: bool) -> None:
    """Validate is_dict_row returns True for dictionaries representing row data."""
    assert is_dict_row(value) is expected


@pytest.mark.parametrize(
    ("guard", "args"),
    [
        pytest.param(is_pydantic_model, ("not a model",), id="model_string"),
        pytest.param(is_pydantic_model, ({},), id="model_dict"),
    ],
)
def test_pydantic_model_fallback_guards(guard: Any, args: tuple[Any, ...]) -> None:
    """Validate pydantic guard behavior when handling non-pydantic inputs."""
    assert guard(*args) is False


@pytest.mark.parametrize(
    ("guard", "args"),
    [
        pytest.param(is_msgspec_struct, ("not a struct",), id="struct_string"),
        pytest.param(is_msgspec_struct, ({},), id="struct_dict"),
    ],
)
def test_msgspec_struct_fallback_guards(guard: Any, args: tuple[Any, ...]) -> None:
    """Validate msgspec guard behavior when handling non-struct inputs."""
    assert guard(*args) is False


@pytest.mark.parametrize(
    ("guard", "args"),
    [
        pytest.param(is_attrs_instance, ("not attrs",), id="instance_string"),
        pytest.param(is_attrs_instance, ({},), id="instance_dict"),
        pytest.param(is_attrs_schema, ("not attrs",), id="schema_string"),
        pytest.param(is_attrs_schema, (dict,), id="schema_dict_type"),
    ],
)
def test_attrs_fallback_guards(guard: Any, args: tuple[Any, ...]) -> None:
    """Validate attrs guard behavior when handling non-attrs inputs."""
    assert guard(*args) is False


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param([1, 2, 3], True, id="populated_list"),
        pytest.param([], True, id="empty_list"),
        pytest.param((1, 2, 3), True, id="populated_tuple"),
        pytest.param((), True, id="empty_tuple"),
        pytest.param("string", False, id="populated_string"),
        pytest.param("", False, id="empty_string"),
        pytest.param(b"bytes", False, id="populated_bytes"),
        pytest.param(b"", False, id="empty_bytes"),
        pytest.param({"key": "value"}, False, id="populated_dict"),
        pytest.param({}, False, id="empty_dict"),
        pytest.param(42, False, id="integer"),
        pytest.param(None, False, id="none"),
    ],
)
def test_is_iterable_parameters(value: Any, expected: bool) -> None:
    """Validate is_iterable_parameters returns True for lists and tuples only."""
    assert is_iterable_parameters(value) is expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(exp.var("x"), True, id="sqlglot_expression"),
        pytest.param(cast("exp.Expr", MockSQLGlotExpression()), False, id="mock_expression"),
        pytest.param("not an expression", False, id="string"),
        pytest.param(42, False, id="integer"),
        pytest.param({}, False, id="dict"),
    ],
)
def test_is_expression(value: Any, expected: bool) -> None:
    """Validate is_expression returns True for SQLGlot expressions only."""
    assert is_expression(value) is expected


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        pytest.param(MockValueWrapper("test_value"), "test_value", id="with_value"),
        pytest.param("no_value_attribute", "no_value_attribute", id="without_value"),
    ],
)
def test_get_value_attribute(target: Any, expected: Any) -> None:
    """Validate get_value_attribute returns wrapped value or original object."""
    assert get_value_attribute(target) == expected


def test_dataclass_to_dict_basic() -> None:
    """Test dataclass_to_dict converts dataclass to dictionary."""
    instance = SampleDataclass(name="test", age=25)
    result = dataclass_to_dict(instance)
    expected = {"name": "test", "age": 25, "optional_field": None}
    assert result == expected


def test_dataclass_to_dict_exclude_none() -> None:
    """Test dataclass_to_dict excludes None values when requested."""
    instance = SampleDataclass(name="test", age=25, optional_field=None)
    result = dataclass_to_dict(instance, exclude_none=True)
    expected = {"name": "test", "age": 25}
    assert result == expected


def test_dataclass_to_dict_nested() -> None:
    """Test dataclass_to_dict handles nested dataclasses."""

    @dataclass
    class NestedDataclass:
        inner: SampleDataclass

    inner = SampleDataclass(name="inner", age=30)
    outer = NestedDataclass(inner=inner)
    result = dataclass_to_dict(outer, convert_nested=True)
    expected = {"inner": {"name": "inner", "age": 30, "optional_field": None}}
    assert result == expected


def test_dataclass_to_dict_nested_disabled() -> None:
    """Test dataclass_to_dict doesn't convert nested when disabled."""

    @dataclass
    class NestedDataclass:
        inner: SampleDataclass

    inner = SampleDataclass(name="inner", age=30)
    outer = NestedDataclass(inner=inner)
    result = dataclass_to_dict(outer, convert_nested=False)
    assert result["inner"] is inner


def test_schema_dump_with_dict() -> None:
    """Test schema_dump returns dict as-is."""
    data = {"name": "test", "age": 25}
    result = schema_dump(data)
    assert result is data


def test_schema_dump_with_primitives() -> None:
    """Test schema_dump returns primitive payload unchanged."""
    payload = "primary"
    result = schema_dump(payload)
    assert result == payload


def test_schema_dump_with_dataclass() -> None:
    """Test schema_dump converts dataclass to dict."""
    instance = SampleDataclass(name="test", age=25)
    result = schema_dump(instance)
    expected = {"name": "test", "age": 25, "optional_field": None}
    assert result == expected


def test_schema_dump_exclude_unset() -> None:
    """Test schema_dump excludes unset/empty values when requested."""
    instance = SampleDataclass(name="test", age=25, optional_field=None)
    result = schema_dump(instance, exclude_unset=True)
    expected = {"name": "test", "age": 25, "optional_field": None}
    assert result == expected


def test_schema_dump_with_dict_attribute() -> None:
    """Test schema_dump falls back to __dict__ for objects with dict attribute."""

    class ObjectWithDict:
        def __init__(self) -> None:
            self.name = "test"
            self.age = 25

    obj = ObjectWithDict()
    result = schema_dump(cast("Any", obj))
    expected = {"name": "test", "age": 25}
    assert result == expected


def test_serializer_pipeline_reuses_entry() -> None:
    reset_serializer_cache()
    metrics = get_serializer_metrics()
    assert metrics["size"] == 0
    sample = _SerializerRecord(identifier=1, name="first")
    pipeline = get_collection_serializer(sample)
    metrics = get_serializer_metrics()
    assert metrics["size"] == 1
    same_pipeline = get_collection_serializer(_SerializerRecord(identifier=2, name="second"))
    assert pipeline is same_pipeline


@pytest.mark.skipif(is_compiled(), reason="mypyc direct calls bypass patched metrics globals")
def test_serializer_metrics_track_hits_and_misses(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.utils.serializers import _schema as schema_module

    reset_serializer_cache()
    monkeypatch.setattr(schema_module, "_METRICS_ENABLED", True)
    sample = _SerializerRecord(identifier=1, name="instrumented")
    get_collection_serializer(sample)
    metrics = get_serializer_metrics()
    assert metrics["misses"] == 1
    get_collection_serializer(sample)
    metrics = get_serializer_metrics()
    assert metrics["hits"] == 1


def test_serialize_collection_mixed_models() -> None:
    items = [_SerializerRecord(identifier=1, name="alpha"), {"identifier": 2, "name": "beta"}]
    serialized = serialize_collection(items)
    assert serialized == [{"identifier": 1, "name": "alpha"}, {"identifier": 2, "name": "beta"}]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="PyArrow not installed")
def test_serializer_pipeline_arrow_conversion() -> None:
    sample = _SerializerRecord(identifier=1, name="alpha")
    pipeline = get_collection_serializer(sample)
    table = pipeline.to_arrow([sample, _SerializerRecord(identifier=2, name="beta")])
    assert table.num_rows == 2
    assert table.column(0).to_pylist() == [1, 2]


_TYPE_GUARD_PERF_CASES: tuple[tuple[Callable[[Any], bool], Any, bool], ...] = (
    (cast("Callable[[Any], bool]", is_dict), {}, True),
    (cast("Callable[[Any], bool]", is_dict), [], False),
    (cast("Callable[[Any], bool]", is_dataclass_instance), SampleDataclass("test", 25), True),
    (cast("Callable[[Any], bool]", is_dataclass_instance), {}, False),
)


@pytest.mark.parametrize(
    "guard_func,test_obj,expected",
    _TYPE_GUARD_PERF_CASES,
    ids=["dict_true", "dict_false", "dataclass_true", "dataclass_false"],
)
def test_type_guard_performance(guard_func: Any, test_obj: Any, expected: bool) -> None:
    """Test that type guards perform efficiently and return expected results."""
    for _ in range(100):
        result = guard_func(test_obj)
        assert result == expected


@pytest.mark.parametrize(
    "guard_func",
    [
        pytest.param(is_dict, id="is_dict"),
        pytest.param(is_dataclass, id="is_dataclass"),
        pytest.param(is_expression, id="is_expression"),
        pytest.param(is_iterable_parameters, id="is_iterable_parameters"),
    ],
)
def test_type_guards_with_none(guard_func: Any) -> None:
    """Validate that type guards handle None gracefully by returning False."""
    assert guard_func(None) is False


def test_type_guards_with_empty_containers() -> None:
    """Test type guards work correctly with empty containers."""
    assert is_dict({}) is True
    assert is_iterable_parameters([]) is True
    assert is_iterable_parameters(()) is True


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        pytest.param(SampleTypedDict, True, id="typed_dict_class"),
        pytest.param(
            cast("SampleTypedDict", {"name": "test", "age": 25, "optional_field": "value"}),
            False,
            id="typed_dict_instance",
        ),
        pytest.param(dict, False, id="dict_type"),
        pytest.param(SampleDataclass, False, id="dataclass_type"),
        pytest.param(str, False, id="str_type"),
        pytest.param(42, False, id="integer"),
        pytest.param({}, False, id="empty_dict"),
        pytest.param({"key": "value"}, False, id="dict_instance"),
    ],
)
def test_is_typed_dict(target: Any, expected: bool) -> None:
    """Validate is_typed_dict distinguishes TypedDict classes from instances and other types."""
    assert is_typed_dict(target) is expected


def test_typing_module_supported_schema_model_includes_mapping() -> None:
    """SupportedSchemaModel should include Mapping[str, Any]."""
    args = typing.get_args(SupportedSchemaModel)
    assert any(getattr(arg, "__origin__", None) is Mapping for arg in args)


def test_schema_dump_recursive_msgspec_struct_and_unset_filtering() -> None:
    """schema_dump recursively dumps nested msgspec.Struct fields and filters UNSET."""

    class Child(msgspec.Struct):
        label: str
        note: str | msgspec.UnsetType = msgspec.UNSET

    class Parent(msgspec.Struct):
        name: str
        child: Child
        children: list[Child]
        tag: str | msgspec.UnsetType = msgspec.UNSET

    payload = Parent(name="root", child=Child(label="one"), children=[Child(label="two", note="present")])
    dumped = schema_dump(payload, exclude_unset=True)
    assert dumped == {"name": "root", "child": {"label": "one"}, "children": [{"label": "two", "note": "present"}]}

    encoded = StandardLibSerializer().encode(Child(label="std"))
    assert encoded == '{"label": "std"}'


def test_uuid_from_string_accepts_braced_and_urn_formats() -> None:
    """uuid_from_string accepts stdlib braced and URN UUID strings even when uuid_utils is present."""
    expected = UUID("550e8400-e29b-41d4-a716-446655440000")
    assert uuid_from_string("{550e8400-e29b-41d4-a716-446655440000}") == expected
    assert uuid_from_string("urn:uuid:550e8400-e29b-41d4-a716-446655440000") == expected


def test_parse_mysql_dsn_coerces_semicolon_values_and_preserves_non_ascii_digits() -> None:
    """parse_mysql_dsn coerces booleans/ints in semicolon DSNs and does not crash on non-ASCII superscript digits."""
    semi = parse_mysql_dsn("host=localhost;port=3306;ssl=true;autocommit=false;label=²")
    assert semi == {"host": "localhost", "port": 3306, "ssl": "true", "autocommit": False, "label": "²"}

    url = parse_mysql_dsn("mysql://user:pass@localhost:3306/db?connect_timeout=10&ssl=true&tag=%C2%B2")
    assert url["connect_timeout"] == 10
    assert url["ssl"] == "true"
    assert url["tag"] == "²"


def test_normalize_identifier_strips_bracket_quotes() -> None:
    """normalize_identifier strips T-SQL [...] bracket quotes and unescapes ]]."""
    assert normalize_identifier("[Users]", "tsql") == "Users"
    assert normalize_identifier("[My]]Table]", "mssql") == "My]Table"


def test_correlation_context_token_reset_and_adapter_extra_copy() -> None:
    """CorrelationContext.context resets via token and _CorrelationAdapter does not mutate caller extra dict."""
    CorrelationContext.clear()
    with CorrelationContext.context("outer-id"):
        assert CorrelationContext.get() == "outer-id"
        with CorrelationContext.context("inner-id"):
            assert CorrelationContext.get() == "inner-id"
        assert CorrelationContext.get() == "outer-id"
    assert CorrelationContext.get() is None

    adapter = get_correlation_adapter(logging.getLogger("sqlspec.test"))
    caller_extra: dict[str, Any] = {"request_id": "req-1"}
    with CorrelationContext.context("cid-123"):
        _, kwargs = adapter.process("hello", {"extra": caller_extra})
    assert kwargs["extra"] == {"request_id": "req-1", "correlation_id": "cid-123"}
    assert "correlation_id" not in caller_extra


def test_deprecated_supports_property_and_classmethod() -> None:
    """@deprecated supports @property and @classmethod descriptors without raising TypeError."""
    decorator_prop: Any = deprecated("0.1.0", alternative="new_prop")
    decorator_cls: Any = deprecated("0.1.0", alternative="new_cls_method")

    class LegacyService:
        @property
        def _old_prop(self) -> str:
            return "prop-val"

        @classmethod
        def _old_cls_method(cls) -> str:
            return "cls-val"

        old_prop = decorator_prop(_old_prop)
        old_cls_method = decorator_cls(_old_cls_method)

    svc = LegacyService()
    with pytest.deprecated_call(match="old_prop"):
        assert svc.old_prop == "prop-val"
    with pytest.deprecated_call(match="old_cls_method"):
        assert LegacyService.old_cls_method() == "cls-val"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(exp.column("a"), False, id="column"),
        pytest.param(exp.condition("a = 1"), False, id="condition"),
        pytest.param(exp.select("x"), False, id="select"),
        pytest.param(exp.Literal.number(1), False, id="literal"),
        pytest.param(SQL("SELECT 1"), True, id="sql-object"),
        pytest.param(SimpleNamespace(expression=exp.select("x"), sql="SELECT x"), True, id="sql-carrier"),
        pytest.param(SimpleNamespace(expression=None), False, id="expression-only"),
        pytest.param(object(), False, id="plain-object"),
    ],
)
def test_has_expression_and_sql_rejects_sqlglot_nodes(value: Any, expected: bool) -> None:
    """SQLGlot nodes are not SQL carriers, because their expression attribute is the right operand."""
    assert has_expression_and_sql(value) is expected


def test_has_expression_and_parameters_rejects_sqlglot_nodes() -> None:
    """SQLGlot nodes carry no parameter mapping."""
    assert has_expression_and_parameters(exp.column("a")) is False


_T = TypeVar("_T")


class _DirectMsgspecStruct(msgspec.Struct):
    name: str


class _SubMsgspecStruct(_DirectMsgspecStruct):
    count: int = 0


class _CustomStructMeta(type(msgspec.Struct)):  # type: ignore[misc]
    pass


class _CustomMetaMsgspecStruct(msgspec.Struct, metaclass=_CustomStructMeta):
    label: str


@dataclass
class _SubSampleDataclass(SampleDataclass):
    extra: str = "x"


def test_is_msgspec_struct_and_stubs() -> None:
    """is_msgspec_struct uses direct StructMeta/Struct checks and StructStub exposes metadata."""
    from sqlspec import _typing as private_typing
    from sqlspec.utils import type_guards as tg_module

    class _Item(msgspec.Struct):
        name: str

    assert not hasattr(tg_module, "msgspec_is_struct")
    assert not hasattr(tg_module, "msgspec_is_struct_type")
    assert is_msgspec_struct(msgspec.Struct) is True
    assert is_msgspec_struct(_Item) is True
    assert is_msgspec_struct(_Item(name="a")) is True
    assert is_msgspec_struct(_SubMsgspecStruct) is True
    assert is_msgspec_struct(_SubMsgspecStruct(name="a", count=1)) is True
    assert is_msgspec_struct(_CustomMetaMsgspecStruct) is True
    assert is_msgspec_struct(_CustomMetaMsgspecStruct(label="a")) is True
    assert is_msgspec_struct(list[_Item]) is False
    assert is_msgspec_struct(dict[str, int]) is False
    assert is_msgspec_struct(int) is False

    field_info = private_typing.FieldInfoStub(name="user_id", encode_name="userId", type=int)
    assert field_info.name == "user_id"
    assert field_info.encode_name == "userId"
    assert field_info.required is True
    assert private_typing.FieldInfoStub(name="x", default=1).required is False
    assert private_typing.StructStub.__struct_encode_fields__ == ()
    assert private_typing.StructStub.__struct_defaults__ == ()
    assert private_typing.msgspec_fields_stub(_Item) == ()


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        pytest.param(msgspec.Struct, True, id="base_struct_class"),
        pytest.param(_DirectMsgspecStruct, True, id="direct_subclass"),
        pytest.param(_SubMsgspecStruct, True, id="nested_subclass"),
        pytest.param(_CustomMetaMsgspecStruct, True, id="custom_structmeta_subclass"),
        pytest.param(_DirectMsgspecStruct(name="a"), True, id="direct_instance"),
        pytest.param(_SubMsgspecStruct(name="a", count=2), True, id="nested_instance"),
        pytest.param(_CustomMetaMsgspecStruct(label="a"), True, id="custom_meta_instance"),
        pytest.param(list[_DirectMsgspecStruct], False, id="generic_list_alias"),
        pytest.param(dict[str, int], False, id="generic_dict_alias"),
        pytest.param(SampleDataclass, False, id="dataclass_type"),
        pytest.param(SampleDataclass(name="a", age=1), False, id="dataclass_instance"),
        pytest.param(int, False, id="builtin_int"),
        pytest.param(object, False, id="builtin_object"),
        pytest.param(None, False, id="none"),
        pytest.param("not-a-struct", False, id="string"),
        pytest.param({}, False, id="dict"),
    ],
)
def test_is_msgspec_struct_direct_structmeta(target: Any, expected: bool) -> None:
    """Validate direct StructMeta/Struct detection across classes, instances, and non-structs."""
    assert is_msgspec_struct(target) is expected


@pytest.mark.skipif(is_compiled(), reason="mypyc direct calls bypass patched module globals")
def test_is_msgspec_struct_returns_false_when_msgspec_unloaded(monkeypatch: pytest.MonkeyPatch) -> None:
    """Return False without importing msgspec when msgspec is absent from sys.modules."""
    from sqlspec.utils import type_guards as tg_module

    monkeypatch.setattr(tg_module, "_MSGSPEC_STRUCT_CLS", None)
    monkeypatch.setattr(tg_module, "_MSGSPEC_STRUCT_META", None)
    monkeypatch.delitem(sys.modules, "msgspec", raising=False)
    assert is_msgspec_struct(object()) is False
    assert "msgspec" not in sys.modules


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(SQL("SELECT 1"), True, id="sql_object"),
        pytest.param(SimpleNamespace(expression=None, sql="SELECT 1"), True, id="carrier_with_sql"),
        pytest.param(SimpleNamespace(expression=None, raw_sql="SELECT 1"), True, id="carrier_with_raw_sql"),
        pytest.param(SimpleNamespace(expression=None), False, id="expression_only"),
        pytest.param(object(), False, id="plain_object"),
    ],
)
def test_has_expression_and_sql_without_sqlglot_loaded(
    monkeypatch: pytest.MonkeyPatch, value: Any, expected: bool
) -> None:
    """Skip only exp.Expr rejection when sqlglot.expressions is unloaded and still check carrier attributes."""
    monkeypatch.delitem(sys.modules, "sqlglot.expressions", raising=False)
    assert has_expression_and_sql(value) is expected
    assert "sqlglot.expressions" not in sys.modules


def test_is_expression_without_sqlglot_loaded(monkeypatch: pytest.MonkeyPatch) -> None:
    """Return False without importing sqlglot when sqlglot.expressions is not in sys.modules."""
    monkeypatch.delitem(sys.modules, "sqlglot.expressions", raising=False)
    assert is_expression(object()) is False
    assert "sqlglot.expressions" not in sys.modules


def test_type_guards_defers_sqlglot_import_in_subprocess() -> None:
    """Importing sqlspec.utils.type_guards and calling expression guards must not import sqlglot."""
    script = (
        "import sys; "
        "from types import SimpleNamespace; "
        "from sqlspec.utils.type_guards import has_expression_and_sql, is_expression; "
        "assert 'sqlglot' not in sys.modules; "
        "assert 'sqlglot.expressions' not in sys.modules; "
        "assert is_expression(object()) is False; "
        "assert has_expression_and_sql(SimpleNamespace(expression=None, sql='SELECT 1')) is True; "
        "assert has_expression_and_sql(SimpleNamespace(expression=None, raw_sql='SELECT 1')) is True; "
        "assert has_expression_and_sql(SimpleNamespace(expression=None)) is False; "
        "assert 'sqlglot' not in sys.modules; "
        "assert 'sqlglot.expressions' not in sys.modules"
    )
    result = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not PYDANTIC_INSTALLED, reason="Pydantic not installed")
def test_pydantic_model_guard_emits_zero_pydantic_deprecation_warnings() -> None:
    """Pydantic v2.11+ model checks emit zero Pydantic DeprecationWarnings."""
    import pydantic

    class _SamplePydanticModel(pydantic.BaseModel):
        name: str
        age: int = 0

    class _EmptyPydanticModel(pydantic.BaseModel):
        pass

    targets: list[Any] = [
        _SamplePydanticModel(name="alice"),
        _SamplePydanticModel,
        _EmptyPydanticModel(),
        _EmptyPydanticModel,
        pydantic.BaseModel,
    ]

    with warnings.catch_warnings(record=True) as model_caught:
        warnings.simplefilter("always")
        for target in targets:
            assert is_pydantic_model(target) is True

    assert [item for item in model_caught if issubclass(item.category, DeprecationWarning)] == []


@pytest.mark.skipif(not ATTRS_INSTALLED, reason="attrs not installed")
def test_attrs_guards_direct_attribute_accuracy() -> None:
    """Direct __attrs_attrs__ guards accurately classify classes, generics, instances, and mocks."""
    import attrs

    @attrs.define
    class _AttrsItem:
        name: str
        age: int = 0

    @attrs.define
    class _AttrsEmpty:
        pass

    @attrs.define
    class _AttrsGeneric(Generic[_T]):
        value: _T

    class _FakeAttrs:
        __attrs_attrs__ = "not a tuple"

    class _MockAttrHolder:
        __attrs_attrs__ = Mock()

    instance = _AttrsItem(name="alice")
    empty_instance = _AttrsEmpty()
    generic_instance = _AttrsGeneric(value=1)

    assert is_attrs_instance(instance) is True
    assert is_attrs_instance(empty_instance) is True
    assert is_attrs_instance(generic_instance) is True
    assert is_attrs_instance(_AttrsItem) is False
    assert is_attrs_instance(_AttrsGeneric[int]) is False
    assert is_attrs_instance(_FakeAttrs()) is False
    assert is_attrs_instance(_MockAttrHolder()) is False
    assert is_attrs_instance(MagicMock()) is False
    assert is_attrs_instance(MagicMock(spec=_AttrsItem)) is False
    assert is_attrs_instance(SampleDataclass(name="a", age=1)) is False

    assert is_attrs_schema(_AttrsItem) is True
    assert is_attrs_schema(_AttrsEmpty) is True
    assert is_attrs_schema(_AttrsGeneric) is True
    assert is_attrs_schema(_AttrsGeneric[int]) is True
    assert is_attrs_schema(instance) is False
    assert is_attrs_schema(_FakeAttrs) is False
    assert is_attrs_schema(_MockAttrHolder) is False
    assert is_attrs_schema(MagicMock()) is False
    assert is_attrs_schema(list[int]) is False
    assert is_attrs_schema(SampleDataclass) is False


@pytest.mark.parametrize(
    ("target", "expected_instance", "expected_dataclass"),
    [
        pytest.param(SampleDataclass(name="a", age=1), True, True, id="base_instance"),
        pytest.param(_SubSampleDataclass(name="a", age=1), True, True, id="subclass_instance"),
        pytest.param(SampleDataclass, False, True, id="base_class"),
        pytest.param(_SubSampleDataclass, False, True, id="subclass_type"),
        pytest.param(MagicMock(), False, False, id="magic_mock"),
        pytest.param(MagicMock(spec=SampleDataclass), False, False, id="magic_mock_spec"),
        pytest.param(None, False, False, id="none"),
    ],
)
def test_dataclass_guards_direct_fields_accuracy(
    target: Any, expected_instance: bool, expected_dataclass: bool
) -> None:
    """Direct __dataclass_fields__ guards match dataclass instance and type semantics."""
    assert is_dataclass_instance(target) is expected_instance
    assert is_dataclass(target) is expected_dataclass


def test_msgspec_rename_cache_partial_eviction_above_max_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rename config and pattern caches evict only the oldest half above 1,024 entries."""
    from sqlspec.utils import type_guards as tg_module

    _reset_msgspec_rename_caches()
    try:
        classes = [
            msgspec.defstruct(f"_EvictRenameStruct{i}", [(f"field_{i}_name", str)], rename="camel") for i in range(1025)
        ]
        for cls in classes:
            assert tg_module._MSGSPEC_RENAME_CACHE.get_config(cls) == "camel"

        assert len(tg_module._MSGSPEC_RENAME_CACHE._config_cache) == 513
        assert len(tg_module._MSGSPEC_RENAME_CACHE._pattern_cache) == 513

        def fail_fields(_schema_type: Any) -> Any:
            pytest.fail("_MSGSPEC_RENAME_CACHE must not invoke msgspec.structs.fields")

        monkeypatch.setattr(msgspec.structs, "fields", fail_fields)

        assert classes[-1] in tg_module._MSGSPEC_RENAME_CACHE._config_cache
        assert classes[512] in tg_module._MSGSPEC_RENAME_CACHE._config_cache
        assert classes[0] not in tg_module._MSGSPEC_RENAME_CACHE._config_cache
        assert classes[511] not in tg_module._MSGSPEC_RENAME_CACHE._config_cache

        assert tg_module._MSGSPEC_RENAME_CACHE.get_config(classes[-1]) == "camel"
        assert tg_module._MSGSPEC_RENAME_CACHE.get_config(classes[512]) == "camel"
        assert len(tg_module._MSGSPEC_RENAME_CACHE._config_cache) == 513

        assert tg_module._MSGSPEC_RENAME_CACHE.get_config(classes[0]) == "camel"
        assert classes[0] in tg_module._MSGSPEC_RENAME_CACHE._config_cache
        assert len(tg_module._MSGSPEC_RENAME_CACHE._config_cache) == 514
    finally:
        _reset_msgspec_rename_caches()
        assert len(tg_module._MSGSPEC_RENAME_CACHE._config_cache) == 0
        assert len(tg_module._MSGSPEC_RENAME_CACHE._pattern_cache) == 0


if TYPE_CHECKING:

    class _TypeCheckingOnlyRef:
        pass


class _ForwardRefCamelStruct(msgspec.Struct, rename="camel"):
    item_ref: "_TypeCheckingOnlyRef | None" = None
    display_name: str = "ok"


class _GenericMsgspecBox(msgspec.Struct, Generic[_T]):
    value: _T


class _GenericCamelMsgspecBox(msgspec.Struct, Generic[_T], rename="camel"):
    item_value: _T


class _TaggedStructA(msgspec.Struct, tag="a"):
    x: int


class _TaggedStructB(msgspec.Struct, tag="b"):
    y: str


def test_msgspec_rename_cache_uses_c_struct_fields_without_eval(monkeypatch: pytest.MonkeyPatch) -> None:
    """Rename cache handles TYPE_CHECKING forward refs and GenericAlias without structs.fields."""
    from sqlspec.utils import type_guards as tg_module

    _reset_msgspec_rename_caches()

    def fail_fields(_schema_type: Any) -> Any:
        pytest.fail("type_guards must read __struct_fields__/__struct_encode_fields__ instead of structs.fields")

    monkeypatch.setattr(msgspec.structs, "fields", fail_fields)

    instance = _ForwardRefCamelStruct()
    assert is_msgspec_struct(_ForwardRefCamelStruct) is True
    assert is_msgspec_struct(instance) is True
    assert tg_module._MSGSPEC_RENAME_CACHE.get_config(_ForwardRefCamelStruct) == "camel"

    assert is_msgspec_struct(_GenericMsgspecBox) is True
    assert is_msgspec_struct(_GenericMsgspecBox[int]) is True
    assert is_msgspec_struct(_GenericMsgspecBox(value=1)) is True
    assert tg_module._MSGSPEC_RENAME_CACHE.get_config(_GenericMsgspecBox[int]) is None
    assert tg_module._MSGSPEC_RENAME_CACHE.get_config(_GenericCamelMsgspecBox[int]) == "camel"


def test_msgspec_union_and_annotated_guard_boundaries_and_schema_conversion() -> None:
    """is_msgspec_struct returns False for Unions and Annotated while to_schema converts them cleanly."""
    from sqlspec.utils import type_guards as tg_module

    union_pipe = _TaggedStructA | _TaggedStructB
    union_typing: Any = Union[_TaggedStructA, _TaggedStructB]  # noqa: UP007
    annotated_target = Annotated[_TaggedStructA, msgspec.Meta(title="A")]

    assert is_msgspec_struct(union_pipe) is False
    assert is_msgspec_struct(union_typing) is False
    assert is_msgspec_struct(annotated_target) is False
    assert tg_module._MSGSPEC_RENAME_CACHE.get_config(union_pipe) is None

    assert to_schema({"type": "a", "x": 1}, schema_type=cast("Any", union_pipe)) == _TaggedStructA(x=1)
    assert to_schema({"type": "b", "y": "hi"}, schema_type=cast("Any", union_typing)) == _TaggedStructB(y="hi")
    assert to_schema([{"type": "a", "x": 1}, {"type": "b", "y": "hi"}], schema_type=cast("Any", union_pipe)) == [
        _TaggedStructA(x=1),
        _TaggedStructB(y="hi"),
    ]
    assert to_schema({"type": "a", "x": 3}, schema_type=cast("Any", annotated_target)) == _TaggedStructA(x=3)

    assert try_hydrate_tuple_row(("a", 1), ["type", "x"], union_pipe) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_rows([("a", 1)], ["type", "x"], union_pipe) is None
    assert try_hydrate_tuple_row(("a", 1), ["type", "x"], annotated_target) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_rows([("a", 1)], ["type", "x"], annotated_target) is None


@pytest.mark.parametrize(
    "value",
    [{"a": 1}, [1, 2], (1, 2), "text", 42, 3.5, True, b"raw", None, list[int]],
    ids=["dict", "list", "tuple", "str", "int", "float", "bool", "bytes", "none", "list_alias"],
)
def test_is_msgspec_struct_rejects_non_struct_values(value: Any) -> None:
    """is_msgspec_struct returns False for built-in values and non-struct generic aliases."""
    assert is_msgspec_struct(value) is False


def test_is_msgspec_struct_skips_origin_lookup_on_plain_objects() -> None:
    """is_msgspec_struct does not probe __origin__ on ordinary non-generic instances."""

    class _NoOriginProbe:
        def __getattr__(self, name: str) -> Any:
            if name == "__origin__":
                pytest.fail("is_msgspec_struct must not probe __origin__ on non-generic objects")
            raise AttributeError(name)

    assert is_msgspec_struct(_NoOriginProbe()) is False


def test_dataclass_to_dict_recurses_into_containers() -> None:
    """dataclass_to_dict converts nested dataclasses inside list, tuple, and dict containers."""
    from dataclasses import dataclass

    from sqlspec.utils.type_guards import dataclass_to_dict

    @dataclass
    class _Leaf:
        v: int | None

    @dataclass
    class _Holder:
        items: list[_Leaf]
        pair: tuple[_Leaf, str]
        mapping: dict[str, _Leaf]

    holder = _Holder(items=[_Leaf(1), _Leaf(None)], pair=(_Leaf(2), "x"), mapping={"a": _Leaf(3)})
    assert dataclass_to_dict(holder, exclude_none=True) == {
        "items": [{"v": 1}, {}],
        "pair": ({"v": 2}, "x"),
        "mapping": {"a": {"v": 3}},
    }
    assert dataclass_to_dict(holder, convert_nested=False)["items"] == [_Leaf(1), _Leaf(None)]
