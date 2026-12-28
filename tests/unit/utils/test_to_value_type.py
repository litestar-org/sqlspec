"""Tests for to_value_type() value conversion utility."""

import datetime as dt
import enum
from collections import OrderedDict
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Annotated, Any, Generic, TypedDict, TypeVar
from unittest.mock import patch
from uuid import UUID

import attrs
import msgspec
import pytest
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    RootModel,
    ValidationError,
    computed_field,
    field_validator,
    model_validator,
)

import sqlspec.typing as sqlspec_typing
import sqlspec.utils.schema as schema_utils
import sqlspec.utils.schema._hydration as schema_hydration
import sqlspec.utils.schema._numpy as schema_numpy
from sqlspec.data_dictionary import ForeignKeyMetadata
from sqlspec.utils.schema import (
    _TUPLE_HYDRATE_FALLBACK,
    _default_msgspec_deserializer,
    _reset_schema_caches,
    to_schema,
    to_value_type,
)
from sqlspec.utils.schema._dataclass import DATACLASS_CODEC
from sqlspec.utils.schema._hydration import SCHEMA_CONVERTER_REGISTRY
from sqlspec.utils.schema._msgspec import MSGSPEC_CODEC
from sqlspec.utils.schema._pydantic import PYDANTIC_CODEC


def test_foreign_key_metadata_recognized_via_issubclass() -> None:
    """Real ForeignKeyMetadata resolves to a schema converter."""
    assert SCHEMA_CONVERTER_REGISTRY.get_converter(ForeignKeyMetadata) is not None


def test_foreign_key_metadata_conversion_roundtrip() -> None:
    """Dict with FK column data converts to ForeignKeyMetadata."""
    result = to_value_type(
        {
            "table_name": "orders",
            "column_name": "user_id",
            "referenced_table": "users",
            "referenced_column": "id",
            "constraint_name": "fk_orders_user",
        },
        ForeignKeyMetadata,
    )
    assert isinstance(result, ForeignKeyMetadata)
    assert result.table_name == "orders"
    assert result.column_name == "user_id"
    assert result.referenced_table == "users"
    assert result.referenced_column == "id"
    assert result.constraint_name == "fk_orders_user"


def test_unrelated_class_named_foreign_key_metadata_not_matched() -> None:
    """A same-named third-party class must not use the FK metadata converter."""

    class LocalForeignKeyMetadata:
        __slots__ = ("column_name", "referenced_column", "referenced_table", "table_name")

    assert SCHEMA_CONVERTER_REGISTRY.get_converter(LocalForeignKeyMetadata) is None


def test_foreign_key_metadata_list_conversion() -> None:
    """A list of FK dictionaries converts to FK metadata instances."""
    rows = [
        {"table_name": "orders", "column_name": "user_id", "referenced_table": "users", "referenced_column": "id"},
        {"table_name": "items", "column_name": "order_id", "referenced_table": "orders", "referenced_column": "id"},
    ]
    result = DATACLASS_CODEC.convert_foreign_key_metadata(rows, ForeignKeyMetadata)
    assert isinstance(result, list)
    assert len(result) == 2
    assert all(isinstance(item, ForeignKeyMetadata) for item in result)
    assert result[0].table_name == "orders"
    assert result[1].table_name == "items"
    via_to_schema = to_schema(rows, schema_type=ForeignKeyMetadata)
    assert via_to_schema == result


@pytest.mark.parametrize(
    ("value", "target_type"),
    [
        pytest.param(42, int, id="int"),
        pytest.param(3.14, float, id="float"),
        pytest.param("hello", str, id="str"),
        pytest.param(True, bool, id="bool"),
        pytest.param(dt.datetime(2024, 1, 15, 12, 30, 45), dt.datetime, id="datetime"),
        pytest.param(dt.date(2024, 1, 15), dt.date, id="date"),
        pytest.param(dt.time(12, 30, 45), dt.time, id="time"),
        pytest.param(Decimal("123.45"), Decimal, id="decimal"),
        pytest.param(UUID("550e8400-e29b-41d4-a716-446655440000"), UUID, id="uuid"),
        pytest.param(Path("/tmp/test.txt"), Path, id="path"),
        pytest.param({"key": "value"}, dict, id="dict"),
        pytest.param({}, dict, id="empty_dict"),
        pytest.param([1, 2, 3], list, id="list"),
        pytest.param([], list, id="empty_list"),
    ],
)
def test_identity_conversions(value: Any, target_type: type[object]) -> None:
    """Exact type match returns the same object instance."""
    result = to_value_type(value, target_type)
    assert result is value


@pytest.mark.parametrize(
    ("val", "expected"), [pytest.param(True, 1, id="true_to_1"), pytest.param(False, 0, id="false_to_0")]
)
def test_subclass_bug_fixes_bool_to_int(val: bool, expected: int) -> None:
    """Boolean values should convert to actual int instances, not return bool."""
    result = to_value_type(val, int)
    assert result == expected
    assert type(result) is int
    assert result is not val


@pytest.mark.parametrize(
    ("target_type", "expected_type", "expected_value"),
    [
        pytest.param(dt.date, dt.date, dt.date(2024, 1, 15), id="datetime_to_date"),
        pytest.param(dt.time, dt.time, dt.time(12, 30, 45), id="datetime_to_time"),
    ],
)
def test_subclass_bug_fixes_datetime_subtypes(
    target_type: type[dt.date] | type[dt.time],
    expected_type: type[dt.date] | type[dt.time],
    expected_value: dt.date | dt.time,
) -> None:
    """Datetime instances should convert to strict date or time instances."""
    sample_dt = dt.datetime(2024, 1, 15, 12, 30, 45)
    result = to_value_type(sample_dt, target_type)
    assert result == expected_value
    assert type(result) is expected_type
    if target_type is dt.date:
        assert not isinstance(result, dt.datetime)


def test_convert_numpy_recursive_preserves_tuple_shape() -> None:
    """Numpy recursive conversion should keep tuple containers intact."""
    if not schema_utils.NUMPY_INSTALLED:
        pytest.skip("numpy is not installed")
    import numpy as np

    payload = {"items": (np.array([1, 2]), {"values": np.array([3, 4])})}
    converted = schema_utils._convert_numpy_recursive(payload)
    assert converted == {"items": ([1, 2], {"values": [3, 4]})}


def test_msgspec_conversion_does_not_walk_numpy_for_plain_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    """Plain msgspec conversion should not recurse through numpy helpers."""
    if not schema_utils.NUMPY_INSTALLED:
        pytest.skip("numpy is not installed")

    class User(msgspec.Struct):
        id: int
        name: str

    def fail_walk(_obj: object) -> object:
        msg = "numpy walk should not run for plain msgspec payloads"
        raise AssertionError(msg)

    monkeypatch.setattr(schema_numpy, "_convert_numpy_recursive", fail_walk)
    result = MSGSPEC_CODEC.convert([{"id": 1, "name": "Alice"}], User)
    assert result == [User(id=1, name="Alice")]


@pytest.mark.skipif(not schema_utils.NUMPY_INSTALLED, reason="numpy is not installed")
def test_msgspec_conversion_falls_back_to_numpy_walk_for_ndarray_payload() -> None:
    """Ndarray payloads should still convert through the numpy fallback path."""
    import numpy as np

    class Measurement(msgspec.Struct):
        values: list[float]

    result = MSGSPEC_CODEC.convert([{"values": np.array([1.0, 2.0])}], Measurement)
    assert result == [Measurement(values=[1.0, 2.0])]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(3.7, 3, id="float_positive_round_down"),
        pytest.param(3.2, 3, id="float_positive_fraction"),
        pytest.param(-3.7, -3, id="float_negative"),
        pytest.param("42", 42, id="str_positive"),
        pytest.param("-123", -123, id="str_negative"),
        pytest.param("42.0", 42, id="str_integral_float_positive"),
        pytest.param("-3.0", -3, id="str_integral_float_negative"),
        pytest.param("9007199254740993", 9007199254740993, id="str_large_64bit_int"),
        pytest.param(Decimal("42.7"), 42, id="decimal"),
    ],
)
def test_int_conversions(value: Any, expected: int) -> None:
    """Values convert to integer with exact precision for integral strings."""
    assert to_value_type(value, int) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(42, 42.0, id="int"),
        pytest.param("3.14", 3.14, id="str_positive"),
        pytest.param("-2.5", -2.5, id="str_negative"),
        pytest.param(Decimal("3.14159"), 3.14159, id="decimal"),
        pytest.param(True, 1.0, id="bool_true"),
        pytest.param(False, 0.0, id="bool_false"),
    ],
)
def test_float_conversions(value: Any, expected: float) -> None:
    """Values convert to float with matching numeric precision."""
    assert to_value_type(value, float) == pytest.approx(expected)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(42, "42", id="int"),
        pytest.param(3.14, "3.14", id="float"),
        pytest.param(True, "True", id="bool_true"),
        pytest.param(False, "False", id="bool_false"),
        pytest.param(UUID("550e8400-e29b-41d4-a716-446655440000"), "550e8400-e29b-41d4-a716-446655440000", id="uuid"),
    ],
)
def test_str_conversions(value: Any, expected: str) -> None:
    """Values convert to string representation."""
    assert to_value_type(value, str) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(1, True, id="int_one"),
        pytest.param(0, False, id="int_zero"),
        pytest.param(42, True, id="int_positive"),
        pytest.param(1.0, True, id="float_one"),
        pytest.param(0.0, False, id="float_zero"),
        pytest.param(0.1, True, id="float_fraction"),
    ],
)
def test_bool_numeric_conversions(value: Any, expected: bool) -> None:
    """Numeric values convert to bool according to zero/non-zero rules."""
    assert to_value_type(value, bool) is expected


@pytest.mark.parametrize("val", ["true", "True", "TRUE", "1", "yes", "Yes", "y", "Y", "t", "T", "on", "ON"])
def test_bool_conversion_str_true_values(val: str) -> None:
    """String representations of truth convert to True."""
    assert to_value_type(val, bool) is True


@pytest.mark.parametrize("val", ["false", "False", "FALSE", "0", "no", "No", "n", "N", "f", "F", "off", "OFF", ""])
def test_bool_conversion_str_false_values(val: str) -> None:
    """String representations of falsity or empty strings convert to False."""
    assert to_value_type(val, bool) is False


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param("2024-01-15T12:30:45", dt.datetime(2024, 1, 15, 12, 30, 45), id="iso_str"),
        pytest.param(dt.date(2024, 1, 15), dt.datetime(2024, 1, 15, 0, 0, 0), id="date_to_datetime"),
    ],
)
def test_datetime_conversions(value: Any, expected: dt.datetime) -> None:
    """Values convert to datetime instances."""
    assert to_value_type(value, dt.datetime) == expected


def test_datetime_conversion_str_iso_with_tz_to_datetime() -> None:
    """ISO format string with timezone converts to datetime."""
    result = to_value_type("2024-01-15T12:30:45+00:00", dt.datetime)
    assert result.year == 2024
    assert result.month == 1
    assert result.day == 15


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param("2024-01-15", dt.date(2024, 1, 15), id="iso_date_str"),
        pytest.param("2024-01-15T12:30:45", dt.date(2024, 1, 15), id="iso_datetime_str"),
        pytest.param(dt.datetime(2024, 1, 15, 12, 30, 45), dt.date(2024, 1, 15), id="datetime_instance"),
    ],
)
def test_date_conversions(value: Any, expected: dt.date) -> None:
    """Values convert to date instances."""
    assert to_value_type(value, dt.date) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param("12:30:45", dt.time(12, 30, 45), id="iso_time_str"),
        pytest.param(dt.datetime(2024, 1, 15, 12, 30, 45), dt.time(12, 30, 45), id="datetime_instance"),
        pytest.param(
            dt.datetime(2024, 1, 15, 12, 30, 45, tzinfo=dt.UTC),
            dt.time(12, 30, 45, tzinfo=dt.UTC),
            id="tz_aware_datetime_instance",
        ),
    ],
)
def test_time_conversions(value: Any, expected: dt.time) -> None:
    """Values convert to time instances preserving tzinfo."""
    assert to_value_type(value, dt.time) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(42, Decimal(42), id="int"),
        pytest.param(3.14, Decimal("3.14"), id="float"),
        pytest.param("123.456789", Decimal("123.456789"), id="str"),
    ],
)
def test_decimal_conversions(value: Any, expected: Decimal) -> None:
    """Values convert to Decimal instances."""
    assert to_value_type(value, Decimal) == expected


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("550e8400-e29b-41d4-a716-446655440000", id="str_lowercase"),
        pytest.param("550E8400-E29B-41D4-A716-446655440000", id="str_uppercase"),
        pytest.param(UUID("550e8400-e29b-41d4-a716-446655440000").bytes, id="bytes"),
    ],
)
def test_uuid_conversions(value: Any) -> None:
    """Values convert to UUID instances."""
    assert to_value_type(value, UUID) == UUID("550e8400-e29b-41d4-a716-446655440000")


@pytest.mark.parametrize(
    "value", [pytest.param("/tmp/test.txt", id="str"), pytest.param(PurePosixPath("/tmp/test.txt"), id="pure_path")]
)
def test_path_conversions(value: Any) -> None:
    """Values convert to Path instances."""
    assert to_value_type(value, Path) == Path("/tmp/test.txt")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param('{"key": "value", "count": 42}', {"key": "value", "count": 42}, id="flat_json"),
        pytest.param('{"outer": {"inner": [1, 2, 3]}}', {"outer": {"inner": [1, 2, 3]}}, id="nested_json"),
        pytest.param("{}", {}, id="empty_json"),
    ],
)
def test_dict_conversions(value: str, expected: "dict[str, Any]") -> None:
    """JSON strings convert to dictionary structures."""
    assert to_value_type(value, dict) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param('[1, 2, 3, "four"]', [1, 2, 3, "four"], id="flat_json_array"),
        pytest.param("[[1, 2], [3, 4]]", [[1, 2], [3, 4]], id="nested_json_array"),
        pytest.param("[]", [], id="empty_json_array"),
        pytest.param((1, 2, 3), [1, 2, 3], id="tuple"),
    ],
)
def test_list_conversions(value: Any, expected: "list[Any]") -> None:
    """Sequences and JSON array strings convert to list structures."""
    assert to_value_type(value, list) == expected


@pytest.mark.parametrize(
    "value", [pytest.param({1, 2, 3}, id="set"), pytest.param(frozenset({1, 2, 3}), id="frozenset")]
)
def test_set_to_list_conversions(value: Any) -> None:
    """Sets and frozensets convert to lists."""
    result = to_value_type(value, list)
    assert sorted(result) == [1, 2, 3]


@pytest.mark.parametrize(
    ("value", "target_type", "match"),
    [
        pytest.param("not a number", int, "Cannot convert str to int", id="str_to_int"),
        pytest.param("42.7", int, "Cannot convert str to int", id="fractional_str_to_int"),
        pytest.param("-3.9", int, "Cannot convert str to int", id="negative_fractional_str_to_int"),
        pytest.param("inf", int, "Cannot convert str to int", id="inf_str_to_int"),
        pytest.param("anything", bool, "Cannot convert str to bool", id="unrecognized_str_to_bool"),
        pytest.param("not a number", float, "Cannot convert str to float", id="str_to_float"),
        pytest.param("not a date", dt.datetime, "Cannot convert str to datetime", id="str_to_datetime"),
        pytest.param("not a date", dt.date, "Cannot convert str to date", id="str_to_date"),
        pytest.param("not a time", dt.time, "Cannot convert str to time", id="str_to_time"),
        pytest.param("not a number", Decimal, "Cannot convert str to Decimal", id="str_to_decimal"),
        pytest.param("not-a-uuid", UUID, "Cannot convert str to UUID", id="str_to_uuid"),
        pytest.param(123, Path, "Cannot convert int to Path", id="int_to_path"),
        pytest.param("[1, 2, 3]", dict, "JSON string did not parse to dict", id="json_array_to_dict"),
        pytest.param("not json", dict, "Cannot convert str to dict", id="invalid_json_to_dict"),
        pytest.param('{"key": "value"}', list, "JSON string did not parse to list", id="json_obj_to_list"),
        pytest.param("not json", list, "Cannot convert str to list", id="invalid_json_to_list"),
    ],
)
def test_conversion_type_errors(value: Any, target_type: type, match: str) -> None:
    """Invalid input representations raise expected TypeError on conversion."""
    with pytest.raises(TypeError, match=match):
        to_value_type(value, target_type)


def test_fallback_conversion_custom_type_with_constructor() -> None:
    """Custom type with constructor from value works."""

    class CustomInt:
        def __init__(self, value: int) -> None:
            self.value = value

        def __eq__(self, other: object) -> bool:
            if isinstance(other, CustomInt):
                return self.value == other.value
            return False

    result = to_value_type(42, CustomInt)
    assert isinstance(result, CustomInt)
    assert result.value == 42


def test_fallback_conversion_unsupported_conversion_raises() -> None:
    """Conversion to unsupported type raises TypeError."""

    class NoConstructor:
        def __init__(self) -> None:
            pass

    with pytest.raises(TypeError, match="Cannot convert") as exc_info:
        to_value_type("value", NoConstructor)
    assert isinstance(exc_info.value.__cause__, TypeError)


class _RejectingValueType:
    def __init__(self, _value: Any) -> None:
        msg = "rejected"
        raise ValueError(msg)


@pytest.mark.parametrize(
    ("value", "target_type", "expected_cause"),
    [
        pytest.param(float("inf"), int, OverflowError, id="float_inf_to_int"),
        pytest.param(float("-inf"), int, OverflowError, id="float_neg_inf_to_int"),
        pytest.param(float("nan"), int, ValueError, id="float_nan_to_int"),
        pytest.param(Decimal("NaN"), int, ValueError, id="decimal_nan_to_int"),
        pytest.param(Decimal("Infinity"), int, OverflowError, id="decimal_inf_to_int"),
        pytest.param("bad", _RejectingValueType, ValueError, id="fallback_value_error"),
    ],
)
def test_conversion_wraps_underlying_cause(value: Any, target_type: type[Any], expected_cause: type[Exception]) -> None:
    """Failed coercions wrap the underlying exception cause via with_cause(TypeError(...))."""
    with pytest.raises(TypeError, match="Cannot convert") as exc_info:
        to_value_type(value, target_type)
    assert isinstance(exc_info.value.__cause__, expected_cause)


class UserPydantic(BaseModel):
    """Pydantic model for testing."""

    name: str
    email: str


@dataclass
class UserDataclass:
    """Dataclass for testing."""

    name: str
    email: str


class UserMsgspec(msgspec.Struct):
    """Msgspec struct for testing."""

    name: str
    email: str


@attrs.define
class UserAttrs:
    """Attrs class for testing."""

    name: str
    email: str


class UserTypedDict(TypedDict):
    """TypedDict for testing."""

    name: str
    email: str


@pytest.mark.parametrize(
    ("model_cls", "payload"),
    [
        pytest.param(UserPydantic, {"name": "Alice", "email": "alice@example.com"}, id="pydantic_dict"),
        pytest.param(UserPydantic, '{"name": "Bob", "email": "bob@example.com"}', id="pydantic_json"),
        pytest.param(UserDataclass, {"name": "Alice", "email": "alice@example.com"}, id="dataclass_dict"),
        pytest.param(UserDataclass, '{"name": "Bob", "email": "bob@example.com"}', id="dataclass_json"),
        pytest.param(UserMsgspec, {"name": "Alice", "email": "alice@example.com"}, id="msgspec_dict"),
        pytest.param(UserMsgspec, '{"name": "Bob", "email": "bob@example.com"}', id="msgspec_json"),
        pytest.param(UserAttrs, {"name": "Alice", "email": "alice@example.com"}, id="attrs_dict"),
        pytest.param(UserAttrs, '{"name": "Bob", "email": "bob@example.com"}', id="attrs_json"),
    ],
)
def test_schema_model_conversions(
    model_cls: type[UserPydantic] | type[UserDataclass] | type[UserMsgspec] | type[UserAttrs], payload: Any
) -> None:
    """Dicts and JSON strings convert to supported schema model instances."""
    result = to_value_type(payload, model_cls)
    assert isinstance(result, model_cls)
    if isinstance(payload, str):
        assert result.name == "Bob"
        assert result.email == "bob@example.com"
    else:
        assert result.name == "Alice"
        assert result.email == "alice@example.com"


def test_pydantic_conversion_pydantic_identity() -> None:
    """Pydantic model instance passes through (via to_schema validation)."""
    user = UserPydantic(name="Charlie", email="charlie@example.com")
    result = to_value_type(user, UserPydantic)
    assert isinstance(result, UserPydantic)
    assert result.name == "Charlie"


def test_pydantic_conversion_schema_conversion_uses_cached_converter_path() -> None:
    """Schema conversion should not re-enter schema-type detection before dispatch."""
    data = {"name": "Alice", "email": "alice@example.com"}
    SCHEMA_CONVERTER_REGISTRY.set_converter(UserPydantic, PYDANTIC_CODEC.convert)
    with patch.object(schema_hydration, "is_pydantic_model", side_effect=AssertionError("unexpected schema detection")):
        result = to_value_type(data, UserPydantic)
    assert isinstance(result, UserPydantic)
    assert result.name == "Alice"


@pytest.mark.parametrize(
    ("payload", "expected_name", "expected_email"),
    [
        pytest.param({"name": "Alice", "email": "alice@example.com"}, "Alice", "alice@example.com", id="dict"),
        pytest.param('{"name": "Bob", "email": "bob@example.com"}', "Bob", "bob@example.com", id="json_str"),
    ],
)
def test_typed_dict_conversions(payload: Any, expected_name: str, expected_email: str) -> None:
    """Dict and JSON strings convert to TypedDict mapping representations."""
    result = to_value_type(payload, UserTypedDict)
    assert isinstance(result, dict)
    assert result["name"] == expected_name
    assert result["email"] == expected_email


def test_schema_type_edge_cases_nested_json_to_pydantic() -> None:
    """Nested JSON converts to Pydantic model with nested data."""

    class Profile(BaseModel):
        bio: str
        followers: int

    class UserWithProfile(BaseModel):
        name: str
        profile: Profile

    json_str = '{"name": "Alice", "profile": {"bio": "Developer", "followers": 100}}'
    result = to_value_type(json_str, UserWithProfile)
    assert isinstance(result, UserWithProfile)
    assert result.name == "Alice"
    assert result.profile.bio == "Developer"
    assert result.profile.followers == 100


def test_schema_type_edge_cases_invalid_json_string_fallback() -> None:
    """Invalid JSON string is passed as-is to schema converter (which will fail)."""
    with pytest.raises(Exception):
        to_value_type("not valid json", UserPydantic)


def test_schema_type_edge_cases_already_parsed_dict_works() -> None:
    """Pre-parsed dict (from DB driver) works correctly."""
    data = {"name": "Charlie", "email": "charlie@example.com"}
    result = to_value_type(data, UserMsgspec)
    assert isinstance(result, UserMsgspec)
    assert result.name == "Charlie"


def test_default_msgspec_deserializer_coerces_uuid_date_and_enum() -> None:
    """_default_msgspec_deserializer converts UUID, ISO date/datetime/time, and Enum subclasses."""

    class Status(enum.Enum):
        ACTIVE = "active"

    uid_str = "550e8400-e29b-41d4-a716-446655440000"
    assert _default_msgspec_deserializer(UUID, uid_str) == UUID(uid_str)
    assert _default_msgspec_deserializer(UUID, UUID(uid_str).bytes) == UUID(uid_str)
    assert _default_msgspec_deserializer(dt.date, "2024-01-15") == dt.date(2024, 1, 15)
    assert _default_msgspec_deserializer(dt.datetime, "2024-01-15T12:30:00Z") == dt.datetime(
        2024, 1, 15, 12, 30, 0, tzinfo=dt.UTC
    )
    assert _default_msgspec_deserializer(dt.time, "12:30:00Z") == dt.time(12, 30, 0, tzinfo=dt.UTC)
    assert _default_msgspec_deserializer(Status, "active") is Status.ACTIVE


@pytest.mark.parametrize("model_cls", [UserPydantic, UserDataclass, UserMsgspec, UserAttrs, UserTypedDict])
def test_to_schema_supports_tuple_sequences(model_cls: Any) -> None:
    """to_schema converts tuple sequences of mappings into a list of schema instances."""
    rows = ({"name": "Alice", "email": "a@example.com"}, {"name": "Bob", "email": "b@example.com"})
    result = to_schema(rows, schema_type=model_cls)
    assert isinstance(result, list)
    assert len(result) == 2


def test_attrs_converter_rejects_non_mapping_sequence_items() -> None:
    """_convert_attrs raises TypeError instead of crashing when given a sequence of non-mappings."""
    with pytest.raises(TypeError, match="Cannot convert"):
        to_schema(["not-a-mapping"], schema_type=UserAttrs)


def test_foreign_key_metadata_conversion_reads_catalog_aliases_and_actions() -> None:
    """Catalog alias keys and referential actions survive conversion to ForeignKeyMetadata."""
    result = to_value_type(
        {
            "table_name": "orders",
            "column_name": "user_id",
            "referenced_table_name": "users",
            "referenced_column_name": "id",
            "constraint_name": "fk_orders_user",
            "table_schema": "shop",
            "referenced_table_schema": "auth",
            "delete_rule": "SET_NULL",
            "update_rule": "cascade",
        },
        ForeignKeyMetadata,
    )
    assert result == ForeignKeyMetadata(
        table_name="orders",
        column_name="user_id",
        referenced_table="users",
        referenced_column="id",
        constraint_name="fk_orders_user",
        schema="shop",
        referenced_schema="auth",
        on_delete="SET NULL",
        on_update="CASCADE",
    )


class _ReadOnlyMapping(Mapping[str, Any]):
    """Minimal non-dict Mapping for TypedDict conversion tests."""

    __slots__ = ("_data",)

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


class _FlatStatus(enum.Enum):
    ACTIVE = "active"
    INACTIVE = "inactive"


class _FlatScalarPydantic(BaseModel):
    id: int
    name: str
    status: _FlatStatus = _FlatStatus.ACTIVE
    created_at: dt.datetime | None = None
    external_id: UUID | None = None


class _NestedAddressPydantic(BaseModel):
    city: str


class _NestedPersonPydantic(BaseModel):
    name: str
    address: _NestedAddressPydantic


class _SimpleTuplePydantic(BaseModel):
    id: int
    name: str
    score: float | None = None


class _ForbidExtraPydantic(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: int
    name: str


class _AllowExtraPydantic(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: int
    name: str


class _FactoryPydantic(BaseModel):
    id: int
    tag: str = Field(default_factory=lambda: "auto")


class _FieldValidatorPydantic(BaseModel):
    id: int

    @field_validator("id")
    @classmethod
    def _positive(cls, value: int) -> int:
        return value


class _ModelValidatorPydantic(BaseModel):
    id: int

    @model_validator(mode="after")
    def _check(self) -> "_ModelValidatorPydantic":
        return self


class _ComputedFieldPydantic(BaseModel):
    id: int

    @computed_field
    def doubled(self) -> int:
        return self.id * 2


class _PostInitPydantic(BaseModel):
    id: int

    def model_post_init(self, context: Any) -> None:
        _ = context


class _CustomInitPydantic(BaseModel):
    id: int

    def __init__(self, **data: Any) -> None:
        super().__init__(**data)


class _PrivateAttrPydantic(BaseModel):
    id: int
    _secret: str = PrivateAttr(default="test-token-placeholder")


class _AliasPydantic(BaseModel):
    id: int = Field(alias="user_id")


class _ValidationAliasPydantic(BaseModel):
    id: int = Field(validation_alias="user_id")


class _ConstrainedPydantic(BaseModel):
    id: int = Field(gt=0)


class _StripWhitespacePydantic(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    name: str


class _IntRootModel(RootModel[int]):
    pass


def test_pydantic_flat_plan_and_from_attributes_guard() -> None:
    """Flat models skip from_attributes for exact dicts while nested or object inputs keep it."""
    _reset_schema_caches()
    flat_plan = PYDANTIC_CODEC.get_plan(_FlatScalarPydantic)
    nested_plan = PYDANTIC_CODEC.get_plan(_NestedPersonPydantic)
    assert flat_plan is not None
    assert flat_plan.is_flat is True
    assert nested_plan is not None
    assert nested_plan.is_flat is False

    flat_dict_result = to_schema({"id": 1, "name": "Alice", "status": "active"}, schema_type=_FlatScalarPydantic)
    assert isinstance(flat_dict_result, _FlatScalarPydantic)
    assert flat_dict_result.status is _FlatStatus.ACTIVE

    flat_list_result = to_schema(
        [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}], schema_type=_FlatScalarPydantic
    )
    assert [item.id for item in flat_list_result] == [1, 2]

    attr_obj = SimpleNamespace(id=3, name="Cara", status="inactive", created_at=None, external_id=None)
    assert to_schema(attr_obj, schema_type=_FlatScalarPydantic).id == 3

    mixed_batch = to_schema([{"id": 1, "name": "Alice"}, attr_obj], schema_type=_FlatScalarPydantic)
    assert [item.id for item in mixed_batch] == [1, 3]

    nested_result = to_schema(
        {"name": "Alice", "address": SimpleNamespace(city="Austin")}, schema_type=_NestedPersonPydantic
    )
    assert nested_result == _NestedPersonPydantic(name="Alice", address=_NestedAddressPydantic(city="Austin"))


def test_pydantic_defer_build_mock_val_ser_not_cached() -> None:
    """Incomplete defer_build models backed by MockValSer must never be cached in PydanticCodec."""

    class _DeferredUser(BaseModel):
        model_config = ConfigDict(defer_build=True)
        id: int
        name: str

    _reset_schema_caches()
    assert _DeferredUser.__pydantic_complete__ is False
    assert type(_DeferredUser.__pydantic_validator__).__name__ == "MockValSer"
    assert PYDANTIC_CODEC.get_plan(_DeferredUser) is None
    assert _DeferredUser not in PYDANTIC_CODEC._plan_cache_standard

    single = to_schema({"id": 1, "name": "Alice"}, schema_type=_DeferredUser)
    assert single == _DeferredUser.model_construct(id=1, name="Alice")
    assert _DeferredUser not in PYDANTIC_CODEC._plan_cache_standard

    batch = to_schema([{"id": 2, "name": "Bob"}], schema_type=_DeferredUser)
    assert len(batch) == 1
    assert batch[0].name == "Bob"
    assert _DeferredUser not in PYDANTIC_CODEC._plan_cache_standard

    _DeferredUser.model_rebuild()
    assert _DeferredUser.__pydantic_complete__ is True
    plan = PYDANTIC_CODEC.get_plan(_DeferredUser)
    assert plan is not None
    assert type(plan.validator).__name__ == "SchemaValidator"
    assert _DeferredUser in PYDANTIC_CODEC._plan_cache_standard


@pytest.mark.parametrize(
    ("fail_fast", "expected_error_count"),
    [pytest.param(False, 4, id="fail_fast_disabled"), pytest.param(True, 2, id="fail_fast_enabled")],
)
def test_pydantic_fail_fast_runtime_toggle(
    monkeypatch: pytest.MonkeyPatch, fail_fast: bool, expected_error_count: int
) -> None:
    """Toggling sqlspec.typing.PYDANTIC_USE_FAILFAST dynamically changes batch error reporting."""

    class _StrictPair(BaseModel):
        a: int
        b: int

    _reset_schema_caches()
    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", fail_fast)
    bad_rows = [{"a": "x", "b": "y"}, {"a": "z", "b": "w"}]
    with pytest.raises(ValidationError) as exc_info:
        to_schema(bad_rows, schema_type=_StrictPair)
    assert len(exc_info.value.errors()) == expected_error_count

    single = to_schema({"a": 1, "b": 2}, schema_type=_StrictPair)
    assert single == _StrictPair(a=1, b=2)


def test_pydantic_fail_fast_roundtrip_without_cache_clear(monkeypatch: pytest.MonkeyPatch) -> None:
    """Runtime toggles between False and True stay isolated in the (schema_type, fail_fast) cache."""

    class _Pair(BaseModel):
        a: int
        b: int

    bad_rows = [{"a": "x", "b": "y"}, {"a": "z", "b": "w"}]
    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", False)
    with pytest.raises(ValidationError) as first_exc:
        to_schema(bad_rows, schema_type=_Pair)
    assert len(first_exc.value.errors()) == 4

    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", True)
    with pytest.raises(ValidationError) as second_exc:
        to_schema(bad_rows, schema_type=_Pair)
    assert len(second_exc.value.errors()) == 2

    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", False)
    with pytest.raises(ValidationError) as third_exc:
        to_schema(bad_rows, schema_type=_Pair)
    assert len(third_exc.value.errors()) == 4


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param('{"name": "Bob", "email": "bob@example.com"}', id="json_str"),
        pytest.param(b'{"name": "Bob", "email": "bob@example.com"}', id="json_bytes"),
    ],
)
def test_pydantic_validate_json_direct_path(payload: str | bytes, monkeypatch: pytest.MonkeyPatch) -> None:
    """to_value_type routes Pydantic JSON payloads through validate_json before JSON fallback."""

    def fail_ensure_json(_value: Any) -> Any:
        msg = "_ensure_json_parsed should not run when validate_json succeeds"
        raise AssertionError(msg)

    monkeypatch.setattr(schema_hydration, "_ensure_json_parsed", fail_ensure_json)
    result = to_value_type(payload, UserPydantic)
    assert result == UserPydantic(name="Bob", email="bob@example.com")


def test_pydantic_validate_json_falls_back_on_error() -> None:
    """validate_json_value falls back to parsed JSON conversion for JSON array payloads."""
    result = PYDANTIC_CODEC.validate_json_value('[{"name": "Alice", "email": "alice@example.com"}]', UserPydantic)
    assert result == [UserPydantic(name="Alice", email="alice@example.com")]


class _CamelMsgspec(msgspec.Struct, rename="camel"):
    item_name: str
    item_count: int = 1


_BoxT = TypeVar("_BoxT")


class _BoxMsgspec(msgspec.Struct, Generic[_BoxT]):
    value: _BoxT


class _TagCreated(msgspec.Struct, tag="created"):
    id: int


class _TagDeleted(msgspec.Struct, tag="deleted"):
    id: int
    reason: str


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param('{"name": "Bob", "email": "bob@example.com"}', id="json_str"),
        pytest.param(b'{"name": "Bob", "email": "bob@example.com"}', id="json_bytes"),
        pytest.param(bytearray(b'{"name": "Bob", "email": "bob@example.com"}'), id="json_bytearray"),
        pytest.param(memoryview(b'{"name": "Bob", "email": "bob@example.com"}'), id="json_memoryview"),
    ],
)
def test_msgspec_decode_json_single_pass_direct_path(
    payload: str | bytes | bytearray | memoryview, monkeypatch: pytest.MonkeyPatch
) -> None:
    """to_value_type decodes JSON strings and buffers into msgspec.Struct in a single Decoder pass."""

    def fail_ensure_json(_value: Any) -> Any:
        msg = "_ensure_json_parsed should not run when single-pass msgspec.json.Decoder succeeds"
        raise AssertionError(msg)

    monkeypatch.setattr(schema_hydration, "_ensure_json_parsed", fail_ensure_json)
    result = to_value_type(payload, UserMsgspec)
    assert result == UserMsgspec(name="Bob", email="bob@example.com")


def test_msgspec_decode_json_rename_camel_single_pass_and_python_alias_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Encoded camelCase and Python snake_case JSON both normalize through msgspec.json.decode and convert."""

    def fail_ensure_json(_value: Any) -> Any:
        msg = "_ensure_json_parsed should not run when decoding msgspec JSON payloads"
        raise AssertionError(msg)

    with monkeypatch.context() as patch:
        patch.setattr(schema_hydration, "_ensure_json_parsed", fail_ensure_json)
        assert to_value_type(b'{"itemName": "Widget", "itemCount": 4}', _CamelMsgspec) == _CamelMsgspec(
            item_name="Widget", item_count=4
        )
        assert to_value_type(memoryview(b'{"itemName": "Bolt"}'), _CamelMsgspec) == _CamelMsgspec(
            item_name="Bolt", item_count=1
        )

    assert to_value_type('{"item_name": "Widget", "item_count": 4}', _CamelMsgspec) == _CamelMsgspec(
        item_name="Widget", item_count=4
    )
    assert to_value_type(b'{"item_name": "Widget", "item_count": 4}', _CamelMsgspec) == _CamelMsgspec(
        item_name="Widget", item_count=4
    )
    assert to_value_type(memoryview(b'{"item_name": "Pin"}'), _CamelMsgspec) == _CamelMsgspec(
        item_name="Pin", item_count=1
    )


def test_msgspec_decode_json_rename_defaulted_mixed_and_nested_fields_no_silent_drop() -> None:
    """rename='camel' Structs never drop Python-named, mixed, or defaulted nested keys on JSON decode."""
    import json

    class _DefaultedCamel(msgspec.Struct, rename="camel"):
        id: int
        user_name: str = "default"

    class _NestedPrefs(msgspec.Struct, rename="camel"):
        theme: str = "light"
        is_admin: bool = False

    class _OuterWithNestedPrefs(msgspec.Struct, rename="camel"):
        id: int
        user_prefs: _NestedPrefs | None = None

    class _CamelGenericBox(msgspec.Struct, Generic[_BoxT], rename="camel"):
        item_value: _BoxT
        item_label: str = "default"

    for payload in (
        '{"id": 1, "user_name": "alice"}',
        b'{"id": 1, "user_name": "alice"}',
        bytearray(b'{"id": 1, "user_name": "alice"}'),
        memoryview(b'{"id": 1, "user_name": "alice"}'),
    ):
        assert to_value_type(payload, _DefaultedCamel) == _DefaultedCamel(id=1, user_name="alice")

    assert to_value_type('{"itemName": "Widget", "item_count": 4}', _CamelMsgspec) == _CamelMsgspec(
        item_name="Widget", item_count=4
    )
    assert to_value_type(b'{"item_name": "Widget", "itemCount": 4}', _CamelMsgspec) == _CamelMsgspec(
        item_name="Widget", item_count=4
    )
    assert to_value_type(
        '{"itemName": "Encoded", "item_name": "Python", "item_count": 4}', _CamelMsgspec
    ) == _CamelMsgspec(item_name="Encoded", item_count=4)
    annotated_camel: Any = Annotated[_CamelMsgspec, "meta"]
    assert to_value_type('{"itemName": "Widget", "item_count": 4}', annotated_camel) == _CamelMsgspec(
        item_name="Widget", item_count=4
    )
    assert to_value_type('{"itemValue": 7, "item_label": "custom"}', _CamelGenericBox[int]) == _CamelGenericBox(
        item_value=7, item_label="custom"
    )

    nested_encoded_json = '{"id": 1, "user_prefs": {"theme": "dark", "isAdmin": true}}'
    expected_encoded = _OuterWithNestedPrefs(id=1, user_prefs=_NestedPrefs(theme="dark", is_admin=True))
    assert to_value_type(nested_encoded_json, _OuterWithNestedPrefs) == expected_encoded
    assert to_value_type(nested_encoded_json.encode(), _OuterWithNestedPrefs) == expected_encoded
    assert to_value_type(nested_encoded_json, _OuterWithNestedPrefs) == to_schema(
        json.loads(nested_encoded_json), schema_type=_OuterWithNestedPrefs
    )

    nested_python_json = '{"id": 2, "user_prefs": {"theme": "dark", "is_admin": true}}'
    assert to_value_type(nested_python_json, _OuterWithNestedPrefs) == to_schema(
        json.loads(nested_python_json), schema_type=_OuterWithNestedPrefs
    )
    assert to_value_type(nested_python_json, _OuterWithNestedPrefs) == _OuterWithNestedPrefs(
        id=2, user_prefs=_NestedPrefs(theme="dark", is_admin=False)
    )

    with pytest.raises(msgspec.DecodeError):
        to_value_type("{bad json", _DefaultedCamel)
    with pytest.raises(msgspec.DecodeError):
        to_value_type(b"{bad json", _DefaultedCamel)


def test_msgspec_decode_json_array_generic_annotated_union_and_invalid_json() -> None:
    """decode_json_value supports arrays, generics, Annotated, tagged unions, and rejects invalid JSON."""
    assert MSGSPEC_CODEC.decode_json_value('[{"name": "Alice", "email": "alice@example.com"}]', UserMsgspec) == [
        UserMsgspec(name="Alice", email="alice@example.com")
    ]
    assert to_value_type(b'{"value": 99}', _BoxMsgspec[int]) == _BoxMsgspec(value=99)
    annotated_user: Any = Annotated[UserMsgspec, "meta"]
    tag_union: Any = _TagCreated | _TagDeleted
    assert to_value_type(b'{"name": "Ada", "email": "ada@example.com"}', annotated_user) == UserMsgspec(
        name="Ada", email="ada@example.com"
    )
    assert to_value_type(b'{"type": "created", "id": 1}', tag_union) == _TagCreated(id=1)
    assert to_value_type(b'{"type": "deleted", "id": 2, "reason": "done"}', tag_union) == _TagDeleted(
        id=2, reason="done"
    )

    with pytest.raises(msgspec.DecodeError):
        to_value_type("not valid json", UserMsgspec)
    with pytest.raises(msgspec.DecodeError):
        to_value_type(b"{bad json", UserMsgspec)
    with pytest.raises(msgspec.DecodeError):
        to_value_type(memoryview(b"{bad json"), UserMsgspec)
    with pytest.raises(msgspec.ValidationError):
        to_value_type('{"name": 123, "email": "a@example.com"}', UserMsgspec)


def test_pydantic_tuple_plan_passes_plain_model_and_copies_fields_set() -> None:
    """Plain BaseModels pass the five individual decorator checks and hydrate with independent fields_set copies."""
    assert bool(_SimpleTuplePydantic.__pydantic_decorators__) is True
    plan = PYDANTIC_CODEC.get_plan(_SimpleTuplePydantic)
    assert plan is not None
    assert plan.tuple_plan is not None

    rows = PYDANTIC_CODEC.hydrate_rows(
        [(1, "Alice", 9.5), (2, "Bob", None)], ["id", "name", "score"], _SimpleTuplePydantic
    )
    assert rows == [
        _SimpleTuplePydantic(id=1, name="Alice", score=9.5),
        _SimpleTuplePydantic(id=2, name="Bob", score=None),
    ]
    assert rows is not None
    assert rows[0].__pydantic_fields_set__ is not rows[1].__pydantic_fields_set__
    rows[0].__pydantic_fields_set__.discard("score")
    assert "score" in rows[1].__pydantic_fields_set__

    mapped = PYDANTIC_CODEC.hydrate_rows([(10, "Cara")], ["id", "name"], _SimpleTuplePydantic)
    assert mapped == [_SimpleTuplePydantic(id=10, name="Cara", score=None)]
    assert mapped is not None
    assert mapped[0].__pydantic_fields_set__ == {"id", "name"}

    coerced = PYDANTIC_CODEC.hydrate_rows(
        [(1, "Alice", 9.5), ("2", "Bob", 4)], ["id", "name", "score"], _SimpleTuplePydantic
    )
    assert coerced == [
        _SimpleTuplePydantic(id=1, name="Alice", score=9.5),
        _SimpleTuplePydantic(id=2, name="Bob", score=4.0),
    ]

    single = PYDANTIC_CODEC.hydrate_row((7, "Dan", 1.5), ["id", "name", "score"], _SimpleTuplePydantic)
    assert single == _SimpleTuplePydantic(id=7, name="Dan", score=1.5)


@pytest.mark.parametrize(
    "model_cls",
    [
        pytest.param(_FieldValidatorPydantic, id="field_validator"),
        pytest.param(_ModelValidatorPydantic, id="model_validator"),
        pytest.param(_ComputedFieldPydantic, id="computed_field"),
        pytest.param(_PostInitPydantic, id="model_post_init"),
        pytest.param(_CustomInitPydantic, id="custom_init"),
        pytest.param(_PrivateAttrPydantic, id="private_attr"),
        pytest.param(_AllowExtraPydantic, id="extra_allow"),
        pytest.param(_AliasPydantic, id="alias"),
        pytest.param(_ValidationAliasPydantic, id="validation_alias"),
        pytest.param(_ConstrainedPydantic, id="field_constraint"),
        pytest.param(_StripWhitespacePydantic, id="str_strip_whitespace"),
        pytest.param(_IntRootModel, id="root_model"),
        pytest.param(_NestedPersonPydantic, id="nested_model"),
    ],
)
def test_pydantic_tuple_plan_rejects_unsafe_models(model_cls: type[BaseModel]) -> None:
    """Decorated, constrained, aliased, custom-init, extra-allow, and RootModel classes skip tuple hydration."""
    plan = PYDANTIC_CODEC.get_plan(model_cls)
    assert plan is not None
    assert plan.tuple_plan is None
    assert PYDANTIC_CODEC.hydrate_rows([(1,)], ["id"], model_cls) is None
    assert PYDANTIC_CODEC.hydrate_row((1,), ["id"], model_cls) is _TUPLE_HYDRATE_FALLBACK


@pytest.mark.parametrize("decorator_attr", ["validators", "root_validators"])
def test_pydantic_tuple_plan_checks_legacy_decorator_collections(
    decorator_attr: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Legacy validators and root_validators collections on __pydantic_decorators__ disable tuple hydration."""

    class _Plain(BaseModel):
        id: int

    _reset_schema_caches()
    monkeypatch.setattr(_Plain.__pydantic_decorators__, decorator_attr, {"legacy": object()})
    plan = PYDANTIC_CODEC.get_plan(_Plain)
    assert plan is not None
    assert plan.tuple_plan is None


def test_pydantic_tuple_plan_forbid_extra_and_default_factory_guards() -> None:
    """extra='forbid' rejects unknown columns and omitted default_factory columns fall back."""
    forbid_plan = PYDANTIC_CODEC.get_plan(_ForbidExtraPydantic)
    assert forbid_plan is not None
    assert forbid_plan.tuple_plan is not None
    assert forbid_plan.tuple_plan.extra_forbid is True
    assert PYDANTIC_CODEC.hydrate_rows([(1, "Alice")], ["id", "name"], _ForbidExtraPydantic) == [
        _ForbidExtraPydantic(id=1, name="Alice")
    ]
    assert PYDANTIC_CODEC.hydrate_rows([(1, "Alice", "x")], ["id", "name", "extra"], _ForbidExtraPydantic) is None
    assert (
        PYDANTIC_CODEC.hydrate_row((1, "Alice", "x"), ["id", "name", "extra"], _ForbidExtraPydantic)
        is _TUPLE_HYDRATE_FALLBACK
    )

    assert PYDANTIC_CODEC.hydrate_rows([(1, "custom")], ["id", "tag"], _FactoryPydantic) == [
        _FactoryPydantic(id=1, tag="custom")
    ]
    assert PYDANTIC_CODEC.hydrate_rows([(1,)], ["id"], _FactoryPydantic) is None
    assert PYDANTIC_CODEC.hydrate_row((1,), ["id"], _FactoryPydantic) is _TUPLE_HYDRATE_FALLBACK


@dataclass
class _FlatDataclass:
    id: int
    name: str
    score: float = 0.0
    tags: list[str] = field(default_factory=list)


@dataclass(slots=True, frozen=True)
class _SlottedFrozenDataclass:
    id: int
    name: str


@dataclass(kw_only=True)
class _KwOnlyDataclass:
    id: int
    name: str


@dataclass
class _FieldKwOnlyDataclass:
    id: int
    name: str = field(kw_only=True)


@dataclass
class _InitFalseFieldDataclass:
    id: int
    derived: int = field(init=False, default=0)


@dataclass(init=False)
class _NoInitDataclass:
    id: int
    name: str

    def __init__(self, id: int, name: str) -> None:
        self.id = id
        self.name = name


@dataclass
class _CustomInitDataclass:
    id: int
    name: str

    def __init__(self, id: int, name: str) -> None:
        self.id = id * 10
        self.name = name


@dataclass
class _PositionalOnlyDataclass:
    id: int
    name: str

    def __init__(self, id: int, /, name: str) -> None:
        self.id = id
        self.name = name


@dataclass
class _NonTrailingFactoryDataclass:
    id: int
    tags: list[str] = field(default_factory=list)
    active: bool = True


def test_dataclass_codec_batch_and_single_conversion() -> None:
    """DataclassCodec converts plain dicts, dict subclasses, and passes through existing instances."""
    existing = UserDataclass(name="Existing", email="e@example.com")
    ordered = OrderedDict([("name", "Ord"), ("email", "ord@example.com")])
    batch = DATACLASS_CODEC.convert([{"name": "Alice", "email": "a@example.com"}, ordered, existing], UserDataclass)
    assert batch == [
        UserDataclass(name="Alice", email="a@example.com"),
        UserDataclass(name="Ord", email="ord@example.com"),
        existing,
    ]
    assert batch[2] is existing
    assert DATACLASS_CODEC.convert(ordered, UserDataclass) == UserDataclass(name="Ord", email="ord@example.com")
    assert DATACLASS_CODEC.convert(existing, UserDataclass) is existing


def test_dataclass_tuple_hydration_exact_mapped_and_trailing_factory() -> None:
    """DataclassCodec hydrates exact, reordered, default, and trailing default_factory rows cleanly."""
    exact = DATACLASS_CODEC.hydrate_rows([(1, "Alice"), (2, "Bob")], ["id", "name"], _SlottedFrozenDataclass)
    assert exact == [_SlottedFrozenDataclass(id=1, name="Alice"), _SlottedFrozenDataclass(id=2, name="Bob")]
    assert DATACLASS_CODEC.hydrate_row((3, "Cara"), ["id", "name"], _SlottedFrozenDataclass) == _SlottedFrozenDataclass(
        id=3, name="Cara"
    )

    reordered = DATACLASS_CODEC.hydrate_rows([("Alice", 1), ("Bob", 2)], ["name", "id"], _FlatDataclass)
    assert reordered == [
        _FlatDataclass(id=1, name="Alice", score=0.0, tags=[]),
        _FlatDataclass(id=2, name="Bob", score=0.0, tags=[]),
    ]
    assert reordered is not None
    assert reordered[0].tags is not reordered[1].tags

    assert DATACLASS_CODEC.hydrate_rows([(1, "Alice", 10)], ["id", "name", "extra"], _FlatDataclass) is None
    assert DATACLASS_CODEC.hydrate_rows([(1, "Alice", 2)], ["id", "name", "id"], _FlatDataclass) is None
    assert (
        DATACLASS_CODEC.hydrate_row((1, "Alice", 10), ["id", "name", "extra"], _FlatDataclass)
        is _TUPLE_HYDRATE_FALLBACK
    )
    assert DATACLASS_CODEC.hydrate_row((1, "Alice", 2), ["id", "name", "id"], _FlatDataclass) is _TUPLE_HYDRATE_FALLBACK


@pytest.mark.parametrize(
    "dc_cls",
    [
        pytest.param(_KwOnlyDataclass, id="kw_only_class"),
        pytest.param(_FieldKwOnlyDataclass, id="kw_only_field"),
        pytest.param(_InitFalseFieldDataclass, id="init_false_field"),
        pytest.param(_NoInitDataclass, id="init_false_class"),
        pytest.param(_CustomInitDataclass, id="custom_init"),
        pytest.param(_PositionalOnlyDataclass, id="positional_only"),
        pytest.param(_NonTrailingFactoryDataclass, id="non_trailing_default_factory"),
    ],
)
def test_dataclass_tuple_plan_rejects_unsafe_dataclasses(dc_cls: type[Any]) -> None:
    """Ineligible dataclasses reject tuple plans and return fallback sentinels."""
    assert DATACLASS_CODEC.get_tuple_plan(dc_cls) is None
    assert DATACLASS_CODEC.hydrate_rows([(1, "Alice")], ["id", "name"], dc_cls) is None
    assert DATACLASS_CODEC.hydrate_row((1, "Alice"), ["id", "name"], dc_cls) is _TUPLE_HYDRATE_FALLBACK


def test_typed_dict_short_circuit_and_mapping_conversion() -> None:
    """TypedDict conversion returns exact dicts and lists directly while normalizing non-dict mappings."""
    exact_dict = {"name": "Alice", "email": "alice@example.com"}
    exact_list = [exact_dict]
    assert DATACLASS_CODEC.convert_typed_dict(exact_dict, UserTypedDict) is exact_dict
    assert DATACLASS_CODEC.convert_typed_dict(exact_list, UserTypedDict) is exact_list

    custom_mapping = _ReadOnlyMapping({"name": "Bob", "email": "bob@example.com"})
    converted_single = DATACLASS_CODEC.convert_typed_dict(custom_mapping, UserTypedDict)
    assert type(converted_single) is dict
    assert converted_single == {"name": "Bob", "email": "bob@example.com"}

    converted_tuple = DATACLASS_CODEC.convert_typed_dict((exact_dict, custom_mapping), UserTypedDict)
    assert isinstance(converted_tuple, list)
    assert converted_tuple[0] is exact_dict
    assert type(converted_tuple[1]) is dict
    assert converted_tuple[1] == {"name": "Bob", "email": "bob@example.com"}


@pytest.mark.parametrize(
    "payload",
    [
        b'{"name": "Ada", "email": "ada@example.com"}',
        bytearray(b'{"name": "Ada", "email": "ada@example.com"}'),
        memoryview(b'{"name": "Ada", "email": "ada@example.com"}'),
    ],
    ids=["bytes", "bytearray", "memoryview"],
)
def test_to_value_type_decodes_json_buffers_uniformly_for_schemas(payload: bytes | bytearray | memoryview) -> None:
    """to_value_type decodes bytes, bytearray, and memoryview JSON uniformly for dataclass and Pydantic schemas."""
    from sqlspec.typing import PYDANTIC_INSTALLED

    assert to_value_type(payload, UserDataclass) == UserDataclass(name="Ada", email="ada@example.com")
    if PYDANTIC_INSTALLED:
        assert to_value_type(payload, UserPydantic) == UserPydantic(name="Ada", email="ada@example.com")
